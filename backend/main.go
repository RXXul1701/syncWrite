package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rs/cors"
	"syncwrite/internal/ot"
	"syncwrite/internal/kafka"
	"syncwrite/internal/models"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true // Allow all origins in development
	},
}

type Hub struct {
	clients    map[string]*Client
	broadcast  chan []byte
	register   chan *Client
	unregister chan *Client
	mu         sync.RWMutex
	documents  map[string]*Document
	kafka      *kafka.Producer
}

type Client struct {
	id       string
	conn     *websocket.Conn
	send     chan []byte
	hub      *Hub
	document string
}

type Document struct {
	id      string
	content string
	version int64
	clients map[string]*Client
	mu      sync.RWMutex
}

func newHub() *Hub {
	prod, err := kafka.NewProducer()
	if err != nil {
		log.Printf("Warning: Failed to create Kafka producer: %v", err)
	}

	hub := &Hub{
		clients:    make(map[string]*Client),
		broadcast:  make(chan []byte),
		register:   make(chan *Client),
		unregister: make(chan *Client),
		documents:  make(map[string]*Document),
		kafka:      prod,
	}

	go hub.run()
	return hub
}

func (h *Hub) run() {
	for {
		select {
		case client := <-h.register:
			h.mu.Lock()
			h.clients[client.id] = client
			h.mu.Unlock()
			log.Printf("Client connected: %s (Total: %d)", client.id, len(h.clients))

		case client := <-h.unregister:
			h.mu.Lock()
			if _, ok := h.clients[client.id]; ok {
				if client.document != "" {
					h.removeClientFromDocument(client.document, client.id)
				}
				delete(h.clients, client.id)
				close(client.send)
				log.Printf("Client disconnected: %s (Total: %d)", client.id, len(h.clients))
			}
			h.mu.Unlock()

		case message := <-h.broadcast:
			h.mu.RLock()
			for _, client := range h.clients {
				select {
				case client.send <- message:
				default:
					close(client.send)
					delete(h.clients, client.id)
				}
			}
			h.mu.RUnlock()
		}
	}
}

func (h *Hub) getOrCreateDocument(id string) *Document {
	h.mu.Lock()
	defer h.mu.Unlock()

	if doc, exists := h.documents[id]; exists {
		return doc
	}

	doc := &Document{
		id:      id,
		content: "",
		version: 0,
		clients: make(map[string]*Client),
	}
	h.documents[id] = doc
	return doc
}

func (h *Hub) removeClientFromDocument(docID string, clientID string) {
	if doc, exists := h.documents[docID]; exists {
		doc.mu.Lock()
		delete(doc.clients, clientID)
		doc.mu.Unlock()
	}
}

func (h *Hub) handleMessage(client *Client, message []byte) {
	var msg models.Message
	if err := json.Unmarshal(message, &msg); err != nil {
		log.Printf("Error unmarshaling message: %v", err)
		return
	}

	switch msg.Type {
	case "join":
		doc := h.getOrCreateDocument(msg.DocumentID)
		doc.mu.Lock()
		doc.clients[client.id] = client
		client.document = msg.DocumentID
		doc.mu.Unlock()

		// Send current document state
		response := models.Message{
			Type:      "state",
			DocumentID: msg.DocumentID,
			Content:   doc.content,
			Version:   doc.version,
		}
		client.sendMessage(response)

	case "operation":
		doc := h.getOrCreateDocument(msg.DocumentID)
		doc.mu.Lock()
		defer doc.mu.Unlock()

		// Apply Operational Transformation
		transformedOp, newVersion := ot.TransformOperation(
			msg.Operation,
			doc.version,
			msg.Version,
		)

		// Apply transformed operation
		newContent, err := ot.ApplyOperation(doc.content, transformedOp)
		if err != nil {
			log.Printf("Error applying operation: %v", err)
			return
		}

		doc.content = newContent
		doc.version = newVersion

		// Publish to Kafka
		if h.kafka != nil {
			event := models.OperationEvent{
				DocumentID: msg.DocumentID,
				Operation:  transformedOp,
				Version:    newVersion,
				ClientID:   client.id,
				Timestamp:  time.Now(),
			}
			if err := h.kafka.PublishOperation(event); err != nil {
				log.Printf("Error publishing to Kafka: %v", err)
			}
		}

		// Broadcast to other clients in the same document
		broadcastMsg := models.Message{
			Type:      "operation",
			DocumentID: msg.DocumentID,
			Operation: transformedOp,
			Version:   newVersion,
			ClientID:  client.id,
		}

		for _, c := range doc.clients {
			if c.id != client.id {
				c.sendMessage(broadcastMsg)
			}
		}
	}
}

func (c *Client) readPump() {
	defer func() {
		c.hub.unregister <- c
		c.conn.Close()
	}()

	c.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	c.conn.SetPongHandler(func(string) error {
		c.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		return nil
	})

	for {
		_, message, err := c.conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("WebSocket error: %v", err)
			}
			break
		}
		c.hub.handleMessage(c, message)
	}
}

func (c *Client) writePump() {
	ticker := time.NewTicker(54 * time.Second)
	defer func() {
		ticker.Stop()
		c.conn.Close()
	}()

	for {
		select {
		case message, ok := <-c.send:
			c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if !ok {
				c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}

			w, err := c.conn.NextWriter(websocket.TextMessage)
			if err != nil {
				return
			}
			w.Write(message)

			n := len(c.send)
			for i := 0; i < n; i++ {
				w.Write([]byte{'\n'})
				w.Write(<-c.send)
			}

			if err := w.Close(); err != nil {
				return
			}

		case <-ticker.C:
			c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func (c *Client) sendMessage(msg models.Message) {
	data, err := json.Marshal(msg)
	if err != nil {
		log.Printf("Error marshaling message: %v", err)
		return
	}
	select {
	case c.send <- data:
	default:
		close(c.send)
		delete(c.hub.clients, c.id)
	}
}

func serveWS(hub *Hub, w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("WebSocket upgrade error: %v", err)
		return
	}

	client := &Client{
		id:   fmt.Sprintf("client-%d", time.Now().UnixNano()),
		conn: conn,
		send: make(chan []byte, 256),
		hub:  hub,
	}

	client.hub.register <- client

	go client.writePump()
	go client.readPump()
}

func main() {
	hub := newHub()

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		serveWS(hub, w, r)
	})

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"status": "healthy",
			"clients": len(hub.clients),
		})
	})

	c := cors.New(cors.Options{
		AllowedOrigins: []string{"http://localhost:3000"},
		AllowedMethods: []string{"GET", "POST", "OPTIONS"},
		AllowedHeaders: []string{"*"},
	})

	handler := c.Handler(mux)

	port := ":8080"
	log.Printf("Server starting on port %s", port)
	log.Fatal(http.ListenAndServe(port, handler))
}
