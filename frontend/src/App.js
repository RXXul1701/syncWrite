import React, { useState, useEffect, useRef } from 'react';
import './App.css';

const WS_URL = process.env.REACT_APP_WS_URL || 'ws://localhost:8080/ws';
const DEFAULT_DOCUMENT_ID = 'doc-1';

function App() {
  const [content, setContent] = useState('');
  const [isConnected, setIsConnected] = useState(false);
  const [version, setVersion] = useState(0);
  const [clientId, setClientId] = useState('');
  const [documentId] = useState(DEFAULT_DOCUMENT_ID);
  const wsRef = useRef(null);
  const textareaRef = useRef(null);
  const lastSelectionRef = useRef({ start: 0, end: 0 });
  const applyingRemoteChangeRef = useRef(false);

  useEffect(() => {
    connectWebSocket();
    return () => {
      if (wsRef.current) {
        wsRef.current.close();
      }
    };
  }, []);

  const connectWebSocket = () => {
    const ws = new WebSocket(WS_URL);
    wsRef.current = ws;

    ws.onopen = () => {
      console.log('WebSocket connected');
      setIsConnected(true);
      
      // Join the document
      ws.send(JSON.stringify({
        type: 'join',
        documentId: documentId,
      }));
    };

    ws.onmessage = (event) => {
      const message = JSON.parse(event.data);
      handleMessage(message);
    };

    ws.onerror = (error) => {
      console.error('WebSocket error:', error);
      setIsConnected(false);
    };

    ws.onclose = () => {
      console.log('WebSocket disconnected');
      setIsConnected(false);
      
      // Attempt to reconnect after 3 seconds
      setTimeout(() => {
        connectWebSocket();
      }, 3000);
    };
  };

  const handleMessage = (message) => {
    switch (message.type) {
      case 'state':
        setContent(message.content);
        setVersion(message.version);
        if (message.clientId) {
          setClientId(message.clientId);
        }
        break;

      case 'operation':
        if (message.clientId !== clientId && message.operation) {
          applyRemoteOperation(message.operation);
        }
        setVersion(message.version);
        break;

      default:
        console.log('Unknown message type:', message.type);
    }
  };

  const applyRemoteOperation = (operation) => {
    applyingRemoteChangeRef.current = true;
    
    const textarea = textareaRef.current;
    const cursorPos = textarea.selectionStart;
    
    let newContent = content;
    
    if (operation.type === 'insert') {
      newContent = 
        content.slice(0, operation.position) +
        operation.text +
        content.slice(operation.position);
      
      // Adjust cursor position if insertion happened before cursor
      if (operation.position < cursorPos) {
        setTimeout(() => {
          const newCursorPos = cursorPos + operation.text.length;
          textarea.setSelectionRange(newCursorPos, newCursorPos);
        }, 0);
      }
    } else if (operation.type === 'delete') {
      newContent = 
        content.slice(0, operation.position) +
        content.slice(operation.position + operation.length);
      
      // Adjust cursor position if deletion happened before cursor
      if (operation.position < cursorPos) {
        setTimeout(() => {
          const newCursorPos = Math.max(operation.position, cursorPos - operation.length);
          textarea.setSelectionRange(newCursorPos, newCursorPos);
        }, 0);
      }
    }
    
    setContent(newContent);
    
    setTimeout(() => {
      applyingRemoteChangeRef.current = false;
    }, 0);
  };

  const sendOperation = (operation) => {
    if (wsRef.current && wsRef.current.readyState === WebSocket.OPEN) {
      wsRef.current.send(JSON.stringify({
        type: 'operation',
        documentId: documentId,
        operation: operation,
        version: version,
      }));
    }
  };

  const handleChange = (e) => {
    if (applyingRemoteChangeRef.current) {
      return;
    }

    const newContent = e.target.value;
    const oldContent = content;
    
    if (newContent.length > oldContent.length) {
      // Insertion
      const pos = e.target.selectionStart - (newContent.length - oldContent.length);
      const insertedText = newContent.slice(pos, pos + (newContent.length - oldContent.length));
      
      const operation = {
        type: 'insert',
        position: pos,
        text: insertedText,
        length: 0,
      };
      
      sendOperation(operation);
    } else if (newContent.length < oldContent.length) {
      // Deletion
      const pos = e.target.selectionStart;
      const deletedLength = oldContent.length - newContent.length;
      
      const operation = {
        type: 'delete',
        position: pos,
        text: '',
        length: deletedLength,
      };
      
      sendOperation(operation);
    }
    
    setContent(newContent);
  };

  const handleSelectionChange = () => {
    if (textareaRef.current) {
      lastSelectionRef.current = {
        start: textareaRef.current.selectionStart,
        end: textareaRef.current.selectionEnd,
      };
    }
  };

  return (
    <div className="App">
      <header className="App-header">
        <h1>SyncWrite</h1>
        <div className="status-bar">
          <span className={`status-indicator ${isConnected ? 'connected' : 'disconnected'}`}>
            {isConnected ? '● Connected' : '○ Disconnected'}
          </span>
          <span className="document-info">Document: {documentId}</span>
          <span className="version-info">Version: {version}</span>
        </div>
      </header>
      
      <main className="editor-container">
        <div className="editor-wrapper">
          <textarea
            ref={textareaRef}
            className="editor"
            value={content}
            onChange={handleChange}
            onSelect={handleSelectionChange}
            placeholder="Start typing... Changes will sync in real-time with other users!"
            spellCheck={true}
          />
        </div>
      </main>
      
      <footer className="App-footer">
        <p>Real-Time Collaborative Text Editor | Built with Go, React, Kafka, and Docker</p>
      </footer>
    </div>
  );
}

export default App;
