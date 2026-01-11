package kafka

import (
	"encoding/json"
	"log"
	"syncwrite/internal/models"

	"github.com/IBM/sarama"
)

type Producer struct {
	producer sarama.SyncProducer
	topic    string
}

func NewProducer() (*Producer, error) {
	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Producer.RequiredAcks = sarama.WaitForOne
	config.Producer.Retry.Max = 5

	brokers := []string{"kafka:29092"}
	
	producer, err := sarama.NewSyncProducer(brokers, config)
	if err != nil {
		// Try localhost as fallback for development
		brokers = []string{"localhost:9092"}
		producer, err = sarama.NewSyncProducer(brokers, config)
		if err != nil {
			return nil, err
		}
	}

	prod := &Producer{
		producer: producer,
		topic:    "document-operations",
	}

	return prod, nil
}

func (p *Producer) PublishOperation(event models.OperationEvent) error {
	value, err := json.Marshal(event)
	if err != nil {
		return err
	}

	msg := &sarama.ProducerMessage{
		Topic: p.topic,
		Key:   sarama.StringEncoder(event.DocumentID),
		Value: sarama.ByteEncoder(value),
	}

	partition, offset, err := p.producer.SendMessage(msg)
	if err != nil {
		log.Printf("Failed to send message to Kafka: %v", err)
		return err
	}

	log.Printf("Message sent to partition %d at offset %d", partition, offset)
	return nil
}

func (p *Producer) Close() error {
	return p.producer.Close()
}
