package kafka

import (
	"encoding/json"
	"log"
	"syncwrite/internal/models"

	"github.com/IBM/sarama"
)

type Consumer struct {
	consumer sarama.ConsumerGroup
	topic    string
}

func NewConsumer(groupID string) (*Consumer, error) {
	config := sarama.NewConfig()
	config.Consumer.Group.Rebalance.Strategy = sarama.NewBalanceStrategyRoundRobin()
	config.Consumer.Offsets.Initial = sarama.OffsetOldest

	brokers := []string{"kafka:29092"}
	
	consumer, err := sarama.NewConsumerGroup(brokers, groupID, config)
	if err != nil {
		// Try localhost as fallback for development
		brokers = []string{"localhost:9092"}
		consumer, err = sarama.NewConsumerGroup(brokers, groupID, config)
		if err != nil {
			return nil, err
		}
	}

	cons := &Consumer{
		consumer: consumer,
		topic:    "document-operations",
	}

	return cons, nil
}

func (c *Consumer) Consume(handler func(event models.OperationEvent) error) error {
	topics := []string{c.topic}
	
	consumerHandler := &consumerGroupHandler{handler: handler}
	
	for {
		err := c.consumer.Consume(topics, consumerHandler)
		if err != nil {
			log.Printf("Consumer error: %v\n", err)
			return err
		}
	}
}

func (c *Consumer) Close() error {
	return c.consumer.Close()
}

type consumerGroupHandler struct {
	handler func(event models.OperationEvent) error
}

func (h *consumerGroupHandler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (h *consumerGroupHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }
func (h *consumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for message := range claim.Messages() {
		var event models.OperationEvent
		if err := json.Unmarshal(message.Value, &event); err != nil {
			log.Printf("Error unmarshaling event: %v\n", err)
			session.MarkMessage(message, "")
			continue
		}

		if err := h.handler(event); err != nil {
			log.Printf("Error handling event: %v\n", err)
		}

		session.MarkMessage(message, "")
	}
	return nil
}
