package ot

import (
	"fmt"
	"syncwrite/internal/models"
)

// TransformOperation applies Operational Transformation to resolve conflicts
// between concurrent edits from different clients
func TransformOperation(op models.Operation, serverVersion, clientVersion int64) (models.Operation, int64) {
	// If client is up to date, no transformation needed
	if clientVersion == serverVersion {
		return op, serverVersion + 1
	}

	// Simple OT: If versions differ, we accept the operation as-is
	// In a production system, you would implement proper OT algorithms
	// like those described in "Operational Transformation in Real-Time Group Editors"
	// This is a simplified version for demonstration
	
	// For a full implementation, you would need to:
	// 1. Maintain an operation history
	// 2. Transform operations based on preceding operations
	// 3. Handle insert/delete conflicts properly
	
	return op, serverVersion + 1
}

// ApplyOperation applies an operation to the document content
func ApplyOperation(content string, op models.Operation) (string, error) {
	switch op.Type {
	case "insert":
		if op.Position < 0 || op.Position > len(content) {
			return content, fmt.Errorf("invalid position for insert: %d", op.Position)
		}
		return content[:op.Position] + op.Text + content[op.Position:], nil

	case "delete":
		if op.Position < 0 || op.Position+op.Length > len(content) {
			return content, fmt.Errorf("invalid position/length for delete: %d, %d", op.Position, op.Length)
		}
		return content[:op.Position] + content[op.Position+op.Length:], nil

	default:
		return content, fmt.Errorf("unknown operation type: %s", op.Type)
	}
}

// CreateInsertOperation creates an insert operation
func CreateInsertOperation(position int, text string) models.Operation {
	return models.Operation{
		Type:     "insert",
		Position: position,
		Text:     text,
		Length:   0,
	}
}

// CreateDeleteOperation creates a delete operation
func CreateDeleteOperation(position int, length int) models.Operation {
	return models.Operation{
		Type:     "delete",
		Position: position,
		Text:     "",
		Length:   length,
	}
}
