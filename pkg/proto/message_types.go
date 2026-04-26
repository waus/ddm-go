package proto

import "fmt"

// PowAlgorithm is the CBOR-encoded proof-of-work algorithm identifier.
type PowAlgorithm uint8

// MessageType is the CBOR-encoded decrypted payload type.
type MessageType uint8

func (t MessageType) String() string {
	switch t {
	case MessageTypePlain:
		return "txt"
	case MessageTypeMarkdown:
		return "md"
	case MessageTypeBinary:
		return "bin"
	case MessageTypeAck:
		return "ack"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(t))
	}
}
