package model

import (
	"time"

	"github.com/google/uuid"
	"github.com/waus/ddm-go/pkg/proto"
)

// Account is a local account that owns a transport key pair.
type Account struct {
	ID         int64
	Name       string
	Address    string
	PublicKey  []byte
	PrivateKey []byte
	StreamID   proto.StreamID
	CreatedAt  time.Time
}

// Message is a local unencrypted message record (outbound or inbound).
type Message struct {
	ID               uuid.UUID
	SenderAddress    string
	RecipientAddress string
	CreatedAt        time.Time
	UpdatedAt        time.Time
	ExpiresAt        time.Time
	IsRead           bool
	TTLSeconds       int64
	PayloadType      proto.MessageType
	Payload          []byte
	State            string
	ReliableDelivery bool
	StreamID         proto.StreamID `json:"-"` // Derived/transient delivery metadata.
	PowDifficulty    uint64         `json:"-"` // Optional; populated for send results.
}

// SyncBlob is an encrypted transferable object stored for synchronization.
type SyncBlob struct {
	BlobID    proto.SyncBlobID
	Blob      []byte
	Source    string
	ExpiresAt uint32
}

// SyncBlobIndexRecord contains the fields needed to preload the sync index.
type SyncBlobIndexRecord struct {
	BlobID    proto.SyncBlobID
	ExpiresAt uint32
}

// ConfigRecord is a versioned configuration record with opaque payload.
type ConfigRecord struct {
	Version uint8  `json:"version"`
	Payload []byte `json:"payload"`
}

// StoredConfigRecord is a config record with extracted timeline metadata.
type StoredConfigRecord struct {
	SeqNo      uint64
	ActiveFrom time.Time
	Record     ConfigRecord
}
