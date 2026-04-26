package model

import "time"

// Peer stores synchronization peer metadata used for source selection.
type Peer struct {
	ID           string
	CreatedAt    time.Time
	LastOnlineAt time.Time
	Rating       float64
}
