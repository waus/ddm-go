package http

import (
	"context"
	"strings"

	"github.com/waus/ddm-go/pkg/model"
)

type Transport struct{}

func (Transport) ProtocolName() string { return ProtocolName }

func (Transport) PeerMatch(id string) bool {
	return strings.HasPrefix(id, "http://") || strings.HasPrefix(id, "https://")
}

func (Transport) CreatePeerSource(_ context.Context, id string) (model.Source, error) {
	return NewSyncSourceClient(id)
}
