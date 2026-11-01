package file

import (
	"context"
	"strings"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/syncengine/transports/file/usb"
)

type Transport struct{}

func (Transport) ProtocolName() string {
	return ProtocolName
}

func (Transport) PeerMatch(id string) bool {
	return strings.HasPrefix(id, "file://")
}

func (Transport) CreatePeerSource(ctx context.Context, id string) (model.Source, error) {
	return NewSyncSourceClientContext(ctx, id)
}

func (Transport) DiscoverPeers(ctx context.Context) ([]string, error) {
	return usb.FindExternalStorageFiles(ctx), nil
}
