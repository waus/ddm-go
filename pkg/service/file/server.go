package file

import (
	"context"
	"strings"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
	"github.com/waus/ddm-go/pkg/service/file/usb"
)

type server struct{}

func NewServer() *server {
	return &server{}
}

func (s *server) Start(context.Context, proto.Source) error {
	return nil
}

func (s *server) Stop(context.Context) {
}

func (s *server) ProtocolName() string {
	return ProtocolName
}

func (s *server) Flags() model.ServerFlags {
	return model.ServerFlagsDiscovery
}

func (s *server) PeerMatch(id string) bool {
	return strings.HasPrefix(id, "file://")
}

func (s *server) CreatePeerSource(ctx context.Context, id string) (model.Source, error) {
	return NewSyncSourceClientContext(ctx, id)
}

func (s *server) DiscoverPeers(ctx context.Context) ([]string, error) {
	return usb.FindExternalStorageFiles(ctx), nil
}
