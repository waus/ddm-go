package syncengine

import (
	"context"
	"errors"
	"testing"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
)

func TestCheckSourceAcceptsEmptyRoot(t *testing.T) {
	t.Parallel()

	err := checkSource(context.Background(), func([]byte) (proto.SyncBlobID, proto.EncryptedMessage, error) {
		return proto.SyncBlobID{}, proto.EncryptedMessage{}, nil
	}, &checkSourceTestSource{
		root: &proto.MessageIndexNode{Branch: &proto.MessageIndexBranch{}},
	})
	if err != nil {
		t.Fatalf("check source: %v", err)
	}
}

func TestCheckSourceRejectsInflatedChildrenCount(t *testing.T) {
	t.Parallel()

	leafID := mustParseSyncBlobIDForSourceCheckTest(t, "10")
	leaf := proto.MessageIndexNode{
		Leaf: &proto.MessageIndexLeaf{
			SyncBlobID: leafID,
			TTL:        100,
		},
	}
	leafNodeID := leaf.Hash()
	var children [16]*proto.MessageIndexNodeID
	children[1] = &leafNodeID
	root := &proto.MessageIndexNode{
		Branch: &proto.MessageIndexBranch{
			ChildrenCount: 2,
			MinTTL:        100,
			MaxTTL:        100,
			ChildrenIDs:   children,
		},
	}

	err := checkSource(context.Background(), func([]byte) (proto.SyncBlobID, proto.EncryptedMessage, error) {
		return proto.SyncBlobID{}, proto.EncryptedMessage{}, nil
	}, &checkSourceTestSource{
		root: root,
		nodes: map[proto.MessageIndexNodeID]*proto.MessageIndexNode{
			leafNodeID: &leaf,
		},
	})
	if !errors.Is(err, proto.ErrSyncSourceInvalidResponse) {
		t.Fatalf("check source error = %v, want invalid response", err)
	}
}

type checkSourceTestSource struct {
	root  *proto.MessageIndexNode
	nodes map[proto.MessageIndexNodeID]*proto.MessageIndexNode
}

var _ model.Source = (*checkSourceTestSource)(nil)

func (s *checkSourceTestSource) ID() string { return "check-source-test" }

func (s *checkSourceTestSource) Flags() model.SyncSourceFlags {
	return model.SyncSourceFlagSupportTree
}

func (s *checkSourceTestSource) GetConfigs(context.Context) ([]proto.ConfigRecord, error) {
	return nil, nil
}

func (s *checkSourceTestSource) GetSyncBlobs(context.Context, []proto.SyncBlobID) ([]*proto.SyncBlob, error) {
	return nil, nil
}

func (s *checkSourceTestSource) GetMessageIndexRoot(context.Context) (*proto.MessageIndexNode, error) {
	return s.root, nil
}

func (s *checkSourceTestSource) GetMessageIndexNode(_ context.Context, id proto.MessageIndexNodeID) (*proto.MessageIndexNode, error) {
	return s.nodes[id], nil
}

func (s *checkSourceTestSource) Push(context.Context, proto.SyncBlob) error { return nil }

func (s *checkSourceTestSource) DiscoverPeers(context.Context) ([]string, error) {
	return nil, nil
}

func (s *checkSourceTestSource) Stop() {}

func mustParseSyncBlobIDForSourceCheckTest(t *testing.T, leadingHex string) proto.SyncBlobID {
	t.Helper()
	raw := leadingHex
	for len(raw) < proto.SyncBlobIDSize*2 {
		raw += "0"
	}
	id, err := proto.ParseSyncBlobIDHex(raw)
	if err != nil {
		t.Fatalf("parse sync blob id: %v", err)
	}
	return id
}
