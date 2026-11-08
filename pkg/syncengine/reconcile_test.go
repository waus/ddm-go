package syncengine

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
)

func TestReconcileCompressedPaths(t *testing.T) {
	for _, streams := range [][]proto.StreamID{
		{0x10000000, 0x11000000, 0x20000000},
		{0x10000000, 0x10000000, 0x10000000},
		{0x12345678, 0x12345679, 0x12345670},
	} {
		for _, swap := range []bool{false, true} {
			t.Run(streams[0].Hex()+map[bool]string{false: "/forward", true: "/reverse"}[swap], func(t *testing.T) {
				ctx := context.Background()
				app := newTestService(t)
				defer app.Close()
				blobs := make([]model.SyncBlob, len(streams))
				for i, stream := range streams {
					blobs[i] = makeTestSyncBlob(t, stream, uint32(time.Now().Add(time.Hour).Unix())-uint32(i))
				}
				left, right := blobs[:1], blobs[1:]
				if swap {
					left, right = right, left
				}
				for _, blob := range left {
					if err := app.Worker.Push(ctx, proto.SyncBlob{ID: blob.BlobID, Payload: blob.Blob}); err != nil {
						t.Fatal(err)
					}
				}
				root, nodes := buildRecursiveSyncTree(t, right)
				remote := &recursiveSyncTestSource{id: "remote", root: root, nodes: nodes, blobs: map[proto.SyncBlobID]model.SyncBlob{}}
				for _, blob := range right {
					remote.blobs[blob.BlobID] = blob
				}
				localRoot, err := app.Worker.GetMessageIndexRoot(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if err := reconcile(ctx, app.Worker.validateBlob, localRoot, &root,
					&source{Source: app.Worker}, &source{Source: remote}, []proto.StreamPrefix{""}, []proto.StreamPrefix{""}); err != nil {
					t.Fatal(err)
				}
				if len(remote.pushed) != len(left) {
					t.Fatalf("pushed %d, want %d", len(remote.pushed), len(left))
				}
				for _, blob := range blobs {
					got, err := app.Worker.GetSyncBlobs(ctx, []proto.SyncBlobID{blob.BlobID})
					if err != nil || got[0] == nil {
						t.Fatal("missing reconciled blob")
					}
				}
			})
		}
	}
}

func TestReconcileCacheTracksLocalChangesAndCoverage(t *testing.T) {
	app := newTestService(t)
	defer app.Close()
	ctx := context.Background()
	expiry := uint32(time.Now().Add(time.Hour).Unix())
	a, b := makeTestSyncBlob(t, 0x11000000, expiry), makeTestSyncBlob(t, 0x12000000, expiry)
	root, nodes := buildRecursiveSyncTree(t, nil)
	remote := &coveredTestSource{recursiveSyncTestSource: &recursiveSyncTestSource{
		id: "remote", root: root, nodes: nodes, flags: model.SyncSourceFlagSupportTree | model.SyncSourceFlagWritable | model.SyncSourceFlagRouted,
		blobs: map[proto.SyncBlobID]model.SyncBlob{},
	}, coverage: []proto.StreamPrefix{"1"}}
	peer := &source{Source: remote}
	run := func() {
		t.Helper()
		if err := app.Worker.sync(ctx, "1", peer); err != nil {
			t.Fatal(err)
		}
	}
	run()
	if err := app.Worker.Push(ctx, proto.SyncBlob{ID: a.BlobID, Payload: a.Blob}); err != nil {
		t.Fatal(err)
	}
	run()
	run()
	if !reflect.DeepEqual(remote.pushed, []proto.SyncBlobID{a.BlobID}) {
		t.Fatal("local change skipped or repeated unchanged export")
	}
	remote.coverage = []proto.StreamPrefix{"11"}
	if err := app.Worker.Push(ctx, proto.SyncBlob{ID: b.BlobID, Payload: b.Blob}); err != nil {
		t.Fatal(err)
	}
	run()
	if len(remote.pushed) != 2 || remote.pushed[1] != a.BlobID {
		t.Fatal("export crossed coverage")
	}
	remote.coverage = []proto.StreamPrefix{"1"}
	run()
	if len(remote.pushed) != 4 {
		t.Fatal("coverage change did not trigger exchange")
	}
}

func TestReconcileSkipsSubtreesReceivedAfterSnapshot(t *testing.T) {
	for _, push := range []bool{false, true} {
		for _, branch := range []bool{false, true} {
			t.Run(fmt.Sprintf("push=%t/branch=%t", push, branch), func(t *testing.T) {
				blob := makeTestSyncBlob(t, 0x11000000, uint32(time.Now().Add(time.Hour).Unix()))
				node := proto.MessageIndexNode{Leaf: &proto.MessageIndexLeaf{SyncBlobID: blob.BlobID, TTL: blob.ExpiresAt}}
				if branch {
					another := makeTestSyncBlob(t, 0x12000000, blob.ExpiresAt)
					node, _ = buildRecursiveSyncTree(t, []model.SyncBlob{blob, another})
				}
				donor := &recursiveSyncTestSource{id: "donor", nodeErr: errors.New("must not descend into transferred subtree"), blobErr: errors.New("must not fetch duplicate blob")}
				destination := &recursiveSyncTestSource{id: "destination", nodes: map[proto.MessageIndexNodeID]proto.MessageIndexNode{}}
				// The captured destination subtree was absent; another exchange has since supplied it.
				destination.nodes[node.Hash()] = node
				local, remote := &source{Source: destination}, &source{Source: donor}
				var left, right *proto.MessageIndexNode
				right = &node
				if push {
					local, remote = remote, local
					left, right = right, left
				}
				validate := func([]byte) (proto.SyncBlobID, proto.EncryptedMessage, error) {
					t.Fatal("duplicate transfer reached blob validation")
					return proto.SyncBlobID{}, proto.EncryptedMessage{}, nil
				}
				if err := reconcile(context.Background(), validate, left, right, local, remote, []proto.StreamPrefix{""}, []proto.StreamPrefix{""}); err != nil {
					t.Fatal(err)
				}
				if len(destination.nodeLookups) != 1 || len(donor.blobLookups) != 0 || len(destination.pushed) != 0 {
					t.Fatal("expected one live lookup and no transfer")
				}
				destination.nodeErr = proto.ErrSyncSourceUnavailable
				if err := reconcile(context.Background(), validate, left, right, local, remote, []proto.StreamPrefix{""}, []proto.StreamPrefix{""}); !errors.Is(err, proto.ErrSyncSourceUnavailable) {
					t.Fatalf("lookup failure was swallowed: %v", err)
				}
			})
		}
	}
}
