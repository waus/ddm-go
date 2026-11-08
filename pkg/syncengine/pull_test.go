package syncengine

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
)

type failingPushSource struct {
	*coveredTestSource
	fail bool
}

func (s *failingPushSource) Push(ctx context.Context, blob proto.SyncBlob) error {
	if s.fail {
		return errors.New("push failed")
	}
	s.pushed = append(s.pushed, blob.ID)
	return nil
}

func TestReconcileCacheAndRating(t *testing.T) {
	ctx := context.Background()
	app := newTestService(t)
	defer app.Close()
	expiry := uint32(time.Now().Add(time.Hour).Unix())
	blobs := []model.SyncBlob{}
	for _, stream := range []proto.StreamID{0x11000000, 0x12000000, 0x13000000, 0x20000000, 0x21000000, 0x14000000} {
		blobs = append(blobs, makeTestSyncBlob(t, stream, expiry))
	}
	if err := app.Worker.Push(ctx, proto.SyncBlob{ID: blobs[2].BlobID, Payload: blobs[2].Blob}); err != nil {
		t.Fatal(err)
	}
	remote := &failingPushSource{coveredTestSource: &coveredTestSource{
		recursiveSyncTestSource: &recursiveSyncTestSource{
			id: "remote", flags: model.SyncSourceFlagSupportTree | model.SyncSourceFlagWritable | model.SyncSourceFlagRouted,
			blobs: map[proto.SyncBlobID]model.SyncBlob{},
		},
		coverage: []proto.StreamPrefix{"2"},
	}}
	available := []model.SyncBlob{blobs[0], blobs[1], blobs[3]}
	setTree := func() {
		remote.root, remote.nodes = buildRecursiveSyncTree(t, available)
		for _, blob := range available {
			remote.blobs[blob.BlobID] = blob
		}
	}
	setTree()
	peer := &source{Source: remote, rating: ratingDefault}
	sync := func() error { return app.Worker.sync(ctx, "1", peer) }
	if err := sync(); err != nil {
		t.Fatal(err)
	}
	checkRating := func(count int) {
		t.Helper()
		if math.Abs(peer.rating-ratingDefault-float64(count)*ratingGoodBlobReceived) > 1e-9 {
			t.Fatalf("rating %v for %d new blobs", peer.rating, count)
		}
	}
	checkRating(2)
	if len(remote.pushed) != 0 {
		t.Fatal("exported outside remote coverage")
	}
	subtree, err := syncSubtree(ctx, peer, &remote.root, "1")
	if err != nil {
		t.Fatal(err)
	}
	children := subtree.Branch.ChildrenIDs
	checkCached := func() {
		t.Helper()
		remote.nodeLookups = nil
		if err := sync(); err != nil {
			t.Fatal(err)
		}
		for _, lookup := range remote.nodeLookups {
			for _, child := range children {
				if child != nil && lookup == *child {
					t.Fatal("walked cached subtree")
				}
			}
		}
	}
	if err := sync(); err != nil {
		t.Fatal(err)
	}
	checkCached()
	available = append(available, blobs[4])
	setTree()
	checkCached()
	available = append(available, blobs[5])
	setTree()
	delete(remote.blobs, blobs[5].BlobID)
	if err := sync(); err == nil {
		t.Fatal("missing blob accepted")
	}
	checkRating(2)
	remote.blobs[blobs[5].BlobID] = blobs[5]
	remote.coverage = []proto.StreamPrefix{"1"}
	remote.fail = true
	if err := sync(); err == nil {
		t.Fatal("push failure ignored")
	}
	remote.coverage = []proto.StreamPrefix{"2"}
	if err := sync(); err != nil {
		t.Fatal(err)
	}
	if err := sync(); err != nil {
		t.Fatal(err)
	}
	checkRating(3)
	checkCached()
	remote.coverage = []proto.StreamPrefix{"1"}
	remote.fail = false
	if err := sync(); err != nil {
		t.Fatal(err)
	}
	checkRating(3)
	if err := importLeaf(ctx, app.Worker.validateBlob,
		proto.MessageIndexLeaf{SyncBlobID: blobs[5].BlobID, TTL: expiry},
		peer, &source{Source: app.Worker}); err != nil {
		t.Fatal(err)
	}
	checkRating(3)
}
