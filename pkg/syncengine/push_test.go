package syncengine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/waus/ddm-go/pkg/proto"
)

func TestPushChecksCurrentCoverageBeforeImport(t *testing.T) {
	app := newTestService(t)
	defer app.Close()
	ctx := context.Background()
	calls := 0
	app.Worker.onImportedBlob = func(context.Context, proto.EncryptedMessage) error { calls++; return nil }
	setCoverage := func(prefixes ...proto.StreamPrefix) {
		app.Worker.shards.mu.Lock()
		defer app.Worker.shards.mu.Unlock()
		app.Worker.shards.selections = map[proto.StreamID]proto.StreamPrefix{}
		for i, p := range prefixes {
			app.Worker.shards.selections[proto.StreamID(i)] = p
		}
	}
	for i, stream := range []proto.StreamID{0x11000000, 0x22000000, 0x33000000} {
		blob := makeTestSyncBlob(t, stream, uint32(time.Now().Add(time.Hour).Unix()))
		wire := proto.SyncBlob{ID: blob.BlobID, Payload: blob.Blob}
		setCoverage("1", "2")
		err := app.Worker.Push(ctx, wire)
		if i < 2 {
			if err != nil {
				t.Fatal(err)
			}
		} else {
			if !errors.Is(err, proto.ErrSyncSourceUnavailable) {
				t.Fatalf("outside coverage: %v", err)
			}
			if calls != 2 {
				t.Fatal("rejected push ran callback")
			}
			got, err := app.Worker.GetSyncBlobs(ctx, []proto.SyncBlobID{blob.BlobID})
			if err != nil || got[0] != nil {
				t.Fatal("rejected push stored blob")
			}
			setCoverage("")
			if err := app.Worker.Push(ctx, wire); err != nil {
				t.Fatal(err)
			}
		}
		// The same blob must be refused once coverage changes, even if already stored.
		setCoverage("f")
		before := calls
		if err := app.Worker.Push(ctx, wire); !errors.Is(err, proto.ErrSyncSourceUnavailable) {
			t.Fatalf("stale coverage accepted: %v", err)
		}
		if calls != before {
			t.Fatal("rejected duplicate ran callback")
		}
	}
}
