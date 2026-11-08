package main

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
	"github.com/waus/ddm-go/pkg/syncengine"
)

func TestRPCHandlersRunConcurrently(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newManager(1, 0)
		defer m.close()
		a, b := addTestNode(t, m, testConfig()), addTestNode(t, m, testConfig())
		if err := m.connect(a.id, b.id, true); err != nil {
			t.Fatal(err)
		}
		transport := &memoryTransport{manager: m, owner: a}
		peer, err := transport.CreatePeerSource(context.Background(), memoryProtocol+string(b.id))
		if err != nil {
			t.Fatal(err)
		}
		s := peer.(*memorySource)
		entered, release, done := make(chan struct{}, 2), make(chan struct{}), make(chan error, 2)
		for range 2 {
			go func() {
				done <- s.rpc(context.Background(), "test", func(*syncengine.Worker) (uint64, uint64, error) {
					entered <- struct{}{}
					<-release
					return 0, 0, nil
				})
			}()
		}
		synctest.Wait()
		count := len(entered)
		close(release)
		for range 2 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		if count != 2 {
			t.Fatalf("only %d concurrent handlers entered", count)
		}
		if err := m.connect(a.id, b.id, false); err != nil {
			t.Fatal(err)
		}
		if err := m.connect(a.id, b.id, true); err != nil {
			t.Fatal(err)
		}
		if _, err := s.GetSyncState(context.Background()); err == nil {
			t.Fatal("old source used reconnected link")
		}
	})
}

func TestInventoryCountersAndExpiration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newMemoryStore(func(context.Context, proto.SyncBlobID) {})
		now := uint32(time.Now().Unix())
		a := model.SyncBlob{BlobID: proto.SyncBlobID{0xab}, Blob: []byte{1, 2, 3}, ExpiresAt: now + 1}
		b := model.SyncBlob{BlobID: proto.SyncBlobID{0xcd}, Blob: []byte{4, 5}, ExpiresAt: now + 10}
		for _, blob := range []model.SyncBlob{a, b, a} {
			if _, err := s.InsertSyncBlob(context.Background(), blob); err != nil {
				t.Fatal(err)
			}
		}
		n, size, prefixes := s.inventory()
		if n != 2 || size != 5 || prefixes["ab"] != 1 || prefixes["cd"] != 1 {
			t.Fatalf("unexpected inventory: %d %d %v", n, size, prefixes)
		}
		prefixes["ab"] = 100
		time.Sleep(time.Second)
		n, size, prefixes = s.inventory()
		if n != 1 || size != 2 || len(prefixes) != 1 || prefixes["cd"] != 1 {
			t.Fatalf("unexpected expired inventory: %d %d %v", n, size, prefixes)
		}
		for range 2 {
			if err := s.DeleteSyncBlobByID(context.Background(), b.BlobID); err != nil {
				t.Fatal(err)
			}
		}
		n, size, prefixes = s.inventory()
		if n != 0 || size != 0 || len(prefixes) != 0 {
			t.Fatalf("unexpected empty inventory: %d %d %v", n, size, prefixes)
		}
	})
}
