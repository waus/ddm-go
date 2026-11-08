package main

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/waus/ddm-go/pkg/proto"
)

func TestArrivalCleanupIntervalAndExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newManager(1, time.Millisecond)
		defer m.close()
		n := addTestNode(t, m, testConfig())
		expired, boundary, live := proto.SyncBlobID{1}, proto.SyncBlobID{2}, proto.SyncBlobID{3}
		now := uint32(time.Now().Unix())
		n.arrivalsMu.Lock()
		n.arrivals[expired] = now
		n.arrivals[boundary] = now + uint32(arrivalsCleanupInterval/time.Second)
		n.arrivals[live] = now + uint32(2*arrivalsCleanupInterval/time.Second)
		n.arrivalsMu.Unlock()

		time.Sleep(arrivalsCleanupInterval / 2)
		synctest.Wait()
		n.arrivalsMu.Lock()
		if len(n.arrivals) != 3 {
			n.arrivalsMu.Unlock()
			t.Fatal("arrival journal cleaned before the minute interval")
		}
		n.arrivalsMu.Unlock()
		time.Sleep(arrivalsCleanupInterval / 2)
		synctest.Wait()
		n.arrivalsMu.Lock()
		defer n.arrivalsMu.Unlock()
		if len(n.arrivals) != 1 || n.arrivals[live] == 0 {
			t.Fatalf("unexpected remaining journal: %v", n.arrivals)
		}
	})
}
