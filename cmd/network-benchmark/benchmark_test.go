package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/waus/ddm-go/pkg/proto"
)

func testConfig() nodeConfig {
	return nodeConfig{Addresses: 1, Size: intRange{16, 32}, TTL: intRange{600, 600}, TargetLeaves: 100000}
}
func addTestNode(t *testing.T, m *manager, c nodeConfig) *virtualNode {
	t.Helper()
	id, err := m.createNode(c)
	if err != nil {
		t.Fatal(err)
	}
	return m.nodes[id]
}
func mustConnect(t *testing.T, m *manager, a, b *virtualNode, on bool) {
	t.Helper()
	if err := m.connect(a.id, b.id, on); err != nil {
		t.Fatal(err)
	}
}

func TestRealEngineMultihopPartitionAndReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newManager(42, 10*time.Millisecond)
		defer m.close()
		config := testConfig()
		config.Seeds = []seedConfig{{Prefix: "ab", Count: 12}}
		a := addTestNode(t, m, config)
		b := addTestNode(t, m, testConfig())
		c := addTestNode(t, m, testConfig())
		for _, blob := range a.store.blobs {
			if !strings.HasPrefix(blob.BlobID.Hex(), "ab") {
				t.Fatal("seed prefix lost")
			}
			if _, _, err := validateFakeBlob(blob.Blob); err != nil {
				t.Fatal(err)
			}
		}
		mustConnect(t, m, a, b, true)
		_, err := m.send(a.id, c.addresses[0].String())
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(16 * time.Second)
		synctest.Wait()
		if c.stats.receivedMessages.Load() != 0 {
			t.Fatal("message crossed partition")
		}
		if count, _, _ := b.store.inventory(); count != 13 {
			t.Fatalf("neighbor has %d blobs, want 13", count)
		}
		mustConnect(t, m, b, c, true)
		time.Sleep(16 * time.Second)
		synctest.Wait()
		if c.stats.receivedMessages.Load() != 1 || a.stats.deliveredMessages.Load() != 1 {
			t.Fatalf("multihop delivery failed: %+v", m.snapshot())
		}
		mustConnect(t, m, b, c, false)
		_, err = m.send(a.id, c.addresses[0].String())
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(16 * time.Second)
		synctest.Wait()
		if c.stats.receivedMessages.Load() != 1 {
			t.Fatal("disconnected link delivered a message")
		}
		mustConnect(t, m, b, c, true)
		time.Sleep(16 * time.Second)
		synctest.Wait()
		if c.stats.receivedMessages.Load() != 2 {
			t.Fatal("reconnection did not recover pending message")
		}
		s := m.snapshot()
		if s.MeanDeliveryMS <= 0 || s.Delivered != 2 {
			t.Fatalf("bad delivery metrics: %+v", s)
		}
		for _, l := range s.Links {
			if l.Calls == 0 || l.Bytes == 0 || l.MeanRPCMS < 10 {
				t.Fatalf("bad connection metrics: %+v", l)
			}
		}
	})
}

func TestZeroProofValidation(t *testing.T) {
	m := newManager(1, 0)
	defer m.close()
	n := addTestNode(t, m, testConfig())
	m.op.Lock()
	blob, err := m.makeBlob(n, n.addresses[0].StreamID(), true)
	m.op.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = validateFakeBlob(blob.Blob); err != nil {
		t.Fatal(err)
	}
	envelope, err := (proto.PowEnvelope{}).FromBytes(blob.Blob)
	if err != nil {
		t.Fatal(err)
	}
	for _, component := range []string{"y", "pi"} {
		bad := envelope
		if component == "y" {
			bad.Y[0] = 1
		} else {
			bad.Pi[127] = 1
		}
		data, err := bad.MarshalCBOR()
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err = validateFakeBlob(data); err == nil {
			t.Fatalf("accepted nonzero %s", component)
		}
	}
	message, err := (proto.EncryptedMessage{}).FromBytes(envelope.Object)
	if err != nil {
		t.Fatal(err)
	}
	message.ExpiresTime = uint32(time.Now().Unix())
	envelope.Object, err = message.MarshalCBOR()
	if err != nil {
		t.Fatal(err)
	}
	expired, err := envelope.MarshalCBOR()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = validateFakeBlob(expired); err == nil {
		t.Fatal("accepted expired blob")
	}
}

func TestTransportLatencyDuplicatesAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newManager(2, 200*time.Millisecond)
		defer m.close()
		a := addTestNode(t, m, testConfig())
		b := addTestNode(t, m, testConfig())
		mustConnect(t, m, a, b, true)
		tr := &memoryTransport{manager: m, owner: a}
		source, err := tr.CreatePeerSource(context.Background(), memoryProtocol+string(b.id))
		if err != nil {
			t.Fatal(err)
		}
		defer source.Stop()
		id, err := m.send(a.id, b.addresses[0].String())
		if err != nil {
			t.Fatal(err)
		}
		blob, err := a.store.GetSyncBlobByID(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		if err = source.Push(context.Background(), proto.SyncBlob{ID: id, Payload: blob.Blob}); err != nil {
			t.Fatal(err)
		}
		if elapsed := time.Since(start); elapsed != 200*time.Millisecond {
			t.Fatalf("RPC took %s", elapsed)
		}
		if err = source.Push(context.Background(), proto.SyncBlob{ID: id, Payload: blob.Blob}); err != nil {
			t.Fatal(err)
		}
		if b.stats.receivedBlobs.Load() != 2 || b.stats.duplicates.Load() != 1 || b.stats.receivedMessages.Load() != 1 {
			t.Fatal("duplicate changed delivery counters")
		}
		result := make(chan error, 1)
		go func() { _, err := source.GetMessageIndexRoot(context.Background()); result <- err }()
		synctest.Wait()
		mustConnect(t, m, a, b, false)
		if err := <-result; err == nil {
			t.Fatal("in-flight RPC survived disconnection")
		}
		mustConnect(t, m, a, b, true)
		source2, err := tr.CreatePeerSource(context.Background(), memoryProtocol+string(b.id))
		if err != nil {
			t.Fatal(err)
		}
		defer source2.Stop()
		go func() { _, err := source2.GetMessageIndexRoot(context.Background()); result <- err }()
		synctest.Wait()
		if err = m.deleteNode(b.id); err != nil {
			t.Fatal(err)
		}
		if err := <-result; err == nil {
			t.Fatal("in-flight RPC survived deletion")
		}
		if len(m.snapshot().Links) != 0 {
			t.Fatal("deleted node retained links")
		}
	})
}

func TestTTLJobsAndUniqueSmallMessages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newManager(3, 0)
		defer m.close()
		config := testConfig()
		config.TTL = intRange{2, 2}
		config.Size = intRange{1, 1}
		a := addTestNode(t, m, config)
		b := addTestNode(t, m, config)
		for range 300 {
			if _, err := m.send(a.id, b.addresses[0].String()); err != nil {
				t.Fatal(err)
			}
		}
		if count, _, _ := a.store.inventory(); count != 300 {
			t.Fatalf("small payloads collided: %d", count)
		}
		jid, err := m.addJob(a.id, b.addresses[0].String(), 100)
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(350 * time.Millisecond)
		synctest.Wait()
		if a.stats.sentMessages.Load() < 303 {
			t.Fatal("job did not run")
		}
		if err = m.deleteJob(jid); err != nil {
			t.Fatal(err)
		}
		sent := a.stats.sentMessages.Load()
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if count, _, _ := a.store.inventory(); count != 0 {
			t.Fatalf("expired inventory contains %d blobs", count)
		}
		if a.stats.sentMessages.Load() != sent {
			t.Fatal("stopped job continued")
		}
		if m.snapshot().Pending != 0 {
			t.Fatal("expired messages retained")
		}
		if _, err = m.addJob(a.id, b.addresses[0].String(), 100); err != nil {
			t.Fatal(err)
		}
		if err = m.deleteNode(b.id); err != nil {
			t.Fatal(err)
		}
		if len(m.snapshot().Jobs) != 0 {
			t.Fatal("recipient deletion retained jobs")
		}
	})
}

func TestControlAndMCPShareManager(t *testing.T) {
	m := newManager(4, 0)
	defer m.close()
	server := httptest.NewServer(handler(m))
	defer server.Close()
	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"create_node","arguments":{"name":"MCP node"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"snapshot","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"connect","arguments":{"a":"n1","b":"n2"}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"missing","arguments":{}}}`,
	}, "\n")
	var output bytes.Buffer
	if err := serveMCP(context.Background(), strings.NewReader(input), &output, server.URL); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(output.String()), "\n")
	if len(lines) != 6 {
		t.Fatalf("unexpected MCP responses: %s", output.String())
	}
	var listed struct {
		Result struct {
			Tools []toolDefinition `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[1]), &listed); err != nil {
		t.Fatal(err)
	}
	if len(listed.Result.Tools) != 8 {
		t.Fatal("MCP tool inventory incomplete")
	}
	if !strings.Contains(lines[3], "MCP node") || !strings.Contains(lines[4], `"isError":true`) || !strings.Contains(lines[5], `"code":-32602`) {
		t.Fatalf("unexpected MCP result: %s", output.String())
	}
	resp, err := http.Get(server.URL + "/api/state")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var s snapshot
	if err = json.NewDecoder(resp.Body).Decode(&s); err != nil {
		t.Fatal(err)
	}
	if len(s.Nodes) != 1 || s.Nodes[0].Config.Name != "MCP node" {
		t.Fatal("MCP and HTTP do not share state")
	}
	for _, path := range []string{"/", "/app.js", "/style.css"} {
		resp, err := http.Get(server.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatalf("asset %s: %d", path, resp.StatusCode)
		}
	}
	req := httptest.NewRequest("POST", "http://localhost/api/command", strings.NewReader(`{"name":"create_node","arguments":{}}`))
	req.Header.Set("Origin", "http://evil.invalid")
	rec := httptest.NewRecorder()
	handler(m).ServeHTTP(rec, req)
	if rec.Code != 403 {
		t.Fatal("cross-origin mutation accepted")
	}
	for _, raw := range []string{`{"name":"set_latency","arguments":{}}`, `{"name":"set_latency","arguments":{"latency_ms":-1}}`, `{"name":"create_node","arguments":{"addresses":257}}`, `{"name":"create_node","arguments":{"seeds":[{"prefix":"zz","count":1}]}}`, `{"name":"create_node","arguments":{"size":{"min":3,"max":1}}}`} {
		var c command
		if err = json.Unmarshal([]byte(raw), &c); err != nil {
			t.Fatal(err)
		}
		if _, err = m.execute(c); err == nil {
			t.Fatalf("accepted invalid command %s", raw)
		}
	}
}

func TestDuplicatePullsBeforeImport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newManager(5, time.Millisecond)
		defer m.close()
		a := addTestNode(t, m, testConfig())
		b := addTestNode(t, m, testConfig())
		mustConnect(t, m, a, b, true)
		id, err := m.send(a.id, b.addresses[0].String())
		if err != nil {
			t.Fatal(err)
		}
		source, err := (&memoryTransport{manager: m, owner: b}).CreatePeerSource(context.Background(), memoryProtocol+string(a.id))
		if err != nil {
			t.Fatal(err)
		}
		defer source.Stop()
		for range 2 {
			blobs, err := source.GetSyncBlobs(context.Background(), []proto.SyncBlobID{id})
			if err != nil || len(blobs) != 1 || blobs[0] == nil {
				t.Fatalf("fetch: %v", err)
			}
		}
		if b.stats.receivedBlobs.Load() != 2 || b.stats.duplicates.Load() != 1 {
			t.Fatal("duplicate pull before import was missed")
		}
		if b.stats.receivedMessages.Load() != 0 {
			t.Fatal("sampling read counted as message delivery")
		}
		if err = m.deleteNode(a.id); err != nil {
			t.Fatal(err)
		}
		if m.snapshot().Sent != 1 {
			t.Fatal("global sent count lost on node deletion")
		}
	})
}

func TestTransferBreakdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newManager(7, time.Millisecond)
		defer m.close()
		c := testConfig()
		c.Seeds = []seedConfig{{Prefix: "", Count: 1200}}
		a := addTestNode(t, m, c)
		c.Seeds = []seedConfig{{Prefix: "", Count: 500}}
		b := addTestNode(t, m, c)
		mustConnect(t, m, a, b, true)
		time.Sleep(90 * time.Second)
		synctest.Wait()
		s := m.snapshot()
		for _, n := range s.Nodes {
			t.Logf("node=%s live=%d imports=%d push duplicates=%d repeated responses=%d", n.ID, n.Blobs, n.NewImports, n.PushDuplicates, n.RepeatedResponses)
		}
		for _, l := range s.Links {
			t.Logf("directions=%+v", l.Directions)
		}
		if a.stats.newImports.Load() != 500 || b.stats.newImports.Load() != 1200 {
			t.Fatal("new imports must exclude seeds and duplicate transfers")
		}
	})
}

func TestNoOverlappingPeerSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newManager(8, time.Minute)
		defer m.close()
		a := addTestNode(t, m, testConfig())
		b := addTestNode(t, m, testConfig())
		mustConnect(t, m, a, b, true)
		time.Sleep(26 * time.Second)
		synctest.Wait()
		links := m.snapshot().Links
		if len(links) != 1 || links[0].Methods["configs"] != 2 {
			t.Fatalf("expected one pending sync per direction: %+v", links)
		}
	})
}

func TestReadAndPushCounters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newManager(9, time.Millisecond)
		defer m.close()
		a := addTestNode(t, m, testConfig())
		b := addTestNode(t, m, testConfig())
		mustConnect(t, m, a, b, true)
		id, err := m.send(a.id, b.addresses[0].String())
		if err != nil {
			t.Fatal(err)
		}
		blob, err := a.store.GetSyncBlobByID(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		push, err := (&memoryTransport{manager: m, owner: a}).CreatePeerSource(context.Background(), memoryProtocol+string(b.id))
		if err != nil {
			t.Fatal(err)
		}
		defer push.Stop()
		for range 2 {
			if err = push.Push(context.Background(), proto.SyncBlob{ID: id, Payload: blob.Blob}); err != nil {
				t.Fatal(err)
			}
		}
		pull, err := (&memoryTransport{manager: m, owner: b}).CreatePeerSource(context.Background(), memoryProtocol+string(a.id))
		if err != nil {
			t.Fatal(err)
		}
		defer pull.Stop()
		if _, err = pull.GetSyncBlobs(context.Background(), []proto.SyncBlobID{id}); err != nil {
			t.Fatal(err)
		}
		n := m.snapshot().Nodes[1]
		d := m.snapshot().Links[0].Directions[0]
		if n.PushDuplicates != 1 || n.RepeatedResponses != 1 || n.NewImports != 1 {
			t.Fatalf("node counters: %+v", n)
		}
		if d.PushDuplicates != 1 || d.RepeatedResponses != 1 || d.KnownRequests != 1 {
			t.Fatalf("direction counters: %+v", d)
		}
	})
}

func TestAddressPrefixSeeds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newManager(42, time.Millisecond)
		defer m.close()
		shared, distinct := false, false
		for range 64 {
			c := testConfig()
			c.Addresses = 2
			c.AddressPrefixSeedCount = 3
			c.Size = intRange{1, 10}
			n := addTestNode(t, m, c)
			want := make(map[string]int)
			for _, address := range n.addresses {
				want[address.StreamID().Hex()[:1]] = 3
			}
			shared = shared || len(want) == 1
			distinct = distinct || len(want) == 2
			got := make(map[string]int)
			for id := range n.store.blobs {
				got[id.Hex()[:1]]++
			}
			if len(got) != len(want) {
				t.Fatalf("unexpected prefixes: got %v, want %v", got, want)
			}
			for prefix, count := range want {
				if got[prefix] != count {
					t.Fatalf("prefix %s: got %d blobs, want %d", prefix, got[prefix], count)
				}
			}
		}
		if !shared || !distinct {
			t.Fatal("both shared and distinct address prefixes must be exercised")
		}
	})
}

func TestAddressPrefixSeedValidation(t *testing.T) {
	for _, tc := range []struct{ addresses, count int }{{0, 1}, {2, -1}, {2, maxSeedBlobs}} {
		c := testConfig()
		c.Addresses, c.AddressPrefixSeedCount = tc.addresses, tc.count
		if err := c.validate(); err == nil {
			t.Fatalf("accepted invalid prefix seed config: %+v", c)
		}
	}
}
