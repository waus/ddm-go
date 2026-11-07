package http

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/waus/ddm-go/pkg/proto"
)

var slogDefaultMu sync.Mutex

func TestSyncSourceHTTPHandlerServesHexJSON(t *testing.T) {
	t.Parallel()

	source := newTestSyncSource()
	blobID := proto.SyncBlobID{0x01, 0x02, 0x03, 0x04, 0}
	blobPayload := []byte("blob payload")
	source.blobs[blobID] = blobPayload

	leaf := proto.MessageIndexNode{
		Leaf: &proto.MessageIndexLeaf{
			SyncBlobID: blobID,
			TTL:        3600,
		},
	}
	source.setRootNode(leaf)
	missingID := (proto.SyncBlobID{0xff})

	handler := source.Handler()

	var configsResponse ConfigsResponse
	runSyncSourceHTTPRequest(t, handler, http.MethodGet, "/configs", http.StatusOK, &configsResponse)
	if len(configsResponse.Configs) == 0 {
		t.Fatal("expected at least one config")
	}
	if _, err := hex.DecodeString(configsResponse.Configs[0]); err != nil {
		t.Fatalf("decode config record hex: %v", err)
	}

	var state StateResponse
	runSyncSourceHTTPRequest(t, handler, http.MethodGet, "/state", http.StatusOK, &state)
	if len(state.Coverage) != 1 || state.Coverage[0] != "" || state.Root == nil {
		t.Fatalf("sync state: %+v", state)
	}
	var rootResponse RootResponse
	runSyncSourceHTTPRequest(t, handler, http.MethodGet, "/root", http.StatusOK, &rootResponse)
	if rootResponse.Root == nil {
		t.Fatal("expected root response")
	}
	if got := rootResponse.Root.Leaf; got == nil {
		t.Fatal("expected leaf root variant")
	}
	if got := rootResponse.Root.Leaf.SyncBlobID; got != blobID.Hex() {
		t.Fatalf("leaf sync blob id = %q, want %q", got, blobID.Hex())
	}

	var nodeResponse NodeResponse
	runSyncSourceHTTPRequest(t, handler, http.MethodGet, "/node/"+rootResponse.Root.Hash, http.StatusOK, &nodeResponse)
	if nodeResponse.Node == nil {
		t.Fatal("expected node response")
	}
	if got := nodeResponse.Node.Hash; got != rootResponse.Root.Hash {
		t.Fatalf("node hash = %q, want %q", got, rootResponse.Root.Hash)
	}

	var lookupResponse BlobLookupResponse
	runSyncSourceHTTPRequest(
		t,
		handler,
		http.MethodGet,
		"/lookup?ids="+blobID.Hex()+","+missingID.Hex()+","+blobID.Hex(),
		http.StatusOK,
		&lookupResponse,
	)
	if len(lookupResponse.Results) != 3 {
		t.Fatalf("results len = %d, want 3", len(lookupResponse.Results))
	}
	if lookupResponse.Results[0].Payload == nil {
		t.Fatal("expected first lookup result payload")
	}
	if got := *lookupResponse.Results[0].Payload; got != hex.EncodeToString(blobPayload) {
		t.Fatalf("blob payload hex = %q, want %q", got, hex.EncodeToString(blobPayload))
	}
	if lookupResponse.Results[1].Payload != nil {
		t.Fatal("expected missing blob result")
	}
	if lookupResponse.Results[2].Payload == nil {
		t.Fatal("expected duplicate lookup result")
	}
}

func TestSyncSourceHTTPHandlerServesDebugTreeHTML(t *testing.T) {
	t.Parallel()

	source := newTestSyncSource()
	blobID := proto.SyncBlobID{0x01, 0x02, 0x03, 0x04, 0}
	blobPayload := []byte("blob payload")
	source.blobs[blobID] = blobPayload

	leaf := proto.MessageIndexNode{
		Leaf: &proto.MessageIndexLeaf{
			SyncBlobID: blobID,
			TTL:        3600,
		},
	}
	leafID := leaf.Hash()
	source.nodes[leafID] = leaf

	var children [16]*proto.MessageIndexNodeID
	children[0] = &leafID
	root := proto.MessageIndexNode{
		Branch: &proto.MessageIndexBranch{
			ChildrenCount: 1,
			MinTTL:        3600,
			MaxTTL:        3600,
			ChildrenIDs:   children,
		},
	}
	source.setRootNode(root)
	handler := source.Handler()

	rootRecorder := runRawSyncSourceHTTPRequest(t, handler, http.MethodGet, "/debug/root", http.StatusOK)
	if contentType := rootRecorder.Header().Get("Content-Type"); !strings.Contains(contentType, "text/html") {
		t.Fatalf("content type = %q, want html", contentType)
	}
	rootHTML := rootRecorder.Body.String()
	if !strings.Contains(rootHTML, `<a href="/debug/root">Fresh root</a>`) {
		t.Fatalf("expected fresh root link, got %s", rootHTML)
	}
	if !strings.Contains(rootHTML, `/debug/node/`+leafID.Hex()) {
		t.Fatalf("expected child node link, got %s", rootHTML)
	}
	if !strings.Contains(rootHTML, `<tr><td>1</td><td>empty</td></tr>`) {
		t.Fatalf("expected empty child slot row, got %s", rootHTML)
	}

	leafRecorder := runRawSyncSourceHTTPRequest(t, handler, http.MethodGet, "/debug/node/"+leafID.Hex(), http.StatusOK)
	leafHTML := leafRecorder.Body.String()
	if !strings.Contains(leafHTML, `/debug/blob/`+blobID.Hex()) {
		t.Fatalf("expected blob download link, got %s", leafHTML)
	}
	if !strings.Contains(leafHTML, `/lookup?ids=`+blobID.Hex()) {
		t.Fatalf("expected JSON lookup link, got %s", leafHTML)
	}

	blobRecorder := runRawSyncSourceHTTPRequest(t, handler, http.MethodGet, "/debug/blob/"+blobID.Hex(), http.StatusOK)
	if got := blobRecorder.Body.String(); got != string(blobPayload) {
		t.Fatalf("downloaded blob payload = %q, want %q", got, string(blobPayload))
	}
	if contentDisposition := blobRecorder.Header().Get("Content-Disposition"); !strings.Contains(contentDisposition, blobID.Hex()) {
		t.Fatalf("content disposition = %q, want blob id", contentDisposition)
	}
}

func TestSyncSourceHTTPHandlerReturnsServiceUnavailableWithoutWorker(t *testing.T) {
	t.Parallel()

	source := &testSyncSource{unavailable: true}
	handler := source.Handler()

	var response ErrorResponse
	runSyncSourceHTTPRequest(t, handler, http.MethodGet, "/root", http.StatusServiceUnavailable, &response)
	if response.Error == "" {
		t.Fatal("expected error response")
	}
}

func TestSyncSourceHTTPHandlerRejectsBadMessageIndexNodeID(t *testing.T) {
	t.Parallel()

	source := &testSyncSource{}
	handler := source.Handler()

	var response ErrorResponse
	runSyncSourceHTTPRequest(t, handler, http.MethodGet, "/node/not-hex", http.StatusBadRequest, &response)
	if response.Error == "" {
		t.Fatal("expected validation error response")
	}
}

func TestSyncSourceHTTPHandlerRejectsBadLookupIDs(t *testing.T) {
	t.Parallel()

	source := &testSyncSource{}
	handler := source.Handler()

	var response ErrorResponse
	runSyncSourceHTTPRequest(t, handler, http.MethodGet, "/lookup?ids=bad", http.StatusBadRequest, &response)
	if response.Error == "" {
		t.Fatal("expected validation error response")
	}
}

func TestSyncSourceHTTPHandlerLogsRequests(t *testing.T) {
	source := &testSyncSource{unavailable: true}
	handler := source.Handler()

	var logs bytes.Buffer
	withTestDefaultLogger(t, slog.New(slog.NewTextHandler(&logs, nil)))

	runSyncSourceHTTPRequest(t, handler, http.MethodGet, "/root", http.StatusServiceUnavailable, &ErrorResponse{})

	logLine := logs.String()
	if !strings.Contains(logLine, "http request completed") {
		t.Fatalf("expected request log, got %q", logLine)
	}
	if !strings.Contains(logLine, "method=GET") {
		t.Fatalf("expected method in log, got %q", logLine)
	}
	if !strings.Contains(logLine, "path=/root") {
		t.Fatalf("expected path in log, got %q", logLine)
	}
	if !strings.Contains(logLine, "status=503") {
		t.Fatalf("expected status in log, got %q", logLine)
	}
}

func TestSyncSourceHTTPHandlerServesMetrics(t *testing.T) {
	t.Parallel()

	handler := newTestSyncSource().Handler()
	request := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}
	if contentType := recorder.Header().Get("Content-Type"); !strings.Contains(contentType, "text/plain") {
		t.Fatalf("content type = %q, want Prometheus text response", contentType)
	}
	if !strings.Contains(recorder.Body.String(), "# HELP") {
		t.Fatalf("expected prometheus exposition body, got %q", recorder.Body.String())
	}
}

func TestSyncSourceHTTPHandlerAcceptsPush(t *testing.T) {
	t.Parallel()

	source := newTestSyncSource()
	handler := source.Handler()
	blobID := proto.SyncBlobID{0xaa, 0xbb, 0xcc, 0xdd}
	payload := []byte("pushed blob")
	requestBody, err := json.Marshal(PushRequest{
		ID:      blobID.Hex(),
		Payload: hex.EncodeToString(payload),
	})
	if err != nil {
		t.Fatalf("marshal push request: %v", err)
	}

	runSyncSourceHTTPRequestWithBody(t, handler, http.MethodPost, "/push", requestBody, http.StatusOK, &struct{}{})

	if len(source.pushed) != 1 {
		t.Fatalf("pushed blobs len = %d, want 1", len(source.pushed))
	}
	if source.pushed[0].ID != blobID {
		t.Fatalf("pushed blob id = %s, want %s", source.pushed[0].ID.Hex(), blobID.Hex())
	}
	if got := string(source.pushed[0].Payload); got != string(payload) {
		t.Fatalf("pushed payload = %q, want %q", got, string(payload))
	}
}

type testSyncSource struct {
	configs     []proto.ConfigRecord
	blobs       map[proto.SyncBlobID][]byte
	pushed      []proto.SyncBlob
	nodes       map[proto.MessageIndexNodeID]proto.MessageIndexNode
	root        proto.MessageIndexNode
	hasRoot     bool
	unavailable bool
}

func newTestSyncSource() *testSyncSource {
	configRecord, err := proto.BuildConfigRecord(1, []byte{0x07})
	if err != nil {
		panic(err)
	}
	return &testSyncSource{
		configs: []proto.ConfigRecord{configRecord},
		blobs:   make(map[proto.SyncBlobID][]byte),
		nodes:   make(map[proto.MessageIndexNodeID]proto.MessageIndexNode),
	}
}

func (s *testSyncSource) setRootNode(node proto.MessageIndexNode) {
	s.root = node
	s.hasRoot = true
	rootID := node.Hash()
	s.nodes[rootID] = node
}

func (s *testSyncSource) GetConfigs(context.Context) ([]proto.ConfigRecord, error) {
	if s.unavailable {
		return nil, proto.ErrSyncSourceUnavailable
	}
	out := make([]proto.ConfigRecord, len(s.configs))
	for idx, config := range s.configs {
		out[idx] = config.Clone()
	}
	return out, nil
}

func (s *testSyncSource) GetSyncBlobs(_ context.Context, ids []proto.SyncBlobID) ([]*proto.SyncBlob, error) {
	if s.unavailable {
		return nil, proto.ErrSyncSourceUnavailable
	}
	out := make([]*proto.SyncBlob, len(ids))
	for idx, id := range ids {
		payload, found := s.blobs[id]
		if !found {
			continue
		}
		out[idx] = &proto.SyncBlob{
			ID:      id,
			Payload: append([]byte(nil), payload...),
		}
	}
	return out, nil
}

func (s *testSyncSource) GetMessageIndexRoot(_ context.Context) (*proto.MessageIndexNode, error) {
	if s.unavailable {
		return nil, proto.ErrSyncSourceUnavailable
	}
	if !s.hasRoot {
		return nil, nil
	}
	root := s.root
	return &root, nil
}

func (s *testSyncSource) GetMessageIndexNode(_ context.Context, id proto.MessageIndexNodeID) (*proto.MessageIndexNode, error) {
	if s.unavailable {
		return nil, proto.ErrSyncSourceUnavailable
	}
	node, ok := s.nodes[id]
	if !ok {
		return nil, nil
	}
	copy := node
	return &copy, nil
}

func (s *testSyncSource) Push(ctx context.Context, blob proto.SyncBlob) error {
	if s.unavailable {
		return proto.ErrSyncSourceUnavailable
	}
	s.pushed = append(s.pushed, proto.SyncBlob{
		ID:      blob.ID,
		Payload: append([]byte(nil), blob.Payload...),
	})
	return nil
}

func (s *testSyncSource) Handler() http.Handler {
	if s.unavailable {
		s.configs = nil
	}
	if len(s.nodes) == 0 {
		s.nodes = make(map[proto.MessageIndexNodeID]proto.MessageIndexNode)
	}
	return Handler(s)
}

func withTestDefaultLogger(t *testing.T, logger *slog.Logger) {
	t.Helper()
	slogDefaultMu.Lock()
	previous := slog.Default()
	slog.SetDefault(logger)
	t.Cleanup(func() {
		slog.SetDefault(previous)
		slogDefaultMu.Unlock()
	})
}

func runSyncSourceHTTPRequest(t *testing.T, handler http.Handler, method string, path string, status int, dst any) {
	t.Helper()

	runSyncSourceHTTPRequestWithBody(t, handler, method, path, nil, status, dst)
}

func runSyncSourceHTTPRequestWithBody(t *testing.T, handler http.Handler, method string, path string, body []byte, status int, dst any) {
	t.Helper()

	request := httptest.NewRequest(method, path, bytes.NewReader(body))
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != status {
		t.Fatalf("status = %d, want %d, body=%s", recorder.Code, status, recorder.Body.String())
	}
	if dst == nil {
		return
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), dst); err != nil {
		t.Fatalf("decode response: %v; body=%s", err, recorder.Body.String())
	}
}

func runRawSyncSourceHTTPRequest(t *testing.T, handler http.Handler, method string, path string, status int) *httptest.ResponseRecorder {
	t.Helper()

	request := httptest.NewRequest(method, path, nil)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != status {
		t.Fatalf("status = %d, want %d, body=%s", recorder.Code, status, recorder.Body.String())
	}
	return recorder
}

func (s *testSyncSource) checkUnavailable() error {
	if s.unavailable {
		return errors.New(proto.ErrSyncSourceUnavailable.Error())
	}
	return nil
}
