package http

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/waus/ddm-go/pkg/proto"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type ErrorResponse struct {
	Error string `json:"error"`
}

type ConfigsResponse struct {
	Configs []string `json:"configs"`
}

type BlobLookupResponse struct {
	Results []BlobLookupResult `json:"results"`
}

type PushRequest struct {
	ID      string `json:"id"`
	Payload string `json:"payload"`
}

type StateResponse struct {
	Root     *MessageIndexNodeResponse `json:"root"`
	Coverage []proto.StreamPrefix      `json:"coverage"`
}

type RootResponse struct {
	Root *MessageIndexNodeResponse `json:"root"`
}

type NodeResponse struct {
	Node *MessageIndexNodeResponse `json:"node"`
}

type BlobLookupResult struct {
	ID      string  `json:"id"`
	Payload *string `json:"payload"`
}

type MessageIndexNodeResponse struct {
	Hash   string                      `json:"hash"`
	Leaf   *MessageIndexLeafResponse   `json:"leaf,omitempty"`
	Branch *MessageIndexBranchResponse `json:"branch,omitempty"`
}

type MessageIndexLeafResponse struct {
	SyncBlobID string `json:"sync_blob_id"`
	TTL        uint32 `json:"ttl"`
}

type MessageIndexBranchResponse struct {
	Prefix        string    `json:"prefix"`
	ChildrenCount uint32    `json:"children_count"`
	MinTTL        uint32    `json:"min_ttl"`
	MaxTTL        uint32    `json:"max_ttl"`
	ChildrenIDs   []*string `json:"children_ids"`
}

type debugMessageIndexPage struct {
	Title string
	Root  *MessageIndexNodeResponse
	Node  *MessageIndexNodeResponse
}

type Server struct {
	source   proto.Source
	handler  http.Handler
	addr     string
	Shutdown func()
}

func NewServer(source proto.Source) *Server {
	srv := &Server{
		source: source,
	}
	srv.handler = srv.makeHandler()
	return srv
}

func NewListenServer(addr string) *Server {
	return &Server{
		addr: strings.TrimSpace(addr),
	}
}

func Handler(source proto.Source) http.Handler {
	return NewServer(source).Handler()
}

func (s *Server) Handler() http.Handler {
	if s.handler != nil {
		return s.handler
	}
	return s.makeHandler()
}

func (s *Server) makeHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug", s.handleDebugIndex)
	mux.HandleFunc(syncSourceDebugIndexPath, s.handleDebugIndex)
	mux.HandleFunc(syncSourceDebugRootPath, s.handleDebugRoot)
	mux.HandleFunc(syncSourceDebugNodePath, s.handleDebugNode)
	mux.HandleFunc(syncSourceDebugBlobPath, s.handleDebugBlob)
	mux.HandleFunc("/configs", s.handleConfigs)
	mux.HandleFunc("/lookup", s.handleBlobLookup)
	mux.HandleFunc("/push", s.handlePush)
	mux.HandleFunc("/root", s.handleRoot)
	mux.HandleFunc("/state", s.handleState)
	mux.HandleFunc("/node/", s.handleNode)
	mux.Handle("/metrics", promhttp.Handler())
	return syncSourceHTTPLoggingMiddleware(mux)
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.Handler().ServeHTTP(w, r)
}

func (s *Server) Start(ctx context.Context, source proto.Source) error {
	if source == nil {
		return fmt.Errorf("http sync source must not be nil")
	}
	s.source = source
	s.handler = s.makeHandler()
	addr := strings.TrimSpace(s.addr)
	if addr == "" {
		return fmt.Errorf("http listen address must not be empty")
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("serve sync source http: %w", err)
	}
	go func() {
		if err := s.runListener(ctx, ln); err != nil {
			slog.Error("http server stopped with error", "addr", addr, "error", err)
		}
	}()
	return nil
}

func (s *Server) Stop(context.Context) {
	if s.Shutdown != nil {
		s.Shutdown()
	}
}

func (s *Server) ProtocolName() string {
	return ProtocolName
}

func (s *Server) Run(ctx context.Context, addr string) error {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return fmt.Errorf("http listen address must not be empty")
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("serve sync source http: %w", err)
	}
	return s.runListener(ctx, ln)
}

func (s *Server) runListener(ctx context.Context, listener net.Listener) error {
	if listener == nil {
		return fmt.Errorf("http listener must not be nil")
	}
	ctx, s.Shutdown = context.WithCancel(ctx)
	server := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: syncSourceHTTPReadHeaderTimeout,
		ReadTimeout:       syncSourceHTTPReadTimeout,
		WriteTimeout:      syncSourceHTTPWriteTimeout,
		IdleTimeout:       syncSourceHTTPIdleTimeout,
	}
	logger := slog.With("component", "sync_source_http", "addr", listener.Addr().String())

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), syncSourceHTTPShutdownGracePeriod)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server shutdown failed", "error", err)
		}
	}()

	logger.Info("http server started")
	err := server.Serve(listener)
	if errors.Is(err, http.ErrServerClosed) {
		logger.Info("http server stopped")
		return nil
	}
	if err != nil {
		return fmt.Errorf("serve sync source http: %w", err)
	}
	logger.Info("http server stopped")
	return nil
}

func (s *Server) handleConfigs(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeMethodNotAllowed(w, http.MethodGet)
		return
	}

	configs, err := s.source.GetConfigs(r.Context())
	if err != nil {
		writeSyncSourceError(w, err)
		return
	}

	response := ConfigsResponse{
		Configs: make([]string, 0, len(configs)),
	}
	for _, config := range configs {
		response.Configs = append(response.Configs, encodeHex(config.Bytes()))
	}
	writeJSON(w, http.StatusOK, response)
}

func (s *Server) handleBlobLookup(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeMethodNotAllowed(w, http.MethodGet)
		return
	}

	rawIDs := parseLookupIDs(r.URL.Query().Get("ids"))
	if len(rawIDs) > maxSyncBlobLookupRequestIDs {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{
			Error: fmt.Sprintf("too many ids, max %d", maxSyncBlobLookupRequestIDs),
		})
		return
	}

	ids := make([]proto.SyncBlobID, 0, len(rawIDs))
	for _, rawID := range rawIDs {
		id, err := proto.ParseSyncBlobIDHex(rawID)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: err.Error()})
			return
		}
		ids = append(ids, id)
	}

	results, err := s.source.GetSyncBlobs(r.Context(), ids)
	if err != nil {
		writeSyncSourceError(w, err)
		return
	}

	response := BlobLookupResponse{
		Results: make([]BlobLookupResult, 0, len(ids)),
	}
	if len(results) != len(ids) {
		http.Error(w, "lookup response size does not match request size", http.StatusBadGateway)
		return
	}
	responseSize := 0
	for idx, id := range ids {
		result := results[idx]
		item := BlobLookupResult{
			ID: id.Hex(),
		}
		if result != nil {
			if result.ID != id {
				http.Error(w, "lookup response item id does not match request id", http.StatusBadGateway)
				return
			}
			if len(result.Payload) > maxSyncBlobLookupPayloadBytes {
				http.Error(w, "lookup payload exceeds maximum supported size", http.StatusRequestEntityTooLarge)
				return
			}
			payload := encodeHex(result.Payload)
			responseSize += len(id.Hex()) + len(payload)
			if responseSize > maxSyncBlobLookupResponseBytes {
				http.Error(w, "lookup response exceeds maximum supported size", http.StatusRequestEntityTooLarge)
				return
			}
			item.Payload = &payload
		}
		response.Results = append(response.Results, item)
	}
	writeJSON(w, http.StatusOK, response)
}

func (s *Server) handlePush(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeMethodNotAllowed(w, http.MethodPost)
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxSyncBlobPushRequestBytes)
	var request PushRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "invalid push payload"})
		return
	}
	id, err := proto.ParseSyncBlobIDHex(request.ID)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: err.Error()})
		return
	}
	payload, err := hex.DecodeString(request.Payload)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "invalid push payload hex"})
		return
	}
	if err := s.source.Push(r.Context(), proto.SyncBlob{ID: id, Payload: payload}); err != nil {
		writeSyncSourceError(w, err)
		return
	}
	slog.Info(
		"sync source http push accepted",
		"blob_id", id.Hex(),
		"payload_bytes", len(payload),
		"remote_addr", r.RemoteAddr,
	)
	writeJSON(w, http.StatusOK, struct{}{})
}

func (s *Server) handleRoot(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeMethodNotAllowed(w, http.MethodGet)
		return
	}

	root, err := s.source.GetMessageIndexRoot(r.Context())
	if err != nil {
		writeSyncSourceError(w, err)
		return
	}
	if root == nil {
		writeJSON(w, http.StatusOK, RootResponse{})
		return
	}

	rootHTTP, err := messageIndexNodeToHTTP(*root)
	if err != nil {
		slog.Error("sync source root conversion failed", "error", err)
		writeInternalError(w)
		return
	}
	writeJSON(w, http.StatusOK, RootResponse{Root: &rootHTTP})
}

func (s *Server) handleNode(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeMethodNotAllowed(w, http.MethodGet)
		return
	}

	rawID := strings.TrimPrefix(r.URL.Path, "/node/")
	if rawID == "" || strings.Contains(rawID, "/") {
		http.NotFound(w, r)
		return
	}
	id, err := proto.ParseMessageIndexNodeIDHex(rawID)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: err.Error()})
		return
	}

	node, err := s.source.GetMessageIndexNode(r.Context(), id)
	if err != nil {
		writeSyncSourceError(w, err)
		return
	}
	if node == nil {
		writeJSON(w, http.StatusNotFound, ErrorResponse{Error: "message index node not found"})
		return
	}

	nodeHTTP, err := messageIndexNodeToHTTP(*node)
	if err != nil {
		slog.Error("sync source node conversion failed", "error", err)
		writeInternalError(w)
		return
	}
	writeJSON(w, http.StatusOK, NodeResponse{Node: &nodeHTTP})
}

func (s *Server) handleDebugIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/debug" && r.URL.Path != syncSourceDebugIndexPath {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet {
		writeMethodNotAllowed(w, http.MethodGet)
		return
	}
	http.Redirect(w, r, syncSourceDebugRootPath, http.StatusFound)
}

func (s *Server) handleDebugRoot(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeMethodNotAllowed(w, http.MethodGet)
		return
	}

	root, err := s.source.GetMessageIndexRoot(r.Context())
	if err != nil {
		writeSyncSourceError(w, err)
		return
	}
	if root == nil {
		writeHTML(w, http.StatusOK, debugMessageIndexPage{Title: "Message Index Root"})
		return
	}

	rootHTTP, err := messageIndexNodeToHTTP(*root)
	if err != nil {
		slog.Error("sync source debug root conversion failed", "error", err)
		writeInternalError(w)
		return
	}
	writeHTML(w, http.StatusOK, debugMessageIndexPage{
		Title: "Message Index Root",
		Root:  &rootHTTP,
		Node:  &rootHTTP,
	})
}

func (s *Server) handleDebugNode(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeMethodNotAllowed(w, http.MethodGet)
		return
	}

	rawID := strings.TrimPrefix(r.URL.Path, syncSourceDebugNodePath)
	if rawID == "" || strings.Contains(rawID, "/") {
		http.NotFound(w, r)
		return
	}
	id, err := proto.ParseMessageIndexNodeIDHex(rawID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	node, err := s.source.GetMessageIndexNode(r.Context(), id)
	if err != nil {
		writeSyncSourceError(w, err)
		return
	}
	if node == nil {
		http.Error(w, "message index node not found", http.StatusNotFound)
		return
	}

	nodeHTTP, err := messageIndexNodeToHTTP(*node)
	if err != nil {
		slog.Error("sync source debug node conversion failed", "error", err)
		writeInternalError(w)
		return
	}
	writeHTML(w, http.StatusOK, debugMessageIndexPage{
		Title: "Message Index Node",
		Node:  &nodeHTTP,
	})
}

func (s *Server) handleDebugBlob(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeMethodNotAllowed(w, http.MethodGet)
		return
	}

	rawID := strings.TrimPrefix(r.URL.Path, syncSourceDebugBlobPath)
	if rawID == "" || strings.Contains(rawID, "/") {
		http.NotFound(w, r)
		return
	}
	id, err := proto.ParseSyncBlobIDHex(rawID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	results, err := s.source.GetSyncBlobs(r.Context(), []proto.SyncBlobID{id})
	if err != nil {
		writeSyncSourceError(w, err)
		return
	}
	if len(results) != 1 {
		http.Error(w, "lookup response size does not match request size", http.StatusBadGateway)
		return
	}
	blob := results[0]
	if blob == nil {
		http.Error(w, "sync blob not found", http.StatusNotFound)
		return
	}
	if blob.ID != id {
		http.Error(w, "lookup response item id does not match request id", http.StatusBadGateway)
		return
	}
	if len(blob.Payload) > maxSyncBlobLookupPayloadBytes {
		http.Error(w, "lookup payload exceeds maximum supported size", http.StatusRequestEntityTooLarge)
		return
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="sync-blob-%s.bin"`, id.Hex()))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(blob.Payload)
}

func writeSyncSourceError(w http.ResponseWriter, err error) {
	if errors.Is(err, proto.ErrSyncSourceUnavailable) {
		writeJSON(w, http.StatusServiceUnavailable, ErrorResponse{
			Error: proto.ErrSyncSourceUnavailable.Error(),
		})
		return
	}
	writeInternalError(w)
}

func writeInternalError(w http.ResponseWriter) {
	writeJSON(w, http.StatusInternalServerError, ErrorResponse{
		Error: "internal server error",
	})
}

func writeMethodNotAllowed(w http.ResponseWriter, method string) {
	w.Header().Set("Allow", method)
	writeJSON(w, http.StatusMethodNotAllowed, ErrorResponse{
		Error: fmt.Sprintf("method must be %s", method),
	})
}

func syncSourceHTTPLoggingMiddleware(next http.Handler) http.Handler {
	logger := slog.With("component", "sync_source_http")
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		startedAt := time.Now()
		recorder := syncSourceHTTPStatusRecorder{
			ResponseWriter: w,
			status:         http.StatusOK,
		}
		next.ServeHTTP(&recorder, r)
		logger.Info(
			"http request completed",
			"method", r.Method,
			"path", r.URL.Path,
			"status", recorder.status,
			"duration", time.Since(startedAt),
		)
	})
}

type syncSourceHTTPStatusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *syncSourceHTTPStatusRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}

func (r *syncSourceHTTPStatusRecorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

func messageIndexNodeToHTTP(node proto.MessageIndexNode) (MessageIndexNodeResponse, error) {
	hash := node.Hash()

	out := MessageIndexNodeResponse{
		Hash: hash.Hex(),
	}
	if node.Leaf != nil {
		out.Leaf = &MessageIndexLeafResponse{
			SyncBlobID: node.Leaf.SyncBlobID.Hex(),
			TTL:        node.Leaf.TTL,
		}
		return out, nil
	}
	if node.Branch == nil {
		return MessageIndexNodeResponse{}, fmt.Errorf("message index node must contain exactly one variant")
	}

	childrenIDs := make([]*string, len(node.Branch.ChildrenIDs))
	for i, childID := range node.Branch.ChildrenIDs {
		if childID == nil {
			continue
		}
		value := childID.Hex()
		childrenIDs[i] = &value
	}
	out.Branch = &MessageIndexBranchResponse{
		Prefix:        node.Branch.Prefix,
		ChildrenCount: node.Branch.ChildrenCount,
		MinTTL:        node.Branch.MinTTL,
		MaxTTL:        node.Branch.MaxTTL,
		ChildrenIDs:   childrenIDs,
	}
	return out, nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeHTML(w http.ResponseWriter, status int, value debugMessageIndexPage) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	if err := syncSourceDebugTemplate.Execute(w, value); err != nil {
		slog.Error("write sync source debug html failed", "error", err)
	}
}

func encodeHex(data []byte) string {
	return hex.EncodeToString(data)
}

func parseLookupIDs(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}

	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		out = append(out, part)
	}
	return out
}

var syncSourceDebugTemplate = template.Must(template.New("sync-source-debug").Parse(`<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>{{.Title}}</title>
</head>
<body>
<h1>{{.Title}}</h1>
<nav>
<a href="/debug/root">Fresh root</a>
<a href="/root">Root JSON</a>
</nav>
{{if .Root}}
<h2>Current root</h2>
<p><a href="/debug/node/{{.Root.Hash}}">{{.Root.Hash}}</a></p>
{{else if not .Node}}
<p>No root node is available.</p>
{{end}}
{{with .Node}}
<h2>Node</h2>
<dl>
<dt>Hash</dt><dd>{{.Hash}}</dd>
<dt>JSON</dt><dd><a href="/node/{{.Hash}}">/node/{{.Hash}}</a></dd>
</dl>
{{with .Leaf}}
<h3>Leaf</h3>
<dl>
<dt>Sync blob ID</dt><dd>{{.SyncBlobID}}</dd>
<dt>TTL</dt><dd>{{.TTL}}</dd>
<dt>Blob</dt><dd><a href="/debug/blob/{{.SyncBlobID}}">Download blob</a></dd>
<dt>Blob JSON lookup</dt><dd><a href="/lookup?ids={{.SyncBlobID}}">/lookup?ids={{.SyncBlobID}}</a></dd>
</dl>
{{end}}
{{with .Branch}}
<h3>Branch</h3>
<dl>
<dt>Prefix</dt><dd>{{.Prefix}}</dd>
<dt>Children count</dt><dd>{{.ChildrenCount}}</dd>
<dt>Min TTL</dt><dd>{{.MinTTL}}</dd>
<dt>Max TTL</dt><dd>{{.MaxTTL}}</dd>
</dl>
<table>
<thead><tr><th>Slot</th><th>Child node</th></tr></thead>
<tbody>
{{range $slot, $child := .ChildrenIDs}}
{{if $child}}
<tr><td>{{$slot}}</td><td><a href="/debug/node/{{$child}}">{{$child}}</a></td></tr>
{{else}}
<tr><td>{{$slot}}</td><td>empty</td></tr>
{{end}}
{{end}}
</tbody>
</table>
{{end}}
{{end}}
</body>
</html>
`))

func (s *Server) handleState(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeMethodNotAllowed(w, http.MethodGet)
		return
	}
	state, err := proto.ReadSyncState(r.Context(), s.source)
	if err != nil {
		writeSyncSourceError(w, err)
		return
	}
	response := StateResponse{Coverage: state.Coverage}
	if state.Root != nil {
		root, err := messageIndexNodeToHTTP(*state.Root)
		if err != nil {
			writeInternalError(w)
			return
		}
		response.Root = &root
	}
	writeJSON(w, http.StatusOK, response)
}
