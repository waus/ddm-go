package http

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
)

var _ proto.Source = (*SyncSourceClient)(nil)
var _ model.Source = (*SyncSourceClient)(nil)

type SyncSourceClient struct {
	id      string
	baseURL *url.URL
	client  *http.Client
}

// SyncSourceClient creates a client for the HTTP sync source API.
func NewSyncSourceClient(upstream string) (*SyncSourceClient, error) {
	return NewSyncSourceClientWithHTTPClient(upstream, nil)
}

// NewSyncSourceClientWithHTTPClient creates a client with an optional custom HTTP client.
func NewSyncSourceClientWithHTTPClient(upstream string, client *http.Client) (*SyncSourceClient, error) {
	baseURL, err := normalizeSyncSourceUpstream(upstream)
	if err != nil {
		return nil, fmt.Errorf("normalize sync source upstream: %w", err)
	}
	if client == nil {
		client = &http.Client{
			Timeout: syncSourceClientTimeout,
			Transport: &http.Transport{
				ResponseHeaderTimeout: syncSourceClientResponseReadTimeout,
			},
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}

	return &SyncSourceClient{
		id:      baseURL.String(),
		baseURL: baseURL,
		client:  client,
	}, nil
}

func (c *SyncSourceClient) ID() string {
	return c.id
}

func (c *SyncSourceClient) Flags() model.SyncSourceFlags {
	return model.SyncSourceFlagSupportTree | model.SyncSourceFlagWritable
}

func (c *SyncSourceClient) DiscoverPeers(context.Context) ([]string, error) {
	return nil, nil
}

func (c *SyncSourceClient) Stop() {

}

func (c *SyncSourceClient) GetConfigs(ctx context.Context) ([]proto.ConfigRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	response := &ConfigsResponse{}
	if err := c.doRequestJSON(ctx, http.MethodGet, "/configs", nil, response); err != nil {
		return nil, err
	}

	out := make([]proto.ConfigRecord, 0, len(response.Configs))
	for _, config := range response.Configs {
		blob, err := hex.DecodeString(config)
		if err != nil {
			return nil, fmt.Errorf("%w: decode config record: %v", proto.ErrSyncSourceInvalidResponse, err)
		}
		record, err := proto.ParseConfigRecord(blob)
		if err != nil {
			return nil, fmt.Errorf("%w: parse config record: %v", proto.ErrSyncSourceInvalidResponse, err)
		}
		out = append(out, record)
	}
	return out, nil
}

func (c *SyncSourceClient) GetSyncBlobs(ctx context.Context, ids []proto.SyncBlobID) ([]*proto.SyncBlob, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(ids) == 0 {
		return nil, nil
	}

	rawIDs := make([]string, 0, len(ids))
	for _, id := range ids {
		rawIDs = append(rawIDs, id.Hex())
	}
	query := url.Values{}
	query.Set("ids", strings.Join(rawIDs, ","))

	response := &BlobLookupResponse{}
	if err := c.doRequestJSON(ctx, http.MethodGet, "/lookup", query, response); err != nil {
		return nil, err
	}

	if len(response.Results) != len(ids) {
		return nil, fmt.Errorf("%w: lookup results count mismatch: got %d, want %d", proto.ErrSyncSourceInvalidResponse, len(response.Results), len(ids))
	}

	out := make([]*proto.SyncBlob, len(ids))
	for idx, result := range response.Results {
		id, err := proto.ParseSyncBlobIDHex(result.ID)
		if err != nil {
			return nil, fmt.Errorf("%w: parse lookup result id: %v", proto.ErrSyncSourceInvalidResponse, err)
		}
		if id != ids[idx] {
			return nil, fmt.Errorf("%w: lookup result id mismatch at index %d", proto.ErrSyncSourceInvalidResponse, idx)
		}
		if result.Payload != nil {
			payload, err := hex.DecodeString(*result.Payload)
			if err != nil {
				return nil, fmt.Errorf("%w: decode lookup payload: %v", proto.ErrSyncSourceInvalidResponse, err)
			}
			out[idx] = &proto.SyncBlob{
				ID:      id,
				Payload: payload,
			}
		}
	}
	return out, nil
}

func (c *SyncSourceClient) GetMessageIndexRoot(ctx context.Context) (*proto.MessageIndexNode, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	response := &RootResponse{}
	if err := c.doRequestJSON(ctx, http.MethodGet, "/root", nil, response); err != nil {
		return nil, err
	}
	if response.Root == nil {
		return nil, nil
	}

	node, err := messageIndexNodeFromHTTP(*response.Root)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", proto.ErrSyncSourceInvalidResponse, err)
	}
	return &node, nil
}

func (c *SyncSourceClient) GetMessageIndexNode(ctx context.Context, id proto.MessageIndexNodeID) (*proto.MessageIndexNode, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	response := &NodeResponse{}
	if err := c.doRequestJSON(ctx, http.MethodGet, "/node/"+id.Hex(), nil, response); err != nil {
		var statusErr *SyncSourceHTTPError
		if errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusNotFound {
			return nil, nil
		}
		return nil, err
	}
	if response.Node == nil {
		return nil, nil
	}

	node, err := messageIndexNodeFromHTTP(*response.Node)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", proto.ErrSyncSourceInvalidResponse, err)
	}
	nodeID, err := proto.ParseMessageIndexNodeIDHex(response.Node.Hash)
	if err != nil {
		return nil, fmt.Errorf("%w: parse node hash: %v", proto.ErrSyncSourceInvalidResponse, err)
	}
	if nodeID != id {
		return nil, fmt.Errorf("%w: node hash mismatch, expected %s got %s", proto.ErrSyncSourceInvalidResponse, id.Hex(), nodeID.Hex())
	}
	return &node, nil
}

func (c *SyncSourceClient) Push(ctx context.Context, blob proto.SyncBlob) error {
	request := PushRequest{
		ID:      blob.ID.Hex(),
		Payload: encodeHex(blob.Payload),
	}
	requestBody, err := json.Marshal(request)
	if err != nil {
		return fmt.Errorf("marshal push request: %w", err)
	}
	response, err := c.makeRequest(ctx, http.MethodPost, "/push", nil, bytes.NewReader(requestBody), "application/json; charset=utf-8")
	if err != nil {
		return err
	}
	defer func() {
		_ = response.Body.Close()
	}()
	if response.StatusCode != http.StatusOK {
		return c.readHTTPError(response)
	}
	return nil
}

func normalizeSyncSourceUpstream(raw string) (*url.URL, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, fmt.Errorf("sync source upstream URL must not be empty")
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("parse sync source upstream URL: %w", err)
	}
	if parsed.Scheme == "" {
		return nil, fmt.Errorf("sync source upstream URL must include scheme")
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("sync source upstream URL scheme must be http or https")
	}
	if parsed.Host == "" {
		return nil, fmt.Errorf("sync source upstream URL must include host")
	}
	if parsed.User != nil {
		return nil, fmt.Errorf("sync source upstream URL must not include user credentials")
	}

	parsed.Path = strings.TrimRight(parsed.Path, "/")
	if parsed.Path == "" {
		parsed.Path = "/"
	} else {
		parsed.Path += "/"
	}
	parsed.Fragment = ""
	parsed.RawQuery = ""
	return parsed, nil
}

func (c *SyncSourceClient) doRequestJSON(ctx context.Context, method, path string, query url.Values, dst any) error {
	response, err := c.makeRequest(ctx, method, path, query, nil, "")
	if err != nil {
		return err
	}
	defer func() {
		_ = response.Body.Close()
	}()

	if response.StatusCode != http.StatusOK {
		return c.readHTTPError(response)
	}
	responseReader := io.LimitReader(response.Body, syncSourceClientMaxBodyBytes)
	if err := json.NewDecoder(responseReader).Decode(dst); err != nil {
		return fmt.Errorf("%w: decode response body: %v", proto.ErrSyncSourceInvalidResponse, err)
	}
	return nil
}

func (c *SyncSourceClient) makeRequest(ctx context.Context, method, path string, query url.Values, body io.Reader, contentType string) (*http.Response, error) {
	target := c.baseURL.ResolveReference(&url.URL{Path: strings.TrimPrefix(path, "/")})
	if query != nil {
		target.RawQuery = query.Encode()
	}

	request, err := http.NewRequestWithContext(ctx, method, target.String(), body)
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}
	request.Header.Set("Accept", "application/json; charset=utf-8")
	if contentType != "" {
		request.Header.Set("Content-Type", contentType)
	}

	response, err := c.client.Do(request)
	if err != nil {
		return nil, fmt.Errorf("%w: do request: %v", proto.ErrSyncSourceUnavailable, err)
	}
	return response, nil
}

func (c *SyncSourceClient) readHTTPError(response *http.Response) error {
	if response.StatusCode == http.StatusServiceUnavailable {
		return proto.ErrSyncSourceUnavailable
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, syncSourceClientMaxErrorBodyBytes))
	if err != nil {
		return &SyncSourceHTTPError{
			StatusCode: response.StatusCode,
			Message:    response.Status,
		}
	}

	var errorResponse ErrorResponse
	if err := json.Unmarshal(data, &errorResponse); err == nil && errorResponse.Error != "" {
		return &SyncSourceHTTPError{
			StatusCode: response.StatusCode,
			Message:    errorResponse.Error,
		}
	}
	return &SyncSourceHTTPError{
		StatusCode: response.StatusCode,
		Message:    strings.TrimSpace(string(data)),
	}
}

type SyncSourceHTTPError struct {
	StatusCode int
	Message    string
}

func (e *SyncSourceHTTPError) Error() string {
	return fmt.Sprintf("sync source request failed (%d): %s", e.StatusCode, e.Message)
}

func (e *SyncSourceHTTPError) Unwrap() error {
	return proto.ErrSyncSourceRequestFailed
}

func messageIndexNodeFromHTTP(response MessageIndexNodeResponse) (proto.MessageIndexNode, error) {
	if response.Hash == "" {
		return proto.MessageIndexNode{}, fmt.Errorf("message index node hash is empty")
	}
	switch {
	case response.Leaf != nil && response.Branch != nil:
		return proto.MessageIndexNode{}, fmt.Errorf("message index node has both leaf and branch")
	case response.Leaf != nil:
		syncBlobID, err := proto.ParseSyncBlobIDHex(response.Leaf.SyncBlobID)
		if err != nil {
			return proto.MessageIndexNode{}, fmt.Errorf("parse message index leaf sync blob id: %w", err)
		}
		node := proto.MessageIndexNode{
			Leaf: &proto.MessageIndexLeaf{
				SyncBlobID: syncBlobID,
				TTL:        response.Leaf.TTL,
			},
		}
		err = node.Validate()
		if err != nil {
			return proto.MessageIndexNode{}, fmt.Errorf("validate message index node: %w", err)
		}
		hash := node.Hash()
		requestedID, err := proto.ParseMessageIndexNodeIDHex(response.Hash)
		if err != nil {
			return proto.MessageIndexNode{}, fmt.Errorf("parse message index node hash: %w", err)
		}
		if hash != requestedID {
			return proto.MessageIndexNode{}, fmt.Errorf("message index leaf hash mismatch, expected %s got %s", requestedID.Hex(), hash.Hex())
		}
		return node, nil
	case response.Branch != nil:
		if len(response.Branch.ChildrenIDs) != 16 {
			return proto.MessageIndexNode{}, fmt.Errorf("message index branch has %d children, want 16", len(response.Branch.ChildrenIDs))
		}

		var children [16]*proto.MessageIndexNodeID
		for idx, childID := range response.Branch.ChildrenIDs {
			if childID == nil {
				continue
			}
			parsedID, err := proto.ParseMessageIndexNodeIDHex(*childID)
			if err != nil {
				return proto.MessageIndexNode{}, fmt.Errorf("parse branch child %d: %w", idx, err)
			}
			children[idx] = &parsedID
		}

		node := proto.MessageIndexNode{
			Branch: &proto.MessageIndexBranch{
				Prefix:        response.Branch.Prefix,
				ChildrenCount: response.Branch.ChildrenCount,
				MinTTL:        response.Branch.MinTTL,
				MaxTTL:        response.Branch.MaxTTL,
				ChildrenIDs:   children,
			},
		}
		err := node.Validate()
		if err != nil {
			return proto.MessageIndexNode{}, fmt.Errorf("validate message index node: %w", err)
		}
		hash := node.Hash()
		requestedID, err := proto.ParseMessageIndexNodeIDHex(response.Hash)
		if err != nil {
			return proto.MessageIndexNode{}, fmt.Errorf("parse message index node hash: %w", err)
		}
		if hash != requestedID {
			return proto.MessageIndexNode{}, fmt.Errorf("message index branch hash mismatch, expected %s got %s", requestedID.Hex(), hash.Hex())
		}
		return node, nil
	default:
		return proto.MessageIndexNode{}, fmt.Errorf("message index node has no variant")
	}
}

func (c *SyncSourceClient) GetSyncState(ctx context.Context) (proto.SyncState, error) {
	response := StateResponse{}
	if err := c.doRequestJSON(ctx, http.MethodGet, "/state", nil, &response); err != nil {
		return proto.SyncState{}, err
	}
	state := proto.SyncState{Coverage: response.Coverage}
	if response.Root != nil {
		root, err := messageIndexNodeFromHTTP(*response.Root)
		if err != nil {
			return state, err
		}
		state.Root = &root
	}
	return state, state.Validate()
}
