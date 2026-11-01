package file

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"

	_ "modernc.org/sqlite"
)

var _ proto.Source = (*SyncSourceClient)(nil)
var _ model.Source = (*SyncSourceClient)(nil)

type SyncSourceClient struct {
	id     string
	db     *sql.DB
	mu     sync.RWMutex
	rootID *proto.MessageIndexNodeID
}

func NewSyncSourceClient(upstream string) (*SyncSourceClient, error) {
	return NewSyncSourceClientContext(context.Background(), upstream)
}

func NewSyncSourceClientContext(ctx context.Context, upstream string) (*SyncSourceClient, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	id, dbPath, expectedInfo, err := normalizeSyncSourceUpstream(upstream)
	if err != nil {
		return nil, fmt.Errorf("normalize sync source upstream: %w", err)
	}

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetConnMaxIdleTime(0)
	db.SetConnMaxLifetime(0)

	client := &SyncSourceClient{
		id: id,
		db: db,
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping sqlite: %w", err)
	}
	if err := validateOpenedSQLiteFile(ctx, db, expectedInfo); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := client.configureConnection(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := client.initSchema(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := client.collectExpired(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	rootID, err := client.findLiveRootID(ctx, time.Now().UTC().Unix())
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	client.rootID = rootID
	return client, nil
}

func (c *SyncSourceClient) configureConnection(ctx context.Context) error {
	if _, err := c.db.ExecContext(ctx, querySetFileJournalModeMemory); err != nil {
		return fmt.Errorf("set sqlite journal mode memory: %w", err)
	}
	if _, err := c.db.ExecContext(ctx, querySetFileTempStoreMemory); err != nil {
		return fmt.Errorf("set sqlite temp store memory: %w", err)
	}
	return nil
}

func (c *SyncSourceClient) Stop() {
	if c == nil || c.db == nil {
		return
	}
	err := c.db.Close()
	if err != nil {
		slog.Error("close sqlite in sync worker", "error", err)
	}
}

func (c *SyncSourceClient) initSchema(ctx context.Context) error {
	if _, err := c.db.ExecContext(ctx, queryCreateBlobsTable); err != nil {
		return fmt.Errorf("create blobs table: %w", err)
	}
	if _, err := c.db.ExecContext(ctx, queryCreateBranchesTable); err != nil {
		return fmt.Errorf("create branches table: %w", err)
	}
	return nil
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

func (c *SyncSourceClient) GetConfigs(context.Context) ([]proto.ConfigRecord, error) {
	return []proto.ConfigRecord{}, nil
}

func (c *SyncSourceClient) GetSyncBlobs(ctx context.Context, ids []proto.SyncBlobID) ([]*proto.SyncBlob, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(ids) == 0 {
		return nil, nil
	}

	now := time.Now().UTC().Unix()
	out := make([]*proto.SyncBlob, len(ids))
	for idx, id := range ids {
		var (
			rawBlobID []byte
			payload   []byte
		)
		err := c.db.QueryRowContext(ctx, queryBlobByID, id[:], now).Scan(&rawBlobID, &payload)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("query blob %s: %w", id.Hex(), err)
		}

		loadedID, err := syncBlobIDFromBytes(rawBlobID)
		if err != nil {
			return nil, fmt.Errorf("parse blob id for %s: %w", id.Hex(), err)
		}
		if loadedID != id {
			return nil, fmt.Errorf("blob id mismatch, got %s want %s", loadedID.Hex(), id.Hex())
		}

		out[idx] = &proto.SyncBlob{
			ID:      id,
			Payload: append([]byte(nil), payload...),
		}
	}
	return out, nil
}

func (c *SyncSourceClient) GetMessageIndexRoot(ctx context.Context) (*proto.MessageIndexNode, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	now := time.Now().UTC().Unix()
	c.mu.RLock()
	rootID := cloneMessageIndexNodeIDPtr(c.rootID)
	c.mu.RUnlock()
	if rootID == nil {
		return nil, nil
	}

	node, err := c.getMessageIndexNodeAt(ctx, *rootID, now)
	if err != nil {
		return nil, err
	}
	if node == nil {
		return nil, fmt.Errorf("root node %s is missing", rootID.Hex())
	}
	return node, nil
}

func (c *SyncSourceClient) GetMessageIndexNode(ctx context.Context, id proto.MessageIndexNodeID) (*proto.MessageIndexNode, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	return c.getMessageIndexNodeAt(ctx, id, time.Now().UTC().Unix())
}

func (c *SyncSourceClient) collectExpired(ctx context.Context) error {
	now := time.Now().UTC().Unix()
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin gc transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	if _, err := tx.ExecContext(ctx, queryDeleteExpiredBlobs, now); err != nil {
		return fmt.Errorf("delete expired blobs: %w", err)
	}
	if _, err := tx.ExecContext(ctx, queryDeleteExpiredBranches, now); err != nil {
		return fmt.Errorf("delete expired branches: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit gc transaction: %w", err)
	}
	return nil
}

func (c *SyncSourceClient) getMessageIndexNodeAt(ctx context.Context, id proto.MessageIndexNodeID, now int64) (*proto.MessageIndexNode, error) {
	branchNode, branchErr := c.loadBranchNode(ctx, id, now)
	if branchErr == nil {
		return branchNode, nil
	}
	if !errors.Is(branchErr, sql.ErrNoRows) {
		return nil, branchErr
	}

	leafNode, leafErr := c.loadLeafNode(ctx, id, now)
	if leafErr == nil {
		return leafNode, nil
	}
	if errors.Is(leafErr, sql.ErrNoRows) {
		return nil, nil
	}
	return nil, leafErr
}

func (c *SyncSourceClient) loadBranchNode(ctx context.Context, id proto.MessageIndexNodeID, now int64) (*proto.MessageIndexNode, error) {
	return loadBranchNodeFromRow(id, c.db.QueryRowContext(ctx, queryBranchByNodeID, id[:], now))
}

func (c *SyncSourceClient) loadLeafNode(ctx context.Context, id proto.MessageIndexNodeID, now int64) (*proto.MessageIndexNode, error) {
	return loadLeafNodeFromRow(id, c.db.QueryRowContext(ctx, queryLeafByNodeID, id[:], now))
}

func (c *SyncSourceClient) findLiveRootID(ctx context.Context, now int64) (*proto.MessageIndexNodeID, error) {
	var rawNodeID []byte
	err := c.db.QueryRowContext(ctx, queryLiveRoot, now).Scan(&rawNodeID, new(string))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("query live root candidate: %w", err)
	}

	rootID, err := messageIndexNodeIDFromBytes(rawNodeID)
	if err != nil {
		return nil, fmt.Errorf("parse live root candidate id: %w", err)
	}
	return &rootID, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func loadBranchNodeFromRow(id proto.MessageIndexNodeID, row rowScanner) (*proto.MessageIndexNode, error) {
	var (
		prefix            string
		childrenCountRaw  int64
		minExpiresAtRaw   int64
		maxExpiresAtRaw   int64
		rawChildrenHashes []byte
	)
	err := row.Scan(
		&prefix,
		&childrenCountRaw,
		&minExpiresAtRaw,
		&maxExpiresAtRaw,
		&rawChildrenHashes,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, sql.ErrNoRows
		}
		return nil, fmt.Errorf("query branch %s: %w", id.Hex(), err)
	}

	childrenCount, err := int64ToUint32(childrenCountRaw, "children_count")
	if err != nil {
		return nil, fmt.Errorf("branch %s: %w", id.Hex(), err)
	}
	minExpiresAt, err := int64ToUint32(minExpiresAtRaw, "min_expires_at")
	if err != nil {
		return nil, fmt.Errorf("branch %s: %w", id.Hex(), err)
	}
	maxExpiresAt, err := int64ToUint32(maxExpiresAtRaw, "max_expires_at")
	if err != nil {
		return nil, fmt.Errorf("branch %s: %w", id.Hex(), err)
	}
	childrenIDs, err := decodeChildrenHashes(rawChildrenHashes)
	if err != nil {
		return nil, fmt.Errorf("branch %s: %w", id.Hex(), err)
	}

	node := proto.MessageIndexNode{
		Branch: &proto.MessageIndexBranch{
			Prefix:        prefix,
			ChildrenCount: childrenCount,
			MinTTL:        minExpiresAt,
			MaxTTL:        maxExpiresAt,
			ChildrenIDs:   childrenIDs,
		},
	}
	if err := node.Validate(); err != nil {
		return nil, fmt.Errorf("validate branch %s: %w", id.Hex(), err)
	}
	hash := node.Hash()
	if hash != id {
		return nil, fmt.Errorf("branch hash mismatch, got %s want %s", hash.Hex(), id.Hex())
	}
	return &node, nil
}

func loadLeafNodeFromRow(id proto.MessageIndexNodeID, row rowScanner) (*proto.MessageIndexNode, error) {
	var (
		rawBlobID    []byte
		expiresAtRaw int64
	)
	err := row.Scan(&rawBlobID, &expiresAtRaw)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, sql.ErrNoRows
		}
		return nil, fmt.Errorf("query leaf %s: %w", id.Hex(), err)
	}

	blobID, err := syncBlobIDFromBytes(rawBlobID)
	if err != nil {
		return nil, fmt.Errorf("leaf %s: %w", id.Hex(), err)
	}
	expiresAt, err := int64ToUint32(expiresAtRaw, "expires_at")
	if err != nil {
		return nil, fmt.Errorf("leaf %s: %w", id.Hex(), err)
	}

	node := proto.MessageIndexNode{
		Leaf: &proto.MessageIndexLeaf{
			SyncBlobID: blobID,
			TTL:        expiresAt,
		},
	}
	if err := node.Validate(); err != nil {
		return nil, fmt.Errorf("validate leaf %s: %w", id.Hex(), err)
	}
	hash := node.Hash()
	if hash != id {
		return nil, fmt.Errorf("leaf hash mismatch, got %s want %s", hash.Hex(), id.Hex())
	}
	return &node, nil
}

func cloneMessageIndexNodeIDPtr(id *proto.MessageIndexNodeID) *proto.MessageIndexNodeID {
	if id == nil {
		return nil
	}
	cloned := *id
	return &cloned
}

func normalizeSyncSourceUpstream(raw string) (string, string, os.FileInfo, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", "", nil, fmt.Errorf("sync source upstream URL must not be empty")
	}

	parsed, err := url.Parse(raw)
	if err != nil {
		return "", "", nil, fmt.Errorf("parse sync source upstream URL: %w", err)
	}
	if parsed.Scheme == "" {
		return "", "", nil, fmt.Errorf("sync source upstream URL must include scheme")
	}
	if parsed.Scheme != "file" {
		return "", "", nil, fmt.Errorf("sync source upstream URL scheme must be file")
	}
	if parsed.User != nil {
		return "", "", nil, fmt.Errorf("sync source upstream URL must not include user credentials")
	}
	if parsed.Host != "" && parsed.Host != "localhost" {
		return "", "", nil, fmt.Errorf("sync source upstream URL host must be empty or localhost")
	}
	if parsed.RawQuery != "" {
		return "", "", nil, fmt.Errorf("sync source upstream URL must not include query parameters")
	}
	if parsed.Fragment != "" {
		return "", "", nil, fmt.Errorf("sync source upstream URL must not include fragment")
	}
	if parsed.Path == "" {
		return "", "", nil, fmt.Errorf("sync source upstream URL must include absolute file path")
	}

	unescapedPath, err := url.PathUnescape(parsed.Path)
	if err != nil {
		return "", "", nil, fmt.Errorf("decode file path: %w", err)
	}
	if strings.HasPrefix(unescapedPath, "//") {
		return "", "", nil, fmt.Errorf("sync source upstream URL must include local file path")
	}
	cleanPath := filepath.Clean(fileURLPathToOSPath(unescapedPath))
	if !filepath.IsAbs(cleanPath) {
		return "", "", nil, fmt.Errorf("sync source upstream URL must include absolute file path")
	}
	if strings.ContainsAny(cleanPath, "?#") {
		return "", "", nil, fmt.Errorf("sync source upstream URL path must not include reserved characters '?' or '#'")
	}

	info, err := os.Lstat(cleanPath)
	if err != nil {
		return "", "", nil, fmt.Errorf("stat sqlite file: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return "", "", nil, fmt.Errorf("sync source sqlite path must not be a symlink")
	}
	if info.IsDir() {
		return "", "", nil, fmt.Errorf("sync source sqlite path must point to a file")
	}
	if !info.Mode().IsRegular() {
		return "", "", nil, fmt.Errorf("sync source sqlite path must point to a regular file")
	}
	if err := validateSQLiteFileHeaderOrEmpty(cleanPath, info.Size()); err != nil {
		return "", "", nil, err
	}

	id := (&url.URL{Scheme: "file", Path: fileURLPathFromOSPath(cleanPath)}).String()
	return id, cleanPath, info, nil
}

func validateSQLiteFileHeaderOrEmpty(path string, size int64) error {
	if size == 0 {
		return nil
	}
	if size < int64(len(sqliteHeaderMagic)) {
		return fmt.Errorf("sync source file is not a sqlite3 database")
	}

	file, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open sqlite file: %w", err)
	}
	defer func() {
		_ = file.Close()
	}()
	header := make([]byte, len(sqliteHeaderMagic))
	if _, err := io.ReadFull(file, header); err != nil {
		return fmt.Errorf("read sqlite file header: %w", err)
	}
	if string(header) != sqliteHeaderMagic {
		return fmt.Errorf("sync source file is not a sqlite3 database")
	}
	return nil
}

func validateOpenedSQLiteFile(ctx context.Context, db *sql.DB, expectedInfo os.FileInfo) error {
	rows, err := db.QueryContext(ctx, `PRAGMA database_list;`)
	if err != nil {
		return fmt.Errorf("query sqlite database_list pragma: %w", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	mainPath := ""
	for rows.Next() {
		var (
			seq  int
			name string
			path string
		)
		if err := rows.Scan(&seq, &name, &path); err != nil {
			return fmt.Errorf("scan sqlite database_list row: %w", err)
		}
		if name == "main" {
			mainPath = path
			break
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate sqlite database_list rows: %w", err)
	}
	if mainPath == "" {
		return fmt.Errorf("sqlite main database path is empty")
	}

	currentInfo, err := os.Stat(mainPath)
	if err != nil {
		return fmt.Errorf("stat opened sqlite main database: %w", err)
	}
	if !os.SameFile(expectedInfo, currentInfo) {
		return fmt.Errorf("opened sqlite database file does not match validated source path")
	}

	return nil
}

func decodeChildrenHashes(raw []byte) ([messageIndexChildSlotCount]*proto.MessageIndexNodeID, error) {
	var out [messageIndexChildSlotCount]*proto.MessageIndexNodeID
	if len(raw) == 0 {
		return out, nil
	}
	if len(raw) != childrenHashesEncodedByteLength {
		return out, fmt.Errorf("children_hashes must be %d bytes, got %d", childrenHashesEncodedByteLength, len(raw))
	}

	for i := range messageIndexChildSlotCount {
		start := i * proto.MessageIndexNodeIDSize
		end := start + proto.MessageIndexNodeIDSize
		slot := raw[start:end]
		if allZeroBytes(slot) {
			continue
		}
		childID, err := (proto.MessageIndexNodeID{}).FromBytes(slot)
		if err != nil {
			return out, fmt.Errorf("parse child node id at slot %d: %w", i, err)
		}
		childIDCopy := childID
		out[i] = &childIDCopy
	}
	return out, nil
}

func encodeChildrenHashes(children [messageIndexChildSlotCount]*proto.MessageIndexNodeID) []byte {
	out := make([]byte, childrenHashesEncodedByteLength)
	for i, childID := range children {
		if childID == nil {
			continue
		}
		copy(out[i*proto.MessageIndexNodeIDSize:(i+1)*proto.MessageIndexNodeIDSize], childID[:])
	}
	return out
}

func messageIndexNodeIDFromBytes(raw []byte) (proto.MessageIndexNodeID, error) {
	return (proto.MessageIndexNodeID{}).FromBytes(raw)
}

func syncBlobIDFromBytes(raw []byte) (proto.SyncBlobID, error) {
	if len(raw) != proto.SyncBlobIDSize {
		return proto.SyncBlobID{}, fmt.Errorf("sync blob id must be %d bytes, got %d", proto.SyncBlobIDSize, len(raw))
	}
	var out proto.SyncBlobID
	copy(out[:], raw)
	return out, nil
}

func int64ToUint32(value int64, label string) (uint32, error) {
	if value < 0 || value > math.MaxUint32 {
		return 0, fmt.Errorf("%s must be in [0,%d], got %d", label, uint32(math.MaxUint32), value)
	}
	return uint32(value), nil
}

func allZeroBytes(data []byte) bool {
	for _, b := range data {
		if b != 0 {
			return false
		}
	}
	return true
}
