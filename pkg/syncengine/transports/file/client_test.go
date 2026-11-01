package file

import (
	"context"
	"database/sql"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/waus/ddm-go/pkg/proto"
)

const (
	createBlobsTableSQL = `
CREATE TABLE blobs (
	blob_id BLOB PRIMARY KEY,
	expires_at INTEGER NOT NULL,
	leaf_node_id BLOB NOT NULL,
	blob BLOB NOT NULL
);`
	createBranchesTableSQL = `
CREATE TABLE branches (
	branch_id BLOB PRIMARY KEY,
	prefix TEXT NOT NULL,
	children_count INTEGER NOT NULL,
	min_expires_at INTEGER NOT NULL,
	max_expires_at INTEGER NOT NULL,
	children_hashes BLOB NOT NULL
);`
)

func TestSyncSourceFileRoundTrip(t *testing.T) {
	t.Parallel()

	dbPath := createTestSQLiteSourceDB(t)
	db := openTestSQLite(t, dbPath)
	defer func() { _ = db.Close() }()

	ttlA := uint32(time.Now().Add(2 * time.Hour).Unix())
	ttlB := uint32(time.Now().Add(3 * time.Hour).Unix())

	blobIDA := makeTestBlobID(0x01)
	blobIDB := makeTestBlobID(0x10)
	leafA := proto.MessageIndexNode{
		Leaf: &proto.MessageIndexLeaf{
			SyncBlobID: blobIDA,
			TTL:        ttlA,
		},
	}
	leafB := proto.MessageIndexNode{
		Leaf: &proto.MessageIndexLeaf{
			SyncBlobID: blobIDB,
			TTL:        ttlB,
		},
	}
	leafIDA := leafA.Hash()
	leafIDB := leafB.Hash()

	var children [16]*proto.MessageIndexNodeID
	children[0] = &leafIDA
	children[1] = &leafIDB
	branch := proto.MessageIndexNode{
		Branch: &proto.MessageIndexBranch{
			Prefix:        "",
			ChildrenCount: 2,
			MinTTL:        ttlA,
			MaxTTL:        ttlB,
			ChildrenIDs:   children,
		},
	}
	branchID := branch.Hash()

	if _, err := db.Exec(
		`INSERT INTO blobs(blob_id, expires_at, leaf_node_id, blob) VALUES(?, ?, ?, ?);`,
		blobIDA[:],
		int64(ttlA),
		leafIDA[:],
		[]byte("blob-a"),
	); err != nil {
		t.Fatalf("insert blob A: %v", err)
	}
	if _, err := db.Exec(
		`INSERT INTO blobs(blob_id, expires_at, leaf_node_id, blob) VALUES(?, ?, ?, ?);`,
		blobIDB[:],
		int64(ttlB),
		leafIDB[:],
		[]byte("blob-b"),
	); err != nil {
		t.Fatalf("insert blob B: %v", err)
	}
	if _, err := db.Exec(
		`INSERT INTO branches(branch_id, prefix, children_count, min_expires_at, max_expires_at, children_hashes) VALUES(?, ?, ?, ?, ?, ?);`,
		branchID[:],
		"",
		2,
		int64(ttlA),
		int64(ttlB),
		mustEncodeChildrenHashes(t, children),
	); err != nil {
		t.Fatalf("insert branch root: %v", err)
	}

	source, err := NewSyncSourceClient(fileURI(dbPath))
	if err != nil {
		t.Fatalf("new file source: %v", err)
	}
	defer func() { source.Stop() }()

	configs, err := source.GetConfigs(context.Background())
	if err != nil {
		t.Fatalf("get configs: %v", err)
	}
	if len(configs) != 0 {
		t.Fatalf("configs len = %d, want 0", len(configs))
	}

	root, err := source.GetMessageIndexRoot(context.Background())
	if err != nil {
		t.Fatalf("get root: %v", err)
	}
	if root == nil || root.Branch == nil {
		t.Fatal("expected branch root")
	}
	if got := root.Hash(); got != branchID {
		t.Fatalf("root hash = %s, want %s", got.Hex(), branchID.Hex())
	}

	leafNode, err := source.GetMessageIndexNode(context.Background(), leafIDA)
	if err != nil {
		t.Fatalf("get leaf node: %v", err)
	}
	if leafNode == nil || leafNode.Leaf == nil {
		t.Fatal("expected leaf node")
	}
	if leafNode.Leaf.SyncBlobID != blobIDA {
		t.Fatalf("leaf sync blob id = %s, want %s", leafNode.Leaf.SyncBlobID.Hex(), blobIDA.Hex())
	}
	if leafNode.Leaf.TTL != ttlA {
		t.Fatalf("leaf ttl = %d, want %d", leafNode.Leaf.TTL, ttlA)
	}

	missingNode, err := source.GetMessageIndexNode(context.Background(), proto.MessageIndexNodeID{0xff})
	if err != nil {
		t.Fatalf("get missing node: %v", err)
	}
	if missingNode != nil {
		t.Fatal("expected missing node to be nil")
	}

	missingBlobID := makeTestBlobID(0x77)
	blobs, err := source.GetSyncBlobs(context.Background(), []proto.SyncBlobID{blobIDA, missingBlobID, blobIDB, blobIDA})
	if err != nil {
		t.Fatalf("get sync blobs: %v", err)
	}
	if len(blobs) != 4 {
		t.Fatalf("blobs len = %d, want 4", len(blobs))
	}
	if blobs[0] == nil || string(blobs[0].Payload) != "blob-a" {
		t.Fatal("expected first blob payload")
	}
	if blobs[1] != nil {
		t.Fatal("expected second blob to be nil")
	}
	if blobs[2] == nil || string(blobs[2].Payload) != "blob-b" {
		t.Fatal("expected third blob payload")
	}
	if blobs[3] == nil || blobs[3].ID != blobIDA {
		t.Fatal("expected duplicated blob lookup at index 3")
	}
}

func TestSyncSourceFilePushStoresBlobAndRewritesTree(t *testing.T) {
	t.Parallel()

	dbPath := createTestSQLiteSourceDB(t)
	source, err := NewSyncSourceClient(fileURI(dbPath))
	if err != nil {
		t.Fatalf("new file source: %v", err)
	}
	defer func() { source.Stop() }()

	now := time.Now().UTC()
	blobA := mustBuildFileSyncBlob(t, proto.StreamID(0x01000000), uint32(now.Add(2*time.Hour).Unix()), []byte("payload-a"))
	blobB := mustBuildFileSyncBlob(t, proto.StreamID(0x10000000), uint32(now.Add(3*time.Hour).Unix()), []byte("payload-b"))

	if err := source.Push(context.Background(), blobA); err != nil {
		t.Fatalf("push blob A: %v", err)
	}
	assertCountEquals(t, source.db, `SELECT COUNT(*) FROM blobs`, nil, 1)
	assertCountEquals(t, source.db, `SELECT COUNT(*) FROM branches`, nil, 1)

	if err := source.Push(context.Background(), blobB); err != nil {
		t.Fatalf("push blob B: %v", err)
	}
	assertCountEquals(t, source.db, `SELECT COUNT(*) FROM blobs`, nil, 2)
	assertCountEquals(t, source.db, `SELECT COUNT(*) FROM branches`, nil, 1)

	root, err := source.GetMessageIndexRoot(context.Background())
	if err != nil {
		t.Fatalf("get root: %v", err)
	}
	if root == nil || root.Branch == nil {
		t.Fatal("expected branch root")
	}
	if root.Branch.Prefix != "" {
		t.Fatalf("root prefix = %q, want empty", root.Branch.Prefix)
	}
	if root.Branch.ChildrenCount != 2 {
		t.Fatalf("root children count = %d, want 2", root.Branch.ChildrenCount)
	}

	blobs, err := source.GetSyncBlobs(context.Background(), []proto.SyncBlobID{blobA.ID, blobB.ID})
	if err != nil {
		t.Fatalf("get pushed blobs: %v", err)
	}
	if len(blobs) != 2 || blobs[0] == nil || blobs[1] == nil {
		t.Fatalf("expected both pushed blobs, got %#v", blobs)
	}
	if string(blobs[0].Payload) != string(blobA.Payload) || string(blobs[1].Payload) != string(blobB.Payload) {
		t.Fatal("pushed blob payload mismatch")
	}

	if err := source.Push(context.Background(), blobB); err != nil {
		t.Fatalf("push duplicate blob B: %v", err)
	}
	assertCountEquals(t, source.db, `SELECT COUNT(*) FROM blobs`, nil, 2)
	assertCountEquals(t, source.db, `SELECT COUNT(*) FROM branches`, nil, 1)
}

func TestSyncSourceFilePushSplitsLeafAndDeletesOnlyObsoleteBranch(t *testing.T) {
	t.Parallel()

	dbPath := createTestSQLiteSourceDB(t)
	source, err := NewSyncSourceClient(fileURI(dbPath))
	if err != nil {
		t.Fatalf("new file source: %v", err)
	}
	defer func() { source.Stop() }()

	now := time.Now().UTC()
	blobA := mustBuildFileSyncBlob(t, proto.StreamID(0x01000000), uint32(now.Add(2*time.Hour).Unix()), []byte("payload-a"))
	blobB := mustBuildFileSyncBlob(t, proto.StreamID(0x02000000), uint32(now.Add(3*time.Hour).Unix()), []byte("payload-b"))
	blobA.ID = makeTestBlobID(0x41)
	blobB.ID = makeTestBlobID(0x42)

	if err := source.Push(context.Background(), blobA); err != nil {
		t.Fatalf("push blob A: %v", err)
	}
	oldRoot, err := source.GetMessageIndexRoot(context.Background())
	if err != nil {
		t.Fatalf("get old root: %v", err)
	}
	if oldRoot == nil || oldRoot.Branch == nil {
		t.Fatal("expected old branch root")
	}
	oldRootID := oldRoot.Hash()
	assertCountEquals(t, source.db, `SELECT COUNT(*) FROM branches`, nil, 1)

	if err := source.Push(context.Background(), blobB); err != nil {
		t.Fatalf("push blob B: %v", err)
	}

	assertCountEquals(t, source.db, `SELECT COUNT(*) FROM blobs`, nil, 2)
	assertCountEquals(t, source.db, `SELECT COUNT(*) FROM branches`, nil, 2)
	assertBranchCountByID(t, source.db, oldRootID, 0)

	root, err := source.GetMessageIndexRoot(context.Background())
	if err != nil {
		t.Fatalf("get new root: %v", err)
	}
	if root == nil || root.Branch == nil {
		t.Fatal("expected new branch root")
	}
	if root.Branch.Prefix != "" {
		t.Fatalf("root prefix = %q, want empty", root.Branch.Prefix)
	}
	splitBranchID := root.Branch.ChildrenIDs[4]
	if splitBranchID == nil {
		t.Fatal("expected root slot 4 to reference split branch")
	}

	splitNode, err := source.GetMessageIndexNode(context.Background(), *splitBranchID)
	if err != nil {
		t.Fatalf("get split branch: %v", err)
	}
	if splitNode == nil || splitNode.Branch == nil {
		t.Fatal("expected split branch")
	}
	if splitNode.Branch.Prefix != "4" {
		t.Fatalf("split branch prefix = %q, want 4", splitNode.Branch.Prefix)
	}
	if splitNode.Branch.ChildrenCount != 2 {
		t.Fatalf("split branch children count = %d, want 2", splitNode.Branch.ChildrenCount)
	}

	blobs, err := source.GetSyncBlobs(context.Background(), []proto.SyncBlobID{blobA.ID, blobB.ID})
	if err != nil {
		t.Fatalf("get pushed blobs: %v", err)
	}
	if len(blobs) != 2 || blobs[0] == nil || blobs[1] == nil {
		t.Fatalf("expected both pushed blobs, got %#v", blobs)
	}
}

func TestSyncSourceFileDeletesExpiredRowsOnCreate(t *testing.T) {
	t.Parallel()

	dbPath := createTestSQLiteSourceDB(t)
	db := openTestSQLite(t, dbPath)
	defer func() { _ = db.Close() }()

	now := time.Now().UTC().Unix()
	expiredBlob := makeTestBlobID(0x31)
	liveBlob := makeTestBlobID(0x32)

	expiredLeafID := proto.MessageIndexNode{Leaf: &proto.MessageIndexLeaf{SyncBlobID: expiredBlob, TTL: uint32(now - 10)}}.Hash()
	liveLeafID := proto.MessageIndexNode{Leaf: &proto.MessageIndexLeaf{SyncBlobID: liveBlob, TTL: uint32(now + 3600)}}.Hash()

	if _, err := db.Exec(
		`INSERT INTO blobs(blob_id, expires_at, leaf_node_id, blob) VALUES(?, ?, ?, ?);`,
		expiredBlob[:],
		now-10,
		expiredLeafID[:],
		[]byte("expired"),
	); err != nil {
		t.Fatalf("insert expired blob: %v", err)
	}
	if _, err := db.Exec(
		`INSERT INTO blobs(blob_id, expires_at, leaf_node_id, blob) VALUES(?, ?, ?, ?);`,
		liveBlob[:],
		now+3600,
		liveLeafID[:],
		[]byte("live"),
	); err != nil {
		t.Fatalf("insert live blob: %v", err)
	}

	emptyChildren := make([]byte, childrenHashesEncodedByteLength)
	if _, err := db.Exec(
		`INSERT INTO branches(branch_id, prefix, children_count, min_expires_at, max_expires_at, children_hashes) VALUES(?, ?, ?, ?, ?, ?);`,
		make([]byte, proto.MessageIndexNodeIDSize),
		"",
		0,
		0,
		now-1,
		emptyChildren,
	); err != nil {
		t.Fatalf("insert expired branch: %v", err)
	}
	if _, err := db.Exec(
		`INSERT INTO branches(branch_id, prefix, children_count, min_expires_at, max_expires_at, children_hashes) VALUES(?, ?, ?, ?, ?, ?);`,
		append([]byte{0x01}, make([]byte, proto.MessageIndexNodeIDSize-1)...),
		"",
		0,
		0,
		now+3600,
		emptyChildren,
	); err != nil {
		t.Fatalf("insert live branch: %v", err)
	}

	source, err := NewSyncSourceClient(fileURI(dbPath))
	if err != nil {
		t.Fatalf("new file source: %v", err)
	}
	defer func() { source.Stop() }()

	assertCountEquals(t, db, `SELECT COUNT(*) FROM blobs WHERE expires_at < ?`, now, 0)
	assertCountEquals(t, db, `SELECT COUNT(*) FROM branches WHERE max_expires_at < ?`, now, 0)
	assertCountEquals(t, db, `SELECT COUNT(*) FROM blobs`, nil, 1)
	assertCountEquals(t, db, `SELECT COUNT(*) FROM branches`, nil, 1)
}

func TestSyncSourceFileGetRootChoosesShortestPrefix(t *testing.T) {
	t.Parallel()

	dbPath := createTestSQLiteSourceDB(t)
	db := openTestSQLite(t, dbPath)
	defer func() { _ = db.Close() }()

	ttl := time.Now().Add(2 * time.Hour).Unix()
	blobIDA := makeTestBlobID(0x41)
	blobIDB := makeTestBlobID(0x42)
	leafIDA := proto.MessageIndexNode{Leaf: &proto.MessageIndexLeaf{SyncBlobID: blobIDA, TTL: uint32(ttl)}}.Hash()
	leafIDB := proto.MessageIndexNode{Leaf: &proto.MessageIndexLeaf{SyncBlobID: blobIDB, TTL: uint32(ttl)}}.Hash()
	childrenA := [messageIndexChildSlotCount]*proto.MessageIndexNodeID{}
	childrenB := [messageIndexChildSlotCount]*proto.MessageIndexNodeID{}
	childrenA[4] = &leafIDA
	childrenB[4] = &leafIDB
	branchA := proto.MessageIndexNode{Branch: &proto.MessageIndexBranch{
		Prefix:        "",
		ChildrenCount: 1,
		MinTTL:        uint32(ttl),
		MaxTTL:        uint32(ttl),
		ChildrenIDs:   childrenA,
	}}
	branchB := proto.MessageIndexNode{Branch: &proto.MessageIndexBranch{
		Prefix:        "",
		ChildrenCount: 1,
		MinTTL:        uint32(ttl),
		MaxTTL:        uint32(ttl),
		ChildrenIDs:   childrenB,
	}}
	branchIDA := branchA.Hash()
	branchIDB := branchB.Hash()

	if _, err := db.Exec(
		`INSERT INTO blobs(blob_id, expires_at, leaf_node_id, blob) VALUES(?, ?, ?, ?);`,
		blobIDA[:],
		ttl,
		leafIDA[:],
		[]byte("a"),
	); err != nil {
		t.Fatalf("insert blob A: %v", err)
	}
	if _, err := db.Exec(
		`INSERT INTO blobs(blob_id, expires_at, leaf_node_id, blob) VALUES(?, ?, ?, ?);`,
		blobIDB[:],
		ttl,
		leafIDB[:],
		[]byte("b"),
	); err != nil {
		t.Fatalf("insert blob B: %v", err)
	}
	if _, err := db.Exec(
		`INSERT INTO branches(branch_id, prefix, children_count, min_expires_at, max_expires_at, children_hashes) VALUES(?, ?, ?, ?, ?, ?);`,
		branchIDA[:],
		"4",
		1,
		ttl,
		ttl,
		mustEncodeChildrenHashes(t, childrenA),
	); err != nil {
		t.Fatalf("insert branch A: %v", err)
	}
	if _, err := db.Exec(
		`INSERT INTO branches(branch_id, prefix, children_count, min_expires_at, max_expires_at, children_hashes) VALUES(?, ?, ?, ?, ?, ?);`,
		branchIDB[:],
		"42",
		1,
		ttl,
		ttl,
		mustEncodeChildrenHashes(t, childrenB),
	); err != nil {
		t.Fatalf("insert branch B: %v", err)
	}

	source, err := NewSyncSourceClient(fileURI(dbPath))
	if err != nil {
		t.Fatalf("new file source: %v", err)
	}
	defer func() { source.Stop() }()

	root, err := source.GetMessageIndexRoot(context.Background())
	if err != nil {
		t.Fatalf("get root: %v", err)
	}
	if root == nil || root.Branch == nil {
		t.Fatal("expected branch root")
	}
	if got := root.Hash(); got != branchIDA {
		t.Fatalf("root hash = %s, want %s", got.Hex(), branchIDA.Hex())
	}
}

func TestSyncSourceFileRejectsInvalidUpstream(t *testing.T) {
	t.Parallel()

	testCases := []string{
		"",
		"http://example.com/sync.sqlite",
		"file://example.com/tmp/sync.sqlite",
		"file:///tmp/sync.sqlite?x=1",
		"file:///tmp/sync.sqlite%3Fmode%3Dmemory",
		"file:////server/share/sync.sqlite",
		"file://",
	}
	for _, raw := range testCases {
		t.Run(raw, func(t *testing.T) {
			_, err := NewSyncSourceClient(raw)
			if err == nil {
				t.Fatalf("expected error for %q", raw)
			}
		})
	}
}

func TestSyncSourceFileRejectsSymlink(t *testing.T) {
	t.Parallel()

	dbPath := createTestSQLiteSourceDB(t)
	linkPath := filepath.Join(t.TempDir(), "source-link.sqlite")
	if err := os.Symlink(dbPath, linkPath); err != nil {
		t.Fatalf("create symlink: %v", err)
	}

	_, err := NewSyncSourceClient(fileURI(linkPath))
	if err == nil {
		t.Fatal("expected symlink rejection")
	}
	if !strings.Contains(err.Error(), "must not be a symlink") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestSyncSourceFileRejectsNonSQLiteFile(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "not-sqlite.db")
	if err := os.WriteFile(path, []byte("not a sqlite database"), 0o600); err != nil {
		t.Fatalf("write test file: %v", err)
	}

	_, err := NewSyncSourceClient(fileURI(path))
	if err == nil {
		t.Fatal("expected non-sqlite file rejection")
	}
	if !strings.Contains(err.Error(), "not a sqlite3 database") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestSyncSourceFileInitializesSchemaForEmptyExistingFile(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "empty.sqlite")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("create empty file: %v", err)
	}

	source, err := NewSyncSourceClient(fileURI(path))
	if err != nil {
		t.Fatalf("new file source: %v", err)
	}
	defer func() { source.Stop() }()

	db := openTestSQLite(t, path)
	defer func() { _ = db.Close() }()
	assertTableExists(t, db, "blobs")
	assertTableExists(t, db, "branches")
}

func TestSyncSourceFileUsesMemoryJournal(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "sync-source.sqlite")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("create empty file: %v", err)
	}

	source, err := NewSyncSourceClient(fileURI(path))
	if err != nil {
		t.Fatalf("new file source: %v", err)
	}
	defer func() { source.Stop() }()

	var journalMode string
	if err := source.db.QueryRow(`PRAGMA journal_mode;`).Scan(&journalMode); err != nil {
		t.Fatalf("query journal mode: %v", err)
	}
	if journalMode != "memory" {
		t.Fatalf("journal mode = %q, want memory", journalMode)
	}

	var tempStore int
	if err := source.db.QueryRow(`PRAGMA temp_store;`).Scan(&tempStore); err != nil {
		t.Fatalf("query temp store: %v", err)
	}
	if tempStore != 2 {
		t.Fatalf("temp store = %d, want 2", tempStore)
	}
}

func TestSyncSourceFileInitializesMissingTables(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "partial.sqlite")
	db := openTestSQLite(t, path)
	if _, err := db.Exec(createBlobsTableSQL); err != nil {
		_ = db.Close()
		t.Fatalf("create blobs table: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close sqlite: %v", err)
	}

	source, err := NewSyncSourceClient(fileURI(path))
	if err != nil {
		t.Fatalf("new file source: %v", err)
	}
	defer func() { source.Stop() }()

	verifyDB := openTestSQLite(t, path)
	defer func() { _ = verifyDB.Close() }()
	assertTableExists(t, verifyDB, "blobs")
	assertTableExists(t, verifyDB, "branches")
}

func TestDecodeChildrenHashesRejectsInvalidLength(t *testing.T) {
	t.Parallel()

	_, err := decodeChildrenHashes([]byte{0x01})
	if err == nil {
		t.Fatal("expected decode error")
	}
}

func TestValidateOpenedSQLiteFileRejectsDifferentFile(t *testing.T) {
	t.Parallel()

	mainPath := filepath.Join(t.TempDir(), "main.sqlite")
	mainDB := openTestSQLite(t, mainPath)
	defer func() { _ = mainDB.Close() }()

	otherPath := filepath.Join(t.TempDir(), "other.sqlite")
	otherDB := openTestSQLite(t, otherPath)
	if _, err := otherDB.Exec(`CREATE TABLE IF NOT EXISTS t(v INTEGER);`); err != nil {
		_ = otherDB.Close()
		t.Fatalf("initialize other db: %v", err)
	}
	if err := otherDB.Close(); err != nil {
		t.Fatalf("close other db: %v", err)
	}
	otherInfo, err := os.Stat(otherPath)
	if err != nil {
		t.Fatalf("stat other db: %v", err)
	}

	if err := validateOpenedSQLiteFile(context.Background(), mainDB, otherInfo); err == nil {
		t.Fatal("expected mismatch error")
	}
}

func createTestSQLiteSourceDB(t *testing.T) string {
	t.Helper()

	dbPath := filepath.Join(t.TempDir(), "sync-source.sqlite")
	db := openTestSQLite(t, dbPath)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(createBlobsTableSQL); err != nil {
		t.Fatalf("create blobs table: %v", err)
	}
	if _, err := db.Exec(createBranchesTableSQL); err != nil {
		t.Fatalf("create branches table: %v", err)
	}
	return dbPath
}

func openTestSQLite(t *testing.T, path string) *sql.DB {
	t.Helper()

	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	return db
}

func makeTestBlobID(seed byte) proto.SyncBlobID {
	var id proto.SyncBlobID
	for i := range len(id) {
		id[i] = seed + byte(i)
	}
	return id
}

func mustBuildFileSyncBlob(t *testing.T, streamID proto.StreamID, expiresAt uint32, payload []byte) proto.SyncBlob {
	t.Helper()

	encryptedPayload, err := (proto.EncryptedMessage{
		Version:      proto.EncryptedMessageVersionV1,
		TTL:          3600,
		ExpiresTime:  expiresAt,
		StreamNumber: streamID,
		Payload:      payload,
	}).MarshalCBOR()
	if err != nil {
		t.Fatalf("marshal encrypted message: %v", err)
	}

	blobPayload, err := (proto.PowEnvelope{
		Version:   proto.PowEnvelopeVersionV1,
		Algorithm: proto.PowAlgorithmVDFRSA,
		Object:    encryptedPayload,
	}).MarshalCBOR()
	if err != nil {
		t.Fatalf("marshal pow envelope: %v", err)
	}

	return proto.SyncBlob{
		ID:      proto.DeriveSyncBlobID(streamID, blobPayload),
		Payload: blobPayload,
	}
}

func mustEncodeChildrenHashes(t *testing.T, children [16]*proto.MessageIndexNodeID) []byte {
	t.Helper()

	out := make([]byte, childrenHashesEncodedByteLength)
	for i, childID := range children {
		if childID == nil {
			continue
		}
		copy(out[i*proto.MessageIndexNodeIDSize:(i+1)*proto.MessageIndexNodeIDSize], childID[:])
	}
	return out
}

func fileURI(path string) string {
	return (&url.URL{Scheme: "file", Path: path}).String()
}

func assertCountEquals(t *testing.T, db *sql.DB, query string, arg any, want int) {
	t.Helper()

	var (
		got int
		err error
	)
	if arg == nil {
		err = db.QueryRow(query).Scan(&got)
	} else {
		err = db.QueryRow(query, arg).Scan(&got)
	}
	if err != nil {
		t.Fatalf("count query failed: %v", err)
	}
	if got != want {
		t.Fatalf("count = %d, want %d", got, want)
	}
}

func assertBranchCountByID(t *testing.T, db *sql.DB, id proto.MessageIndexNodeID, want int) {
	t.Helper()

	var got int
	if err := db.QueryRow(`SELECT COUNT(*) FROM branches WHERE branch_id = ?;`, id[:]).Scan(&got); err != nil {
		t.Fatalf("count branch %s: %v", id.Hex(), err)
	}
	if got != want {
		t.Fatalf("branch %s count = %d, want %d", id.Hex(), got, want)
	}
}

func assertTableExists(t *testing.T, db *sql.DB, tableName string) {
	t.Helper()

	var exists int
	if err := db.QueryRow(
		`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name = ?;`,
		tableName,
	).Scan(&exists); err != nil {
		t.Fatalf("check table %s existence: %v", tableName, err)
	}
	if exists != 1 {
		t.Fatalf("table %s exists=%d, want 1", tableName, exists)
	}
}

func TestSyncSourceFileReturnsMissingNodeForUnknownID(t *testing.T) {
	t.Parallel()

	dbPath := createTestSQLiteSourceDB(t)
	source, err := NewSyncSourceClient(fileURI(dbPath))
	if err != nil {
		t.Fatalf("new file source: %v", err)
	}
	defer func() { source.Stop() }()

	node, err := source.GetMessageIndexNode(context.Background(), proto.MessageIndexNodeID{0xaa})
	if err != nil {
		t.Fatalf("get node: %v", err)
	}
	if node != nil {
		t.Fatal("expected nil node")
	}
}
