package main

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/waus/ddm-go/pkg/encryption"
	"github.com/waus/ddm-go/pkg/proto"
	syncsourcehttp "github.com/waus/ddm-go/pkg/syncengine/transports/http"

	"github.com/fxamacker/cbor/v2"
)

type fixtureManifest struct {
	Generator  string            `json:"generator"`
	Schema     string            `json:"schema"`
	Generated  string            `json:"generated_utc"`
	Files      map[string]string `json:"files_sha256_hex"`
	FixtureDoc string            `json:"fixture_doc"`
}

type rpcRequestFixture struct {
	_          struct{} `cbor:",toarray"`
	Method     uint8
	SyncBlobID [][]byte
	NodeID     []byte
	BlobID     []byte
	Blob       []byte
}

type rpcResponseFixture struct {
	_        struct{} `cbor:",toarray"`
	Status   uint8
	Error    string
	Peers    []string
	Configs  []rpcConfigRecordFixture
	Blobs    []rpcBlobResultFixture
	Node     *rpcMessageIndexNodeFixture
	Coverage []string
}

type rpcConfigRecordFixture struct {
	_       struct{} `cbor:",toarray"`
	Version uint8
	Payload []byte
}

type rpcBlobResultFixture struct {
	_       struct{} `cbor:",toarray"`
	ID      []byte
	Payload []byte
}

type rpcMessageIndexNodeFixture struct {
	_      struct{}                      `cbor:",toarray"`
	Leaf   *rpcMessageIndexLeafFixture   `cbor:"1,omitempty"`
	Branch *rpcMessageIndexBranchFixture `cbor:"2,omitempty"`
}

type rpcMessageIndexLeafFixture struct {
	_          struct{} `cbor:",toarray"`
	SyncBlobID []byte
	TTL        uint32
}

type rpcMessageIndexBranchFixture struct {
	_             struct{} `cbor:",toarray"`
	Prefix        string
	ChildrenCount uint32
	MinTTL        uint32
	MaxTTL        uint32
	ChildrenIDs   [][]byte
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "generate fixtures: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	if err := os.MkdirAll(fixtureDir, 0o755); err != nil {
		return fmt.Errorf("create fixture dir: %w", err)
	}

	senderPrivateKey := ed25519.NewKeyFromSeed(senderSeed[:])
	senderPublicKey := senderPrivateKey.Public().(ed25519.PublicKey)
	adminPrivateKey := ed25519.NewKeyFromSeed(adminSeed[:])
	adminPublicKey := adminPrivateKey.Public().(ed25519.PublicKey)

	address, err := proto.NewAddressV1(senderPublicKey, proto.AddressPolicyAckExpected)
	if err != nil {
		return fmt.Errorf("build address fixture: %w", err)
	}

	var modulus [proto.PowModulusSize]byte
	if err := decodeFixedHex(modulus[:], powModulusHex, "pow modulus"); err != nil {
		return err
	}

	configCore := proto.ConfigV1Core{
		SeqNo:           7,
		ActiveFrom:      time.Unix(1735689600, 0).UTC(),
		PowBaseTarget:   1000,
		PowScaleDivisor: 7373,
		PowModulus:      modulus,
	}
	configPayload, err := proto.BuildConfigV1Payload(configCore, adminPrivateKey)
	if err != nil {
		return fmt.Errorf("build config payload fixture: %w", err)
	}
	configRecord, err := proto.BuildConfigRecord(proto.ConfigRecordVersionV1, configPayload.SignedPayload)
	if err != nil {
		return fmt.Errorf("build config record fixture: %w", err)
	}

	plaintext := proto.UnencryptedMessageData{
		Magic:       proto.UnencryptedMessageMagic,
		Version:     proto.UnencryptedMessageVersionV1,
		MessageID:   messageID,
		Sender:      address,
		MessageType: proto.MessageTypePlain,
		Message:     []byte("hello from go fixture v1"),
		AckData:     nil,
	}
	if err := plaintext.Sign(senderPrivateKey); err != nil {
		return fmt.Errorf("sign plaintext fixture: %w", err)
	}
	plaintextCBOR, err := plaintext.MarshalCBOR()
	if err != nil {
		return fmt.Errorf("marshal plaintext fixture: %w", err)
	}

	ageCiphertext := mustDecodeHex(ageCiphertextHex)
	roundTripPlaintext, err := encryption.DecryptWithPrivateKey(senderPrivateKey, ageCiphertext)
	if err != nil {
		return fmt.Errorf("decrypt fixed age ciphertext fixture: %w", err)
	}
	if string(roundTripPlaintext) != string(agePlaintext) {
		return fmt.Errorf("fixed age ciphertext plaintext mismatch: got %q", string(roundTripPlaintext))
	}

	encrypted := proto.EncryptedMessage{
		Version:      proto.EncryptedMessageVersionV1,
		TTL:          7200,
		ExpiresTime:  1735696800,
		StreamNumber: address.StreamID(),
		Payload:      append([]byte(nil), ageCiphertext...),
	}
	encryptedCBOR, err := encrypted.MarshalCBOR()
	if err != nil {
		return fmt.Errorf("marshal encrypted fixture: %w", err)
	}

	var y [proto.PowProofComponentSize]byte
	var pi [proto.PowProofComponentSize]byte
	for i := range y {
		y[i] = byte((i + 1) % 251)
		pi[i] = byte((i + 17) % 251)
	}
	envelope := proto.PowEnvelope{
		Version:   proto.PowEnvelopeVersionV1,
		Algorithm: proto.PowAlgorithmVDFRSA,
		Y:         y,
		Pi:        pi,
		Object:    append([]byte(nil), encryptedCBOR...),
	}
	envelopeCBOR, err := envelope.MarshalCBOR()
	if err != nil {
		return fmt.Errorf("marshal pow envelope fixture: %w", err)
	}

	syncBlobID := proto.DeriveSyncBlobID(encrypted.StreamNumber, envelopeCBOR)

	leafNode := proto.MessageIndexNode{
		Leaf: &proto.MessageIndexLeaf{
			SyncBlobID: syncBlobID,
			TTL:        encrypted.TTL,
		},
	}
	leafNodeCBOR := leafNode.MarshalBinary()
	leafNodeID := leafNode.Hash()

	otherChildID := proto.MessageIndexNodeID(sha256.Sum256([]byte("go-fixture-branch-child-2")))
	var branchChildren [16]*proto.MessageIndexNodeID
	leafNodeIDCopy := leafNodeID
	otherChildIDCopy := otherChildID
	branchChildren[3] = &leafNodeIDCopy
	branchChildren[11] = &otherChildIDCopy
	branchNode := proto.MessageIndexNode{
		Branch: &proto.MessageIndexBranch{
			Prefix:        "a3",
			ChildrenCount: 2,
			MinTTL:        encrypted.TTL,
			MaxTTL:        encrypted.TTL + 600,
			ChildrenIDs:   branchChildren,
		},
	}
	branchNodeCBOR := branchNode.MarshalBinary()
	branchNodeID := branchNode.Hash()

	httpConfigsJSON, err := json.MarshalIndent(syncsourcehttp.ConfigsResponse{
		Configs: []string{hex.EncodeToString(configRecord.Bytes())},
	}, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal http configs json fixture: %w", err)
	}
	httpLookupJSON, err := json.MarshalIndent(syncsourcehttp.BlobLookupResponse{
		Results: []syncsourcehttp.BlobLookupResult{
			{ID: syncBlobID.Hex(), Payload: stringPtr(hex.EncodeToString(envelopeCBOR))},
			{ID: stringsRepeatHex("ab", proto.SyncBlobIDSize), Payload: nil},
		},
	}, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal http lookup json fixture: %w", err)
	}
	httpRootNode, err := messageIndexNodeToHTTPFixture(branchNode)
	if err != nil {
		return fmt.Errorf("convert http root node fixture: %w", err)
	}
	httpRootJSON, err := json.MarshalIndent(syncsourcehttp.RootResponse{
		Root: &httpRootNode,
	}, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal http root json fixture: %w", err)
	}
	httpNode, err := messageIndexNodeToHTTPFixture(leafNode)
	if err != nil {
		return fmt.Errorf("convert http node fixture: %w", err)
	}
	httpNodeJSON, err := json.MarshalIndent(syncsourcehttp.NodeResponse{
		Node: &httpNode,
	}, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal http node json fixture: %w", err)
	}

	rpcEncMode, err := cbor.CanonicalEncOptions().EncMode()
	if err != nil {
		return fmt.Errorf("create rpc cbor mode: %w", err)
	}
	getSyncBlobsRequest := rpcRequestFixture{
		Method:     2,
		SyncBlobID: [][]byte{syncBlobID.Bytes()},
	}
	getSyncBlobsRequestFrame, err := marshalRPCFrameFixture(rpcEncMode, getSyncBlobsRequest)
	if err != nil {
		return fmt.Errorf("marshal p2p get_sync_blobs request fixture: %w", err)
	}
	getSyncBlobsResponse := rpcResponseFixture{
		Status: 0,
		Blobs: []rpcBlobResultFixture{{
			ID:      syncBlobID.Bytes(),
			Payload: append([]byte(nil), envelopeCBOR...),
		}},
	}
	getSyncBlobsResponseFrame, err := marshalRPCFrameFixture(rpcEncMode, getSyncBlobsResponse)
	if err != nil {
		return fmt.Errorf("marshal p2p get_sync_blobs response fixture: %w", err)
	}

	getNodeRequest := rpcRequestFixture{
		Method: 4,
		NodeID: leafNodeID.Bytes(),
	}
	getNodeRequestFrame, err := marshalRPCFrameFixture(rpcEncMode, getNodeRequest)
	if err != nil {
		return fmt.Errorf("marshal p2p get_node request fixture: %w", err)
	}
	getNodeResponse := rpcResponseFixture{
		Status: 0,
		Node: &rpcMessageIndexNodeFixture{
			Leaf: &rpcMessageIndexLeafFixture{
				SyncBlobID: syncBlobID.Bytes(),
				TTL:        encrypted.TTL,
			},
		},
	}
	getNodeResponseFrame, err := marshalRPCFrameFixture(rpcEncMode, getNodeResponse)
	if err != nil {
		return fmt.Errorf("marshal p2p get_node response fixture: %w", err)
	}

	manifest := fixtureManifest{
		Generator:  "go/cmd/gen-golden-fixtures",
		Schema:     "go-v1-foundation",
		Generated:  time.Now().UTC().Format(time.RFC3339),
		Files:      map[string]string{},
		FixtureDoc: "ddm_proto_dart/test/fixtures/go_v1/README.md",
	}

	files := map[string][]byte{
		"address.cbor":                      address.Serialize(),
		"config_record.json":                mustJSON(configRecordFixtureJSON(address, configRecord, configPayload, adminPublicKey)),
		"plaintext_message.cbor":            plaintextCBOR,
		"encrypted_message.cbor":            encryptedCBOR,
		"pow_envelope.cbor":                 envelopeCBOR,
		"sync_blob.json":                    mustJSON(syncBlobFixtureJSON(syncBlobID, envelopeCBOR, encrypted)),
		"message_index_leaf.cbor":           leafNodeCBOR,
		"message_index_branch.cbor":         branchNodeCBOR,
		"http_sync_configs.json":            append(httpConfigsJSON, '\n'),
		"http_sync_lookup.json":             append(httpLookupJSON, '\n'),
		"http_sync_root.json":               append(httpRootJSON, '\n'),
		"http_sync_node.json":               append(httpNodeJSON, '\n'),
		"p2p_get_sync_blobs_request.frame":  getSyncBlobsRequestFrame,
		"p2p_get_sync_blobs_response.frame": getSyncBlobsResponseFrame,
		"p2p_get_node_request.frame":        getNodeRequestFrame,
		"p2p_get_node_response.frame":       getNodeResponseFrame,
		"message_index_ids.json":            mustJSON(messageIndexIDsFixtureJSON(leafNodeID, branchNodeID, otherChildID)),
		"compat_inputs.json":                mustJSON(compatInputsFixtureJSON(senderPublicKey, senderPrivateKey, ageCiphertext)),
	}

	for name, data := range files {
		target := filepath.Join(fixtureDir, name)
		if err := os.WriteFile(target, data, 0o644); err != nil {
			return fmt.Errorf("write fixture file %s: %w", name, err)
		}
		sum := sha256.Sum256(data)
		manifest.Files[name] = hex.EncodeToString(sum[:])
	}

	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal fixture manifest: %w", err)
	}
	if err := os.WriteFile(filepath.Join(fixtureDir, "manifest.json"), append(manifestBytes, '\n'), 0o644); err != nil {
		return fmt.Errorf("write manifest fixture: %w", err)
	}

	fmt.Printf("generated fixtures in %s\n", fixtureDir)
	fmt.Printf("stream_id=%s sync_blob_id=%s leaf_node_id=%s branch_node_id=%s\n", encrypted.StreamNumber.Hex(), syncBlobID.Hex(), leafNodeID.Hex(), branchNodeID.Hex())
	return nil
}

func marshalRPCFrameFixture(enc cbor.EncMode, value any) ([]byte, error) {
	payload, err := enc.Marshal(value)
	if err != nil {
		return nil, err
	}
	frame := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(payload)))
	copy(frame[4:], payload)
	return frame, nil
}

func messageIndexNodeToHTTPFixture(node proto.MessageIndexNode) (syncsourcehttp.MessageIndexNodeResponse, error) {
	hash := node.Hash()
	out := syncsourcehttp.MessageIndexNodeResponse{
		Hash: hash.Hex(),
	}
	if node.Leaf != nil {
		out.Leaf = &syncsourcehttp.MessageIndexLeafResponse{
			SyncBlobID: node.Leaf.SyncBlobID.Hex(),
			TTL:        node.Leaf.TTL,
		}
		return out, nil
	}
	if node.Branch == nil {
		return syncsourcehttp.MessageIndexNodeResponse{}, fmt.Errorf("message index node must contain exactly one variant")
	}
	childrenIDs := make([]*string, len(node.Branch.ChildrenIDs))
	for i, childID := range node.Branch.ChildrenIDs {
		if childID == nil {
			continue
		}
		value := childID.Hex()
		childrenIDs[i] = &value
	}
	out.Branch = &syncsourcehttp.MessageIndexBranchResponse{
		Prefix:        node.Branch.Prefix,
		ChildrenCount: node.Branch.ChildrenCount,
		MinTTL:        node.Branch.MinTTL,
		MaxTTL:        node.Branch.MaxTTL,
		ChildrenIDs:   childrenIDs,
	}
	return out, nil
}

func configRecordFixtureJSON(address proto.Address, record proto.ConfigRecord, payload proto.ConfigV1Payload, adminPublicKey ed25519.PublicKey) map[string]any {
	return map[string]any{
		"version":              proto.ConfigRecordVersionV1,
		"record_hex":           hex.EncodeToString(record.Bytes()),
		"payload_hex":          hex.EncodeToString(payload.SignedPayload),
		"seq_no":               payload.SeqNo,
		"active_from_unix":     payload.ActiveFrom.Unix(),
		"pow_base_target":      payload.PowBaseTarget,
		"pow_scale_divisor":    payload.PowScaleDivisor,
		"pow_modulus_hex":      hex.EncodeToString(payload.PowModulus[:]),
		"admin_public_key_hex": hex.EncodeToString(adminPublicKey),
		"sender_address":       address.String(),
	}
}

func syncBlobFixtureJSON(syncBlobID proto.SyncBlobID, payload []byte, encrypted proto.EncryptedMessage) map[string]any {
	return map[string]any{
		"id_hex":            syncBlobID.Hex(),
		"payload_hex":       hex.EncodeToString(payload),
		"stream_id_hex":     encrypted.StreamNumber.Hex(),
		"ttl_seconds":       encrypted.TTL,
		"expires_time_unix": encrypted.ExpiresTime,
	}
}

func messageIndexIDsFixtureJSON(leafID proto.MessageIndexNodeID, branchID proto.MessageIndexNodeID, otherChildID proto.MessageIndexNodeID) map[string]any {
	return map[string]any{
		"leaf_id_hex":            leafID.Hex(),
		"branch_id_hex":          branchID.Hex(),
		"branch_other_child_hex": otherChildID.Hex(),
	}
}

func compatInputsFixtureJSON(senderPublicKey ed25519.PublicKey, senderPrivateKey ed25519.PrivateKey, ageCiphertext []byte) map[string]any {
	return map[string]any{
		"sender_public_key_hex":  hex.EncodeToString(senderPublicKey),
		"sender_private_key_hex": hex.EncodeToString(senderPrivateKey),
		"age_ciphertext_hex":     hex.EncodeToString(ageCiphertext),
		"age_plaintext_utf8":     string(agePlaintext),
	}
}

func mustDecodeHex(value string) []byte {
	raw, err := hex.DecodeString(value)
	if err != nil {
		panic(err)
	}
	return raw
}

func decodeFixedHex(dst []byte, value string, label string) error {
	raw, err := hex.DecodeString(value)
	if err != nil {
		return fmt.Errorf("decode %s: %w", label, err)
	}
	if len(raw) != len(dst) {
		return fmt.Errorf("%s length mismatch: got %d want %d", label, len(raw), len(dst))
	}
	copy(dst, raw)
	return nil
}

func mustJSON(value any) []byte {
	out, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		panic(err)
	}
	return append(out, '\n')
}

func stringPtr(value string) *string {
	return &value
}

func stringsRepeatHex(unit string, count int) string {
	raw := make([]byte, count)
	unitBytes := mustDecodeHex(unit)
	for i := range raw {
		raw[i] = unitBytes[i%len(unitBytes)]
	}
	return hex.EncodeToString(raw)
}
