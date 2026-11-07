package syncengine

import (
	"context"
	"path/filepath"
	"testing"

	configpkg "github.com/waus/ddm-go/pkg/config"
	"github.com/waus/ddm-go/pkg/db"
	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
)

type testApp struct {
	storage *db.Storage
	configs *configpkg.ConfigManager
	Worker  *Worker
}

func newTestService(t *testing.T) *testApp {
	t.Helper()

	storage, err := db.OpenStorage(filepath.Join(t.TempDir(), db.FileName))
	if err != nil {
		t.Fatalf("open test storage: %v", err)
	}
	ctx := context.Background()
	configs, err := configpkg.NewConfigManager(ctx, storage)
	if err != nil {
		_ = storage.Close()
		t.Fatalf("new config manager: %v", err)
	}
	worker, err := NewWorker(
		storage,
		configs,
		func(context.Context, proto.EncryptedMessage) error { return nil },
		func(payload []byte) (proto.SyncBlobID, proto.EncryptedMessage, error) {
			encrypted, err := proto.ParseBlob(payload)
			if err != nil {
				return proto.SyncBlobID{}, proto.EncryptedMessage{}, err
			}
			at, err := proto.BlobCreatedAtUnix(encrypted)
			if err != nil {
				return proto.SyncBlobID{}, proto.EncryptedMessage{}, err
			}
			cfg, err := configs.ConfigAtUnix(int64(at))
			if err != nil {
				return proto.SyncBlobID{}, proto.EncryptedMessage{}, err
			}
			return proto.ParseAndValidateBlob(payload, cfg)
		},
		NewShardPolicy(TargetShardLeaves, nil),
	)
	if err != nil {
		_ = storage.Close()
		t.Fatalf("new sync worker: %v", err)
	}
	return &testApp{
		storage: storage,
		configs: configs,
		Worker:  worker,
	}
}

func (a *testApp) Close() error {
	a.Worker.Stop()
	return a.storage.Close()
}

func makeTestSyncBlob(t *testing.T, streamID proto.StreamID, expiresAt uint32) model.SyncBlob {
	t.Helper()

	encryptedPayload, err := (proto.EncryptedMessage{
		Version:      proto.EncryptedMessageVersionV1,
		TTL:          3600,
		ExpiresTime:  expiresAt,
		StreamNumber: streamID,
		Payload:      []byte("test-payload"),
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

	return model.SyncBlob{
		BlobID:    proto.DeriveSyncBlobID(streamID, blobPayload),
		Blob:      blobPayload,
		Source:    model.SyncBlobSourceLocal,
		ExpiresAt: expiresAt,
	}
}
