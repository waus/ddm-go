package service

import (
	"github.com/waus/ddm-go/pkg/proto"
)

func (a *App) validateSyncBlob(blobPayload []byte) (proto.SyncBlobID, proto.EncryptedMessage, error) {
	encrypted, err := proto.ParseBlob(blobPayload)
	if err != nil {
		return proto.SyncBlobID{}, proto.EncryptedMessage{}, err
	}
	configTime, err := proto.BlobCreatedAtUnix(encrypted)
	if err != nil {
		return proto.SyncBlobID{}, proto.EncryptedMessage{}, err
	}
	config, err := a.configs.ConfigAtUnix(int64(configTime))
	if err != nil {
		return proto.SyncBlobID{}, proto.EncryptedMessage{}, err
	}
	return proto.ParseAndValidateBlobAtUnix(blobPayload, config, configTime)
}
