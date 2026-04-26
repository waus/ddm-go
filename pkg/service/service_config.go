package service

import (
	"context"
	"fmt"
	"time"

	configpkg "github.com/waus/ddm-go/pkg/config"
	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
)

func (a *App) loadActiveConfigCore(ctx context.Context, now time.Time) (proto.ConfigV1Core, error) {
	record, err := a.storage.GetActiveConfigRecord(ctx, now.UTC())
	if err != nil {
		return proto.ConfigV1Core{}, err
	}
	if record == nil {
		return proto.ConfigV1Core{}, fmt.Errorf("active config record not found in storage")
	}
	active, err := configpkg.ResolveRuntime(toConfigRecord(record.Record))
	if err != nil {
		return proto.ConfigV1Core{}, fmt.Errorf("resolve active config seqno %d: %w", record.SeqNo, err)
	}
	return active.ConfigV1Core, nil
}

func (a *App) currentSyncRuntime() proto.ConfigRuntime {
	return proto.ConfigRuntime{
		Version:      configpkg.RecordVersionV1,
		ConfigV1Core: a.activeConfig,
	}
}

func toConfigRecord(record model.ConfigRecord) proto.ConfigRecord {
	return proto.ConfigRecord{
		Version: record.Version,
		Payload: append([]byte(nil), record.Payload...),
	}
}
