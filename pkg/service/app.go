package service

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	configpkg "github.com/waus/ddm-go/pkg/config"
	"github.com/waus/ddm-go/pkg/db"
	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/pow"
	"github.com/waus/ddm-go/pkg/proto"
	"github.com/waus/ddm-go/pkg/syncengine"
	filesource "github.com/waus/ddm-go/pkg/syncengine/transports/file"
	httpsource "github.com/waus/ddm-go/pkg/syncengine/transports/http"

	"github.com/google/uuid"
)

type Mailbox string

type AccountOverview struct {
	Account     model.Account
	InboxCount  int
	OutboxCount int
}

type Status struct {
	PoW                 pow.Status
	ActiveServers       []string
	TotalSyncedMessages int
	ActivePeers         int
	AllKnownPeers       int
}

// App is the high-level API used by the CLI and TUI.
type App struct {
	storage        *db.Storage
	accountManager *accountManager
	syncWorker     *syncengine.Worker
	cancel         context.CancelFunc
	powWorker      *pow.PowWorker
	outboxQueue    chan uuid.UUID
	publishMu      sync.Mutex
	configs        *configpkg.ConfigManager
}

// NewApp opens storage in the given workdir and ensures schema exists.
func NewApp(workdir string) (*App, error) {
	if strings.TrimSpace(workdir) == "" {
		return nil, fmt.Errorf("workdir must not be empty")
	}
	clean := filepath.Clean(workdir)
	if err := os.MkdirAll(clean, 0o700); err != nil {
		return nil, fmt.Errorf("create workdir: %w", err)
	}
	if err := os.Chmod(clean, 0o700); err != nil {
		return nil, fmt.Errorf("secure workdir permissions: %w", err)
	}
	dbPath := filepath.Join(clean, db.FileName)
	storage, err := db.OpenStorage(dbPath)
	if err != nil {
		return nil, err
	}
	service := &App{
		storage:     storage,
		powWorker:   pow.NewPowWorker(),
		outboxQueue: make(chan uuid.UUID, outboxQueueSize),
	}
	ctx, cancel := context.WithCancel(context.Background())
	service.cancel = cancel
	configs, err := configpkg.NewConfigManager(ctx, storage)
	if err != nil {
		_ = storage.Close()
		return nil, err
	}
	if _, err := configs.ConfigAtUnix(time.Now().UTC().Unix()); err != nil {
		_ = storage.Close()
		return nil, err
	}
	service.configs = configs
	accounts, err := newAccountManager(ctx, storage)
	if err != nil {
		_ = storage.Close()
		return nil, err
	}
	service.accountManager = accounts
	service.syncWorker, err = syncengine.NewWorker(storage, configs, service.processImportedEncryptedMessage, service.validateSyncBlob, syncengine.NewShardPolicy(syncengine.TargetShardLeaves, func(ctx context.Context) ([]proto.StreamID, error) {
		accounts, err := storage.ListAccounts(ctx)
		if err != nil {
			return nil, err
		}
		streams := make([]proto.StreamID, 0, len(accounts))
		for _, a := range accounts {
			streams = append(streams, a.StreamID)
		}
		return streams, nil
	}))
	if err != nil {
		_ = storage.Close()
		return nil, err
	}
	for _, transport := range []model.Transport{filesource.Transport{}, httpsource.Transport{}} {
		if err := service.syncWorker.RegisterTransport(ctx, transport); err != nil {
			service.syncWorker.Stop()
			cancel()
			_ = storage.Close()
			return nil, err
		}
	}
	go service.runOutboxWorker(ctx) //nolint
	go service.runReliableDeliveryRetryWorker(ctx)
	return service, nil
}

func (a *App) AddSource(ctx context.Context, raw string) error {
	return a.syncWorker.AddSource(ctx, raw)
}

func (a *App) Close() error {
	a.stop()
	a.syncWorker.Stop()
	return a.storage.Close()
}

func (a *App) stop() {
	if a.cancel == nil {
		return
	}
	a.cancel()
	time.Sleep(100 * time.Millisecond)
}

func (a *App) Status() Status {
	now := time.Now().UTC()
	return Status{
		PoW:                 a.powWorker.Status(),
		ActiveServers:       a.syncWorker.ActiveServerProtocols(),
		TotalSyncedMessages: a.syncWorker.TotalSyncedMessages(),
		ActivePeers:         a.syncWorker.OnlinePeerCountSince(now.Add(-statusActivePeerWindow)),
		AllKnownPeers:       a.syncWorker.OnlinePeerCountSince(now.Add(-statusKnownPeerWindow)),
	}
}
