package service

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/waus/ddm-go/pkg/db"
	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/pow"
	"github.com/waus/ddm-go/pkg/proto"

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
	storage      *db.Storage
	syncWorker   *syncWorker
	cancel       context.CancelFunc
	powWorker    *pow.PowWorker
	outboxQueue  chan uuid.UUID
	activeConfig proto.ConfigV1Core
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
	activeConfig, err := service.loadActiveConfigCore(ctx, time.Now().UTC())
	if err != nil {
		_ = storage.Close()
		return nil, err
	}
	service.activeConfig = activeConfig
	service.syncWorker, err = newSyncSourceWorker(storage, service.processImportedEncryptedMessage, service.currentSyncRuntime)
	if err != nil {
		_ = storage.Close()
		return nil, err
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
		ActiveServers:       a.syncWorker.activeServerProtocols(),
		TotalSyncedMessages: a.syncWorker.totalSyncedMessages(),
		ActivePeers:         a.syncWorker.onlinePeerCountSince(now.Add(-statusActivePeerWindow)),
		AllKnownPeers:       a.syncWorker.onlinePeerCountSince(now.Add(-statusKnownPeerWindow)),
	}
}
