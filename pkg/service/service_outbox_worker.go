package service

import (
	"context"
	"log/slog"
	"time"

	"github.com/waus/ddm-go/pkg/model"
)

func (a *App) runOutboxWorker(ctx context.Context) error {
	logger := slog.With("component", "outbox_worker")
	logger.Info("outbox_worker started")
	defer logger.Info("outbox_worker stopped")
	messages, err := a.storage.ListMessagesByState(ctx, model.MessageStateCreated)
	if err != nil {
		return err
	}
	for _, message := range messages {
		select {
		case a.outboxQueue <- message.ID:
		default:
			slog.Warn("outbox_worker queue is full, dropping message")
		}
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case messageID := <-a.outboxQueue:
			if err := a.processOutboxMessage(ctx, messageID); err != nil {
				logger.Error("queued outbox message processing failed", "message_id", messageID.String(), "error", err)
			}
		}
	}
}

func (a *App) runReliableDeliveryRetryWorker(ctx context.Context) {
	logger := slog.With("component", "reliable_delivery_retry_worker")
	logger.Info("reliable_delivery_retry_worker started")
	defer logger.Info("reliable_delivery_retry_worker stopped")

	startup := time.NewTimer(reliableRetryStartup)
	defer startup.Stop()
	select {
	case <-ctx.Done():
		return
	case <-startup.C:
	}

	ticker := time.NewTicker(reliableRetryInterval)
	defer ticker.Stop()
	for {
		a.retryExpiredReliableDelivery(ctx, time.Now().UTC(), logger)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (a *App) StartNoiseGenerator(ctx context.Context) {
	go a.runNoiseGeneratorWorker(ctx)
}

func (a *App) runNoiseGeneratorWorker(ctx context.Context) {
	logger := slog.With("component", "noise_generator")
	logger.Info("noise_generator started", "interval", noiseGeneratorInterval)
	defer logger.Info("noise_generator stopped")

	ticker := time.NewTicker(noiseGeneratorInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := a.PublishEphemeralRandomMessage(ctx); err != nil {
				logger.Error("noise blob publish failed", "error", err)
			}
		}
	}
}

func (a *App) retryExpiredReliableDelivery(ctx context.Context, now time.Time, logger *slog.Logger) {
	messages, err := a.storage.ListExpiredReliablePowSyncedMessages(ctx, now)
	if err != nil {
		logger.Error("expired reliable delivery query failed", "error", err)
		return
	}
	for _, message := range messages {
		if err := a.retryReliableDeliveryMessage(ctx, message); err != nil {
			logger.Error(
				"expired reliable delivery retry failed",
				"message_id",
				message.ID.String(),
				"error",
				err,
			)
		}
	}
}
