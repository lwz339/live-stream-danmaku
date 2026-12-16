package consumer

import (
	"context"

	"encoding/json"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/IBM/sarama"
	"github.com/charlesAcmen/livestream-danmaku/internal/model"
	"go.uber.org/zap"
)

const (
	FlushInterval   = 2 * time.Second
	BackoffDuration = 500 * time.Millisecond
	MaxBackoff      = 10 * time.Second
	WriteTimeout    = 10 * time.Second
)

type MessageStore interface {
	PersistBatch(context.Context, []*model.DanmakuMessage) error
}

// All mutable batching state belongs to ConsumeClaim, never to the shared handler.
type DanmakuHandler struct {
	repo          MessageStore
	batchSize     int
	flushInterval time.Duration
	retryDelay    time.Duration
}

func NewDanmakuHandler(store MessageStore, batchSize int) *DanmakuHandler {
	if batchSize <= 0 {
		panic("batch size must be positive")
	}
	return &DanmakuHandler{store, batchSize, FlushInterval, BackoffDuration}
}

func (h *DanmakuHandler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (h *DanmakuHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

// pendingBatch owns its slice until the partition worker has completed it.
type pendingBatch struct {
	messages []*model.DanmakuMessage
	last     *sarama.ConsumerMessage
}

// Each claim has one bounded queue and one ordered database worker. Reads can
// overlap writes, but no later batch can pass a failed batch in the partition.
func (h *DanmakuHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	ctx := session.Context()
	batches := make(chan pendingBatch, 2)
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		for {
			if ctx.Err() != nil {
				return
			}
			select {
			case <-ctx.Done():
				return
			case batch, ok := <-batches:
				if !ok {
					return
				}
				if err := h.persistWithRetry(ctx, batch.messages); err != nil {
					return
				}
				if ctx.Err() != nil {
					return
				}
				session.MarkMessage(batch.last, "")
			}
		}
	}()
	defer func() { close(batches); <-workerDone }()

	batch := make([]*model.DanmakuMessage, 0, h.batchSize)
	var last *sarama.ConsumerMessage
	ticker := time.NewTicker(h.flushInterval)
	defer ticker.Stop()
	enqueue := func() bool {
		if len(batch) == 0 {
			return true
		}
		pending := pendingBatch{messages: batch, last: last}
		select {
		case <-ctx.Done():
			return false
		case <-workerDone:
			return false
		case batches <- pending:
			// The worker owns the previous backing array until it completes.
			batch = make([]*model.DanmakuMessage, 0, h.batchSize)
			return true
		}
	}
	for {
		if ctx.Err() != nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-workerDone:
			return nil
		case raw, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			msg, err := h.parseMessage(raw)
			if err != nil {
				zap.L().Error("Partition blocked by invalid message", zap.String("topic", raw.Topic), zap.Int32("partition", raw.Partition), zap.Int64("offset", raw.Offset), zap.Error(err))
				// Earlier queued batches may finish; never mark past this record.
				<-ctx.Done()
				return nil
			}
			batch = append(batch, msg)
			last = raw
			if len(batch) >= h.batchSize && !enqueue() {
				return nil
			}
		case <-ticker.C:
			if !enqueue() {
				return nil
			}
		}
	}
}

func (h *DanmakuHandler) persistWithRetry(ctx context.Context, batch []*model.DanmakuMessage) error {
	delay := h.retryDelay
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		writeCtx, cancel := context.WithTimeout(ctx, WriteTimeout)
		err := h.repo.PersistBatch(writeCtx, batch)
		cancel()
		if err == nil {
			return nil
		}
		zap.L().Error("Batch persistence failed; partition will retry without advancing offset", zap.Error(err), zap.Int("count", len(batch)))
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		delay = min(delay*2, MaxBackoff)
	}
}

func (h *DanmakuHandler) parseMessage(raw *sarama.ConsumerMessage) (*model.DanmakuMessage, error) {
	var packet model.WsPacket
	if err := json.Unmarshal(raw.Value, &packet); err != nil {
		return nil, err
	}
	if packet.Type != model.TypeDanmaku {
		return nil, fmt.Errorf("unexpected message type %d", packet.Type)
	}
	var msg model.DanmakuMessage
	if err := json.Unmarshal(packet.Data, &msg); err != nil {
		return nil, err
	}
	if msg.RoomID == "" || utf8.RuneCountInString(msg.RoomID) > 50 || utf8.RuneCountInString(msg.Content) > 500 || msg.SendTime.IsZero() {
		return nil, fmt.Errorf("invalid danmaku fields")
	}
	msg.ID = 0
	return &msg, nil
}
