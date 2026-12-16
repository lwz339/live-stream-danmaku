package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/charlesAcmen/livestream-danmaku/internal/model"
)

type storeFunc func(context.Context, []*model.DanmakuMessage) error

func (f storeFunc) PersistBatch(ctx context.Context, b []*model.DanmakuMessage) error {
	return f(ctx, b)
}

type testSession struct {
	sarama.ConsumerGroupSession
	ctx   context.Context
	marks chan *sarama.ConsumerMessage
}

func (s *testSession) Context() context.Context                        { return s.ctx }
func (s *testSession) MarkMessage(m *sarama.ConsumerMessage, _ string) { s.marks <- m }

type testClaim struct {
	sarama.ConsumerGroupClaim
	messages chan *sarama.ConsumerMessage
}

func (c testClaim) Messages() <-chan *sarama.ConsumerMessage { return c.messages }
func message(offset int64, request string) *sarama.ConsumerMessage {
	data, _ := json.Marshal(model.DanmakuMessage{UserID: 1, RoomID: "room", Content: request, SendTime: time.Now()})
	value, _ := json.Marshal(model.WsPacket{Type: model.TypeDanmaku, Data: data})
	return &sarama.ConsumerMessage{Topic: "test", Partition: 0, Offset: offset, Value: value}
}
func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("timed out")
		var zero T
		return zero
	}
}
func startClaim(t *testing.T, h *DanmakuHandler, msgs ...*sarama.ConsumerMessage) (*testSession, context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	s := &testSession{ctx: ctx, marks: make(chan *sarama.ConsumerMessage, 10)}
	c := testClaim{messages: make(chan *sarama.ConsumerMessage, len(msgs))}
	for _, m := range msgs {
		c.messages <- m
	}
	done := make(chan error, 1)
	if err := h.Setup(s); err != nil {
		t.Fatal(err)
	}
	go func() { err := h.ConsumeClaim(s, c); _ = h.Cleanup(s); done <- err }()
	t.Cleanup(cancel)
	return s, cancel, done
}
func TestOnlyMarksAfterBatchSuccess(t *testing.T) {
	entered := make(chan int, 1)
	release := make(chan struct{})
	h := NewDanmakuHandler(storeFunc(func(ctx context.Context, b []*model.DanmakuMessage) error {
		entered <- len(b)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}), 2)
	s, cancel, done := startClaim(t, h, message(100, ""), message(101, ""))
	if receive(t, entered) != 2 {
		t.Fatal("not batched")
	}
	select {
	case <-s.marks:
		t.Fatal("marked before DB success")
	default:
	}
	close(release)
	if receive(t, s.marks).Offset != 101 {
		t.Fatal("wrong offset")
	}
	cancel()
	receive(t, done)
}
func TestRetryKeepsBatchUntilSuccess(t *testing.T) {
	attempts := 0
	h := NewDanmakuHandler(storeFunc(func(_ context.Context, b []*model.DanmakuMessage) error {
		attempts++
		if len(b) != 2 {
			return errors.New("wrong batch")
		}
		if attempts <= 4 {
			return errors.New("DB down")
		}
		return nil
	}), 2)
	h.retryDelay = time.Millisecond
	s, cancel, done := startClaim(t, h, message(0, ""), message(1, ""))
	if receive(t, s.marks).Offset != 1 {
		t.Fatal("wrong offset")
	}
	cancel()
	receive(t, done)
	if attempts != 5 {
		t.Fatalf("attempts = %d", attempts)
	}
}
func TestCancelFailedWriteDoesNotMark(t *testing.T) {
	entered := make(chan struct{}, 1)
	h := NewDanmakuHandler(storeFunc(func(ctx context.Context, _ []*model.DanmakuMessage) error {
		entered <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}), 1)
	s, cancel, done := startClaim(t, h, message(0, ""))
	receive(t, entered)
	cancel()
	receive(t, done)
	select {
	case <-s.marks:
		t.Fatal("failed batch marked")
	default:
	}
}
func TestTimerAndSessionReuse(t *testing.T) {
	h := NewDanmakuHandler(storeFunc(func(context.Context, []*model.DanmakuMessage) error { return nil }), 100)
	h.flushInterval = time.Millisecond
	for i := 0; i < 2; i++ {
		s, cancel, done := startClaim(t, h, message(int64(i), ""))
		receive(t, s.marks)
		cancel()
		receive(t, done)
	}
}
func TestInvalidMessageBlocksLaterOffsets(t *testing.T) {
	calls := make(chan struct{}, 1)
	h := NewDanmakuHandler(storeFunc(func(context.Context, []*model.DanmakuMessage) error { calls <- struct{}{}; return nil }), 1)
	bad := message(0, "")
	bad.Value = []byte("bad JSON")
	s, cancel, done := startClaim(t, h, bad, message(1, ""))
	select {
	case <-calls:
		t.Fatal("processed past invalid record")
	case <-s.marks:
		t.Fatal("marked invalid record")
	case <-time.After(20 * time.Millisecond):
	}
	cancel()
	receive(t, done)
}
func TestPartitionsProgressIndependently(t *testing.T) {
	blocked := make(chan struct{}, 1)
	h := NewDanmakuHandler(storeFunc(func(ctx context.Context, b []*model.DanmakuMessage) error {
		if b[0].Content == "blocked" {
			blocked <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}), 1)
	s0, cancel0, done0 := startClaim(t, h, message(0, "blocked"))
	receive(t, blocked)
	other := message(0, "working")
	other.Partition = 1
	s1, cancel1, done1 := startClaim(t, h, other)
	if receive(t, s1.marks).Partition != 1 {
		t.Fatal("wrong partition")
	}
	cancel0()
	cancel1()
	receive(t, done0)
	receive(t, done1)
	select {
	case <-s0.marks:
		t.Fatal("blocked partition marked")
	default:
	}
}

// Simulate DB commit success followed by session loss before the offset can be marked.
func TestReplayAfterCommitBeforeMark(t *testing.T) {
	stored := 0
	var loseSession context.CancelFunc
	calls := 0
	h := NewDanmakuHandler(storeFunc(func(_ context.Context, b []*model.DanmakuMessage) error {
		calls++
		stored += len(b)
		if calls == 1 {
			loseSession()
		}
		return nil
	}), 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	loseSession = cancel
	s := &testSession{ctx: ctx, marks: make(chan *sarama.ConsumerMessage, 1)}
	c := testClaim{messages: make(chan *sarama.ConsumerMessage, 1)}
	c.messages <- message(0, "request")
	if err := h.ConsumeClaim(s, c); err != nil {
		t.Fatal(err)
	}
	select {
	case <-s.marks:
		t.Fatal("marked after session cancellation")
	default:
	}
	next, stop, done := startClaim(t, h, message(0, "request"))
	receive(t, next.marks)
	stop()
	receive(t, done)
	if calls != 2 || stored != 2 {
		t.Fatal("expected replay to write again")
	}
}

func TestCancelledBufferedRecordsRemainUnmarked(t *testing.T) {
	calls := make(chan struct{}, 1)
	h := NewDanmakuHandler(storeFunc(func(context.Context, []*model.DanmakuMessage) error { calls <- struct{}{}; return nil }), 100)
	h.flushInterval = time.Hour
	s, cancel, done := startClaim(t, h, message(0, ""))
	cancel()
	receive(t, done)
	select {
	case <-s.marks:
		t.Fatal("buffered record marked")
	case <-calls:
		t.Fatal("write after cancellation")
	default:
	}
}

func TestPipelineReadsAheadAndMarksInOrder(t *testing.T) {
	entered := make(chan string, 3)
	release := make(chan struct{})
	h := NewDanmakuHandler(storeFunc(func(ctx context.Context, b []*model.DanmakuMessage) error {
		entered <- b[0].Content
		if b[0].Content == "first" {
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}), 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &testSession{ctx: ctx, marks: make(chan *sarama.ConsumerMessage, 4)}
	c := testClaim{messages: make(chan *sarama.ConsumerMessage)}
	done := make(chan error, 1)
	go func() { done <- h.ConsumeClaim(s, c) }()
	c.messages <- message(0, "first")
	if receive(t, entered) != "first" {
		t.Fatal("wrong batch")
	}
	// An unbuffered Kafka channel proves the reader receives another record
	// while the first database write is still blocked.
	select {
	case c.messages <- message(1, "second"):
	case <-time.After(time.Second):
		t.Fatal("reader did not overlap DB write")
	}
	select {
	case <-s.marks:
		t.Fatal("marked before database commit")
	default:
	}
	select {
	case <-entered:
		t.Fatal("second batch started out of order")
	default:
	}
	close(release)
	if receive(t, s.marks).Offset != 0 {
		t.Fatal("first offset not marked first")
	}
	if receive(t, entered) != "second" {
		t.Fatal("wrong second batch")
	}
	if receive(t, s.marks).Offset != 1 {
		t.Fatal("second offset not marked second")
	}
	cancel()
	receive(t, done)
}

func TestPipelineCancellationUnblocksFullQueue(t *testing.T) {
	entered := make(chan struct{}, 1)
	h := NewDanmakuHandler(storeFunc(func(ctx context.Context, _ []*model.DanmakuMessage) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	}), 1)
	msgs := []*sarama.ConsumerMessage{message(0, "0"), message(1, "1"), message(2, "2"), message(3, "3"), message(4, "4")}
	s, cancel, done := startClaim(t, h, msgs...)
	receive(t, entered)
	cancel()
	receive(t, done)
	select {
	case <-s.marks:
		t.Fatal("marked after failed write")
	default:
	}
}
