package ws

import (
	"github.com/charlesAcmen/livestream-danmaku/internal/logger"
	"go.uber.org/zap"
	"testing"
	"time"
)

func TestShardFanout(t *testing.T) {
	previous := logger.Log
	logger.Log = zap.NewNop()
	defer func() { logger.Log = previous }()
	m := &Manager{}
	room, other := &roomState{}, &roomState{}
	fast := &Client{Send: make(chan []byte, 4)}
	slow := &Client{Send: make(chan []byte, 1)}
	second := &Client{Send: make(chan []byte, 4)}
	q := make(chan fanoutEvent, 4)
	m.shards = []chan fanoutEvent{q, make(chan fanoutEvent, 4)}
	done := make(chan struct{}, 2)
	for _, ch := range m.shards {
		go func() { m.runShard(ch); done <- struct{}{} }()
	}
	q <- fanoutEvent{kind: join, room: room, client: fast}
	q <- fanoutEvent{kind: join, room: room, client: slow}
	m.shards[1] <- fanoutEvent{kind: join, room: room, client: second}
	m.broadcastToLocalClients(room, []byte("first"))
	m.broadcastToLocalClients(room, []byte("second"))
	q <- fanoutEvent{kind: leave, room: room, client: fast}
	q <- fanoutEvent{kind: join, room: other, client: fast}
	m.broadcastToLocalClients(room, []byte("third"))
	m.broadcastToLocalClients(other, []byte("new"))
	for _, ch := range m.shards {
		close(ch)
	}
	for range m.shards {
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("blocked worker")
		}
	}
	for c, expected := range map[*Client][]string{fast: {"first", "second", "new"}, slow: {"first"}, second: {"first", "second", "third"}} {
		if len(c.Send) != len(expected) {
			t.Fatalf("got %d messages, expected %v", len(c.Send), expected)
		}
		for _, want := range expected {
			if got := string(<-c.Send); got != want {
				t.Fatalf("got %q want %q", got, want)
			}
		}
	}
}

// Keep one existing member so this test doesn't need a live Redis subscription.
func TestConnectionAssignment(t *testing.T) {
	room := &roomState{count: 1}
	m := &Manager{
		rooms:       map[string]*roomState{"r": room},
		connections: make(map[*Client]int),
		shards:      []chan fanoutEvent{make(chan fanoutEvent, 8), make(chan fanoutEvent, 8)},
	}
	for i := 0; i < 6; i++ {
		c := &Client{RoomID: "r", UserID: 42}
		m.handleRegister(c)
		m.handleRegister(c)
		if shard, ok := m.connections[c]; !ok || shard != i%2 {
			t.Fatalf("connection %d assigned to %d", i, shard)
		}
		// Avoid closing an actual socket in this unit test.
		c.once.Do(func() {})
		m.handleUnregister(c)
		m.handleUnregister(c)
	}
	if room.count != 1 || len(m.connections) != 0 {
		t.Fatal("incorrect membership after disconnects")
	}
	for _, q := range m.shards {
		if len(q) != 6 {
			t.Fatal("unexpected duplicate events")
		}
		for range 3 {
			a, b := <-q, <-q
			if a.kind != join || b.kind != leave || a.client != b.client {
				t.Fatal("join/leave order changed")
			}
		}
	}
}
