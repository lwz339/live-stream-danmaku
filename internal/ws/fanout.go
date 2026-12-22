package ws

import "context"

// Each subscription has a distinct identity, even when a room ID is reused.
// Only Manager accesses these fields, under mu.
type roomState struct {
	count  int
	next   int
	cancel context.CancelFunc
}

type eventKind uint8

const (
	join eventKind = iota
	leave
	broadcast
)

type fanoutEvent struct {
	kind    eventKind
	room    *roomState
	client  *Client
	payload []byte
}

const shardQueueSize = 256

func (m *Manager) initFanout(n int) {
	m.rooms = make(map[string]*roomState)
	m.connections = make(map[*Client]int)
	m.shards = make([]chan fanoutEvent, n)
	for i := range m.shards {
		q := make(chan fanoutEvent, shardQueueSize)
		m.shards[i] = q
		go m.runShard(q)
	}
}

// The shard owns its membership maps. Membership changes and broadcasts share
// a FIFO so queued messages cannot overtake a join or leave.
func (m *Manager) runShard(q <-chan fanoutEvent) {
	rooms := make(map[*roomState]map[*Client]struct{})
	for e := range q {
		members := rooms[e.room]
		switch e.kind {
		case join:
			if members == nil {
				members = make(map[*Client]struct{})
				rooms[e.room] = members
			}
			members[e.client] = struct{}{}
		case leave:
			delete(members, e.client)
			if len(members) == 0 {
				delete(rooms, e.room)
			}
		case broadcast:
			for c := range members {
				m.safeSend(c, e.payload)
			}
		}
	}
}

// Share immutable payloads. Backpressure the subscriber when a queue fills.
func (m *Manager) broadcastToLocalClients(room *roomState, payload []byte) {
	event := fanoutEvent{kind: broadcast, room: room, payload: payload}
	for _, q := range m.shards {
		q <- event
	}
}
