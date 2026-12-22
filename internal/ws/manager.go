package ws

import (
	"context" // context is used to manage the lifecycle of the Redis client
	"encoding/json"
	"fmt"
	"hash/maphash"
	"math/rand"
	"os"
	"sync"
	"time" //broadcast stats data timer

	"github.com/IBM/sarama" //driver for apache Kafka clients lib
	"github.com/charlesAcmen/livestream-danmaku/internal/infra"
	"github.com/charlesAcmen/livestream-danmaku/internal/logger"
	"github.com/charlesAcmen/livestream-danmaku/internal/model"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// Manager is responsible for managing all websocket clients and the Redis connection
type Manager struct {
	// ServerID is a unique identifier for this running instance.
	// It is used to separate stats in Redis.
	ServerID string

	// Register channel: when a new client joins, send the client pointer to the channel
	Register chan *Client

	// Unregister channel: when a client disconnects, send the client pointer to the channel
	Unregister chan *Client

	// Each room uses one FIFO queue. A full queue backpressures its senders.
	roomSeed maphash.Seed
	uplinks  [uplinkCount]chan infra.RoomMessage

	mu          sync.RWMutex
	rooms       map[string]*roomState
	firstShard  int // Rotate the starting shard across small rooms.
	connections map[*Client]int
	shards      []chan fanoutEvent
	// Map of RoomID -> Count of likes
	localLikes map[string]uint64
	likesMu    sync.Mutex

	// RedisClient: the connection to the Redis server.
	RedisClient *redis.Client

	// KafkaProducer sarama.SyncProducer
	KafkaProducer sarama.AsyncProducer
}

const (
	BroadCastInterVal = 3 * time.Second
	defaultShards     = 16
	uplinkCount       = 4
	uplinkQueueSize   = 256
	publishBatchSize  = 64
)

func NewManager() *Manager {
	// Generate a unique ID for this server instance.
	// In k8s, you might use os.Hostname().
	// Here we use Hostname + Random Int to ensure uniqueness during local restarts.
	hostname, _ := os.Hostname()
	serverID := fmt.Sprintf("%s-%d", hostname, rand.Intn(100000))

	brokers := []string{"127.0.0.1:9092"}
	rdb := infra.InitRedisClient()
	producer := infra.InitKafkaProducer(brokers)
	m := &Manager{
		ServerID:      serverID,
		Register:      make(chan *Client),
		Unregister:    make(chan *Client),
		roomSeed:      maphash.MakeSeed(),
		localLikes:    make(map[string]uint64),
		RedisClient:   rdb,
		KafkaProducer: producer,
	}
	m.initFanout(defaultShards)
	for i := range m.uplinks {
		m.uplinks[i] = make(chan infra.RoomMessage, uplinkQueueSize)
	}
	return m
}

// Creates the main loop for the manager.
func (m *Manager) Start() {
	logger.Log.Info("[MANAGER] Multi-room Manager started")

	for _, q := range m.uplinks {
		go runUplink(q, func(batch []infra.RoomMessage) {
			for _, msg := range batch {
				infra.PushToInput(m.KafkaProducer, infra.DanmakuSaveTopic, msg.Payload)
			}
			infra.PublishToRooms(m.RedisClient, batch)
		})
	}
	statsTicker := time.NewTicker(BroadCastInterVal)
	defer statsTicker.Stop()

	for {
		select {
		case client := <-m.Register:
			m.handleRegister(client)
		case client := <-m.Unregister:
			m.handleUnregister(client)
		case <-statsTicker.C:
			// Do NOT call m.broadcastStats() directly here.
			// broadcastStats involves Redis I/O and loops through all rooms.
			// If run synchronously, it blocks the Register/Unregister channels,
			// causing a bottleneck (Head-of-Line Blocking).
			go m.broadcastStats()
		}
	}
}

func (m *Manager) safeSend(client *Client, payload []byte) {
	select {
	case client.Send <- payload:
	default:
		// Buffer full, skip this client
		// In a real system, you might want to disconnect the client here.
		logger.Log.Warn("[MANAGER] Client buffer full, dropping message", zap.Uint64("uid", client.UserID))
	}
}

func (m *Manager) handleRegister(c *Client) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.connections[c]; exists {
		return
	}
	room := m.rooms[c.RoomID]
	if room == nil {
		room = &roomState{next: m.firstShard}
		m.firstShard = (m.firstShard + 1) % len(m.shards)
		m.rooms[c.RoomID] = room
	}
	shard := room.next
	room.next = (shard + 1) % len(m.shards)
	m.connections[c] = shard
	m.shards[shard] <- fanoutEvent{kind: join, room: room, client: c}
	room.count++
	if room.count == 1 {
		ctx, cancel := context.WithCancel(context.Background())
		room.cancel = cancel
		go m.subscribeToRoom(ctx, c.RoomID, room)
	}
}

func (m *Manager) handleUnregister(c *Client) {
	m.mu.Lock()
	shard, ok := m.connections[c]
	if !ok {
		m.mu.Unlock()
		return
	}
	delete(m.connections, c)
	room := m.rooms[c.RoomID]
	m.shards[shard] <- fanoutEvent{kind: leave, room: room, client: c}
	room.count--
	if room.count == 0 {
		room.cancel()
		delete(m.rooms, c.RoomID)
	}
	m.mu.Unlock()
	c.Close()
}

func (m *Manager) enqueueDanmaku(packet *model.WsPacket) {
	payload, err := json.Marshal(packet)
	if err != nil {
		logger.Log.Error("[MANAGER] Marshal failed", zap.Error(err))
		return
	}
	shard := maphash.String(m.roomSeed, packet.RoomID) % uplinkCount
	m.uplinks[shard] <- infra.RoomMessage{RoomID: packet.RoomID, Payload: payload}
}

// Drain only messages already queued. Sparse traffic never waits for a timer.
// The callback must consume the slice before returning.
func runUplink(q <-chan infra.RoomMessage, publish func([]infra.RoomMessage)) {
	batch := make([]infra.RoomMessage, 0, publishBatchSize)
	for first := range q {
		batch = append(batch, first)
		n := min(len(q), publishBatchSize-1)
		for range n {
			batch = append(batch, <-q)
		}
		publish(batch)
		clear(batch)
		batch = batch[:0]
	}
}

// processLike handles user likes.
// Strategy: Update State (Redis KV). Do NOT broadcast every single like to save bandwidth.
// The Ticker will pick up the new count later.
// func (m *Manager) processLike(packet *model.WsPacket) {
// 	// 1. Business Logic: Increment Redis Counter
// 	// We need to peek inside the Data to know the "Count"
// 	var cmd model.Like
// 	if err := json.Unmarshal(packet.Data, &cmd); err == nil {
// 		// Only update the counter in Redis.
// 		go infra.IncrRoomLikes(m.RedisClient, packet.RoomID, cmd.Count)
// 	}
// }

// broadcastStats fetches stats for ALL active rooms and sends updates locally.
func (m *Manager) broadcastStats() {
	// logger.Log.Info("[MANAGER]BroadcastStats called")

	m.likesMu.Lock()
	currentBatchLikes := m.localLikes
	m.localLikes = make(map[string]uint64)
	m.likesMu.Unlock()

	// 1. Iterate over all active rooms on this server
	// We need to fetch and broadcast stats for EACH room separately.
	m.mu.RLock()
	type snapshot struct {
		room  *roomState
		count int
	}
	localStats := make(map[string]snapshot)
	for roomID, room := range m.rooms {
		localStats[roomID] = snapshot{room, room.count}
	}

	m.mu.RUnlock()

	// Decoupling: Calculate TTL here, not in infra
	// 3s interval -> 7s TTL (Interval * 2 + 1s)
	reportTTL := BroadCastInterVal*2 + time.Second

	for roomID, state := range localStats {
		count := state.count
		// online, likes := infra.GetRoomStats(m.RedisClient, roomID)

		// STEP A: Report "I am alive and I have X users" to Redis
		// This overwrites any previous value for this server.
		// If this server crashes, this key will expire in 5 seconds.
		infra.UpdateServerOnline(m.RedisClient, roomID, m.ServerID, count, reportTTL)
		if likesDelta, ok := currentBatchLikes[roomID]; ok && likesDelta > 0 {
			go infra.IncrRoomLikes(m.RedisClient, roomID, likesDelta)
		}
		// STEP B: Fetch the global total (Sum of all servers)
		// We ignore likes for now as requested.
		totalOnline := infra.GetTotalOnline(m.RedisClient, roomID)
		totalLikes := infra.GetRoomLikes(m.RedisClient, roomID)
		stats := model.StatsData{
			Online: totalOnline,
			Likes:  totalLikes,
		}
		logger.Log.Info("[MANAGER] Room Stats",
			zap.String("roomID", roomID),
			zap.Uint64("likes", totalLikes),
			zap.Uint64("online", totalOnline),
		)
		dataBytes, _ := json.Marshal(stats)

		// Create packet
		packet := &model.WsPacket{
			Type:   model.TypeStats,
			RoomID: roomID,
			Data:   dataBytes,
		}

		payload, err := json.Marshal(packet)
		if err != nil {
			logger.Log.Error("[MANAGER] Marshal stats packet failed", zap.Error(err))
			continue
		}
		m.broadcastToLocalClients(state.room, payload)
	}
}

// subscribeToRoom listens to a specific Redis channel for a room
func (m *Manager) subscribeToRoom(ctx context.Context, roomID string, room *roomState) {
	// Channel name: e.g., "room:1001:pubsub"
	channelName := fmt.Sprintf(infra.KeyRoomPubSub, roomID)
	//context.Background(): a default context that never cancels, never expires, and has no values.
	//or context.WithTimeOut(...,3*time.Second)
	//here ctx is cancellable
	pubsub := m.RedisClient.Subscribe(ctx, channelName)
	defer pubsub.Close()
	// Go channel to receive Redis messages(read only)
	ch := pubsub.Channel()

	for {
		select {
		case <-ctx.Done():
			// Graceful exit when cancel() is called
			// logger.Log.Info("[MANAGER SUB] unsubscribing to room",
			// 	zap.String("room", roomID),
			// )
			return
		// Loop over messages received from Redis.
		// case _, ok := <-ch:
		case msg, ok := <-ch:
			if !ok {
				return
			}
			// msg.Payload is the JSON string
			// Now we broadcast this message to all local clients in this room.
			m.broadcastToLocalClients(room, []byte(msg.Payload))
		}
	}
}
