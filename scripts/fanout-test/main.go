// Command fanout-test publishes numbered bursts and checks each WebSocket receiver.
package main

import (
	"context"
	"fmt"
	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

const users = 10000
const messages = 1000
const channel = "room:0:pubsub"

func check(err error) {
	if err != nil {
		panic(err)
	}
}
func ready(n int) {
	for i := 0; i < 150; i++ {
		resp, err := http.Get("http://server:8080/ready")
		if err == nil {
			b, e := io.ReadAll(resp.Body)
			resp.Body.Close()
			if e == nil && string(b) == strconv.Itoa(n) {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	panic("server registration timeout")
}

type result struct {
	count, dup, order int
	last              int64
}

func receive(c *websocket.Conn, clock time.Time, lat []int64, done chan<- result) {
	var r result
	var seen [messages]bool
	high := -1
	for r.count < messages {
		_, b, err := c.ReadMessage()
		if err != nil {
			break
		}
		now := time.Since(clock).Nanoseconds()
		parts := strings.SplitN(string(b), ",", 4)
		seq, err := strconv.Atoi(parts[1])
		check(err)
		ts, err := strconv.ParseInt(parts[2], 10, 64)
		check(err)
		if seen[seq] {
			r.dup++
			continue
		}
		seen[seq] = true
		if seq < high {
			r.order++
		} else {
			high = seq
		}
		lat[r.count] = now - ts
		r.count++
		r.last = now
	}
	done <- r
}
func main() {
	ctx := context.Background()
	db := redis.NewClient(&redis.Options{Addr: "redis:6379"})
	defer db.Close()
	ready(0)
	done := make(chan result, users)
	lat := make([]int64, users*messages)
	conns := make([]*websocket.Conn, users)
	clock := time.Now()
	for i := range conns {
		c, _, err := websocket.DefaultDialer.Dial(fmt.Sprintf("ws://server:8080/ws?id=%d", i+1), nil)
		check(err)
		conns[i] = c
		go receive(c, clock, lat[i*messages:(i+1)*messages], done)
	}
	ready(users)
	subs, err := db.PubSubNumSub(ctx, channel).Result()
	check(err)
	if subs[channel] != 1 {
		panic("expected one room subscription")
	}
	fmt.Println("ready", users)
	deadline := time.AfterFunc(120*time.Second, func() {
		for _, c := range conns {
			c.Close()
		}
	})
	begin := time.Since(clock).Nanoseconds()
	for i := 0; i < messages; i += 10 {
		_, err := db.Pipelined(ctx, func(p redis.Pipeliner) error {
			for j := i; j < i+10; j++ {
				p.Publish(ctx, channel, fmt.Sprintf("0,%d,%d,%0160d", j, time.Since(clock).Nanoseconds(), 0))
			}
			return nil
		})
		check(err)
	}
	var total result
	for range users {
		r := <-done
		total.count += r.count
		total.dup += r.dup
		total.order += r.order
		total.last = max(total.last, r.last)
	}
	deadline.Stop()
	if total.count != len(lat) {
		panic(fmt.Sprintf("missing %d deliveries", len(lat)-total.count))
	}
	seconds := float64(total.last-begin) / 1e9
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	fmt.Printf("received=%d dup=%d order=%d seconds=%.4f rate=%.0f p50ms=%.1f p95ms=%.1f p99ms=%.1f\n", total.count, total.dup, total.order, seconds, float64(total.count)/seconds, float64(lat[len(lat)/2])/1e6, float64(lat[len(lat)*95/100])/1e6, float64(lat[len(lat)*99/100])/1e6)
}
