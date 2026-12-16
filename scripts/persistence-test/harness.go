// Copied into an isolated snapshot by run.py; compatible with both implementations.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/IBM/sarama"
	"github.com/charlesAcmen/livestream-danmaku/internal/consumer"
	"github.com/charlesAcmen/livestream-danmaku/internal/logger"
	"github.com/charlesAcmen/livestream-danmaku/internal/model"
	"github.com/charlesAcmen/livestream-danmaku/internal/repo"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	glog "gorm.io/gorm/logger"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}
func main() {
	mode := flag.String("mode", "worker", "")
	broker := flag.String("broker", "127.0.0.1:19092", "")
	port := flag.String("mysql-port", "13306", "")
	database := flag.String("database", "", "")
	topic := flag.String("topic", "", "")
	group := flag.String("group", "", "")
	n := flag.Int("n", 10000, "")
	partitions := flag.Int("partitions", 3, "")
	flag.Parse()
	cfg := sarama.NewConfig()
	cfg.Consumer.Offsets.Initial = sarama.OffsetOldest
	if *mode == "lag" {
		admin, err := sarama.NewClusterAdmin([]string{*broker}, cfg)
		must(err)
		defer admin.Close()
		client, err := sarama.NewClient([]string{*broker}, cfg)
		must(err)
		defer client.Close()
		parts, err := client.Partitions(*topic)
		must(err)
		offsets, err := admin.ListConsumerGroupOffsets(*group, map[string][]int32{*topic: parts})
		must(err)
		var lag int64
		for _, part := range parts {
			end, err := client.GetOffset(*topic, part, sarama.OffsetNewest)
			must(err)
			block := offsets.GetBlock(*topic, part)
			committed := int64(0)
			if block != nil {
				if block.Err != sarama.ErrNoError {
					panic(block.Err)
				}
				if block.Offset > 0 {
					committed = block.Offset
				}
			}
			lag += end - committed
		}
		fmt.Println(lag)
		return
	}
	if *mode == "probe" || *mode == "load" {
		admin, err := sarama.NewClusterAdmin([]string{*broker}, cfg)
		must(err)
		if *mode == "probe" {
			_, err = admin.ListTopics()
			must(err)
			must(admin.Close())
			return
		}
		err = admin.CreateTopic(*topic, &sarama.TopicDetail{NumPartitions: int32(*partitions), ReplicationFactor: 1}, false)
		if err != nil && !errors.Is(err, sarama.ErrTopicAlreadyExists) {
			panic(err)
		}
		must(admin.Close())
		cfg.Producer.RequiredAcks = sarama.WaitForAll
		cfg.Producer.Return.Successes = true
		cfg.Producer.Compression = sarama.CompressionSnappy
		cfg.Producer.Partitioner = sarama.NewRandomPartitioner
		producer, err := sarama.NewSyncProducer([]string{*broker}, cfg)
		must(err)
		batch := make([]*sarama.ProducerMessage, 0, 500)
		for i := 0; i < *n; i++ {
			id := fmt.Sprintf("event-%09d", i)
			data := map[string]interface{}{"request_id": id, "room_id": "reliability", "user_id": 1001, "content": id, "send_time": time.Now().UTC()}
			value, err := json.Marshal(map[string]interface{}{"type": 101, "room_id": "reliability", "data": data})
			must(err)
			batch = append(batch, &sarama.ProducerMessage{Topic: *topic, Value: sarama.ByteEncoder(value)})
			if len(batch) == 500 {
				must(producer.SendMessages(batch))
				batch = batch[:0]
			}
		}
		if len(batch) > 0 {
			must(producer.SendMessages(batch))
		}
		must(producer.Close())
		client, err := sarama.NewClient([]string{*broker}, cfg)
		must(err)
		defer client.Close()
		parts, err := client.Partitions(*topic)
		must(err)
		counts := make(map[int32]int64, len(parts))
		for _, part := range parts {
			start, err := client.GetOffset(*topic, part, sarama.OffsetOldest)
			must(err)
			end, err := client.GetOffset(*topic, part, sarama.OffsetNewest)
			must(err)
			counts[part] = end - start
		}
		distribution, err := json.Marshal(counts)
		must(err)
		fmt.Println(string(distribution))
		return
	}
	dsn := fmt.Sprintf("root:test-only-password@tcp(127.0.0.1:%s)/%s?charset=utf8mb4&parseTime=True&loc=UTC&timeout=3s&readTimeout=15s&writeTimeout=15s", *port, *database)
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: glog.Default.LogMode(glog.Silent)})
	must(err)
	sqlDB, err := db.DB()
	must(err)
	defer sqlDB.Close()
	sqlDB.SetMaxOpenConns(8)
	sqlDB.SetMaxIdleConns(8)
	if *mode == "prepare" {
		must(db.AutoMigrate(&model.DanmakuMessage{}))
		return
	}
	if *mode == "count" {
		var count int64
		must(db.Table("danmaku_messages").Count(&count).Error)
		fmt.Println(count)
		return
	}
	if *mode == "verify" {
		type entry struct {
			Content string
			N       int64
		}
		var entries []entry
		must(db.Table("danmaku_messages").Select("content, count(*) as n").Group("content").Scan(&entries).Error)
		seen := make(map[string]int64, len(entries))
		var total, duplicates, unexpected int64
		for _, e := range entries {
			seen[e.Content] = e.N
			total += e.N
			duplicates += e.N - 1
		}
		missing := 0
		for i := 0; i < *n; i++ {
			key := fmt.Sprintf("event-%09d", i)
			if seen[key] == 0 {
				missing++
			}
			delete(seen, key)
		}
		for _, count := range seen {
			unexpected += count
		}
		out := map[string]interface{}{"rows": total, "unique": len(entries), "missing": missing, "duplicates": duplicates, "unexpected": unexpected}
		bytes, err := json.Marshal(out)
		must(err)
		fmt.Println(string(bytes))
		return
	}
	logger.InitLogger("prod")
	defer logger.Sync()
	cfg.Consumer.Fetch.Default = 5 * 1024 * 1024
	cg, err := sarama.NewConsumerGroup([]string{*broker}, *group, cfg)
	must(err)
	defer cg.Close()
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	handler := consumer.NewDanmakuHandler(repo.NewMessageRepo(db), 1000)
	fmt.Println("WORKER_READY")
	for ctx.Err() == nil {
		err = cg.Consume(ctx, []string{*topic}, handler)
		if err != nil && ctx.Err() == nil {
			fmt.Fprintln(os.Stderr, err)
			time.Sleep(time.Second)
		}
	}
}
