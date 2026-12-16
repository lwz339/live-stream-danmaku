package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/charlesAcmen/livestream-danmaku/internal/model"
	"github.com/charlesAcmen/livestream-danmaku/internal/repo"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	glog "gorm.io/gorm/logger"
)

type original struct {
	ID       uint64    `gorm:"primaryKey;autoIncrement"`
	RoomID   string    `gorm:"type:varchar(50);not null;index:idx_room_time"`
	UserID   uint64    `gorm:"not null;index"`
	Content  string    `gorm:"type:varchar(500);not null"`
	SendTime time.Time `gorm:"type:datetime(3);not null;index:idx_room_time"`
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

type indexedRow struct {
	model.DanmakuMessage
	RequestID      string  `gorm:"type:varchar(128)"`
	PersistenceKey *string `gorm:"type:char(64);uniqueIndex:uk_persistence_key"`
}

func main() {
	dsn := flag.String("dsn", "", "Dedicated test database DSN")
	n := flag.Int("n", 200000, "rows per case")
	rounds := flag.Int("rounds", 3, "number of rounds")
	variants := flag.String("variants", "baseline,fields_no_index,index_insert,index_upsert,repo_insert", "comma-separated cases")
	flag.Parse()
	if *dsn == "" || *n <= 0 || *rounds <= 0 {
		panic("provide test DSN and positive n/rounds")
	}
	db, err := gorm.Open(mysql.Open(*dsn), &gorm.Config{Logger: glog.Default.LogMode(glog.Silent)})
	must(err)
	sqlDB, err := db.DB()
	must(err)
	defer sqlDB.Close()
	sqlDB.SetMaxOpenConns(1)
	names := strings.Split(*variants, ",")
	for _, name := range names {
		switch name {
		case "baseline", "fields_no_index", "index_insert", "index_upsert", "repo_insert":
		default:
			panic("unknown variant: " + name)
		}
	}
	for round := 0; round < *rounds; round++ {
		// Rotate order to reduce order bias. Each measurement gets its own fresh table.
		for order := 0; order < len(names); order++ {
			name := names[(order+round)%len(names)]
			table := fmt.Sprintf("profile_%d_%d", time.Now().UnixNano(), order)
			scoped := db.Table(table).Session(&gorm.Session{})
			if name == "repo_insert" {
				must(scoped.AutoMigrate(&model.DanmakuMessage{}))
			} else if name == "baseline" {
				must(scoped.AutoMigrate(&original{}))
			} else {
				must(scoped.AutoMigrate(&indexedRow{}))
				if name == "fields_no_index" {
					must(scoped.Migrator().DropIndex(&indexedRow{}, "uk_persistence_key"))
				}
			}
			const batch = 1000
			// Pre-generate deterministic messages outside timed section to isolate DB path.
			msgs := make([]*indexedRow, *n)
			for i := range msgs {
				key := sha256.Sum256([]byte(fmt.Sprintf("request:%d", i)))
				encoded := hex.EncodeToString(key[:])
				msgs[i] = &indexedRow{PersistenceKey: &encoded, RequestID: fmt.Sprintf("event-%09d", i), DanmakuMessage: model.DanmakuMessage{RoomID: "reliability", UserID: 1001, Content: fmt.Sprintf("event-%09d", i), SendTime: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}}
			}
			plain := make([]*model.DanmakuMessage, len(msgs))
			for i, m := range msgs {
				plain[i] = &m.DanmakuMessage
			}
			start := time.Now()
			for i := 0; i < *n; i += batch {
				end := min(i+batch, *n)
				block := msgs[i:end]
				switch name {
				case "baseline":
					rows := make([]original, len(block))
					for j, m := range block {
						rows[j] = original{RoomID: m.RoomID, UserID: m.UserID, Content: m.Content, SendTime: m.SendTime}
					}
					must(scoped.CreateInBatches(&rows, len(rows)).Error)
				case "fields_no_index", "index_insert":
					rows := make([]indexedRow, len(block))
					for j, m := range block {
						rows[j] = *m
					}
					must(scoped.CreateInBatches(&rows, len(rows)).Error)
				case "index_upsert":
					rows := make([]indexedRow, len(block))
					for j, m := range block {
						rows[j] = *m
					}
					must(scoped.Clauses(clause.OnConflict{DoUpdates: clause.Assignments(map[string]interface{}{"content": gorm.Expr("`content`")})}).CreateInBatches(&rows, len(rows)).Error)
				case "repo_insert":
					must(repo.NewMessageRepo(scoped).PersistBatch(context.Background(), plain[i:end]))
				}
			}
			elapsed := time.Since(start)
			var count int64
			must(scoped.Model(&indexedRow{}).Count(&count).Error)
			if count != int64(*n) {
				panic("wrong count")
			}
			result := map[string]interface{}{"variant": name, "round": round + 1, "rows": count, "seconds": elapsed.Seconds(), "rows_per_second": float64(*n) / elapsed.Seconds()}
			json.NewEncoder(os.Stdout).Encode(result)
			must(db.Migrator().DropTable(table))
		}
	}
}
