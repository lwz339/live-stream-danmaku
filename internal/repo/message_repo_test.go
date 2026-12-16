package repo

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/charlesAcmen/livestream-danmaku/internal/model"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

// Set a dedicated test database. Only this test's unique table is created/dropped.
func TestMySQLAtLeastOnceBatch(t *testing.T) {
	dsn := os.Getenv("DANMAKU_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set DANMAKU_TEST_MYSQL_DSN to run MySQL integration test")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer sqlDB.Close()
	table := fmt.Sprintf("danmaku_test_%d", time.Now().UnixNano())
	// Reuse the table scope without retaining WHERE/LIMIT from assertions.
	scoped := db.Table(table).Session(&gorm.Session{})
	if err := scoped.AutoMigrate(&model.DanmakuMessage{}); err != nil {
		t.Fatal(err)
	}
	defer db.Migrator().DropTable(table)
	r := NewMessageRepo(scoped)
	ctx := context.Background()
	m := &model.DanmakuMessage{ID: 99, RoomID: "room", Content: "hello", SendTime: time.Now()}
	batch := []*model.DanmakuMessage{m, m}
	for i := 0; i < 2; i++ {
		if err := r.PersistBatch(ctx, batch); err != nil {
			t.Fatal(err)
		}
	}
	var count int64
	if err := scoped.Count(&count).Error; err != nil || count != 4 || m.ID != 99 {
		t.Fatalf("rows=%d input ID=%d err=%v", count, m.ID, err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := r.PersistBatch(cancelled, batch); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
	if err := db.Migrator().DropTable(table); err != nil {
		t.Fatal(err)
	}
	if err := r.PersistBatch(ctx, batch); err == nil {
		t.Fatal("missing table error swallowed")
	}
}
