package scheduler

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/monitor"
	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

type fakeGatewayResort struct {
	called int
}

func (f *fakeGatewayResort) ResortRoutesOnRateScan(_ context.Context) {
	f.called++
}

func openTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := storage.Open(storage.DBConfig{
		Driver: storage.DBDriverSQLite,
		Path:   filepath.Join(t.TempDir(), "scheduler-test.db"),
	})
	if err != nil {
		t.Fatalf("open test db: %v", err)
	}
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatalf("auto migrate: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("db handle: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	return db
}

func TestRunRetentionDeletesAnnouncements(t *testing.T) {
	db := openTestDB(t)
	announcements := storage.NewUpstreamAnnouncements(db)
	notifies := storage.NewNotifications(db)
	monLogs := storage.NewMonitorLogs(db)
	rates := storage.NewRates(db)

	oldTime := time.Now().AddDate(0, 0, -10)
	if _, err := announcements.Sync(1, []storage.UpstreamAnnouncement{{
		ChannelID:   1,
		SourceKey:   "old",
		Content:     "old",
		FirstSeenAt: oldTime,
	}}); err != nil {
		t.Fatalf("sync announcement: %v", err)
	}

	s := New(
		config.SchedulerConfig{
			Retention: config.RetentionConfig{
				AnnouncementsDays: 1,
			},
		},
		&monitor.Service{},
		monLogs,
		rates,
		notifies,
		announcements,
		nil,
		nil,
		nil,
		config.ProxyConfig{},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)

	s.runRetention()

	list, total, err := announcements.ListPage(1, 10)
	if err != nil {
		t.Fatalf("list announcements: %v", err)
	}
	if total != 0 || len(list) != 0 {
		t.Fatalf("announcements not cleaned: total=%d list=%#v", total, list)
	}
}

func TestRunRatesTriggersGatewayResort(t *testing.T) {
	gatewayResort := &fakeGatewayResort{}
	s := New(
		config.SchedulerConfig{},
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		gatewayResort,
		config.ProxyConfig{},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)

	s.runRates()

	if gatewayResort.called != 1 {
		t.Fatalf("gateway resort calls = %d, want 1", gatewayResort.called)
	}
}

func TestRunRetentionDeletesExpiredModelEvalRuns(t *testing.T) {
	db := openTestDB(t)
	modelEvals := storage.NewModelEvals(db)

	oldTime := time.Now().AddDate(0, 0, -10)
	finishedRun := &storage.ModelEvalRun{
		Trigger:   storage.ModelEvalTriggerManual,
		Status:    storage.ModelEvalRunSucceeded,
		CreatedAt: oldTime,
	}
	activeRun := &storage.ModelEvalRun{
		Trigger:   storage.ModelEvalTriggerManual,
		Status:    storage.ModelEvalRunRunning,
		CreatedAt: oldTime,
	}
	if err := modelEvals.CreateRun(finishedRun); err != nil {
		t.Fatalf("create finished run: %v", err)
	}
	if err := modelEvals.CreateRun(activeRun); err != nil {
		t.Fatalf("create active run: %v", err)
	}
	if err := modelEvals.CreateResult(&storage.ModelEvalResult{
		RunID: finishedRun.ID, CaseKey: "k", Model: "m", Protocol: "chat", Status: storage.ModelEvalResultPass,
	}); err != nil {
		t.Fatalf("create result: %v", err)
	}

	s := New(
		config.SchedulerConfig{
			Retention: config.RetentionConfig{
				ModelEvalRunsDays: 1,
			},
		},
		&monitor.Service{},
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		config.ProxyConfig{},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if !s.hasRetention() {
		t.Fatal("hasRetention should be true when ModelEvalRunsDays > 0")
	}
	s.SetModelEvalRuns(modelEvals)
	s.runRetention()

	runs, total, err := modelEvals.ListRuns(storage.ModelEvalRunQuery{Page: 1, PageSize: 10})
	if err != nil {
		t.Fatalf("list runs: %v", err)
	}
	if total != 1 || len(runs) != 1 || runs[0].ID != activeRun.ID {
		t.Fatalf("expected only active run to remain, got total=%d runs=%+v", total, runs)
	}
	results, err := modelEvals.ListResults(finishedRun.ID)
	if err != nil {
		t.Fatalf("list results: %v", err)
	}
	if len(results) != 0 {
		t.Fatalf("expected expired run results deleted, got %d", len(results))
	}
}
