package storage

import (
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func openModelEvalTestStore(t *testing.T) *ModelEvals {
	t.Helper()
	db, err := Open(DBConfig{Driver: DBDriverSQLite, Path: filepath.Join(t.TempDir(), "modeleval.db")})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := AutoMigrate(db); err != nil {
		t.Fatalf("automigrate: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("sql db: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	return NewModelEvals(db)
}

func TestModelEvalMediumTextTagsAndLargePayloadRoundTrip(t *testing.T) {
	// 确认大文本列使用 mediumtext 且不带 MySQL 严格模式禁止的 default
	checks := []struct {
		typ    reflect.Type
		fields []string
	}{
		{reflect.TypeOf(ModelEvalCase{}), []string{"Prompt", "SystemPrompt", "JudgeConfig"}},
		{reflect.TypeOf(ModelEvalRun{}), []string{"ConfigSnapshot", "Error"}},
		{reflect.TypeOf(ModelEvalResult{}), []string{"Verdict", "Warning", "OutputText", "ReasoningText", "RawOutput", "ErrorMessage", "ReviewNote"}},
	}
	for _, chk := range checks {
		for _, name := range chk.fields {
			f, ok := chk.typ.FieldByName(name)
			if !ok {
				t.Fatalf("missing field %s.%s", chk.typ.Name(), name)
			}
			tag := f.Tag.Get("gorm")
			if !strings.Contains(tag, "type:mediumtext") {
				t.Errorf("%s.%s gorm tag = %q, want type:mediumtext", chk.typ.Name(), name, tag)
			}
			if strings.Contains(strings.ToLower(tag), "default:") {
				t.Errorf("%s.%s mediumtext column must not define default: %q", chk.typ.Name(), name, tag)
			}
		}
	}

	store := openModelEvalTestStore(t)
	// 再次 AutoMigrate 幂等
	if err := AutoMigrate(store.DB()); err != nil {
		t.Fatalf("second automigrate failed: %v", err)
	}

	// 写入超过 64KB（256KB）的大输出，确认 SQLite 下读写正常
	bigText := strings.Repeat("A", 256<<10)
	run := &ModelEvalRun{
		Trigger:        ModelEvalTriggerManual,
		Status:         ModelEvalRunSucceeded,
		ConfigSnapshot: strings.Repeat("x", 70<<10),
	}
	if err := store.CreateRun(run); err != nil {
		t.Fatalf("create run: %v", err)
	}
	res := &ModelEvalResult{
		RunID:         run.ID,
		CaseID:        1,
		CaseKey:       "big",
		Model:         "m",
		Protocol:      "chat",
		Status:        ModelEvalResultPass,
		OutputText:    bigText,
		ReasoningText: strings.Repeat("r", 64<<10),
		RawOutput:     strings.Repeat("w", 64<<10),
		CreatedAt:     time.Now(),
	}
	if err := store.CreateResult(res); err != nil {
		t.Fatalf("create large result: %v", err)
	}
	got, err := store.FindResult(res.ID)
	if err != nil {
		t.Fatalf("find result: %v", err)
	}
	if len(got.OutputText) != len(bigText) {
		t.Fatalf("output len = %d, want %d", len(got.OutputText), len(bigText))
	}
}

func TestModelEvals_CreateRunIfPlanIdleConcurrent(t *testing.T) {
	store := openModelEvalTestStore(t)
	plan := &ModelEvalPlan{Name: "p1", GatewayKeyID: 1, Enabled: true}
	if err := store.CreatePlan(plan); err != nil {
		t.Fatalf("create plan: %v", err)
	}

	const workers = 8
	start := make(chan struct{})
	var wg sync.WaitGroup
	var wins int32
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			id := plan.ID
			ok, err := store.CreateRunIfPlanIdle(&ModelEvalRun{
				PlanID:  &id,
				Trigger: ModelEvalTriggerManual,
				Status:  ModelEvalRunRunning,
			})
			if err != nil {
				t.Errorf("CreateRunIfPlanIdle err: %v", err)
				return
			}
			if ok {
				atomic.AddInt32(&wins, 1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if wins != 1 {
		t.Fatalf("wins = %d, want 1", wins)
	}
	runs, total, err := store.ListRuns(ModelEvalRunQuery{PlanID: plan.ID})
	if err != nil || total != 1 || len(runs) != 1 {
		t.Fatalf("runs=%d total=%d err=%v", len(runs), total, err)
	}

	// 运行结束后再次抢占应成功
	if err := store.UpdateRunFields(runs[0].ID, map[string]any{"status": ModelEvalRunSucceeded}); err != nil {
		t.Fatalf("finish run: %v", err)
	}
	id := plan.ID
	ok, err := store.CreateRunIfPlanIdle(&ModelEvalRun{
		PlanID:  &id,
		Trigger: ModelEvalTriggerSchedule,
		Status:  ModelEvalRunRunning,
	})
	if err != nil || !ok {
		t.Fatalf("after finished: ok=%v err=%v", ok, err)
	}

	// 无 PlanID 直接创建
	ok, err = store.CreateRunIfPlanIdle(&ModelEvalRun{
		Trigger: ModelEvalTriggerManual,
		Status:  ModelEvalRunRunning,
	})
	if err != nil || !ok {
		t.Fatalf("adhoc run: ok=%v err=%v", ok, err)
	}
}

func TestModelEvals_ClearReviewNotifiedAndDeleteRunsBefore(t *testing.T) {
	store := openModelEvalTestStore(t)
	now := time.Now()
	old := now.Add(-48 * time.Hour)
	cutoff := now.Add(-24 * time.Hour)

	expiredRun := &ModelEvalRun{Trigger: ModelEvalTriggerSchedule, Status: ModelEvalRunSucceeded, CreatedAt: old}
	recentRun := &ModelEvalRun{Trigger: ModelEvalTriggerSchedule, Status: ModelEvalRunSucceeded, CreatedAt: now}
	activeOldRun := &ModelEvalRun{Trigger: ModelEvalTriggerSchedule, Status: ModelEvalRunRunning, CreatedAt: old}
	for _, r := range []*ModelEvalRun{expiredRun, recentRun, activeOldRun} {
		if err := store.CreateRun(r); err != nil {
			t.Fatalf("create run: %v", err)
		}
	}
	if err := store.DB().Model(expiredRun).Update("created_at", old).Error; err != nil {
		t.Fatal(err)
	}
	if err := store.DB().Model(activeOldRun).Update("created_at", old).Error; err != nil {
		t.Fatal(err)
	}

	// seriesA 仅在过期 run 中有 pending_review；seriesB 在过期与近期 run 中均有；seriesC 在未结束 run 中有
	for _, res := range []*ModelEvalResult{
		{RunID: expiredRun.ID, CaseID: 1, CaseKey: "k", Model: "mA", Protocol: "chat", SeriesKey: "series-a", Status: ModelEvalResultPendingReview, NeedsReview: true},
		{RunID: expiredRun.ID, CaseID: 1, CaseKey: "k", Model: "mB", Protocol: "chat", SeriesKey: "series-b", Status: ModelEvalResultPendingReview, NeedsReview: true},
		{RunID: recentRun.ID, CaseID: 1, CaseKey: "k", Model: "mB", Protocol: "chat", SeriesKey: "series-b", Status: ModelEvalResultPendingReview, NeedsReview: true},
		{RunID: activeOldRun.ID, CaseID: 1, CaseKey: "k", Model: "mC", Protocol: "chat", SeriesKey: "series-c", Status: ModelEvalResultPendingReview, NeedsReview: true},
	} {
		if err := store.CreateResult(res); err != nil {
			t.Fatalf("create result: %v", err)
		}
	}
	for _, st := range []*ModelEvalSeriesState{
		{SeriesKey: "series-a", PlanID: 1, Model: "mA", LastStatus: "pass", LastRunID: 99, ReviewNotified: true},
		{SeriesKey: "series-b", PlanID: 1, Model: "mB", LastStatus: "pass", LastRunID: 99, ReviewNotified: true},
		{SeriesKey: "series-c", PlanID: 1, Model: "mC", LastStatus: "pass", LastRunID: 99, ReviewNotified: true},
	} {
		if err := store.UpsertSeriesState(st); err != nil {
			t.Fatalf("upsert state: %v", err)
		}
	}

	// ClearReviewNotifiedIfNoPending 在仍有 pending 时不清除
	if err := store.ClearReviewNotifiedIfNoPending("series-a"); err != nil {
		t.Fatal(err)
	}
	if st, _ := store.FindSeriesState("series-a"); !st.ReviewNotified {
		t.Fatalf("series-a still has pending, should keep review_notified=true: %+v", st)
	}

	// 清理过期运行后：series-a 应被重置为 false（且保留 LastStatus/LastRunID），series-b 与 series-c 保持 true
	deleted, err := store.DeleteRunsBefore(cutoff)
	if err != nil {
		t.Fatalf("DeleteRunsBefore: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("deleted = %d, want 1", deleted)
	}
	stA, _ := store.FindSeriesState("series-a")
	if stA.ReviewNotified || stA.LastStatus != "pass" || stA.LastRunID != 99 {
		t.Fatalf("series-a after purge = %+v", stA)
	}
	stB, _ := store.FindSeriesState("series-b")
	if !stB.ReviewNotified {
		t.Fatalf("series-b still has recent pending, want review_notified=true: %+v", stB)
	}
	stC, _ := store.FindSeriesState("series-c")
	if !stC.ReviewNotified {
		t.Fatalf("series-c has active run pending, want review_notified=true: %+v", stC)
	}
}
