package storage

import (
	"math"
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

func approxEqual(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

func TestModelEvals_CreateRunWithBudgetAndDailyUsage(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "budget.db")
	db1, err := Open(DBConfig{Driver: DBDriverSQLite, Path: dbPath})
	if err != nil {
		t.Fatalf("open db1: %v", err)
	}
	if err := AutoMigrate(db1); err != nil {
		t.Fatalf("automigrate: %v", err)
	}
	sql1, _ := db1.DB()
	t.Cleanup(func() { _ = sql1.Close() })

	// 第二个独立 DB 连接指向同一 SQLite 文件，模拟多实例并发。
	db2, err := Open(DBConfig{Driver: DBDriverSQLite, Path: dbPath})
	if err != nil {
		t.Fatalf("open db2: %v", err)
	}
	sql2, _ := db2.DB()
	t.Cleanup(func() { _ = sql2.Close() })

	store1 := NewModelEvals(db1)
	store2 := NewModelEvals(db2)

	dayStart := time.Date(2026, 12, 16, 0, 0, 0, 0, time.Local)
	dayEnd := dayStart.AddDate(0, 0, 1)
	yesterday := dayStart.Add(-2 * time.Hour)
	today := dayStart.Add(3 * time.Hour)

	// 昨日已完成结果不计入今日 spent；今日结果计入 spent。
	prevRun := &ModelEvalRun{Trigger: ModelEvalTriggerManual, Status: ModelEvalRunSucceeded, EstimatedCost: 0.5, ActualCost: 0.5, CreatedAt: yesterday}
	if err := store1.CreateRun(prevRun); err != nil {
		t.Fatal(err)
	}
	if err := store1.CreateResult(&ModelEvalResult{
		RunID: prevRun.ID, CaseID: 1, CaseKey: "k", Model: "m", Protocol: "chat",
		Status: ModelEvalResultPass, ActualCost: 0.5, CreatedAt: yesterday,
	}); err != nil {
		t.Fatal(err)
	}

	// 并发从两个独立连接抢占每日预算 $1.0（每笔预估 $0.6）→ 仅一个成功，无 SQLITE_BUSY 错误。
	start := make(chan struct{})
	var wg sync.WaitGroup
	var createdCount, exceededCount int32
	for i := range 6 {
		wg.Add(1)
		st := store1
		if i%2 == 1 {
			st = store2
		}
		go func(s *ModelEvals) {
			defer wg.Done()
			<-start
			run := &ModelEvalRun{
				Trigger:       ModelEvalTriggerManual,
				Status:        ModelEvalRunRunning,
				EstimatedCost: 0.6,
				CreatedAt:     today,
			}
			res, err := s.CreateRunWithBudget(run, 1.0, dayStart, dayEnd)
			if err != nil {
				t.Errorf("CreateRunWithBudget err: %v", err)
				return
			}
			if res.DailyExceeded {
				atomic.AddInt32(&exceededCount, 1)
				return
			}
			if run.ID != 0 {
				atomic.AddInt32(&createdCount, 1)
			}
		}(st)
	}
	close(start)
	wg.Wait()
	if createdCount != 1 || exceededCount != 5 {
		t.Fatalf("created=%d exceeded=%d, want 1/5", createdCount, exceededCount)
	}

	// 找到那唯一创建的活跃 run，模拟已消费 $0.4（剩余预留 0.6 - 0.4 = 0.2）
	runs, _, err := store1.ListRuns(ModelEvalRunQuery{Status: ModelEvalRunRunning})
	if err != nil || len(runs) != 1 {
		t.Fatalf("active runs = %d err=%v", len(runs), err)
	}
	activeRun := runs[0]
	if err := store1.CreateResult(&ModelEvalResult{
		RunID: activeRun.ID, CaseID: 1, CaseKey: "k", Model: "m", Protocol: "chat",
		Status: ModelEvalResultPass, ActualCost: 0.4, CreatedAt: today,
	}); err != nil {
		t.Fatal(err)
	}
	if err := store1.UpdateRunFields(activeRun.ID, map[string]any{"actual_cost": 0.4}); err != nil {
		t.Fatal(err)
	}

	spent, reserved, err := store2.DailyBudgetUsage(dayStart, dayEnd, 0)
	if err != nil || !approxEqual(spent, 0.4) || !approxEqual(reserved, 0.2) {
		t.Fatalf("DailyBudgetUsage(0) = spent:%v reserved:%v err:%v, want 0.4/0.2", spent, reserved, err)
	}
	// excludeRunID 排除自身后 reserved 应为 0
	spentEx, reservedEx, err := store2.DailyBudgetUsage(dayStart, dayEnd, activeRun.ID)
	if err != nil || !approxEqual(spentEx, 0.4) || !approxEqual(reservedEx, 0) {
		t.Fatalf("DailyBudgetUsage(exclude self) = spent:%v reserved:%v err:%v, want 0.4/0", spentEx, reservedEx, err)
	}

	// 新运行预估 $0.3：spent(0.4) + reserved(0.2) + 0.3 = 0.9 <= 1.0 → 通过（无重复计算）
	run2 := &ModelEvalRun{Trigger: ModelEvalTriggerManual, Status: ModelEvalRunRunning, EstimatedCost: 0.3, CreatedAt: today}
	res2, err := store2.CreateRunWithBudget(run2, 1.0, dayStart, dayEnd)
	if err != nil || res2.DailyExceeded || run2.ID == 0 {
		t.Fatalf("run2 should succeed: res=%+v err=%v id=%d", res2, err, run2.ID)
	}

	// 若活跃运行 actual_cost > estimated_cost，其剩余预留必须钳位到 0（不能为负）
	if err := store1.UpdateRunFields(activeRun.ID, map[string]any{"actual_cost": 0.9}); err != nil {
		t.Fatal(err)
	}
	_, resAfterOver, err := store1.DailyBudgetUsage(dayStart, dayEnd, run2.ID)
	if err != nil || !approxEqual(resAfterOver, 0) {
		t.Fatalf("overspent active run reserved = %v err=%v, want 0", resAfterOver, err)
	}
}

func TestModelEvals_LastComboUsageIncludesEchoAndUpstreamModel(t *testing.T) {
	store := openModelEvalTestStore(t)
	run := &ModelEvalRun{Trigger: ModelEvalTriggerManual, Status: ModelEvalRunSucceeded}
	if err := store.CreateRun(run); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateResult(&ModelEvalResult{
		RunID: run.ID, CaseID: 1, CaseKey: "k", Model: "alias-model", Protocol: "chat",
		ComboKey: "combo-1", Status: ModelEvalResultPass,
		InputTokens: 100, CacheReadTokens: 40, OutputTokens: 200, ReasoningTokens: 80,
		ActualCost: 0.01, EffortEcho: "xhigh", UpstreamModel: "real-upstream-model",
	}); err != nil {
		t.Fatal(err)
	}
	got, err := store.LastComboUsage("combo-1")
	if err != nil || got == nil {
		t.Fatalf("LastComboUsage: %+v %v", got, err)
	}
	if got.InputTokens != 100 || got.CacheReadTokens != 40 || got.OutputTokens != 200 || got.ReasoningTokens != 80 ||
		got.EffortEcho != "xhigh" || got.UpstreamModel != "real-upstream-model" {
		t.Fatalf("LastComboUsage = %+v", got)
	}
}

func TestModelEvals_RecountRunAtomicAllFields(t *testing.T) {
	store := openModelEvalTestStore(t)
	run := &ModelEvalRun{Trigger: ModelEvalTriggerManual, Status: ModelEvalRunSucceeded, Total: 6}
	if err := store.CreateRun(run); err != nil {
		t.Fatal(err)
	}
	items := []*ModelEvalResult{
		{RunID: run.ID, CaseID: 1, CaseKey: "k", Model: "m", Protocol: "chat", Status: ModelEvalResultPass, InputTokens: 100, CacheReadTokens: 20, OutputTokens: 50, ReasoningTokens: 10, TotalCost: 0.1, ActualCost: 0.15, Warning: "warn-1"},
		{RunID: run.ID, CaseID: 1, CaseKey: "k", Model: "m", Protocol: "chat", Status: ModelEvalResultFail, InputTokens: 80, CacheReadTokens: 0, OutputTokens: 30, ReasoningTokens: 5, TotalCost: 0.05, ActualCost: 0.05},
		{RunID: run.ID, CaseID: 1, CaseKey: "k", Model: "m", Protocol: "chat", Status: ModelEvalResultError, Warning: "warn-2"},
		{RunID: run.ID, CaseID: 1, CaseKey: "k", Model: "m", Protocol: "chat", Status: ModelEvalResultPendingReview, NeedsReview: true, InputTokens: 40, CacheReadTokens: 10, OutputTokens: 20, TotalCost: 0.02, ActualCost: 0.02},
		{RunID: run.ID, CaseID: 1, CaseKey: "k", Model: "m", Protocol: "chat", Status: ModelEvalResultSkipped},
		{RunID: run.ID, CaseID: 1, CaseKey: "k", Model: "m", Protocol: "chat", Status: ModelEvalResultInfo, InputTokens: 10, OutputTokens: 10},
	}
	for _, it := range items {
		if err := store.CreateResult(it); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.RecountRun(run.ID); err != nil {
		t.Fatalf("RecountRun: %v", err)
	}
	got, err := store.FindRun(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Done != 6 || got.Passed != 1 || got.Failed != 1 || got.Errored != 1 ||
		got.PendingReview != 1 || got.Skipped != 1 || got.Info != 1 || got.Warnings != 2 ||
		got.InputTokens != (100+20+80+40+10+10) || got.OutputTokens != (50+30+20+10) ||
		got.ReasoningTokens != 15 || !approxEqual(got.TotalCost, 0.17) || !approxEqual(got.ActualCost, 0.22) {
		t.Fatalf("recounted run = %+v", got)
	}
}

func TestModelEvals_UpsertSeriesStateIfNewer(t *testing.T) {
	store := openModelEvalTestStore(t)

	// 不存在时插入返回 true
	st1 := &ModelEvalSeriesState{
		SeriesKey: "sk-1", PlanID: 1, Model: "m", CaseKey: "c", Protocol: "chat",
		LastStatus: "fail", LastRunID: 10, ConsecutiveFails: 1, ReviewNotified: true,
	}
	ok, err := store.UpsertSeriesStateIfNewer(st1)
	if err != nil || !ok || st1.ID == 0 || st1.UpdatedAt.IsZero() {
		t.Fatalf("insert: ok=%v err=%v st=%+v", ok, err, st1)
	}
	origID := st1.ID

	// 旧 LastRunID (9 < 10) 不覆盖，返回 false
	stale := &ModelEvalSeriesState{
		SeriesKey: "sk-1", PlanID: 1, Model: "m", CaseKey: "c", Protocol: "chat",
		LastStatus: "pass", LastRunID: 9, ConsecutiveFails: 0, ReviewNotified: false,
	}
	ok, err = store.UpsertSeriesStateIfNewer(stale)
	if err != nil || ok {
		t.Fatalf("stale should not overwrite: ok=%v err=%v", ok, err)
	}
	got, err := store.FindSeriesState("sk-1")
	if err != nil || got.LastRunID != 10 || got.LastStatus != "fail" || !got.ReviewNotified || got.ConsecutiveFails != 1 {
		t.Fatalf("after stale = %+v err=%v", got, err)
	}

	// 相等 LastRunID (10 == 10) 允许更新（如复核），保留 ID 且能写回零值字段
	same := &ModelEvalSeriesState{
		SeriesKey: "sk-1", PlanID: 1, Model: "m", CaseKey: "c", Protocol: "chat",
		LastStatus: "pass", LastRunID: 10, ConsecutiveFails: 0, ReviewNotified: false,
	}
	ok, err = store.UpsertSeriesStateIfNewer(same)
	if err != nil || !ok || same.ID != origID || same.UpdatedAt.IsZero() {
		t.Fatalf("same run update: ok=%v err=%v st=%+v", ok, err, same)
	}
	got, _ = store.FindSeriesState("sk-1")
	if got.ID != origID || got.LastStatus != "pass" || got.ConsecutiveFails != 0 || got.ReviewNotified {
		t.Fatalf("after same update = %+v", got)
	}

	// 更新的 LastRunID (12 > 10) 允许更新
	newer := &ModelEvalSeriesState{
		SeriesKey: "sk-1", PlanID: 1, Model: "m", CaseKey: "c", Protocol: "chat",
		LastStatus: "fail", LastRunID: 12, ConsecutiveFails: 2, LastFingerprint: "mismatch",
	}
	ok, err = store.UpsertSeriesStateIfNewer(newer)
	if err != nil || !ok || newer.ID != origID {
		t.Fatalf("newer update: ok=%v err=%v st=%+v", ok, err, newer)
	}
	got, _ = store.FindSeriesState("sk-1")
	if got.LastRunID != 12 || got.LastStatus != "fail" || got.ConsecutiveFails != 2 || got.LastFingerprint != "mismatch" {
		t.Fatalf("after newer update = %+v", got)
	}
}
