package modeleval

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/gateway"
	"github.com/bejix/upstream-ops/backend/gateway/pricing"
	"github.com/bejix/upstream-ops/backend/storage"
)

func (e *testEnv) candy(t *testing.T) *storage.ModelEvalCase {
	t.Helper()
	c, err := e.store.FindCaseByKey(CandyCaseKey)
	must(t, err)
	return c
}

func (e *testEnv) plan(t *testing.T, in PlanInput) *storage.ModelEvalPlan {
	t.Helper()
	p := &storage.ModelEvalPlan{}
	must(t, ApplyPlanInput(p, in, PlanDeps{Keys: e.keys, Cases: e.store}, time.Now()))
	must(t, e.store.CreatePlan(p))
	return p
}

func (e *testEnv) runPlan(t *testing.T, planID uint) (*storage.ModelEvalRun, []storage.ModelEvalResult) {
	t.Helper()
	p, err := e.store.FindPlan(planID)
	must(t, err)
	run, err := e.runner.StartPlan(p, storage.ModelEvalTriggerManual)
	if err != nil {
		t.Fatalf("start plan: %v", err)
	}
	final := e.waitRun(t, run.ID)
	results, err := e.store.ListResults(run.ID)
	must(t, err)
	return final, results
}

func TestRunner_PlanRunJudgeAndNotifyDedupe(t *testing.T) {
	env := newTestEnv(t)
	candy := env.candy(t)
	p := env.plan(t, PlanInput{Name: "p", RunSpec: RunSpec{
		GatewayKeyID: env.key.ID, Models: []string{"test-model"}, CaseIDs: []uint{candy.ID},
		Protocols: []string{ProtocolChat, ProtocolAnthropic}, Efforts: []string{"low", "high"},
	}, NotifyPolicy: NotifyOnChange})

	run, results := env.runPlan(t, p.ID)
	if run.Status != storage.ModelEvalRunSucceeded || run.Total != 4 || run.Done != 4 || run.Passed != 4 {
		t.Fatalf("run = %+v", run)
	}
	if run.ActualCost <= 0 || run.OutputTokens <= 0 || run.FinishedAt == nil {
		t.Fatalf("run cost/tokens = %+v", run)
	}
	for _, r := range results {
		if r.RequestID == "" || r.InputTokens == 0 || r.OutputTokens == 0 || r.DurationMS < 0 || r.ActualCost <= 0 || r.AttemptCount != 1 {
			t.Fatalf("result fields missing: %+v", r)
		}
		// 所有协议（含 Anthropic thinking budget）的生效强度均回读写入用量日志
		if r.ReasoningEffort == "" || r.EffortEcho != r.ReasoningEffort || r.EffortMismatch || r.Warning != "" {
			t.Fatalf("effort fields: proto=%s req=%q echo=%q mismatch=%v warn=%q", r.Protocol, r.ReasoningEffort, r.EffortEcho, r.EffortMismatch, r.Warning)
		}
		if r.Protocol == ProtocolChat && (r.FirstTokenMS == nil || r.ClientFirstTokenMS == nil || r.TPS == nil) {
			t.Fatalf("stream timing missing: %+v", r)
		}
		if r.UpstreamModel != "test-model" || r.ProviderName != "p" {
			t.Fatalf("upstream info: %+v", r)
		}
	}
	if ev := env.notifier.events(); len(ev) != 0 {
		t.Fatalf("baseline pass must not notify: %v", ev)
	}

	// 答案变成 121：失败，每个序列合并成一条通知（按模型）
	env.upstream.set("答案是 121", 20)
	run, results = env.runPlan(t, p.ID)
	if run.Status != storage.ModelEvalRunFailed || run.Failed != 4 {
		t.Fatalf("fail run = %+v", run)
	}
	var verdict Verdict
	must(t, json.Unmarshal([]byte(results[0].Verdict), &verdict))
	if verdict.Status != storage.ModelEvalResultFail {
		t.Fatalf("verdict = %+v", verdict)
	}
	if ev := env.notifier.events(); !slices.Equal(ev, []storage.NotificationEvent{storage.EventModelEvalFailed}) {
		t.Fatalf("after fail events = %v", ev)
	}
	msg := env.notifier.msgs[0]
	if msg.ChannelID != 0 || msg.ModelName != "test-model" || msg.Extra["run_id"] != run.ID || msg.Extra["plan_id"] != p.ID {
		t.Fatalf("message = %+v", msg)
	}
	// 持续失败不重复发
	env.runPlan(t, p.ID)
	if ev := env.notifier.events(); len(ev) != 1 {
		t.Fatalf("repeat fail must dedupe: %v", ev)
	}
	// 恢复
	env.upstream.set("21", 20)
	env.runPlan(t, p.ID)
	if ev := env.notifier.events(); !slices.Equal(ev, []storage.NotificationEvent{storage.EventModelEvalFailed, storage.EventModelEvalRecovered}) {
		t.Fatalf("after recover events = %v", ev)
	}
}

func TestRunner_NotifyAlwaysSendsRunCompleted(t *testing.T) {
	env := newTestEnv(t)
	p := env.plan(t, PlanInput{Name: "p", RunSpec: RunSpec{
		GatewayKeyID: env.key.ID, Models: []string{"test-model"}, CaseIDs: []uint{env.candy(t).ID}, Protocols: []string{ProtocolResponses},
	}, NotifyPolicy: NotifyAlways})
	env.runPlan(t, p.ID)
	env.runPlan(t, p.ID)
	want := []storage.NotificationEvent{storage.EventModelEvalRunCompleted, storage.EventModelEvalRunCompleted}
	if ev := env.notifier.events(); !slices.Equal(ev, want) {
		t.Fatalf("events = %v", ev)
	}
}

func TestRunner_RejectsOverEstimate(t *testing.T) {
	env := newTestEnv(t)
	candy := env.candy(t)
	spec := RunSpec{GatewayKeyID: env.key.ID, Models: []string{"test-model"}, CaseIDs: []uint{candy.ID}, Protocols: []string{ProtocolChat}, MaxCostUSD: 0.0001}
	_, err := env.runner.Start(StartOptions{Spec: spec})
	var berr *BudgetError
	if !errors.As(err, &berr) || berr.Scope != "run" || berr.Estimate <= spec.MaxCostUSD {
		t.Fatalf("err = %v", err)
	}
	// 每日预算
	must(t, env.store.SaveSettings(&storage.ModelEvalSettings{DailyBudgetUSD: 0.0001, MaxItemsPerRun: 50}))
	spec.MaxCostUSD = 0
	_, err = env.runner.Start(StartOptions{Spec: spec})
	if !errors.As(err, &berr) || berr.Scope != "daily" {
		t.Fatalf("daily err = %v", err)
	}
	// 组合数上限
	must(t, env.store.SaveSettings(&storage.ModelEvalSettings{MaxItemsPerRun: 3}))
	spec.Repeat = 4
	_, err = env.runner.Start(StartOptions{Spec: spec})
	var tooMany *ErrTooManyItems
	if !errors.As(err, &tooMany) {
		t.Fatalf("too many err = %v", err)
	}
	if n := len(env.upstream.snapshot()); n != 0 {
		t.Fatalf("rejected runs must not call upstream: %d", n)
	}
}

func TestRunner_BudgetExceededSkipsRemaining(t *testing.T) {
	env := newTestEnv(t)
	c := env.customCase(t, "cheap", 10, false)
	// 预估：输出 10 token；实际：上游报 100000 输出 token（$1）
	env.upstream.set("21", 100000)
	p := env.plan(t, PlanInput{Name: "p", RunSpec: RunSpec{
		GatewayKeyID: env.key.ID, Models: []string{"test-model"}, CaseIDs: []uint{c.ID}, Protocols: []string{ProtocolChat},
		Repeat: 3, Concurrency: 1, MaxCostUSD: 0.5,
	}, NotifyPolicy: NotifyOnChange})
	run, results := env.runPlan(t, p.ID)
	if run.Status != storage.ModelEvalRunBudgetExceeded || run.Passed != 1 || run.Skipped != 2 {
		t.Fatalf("run = %+v", run)
	}
	if len(results) != 3 || results[1].Status != storage.ModelEvalResultSkipped || results[2].Status != storage.ModelEvalResultSkipped {
		t.Fatalf("results = %+v", results)
	}
	if !slices.Contains(env.notifier.events(), storage.EventModelEvalBudgetExceeded) {
		t.Fatalf("events = %v", env.notifier.events())
	}
	if n := len(env.upstream.snapshot()); n != 1 {
		t.Fatalf("upstream calls = %d", n)
	}
}

func TestRunner_CancelSkipsRemaining(t *testing.T) {
	env := newTestEnv(t)
	c := env.customCase(t, "slow", 10, true)
	env.upstream.mu.Lock()
	env.upstream.delay = 5 * time.Second
	env.upstream.mu.Unlock()
	run, err := env.runner.Start(StartOptions{Spec: RunSpec{
		GatewayKeyID: env.key.ID, Models: []string{"test-model"}, CaseIDs: []uint{c.ID}, Protocols: []string{ProtocolChat},
		Repeat: 3, Concurrency: 1,
	}})
	must(t, err)
	time.Sleep(200 * time.Millisecond)
	ok, err := env.runner.Cancel(run.ID)
	if err != nil || !ok {
		t.Fatalf("cancel: %v %v", ok, err)
	}
	final := env.waitRun(t, run.ID)
	if final.Status != storage.ModelEvalRunCanceled || final.Done != 3 || final.Skipped != 3 || final.Errored != 0 {
		t.Fatalf("run = %+v", final)
	}
	results, err := env.store.ListResults(run.ID)
	must(t, err)
	for _, r := range results {
		want := "skipped"
		if r.RepeatIndex == 0 {
			want = "canceled" // 执行中的那一项随 ctx 取消中止
		}
		if r.ErrorType != want {
			t.Fatalf("result #%d error type = %q, want %q", r.RepeatIndex, r.ErrorType, want)
		}
	}
}

func TestRunner_ConsecutiveFailsDisablePlan(t *testing.T) {
	env := newTestEnv(t)
	env.upstream.set("29", 20)
	cron := "0 * * * *"
	p := env.plan(t, PlanInput{Name: "p", RunSpec: RunSpec{
		GatewayKeyID: env.key.ID, Models: []string{"test-model"}, CaseIDs: []uint{env.candy(t).ID}, Protocols: []string{ProtocolChat},
	}, CronSpec: cron, NotifyPolicy: NotifyOnChange, ConsecutiveFailLimit: 2})
	if p.NextRunAt == nil {
		t.Fatal("enabled cron plan must have next_run_at")
	}
	env.runPlan(t, p.ID)
	env.runPlan(t, p.ID)
	got, err := env.store.FindPlan(p.ID)
	must(t, err)
	if got.Enabled || got.NextRunAt != nil || got.ConsecutiveFails != 2 || got.DisabledReason == "" {
		t.Fatalf("plan = %+v", got)
	}
	// 重新启用：清零计数并重算下次时间
	must(t, SetPlanEnabled(got, true, got.Enabled, time.Now()))
	if got.ConsecutiveFails != 0 || got.DisabledReason != "" || got.NextRunAt == nil {
		t.Fatalf("re-enable = %+v", got)
	}
}

// ---------- 调度器 ----------

func TestClaimPlanRun_OnlyOneWins(t *testing.T) {
	env := newTestEnv(t)
	p := env.plan(t, PlanInput{Name: "p", RunSpec: RunSpec{
		GatewayKeyID: env.key.ID, Models: []string{"m"}, CaseIDs: []uint{env.candy(t).ID}, Protocols: []string{ProtocolChat},
	}, CronSpec: "*/15 * * * *"})
	p, err := env.store.FindPlan(p.ID)
	must(t, err)
	expected := *p.NextRunAt
	next := expected.Add(15 * time.Minute)
	var wg sync.WaitGroup
	var mu sync.Mutex
	wins := 0
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, err := env.store.ClaimPlanRun(p.ID, expected, &next, time.Now())
			if err != nil {
				t.Error(err)
			}
			if ok {
				mu.Lock()
				wins++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if wins != 1 {
		t.Fatalf("wins = %d", wins)
	}
}

func TestScheduler_FiresOnceAndCatchesUpOnce(t *testing.T) {
	env := newTestEnv(t)
	p := env.plan(t, PlanInput{Name: "p", RunSpec: RunSpec{
		GatewayKeyID: env.key.ID, Models: []string{"test-model"}, CaseIDs: []uint{env.candy(t).ID}, Protocols: []string{ProtocolChat},
	}, CronSpec: "*/15 * * * *", Timezone: "Asia/Shanghai", NotifyPolicy: NotifyNever})
	// 模拟停机 3 小时：next_run_at 拨到过去（错过 12 次）
	past := normalizeScheduleTime(time.Now().Add(-3 * time.Hour))
	must(t, env.store.UpdatePlanFields(p.ID, map[string]any{"next_run_at": past}))

	// 两个实例同时扫描
	s1 := NewScheduler(env.store, env.runner, env.runner.log)
	s2 := NewScheduler(env.store, env.runner, env.runner.log)
	var wg sync.WaitGroup
	for _, s := range []*Scheduler{s1, s2} {
		wg.Add(1)
		go func(s *Scheduler) { defer wg.Done(); s.Tick() }(s)
	}
	wg.Wait()
	env.runner.Wait()
	s1.Tick()
	env.runner.Wait()

	runs, total, err := env.store.ListRuns(storage.ModelEvalRunQuery{PlanID: p.ID})
	must(t, err)
	if total != 1 || runs[0].Trigger != storage.ModelEvalTriggerSchedule || runs[0].Status != storage.ModelEvalRunSucceeded {
		t.Fatalf("runs = %d %+v", total, runs)
	}
	got, err := env.store.FindPlan(p.ID)
	must(t, err)
	if got.NextRunAt == nil || !got.NextRunAt.After(time.Now()) || got.NextRunAt.Sub(time.Now()) > 15*time.Minute {
		t.Fatalf("next_run_at = %v", got.NextRunAt)
	}
	if got.LastRunID != runs[0].ID {
		t.Fatalf("last_run_id = %d", got.LastRunID)
	}
}

func TestScheduler_SkipsWhenPreviousRunActive(t *testing.T) {
	env := newTestEnv(t)
	p := env.plan(t, PlanInput{Name: "p", RunSpec: RunSpec{
		GatewayKeyID: env.key.ID, Models: []string{"test-model"}, CaseIDs: []uint{env.candy(t).ID}, Protocols: []string{ProtocolChat},
	}, CronSpec: "0 * * * *"})
	id := p.ID
	now := time.Now()
	busy := &storage.ModelEvalRun{PlanID: &id, Trigger: storage.ModelEvalTriggerManual, Status: storage.ModelEvalRunRunning, HeartbeatAt: &now}
	must(t, env.store.CreateRun(busy))
	must(t, env.store.UpdatePlanFields(p.ID, map[string]any{"next_run_at": normalizeScheduleTime(now.Add(-time.Minute))}))
	NewScheduler(env.store, env.runner, env.runner.log).Tick()
	env.runner.Wait()
	_, total, err := env.store.ListRuns(storage.ModelEvalRunQuery{PlanID: p.ID})
	must(t, err)
	if total != 1 {
		t.Fatalf("busy plan must be skipped, runs = %d", total)
	}
	got, _ := env.store.FindPlan(p.ID)
	if got.NextRunAt == nil || !got.NextRunAt.After(now) {
		t.Fatalf("next_run_at must still advance: %v", got.NextRunAt)
	}
}

func TestScheduler_BudgetBlockedRecordsRunAndDisables(t *testing.T) {
	env := newTestEnv(t)
	p := env.plan(t, PlanInput{Name: "p", RunSpec: RunSpec{
		GatewayKeyID: env.key.ID, Models: []string{"test-model"}, CaseIDs: []uint{env.candy(t).ID}, Protocols: []string{ProtocolChat},
		MaxCostUSD: 0.0001,
	}, CronSpec: "0 * * * *", NotifyPolicy: NotifyOnChange})
	must(t, env.store.UpdatePlanFields(p.ID, map[string]any{"next_run_at": normalizeScheduleTime(time.Now().Add(-time.Minute))}))
	NewScheduler(env.store, env.runner, env.runner.log).Tick()
	runs, total, err := env.store.ListRuns(storage.ModelEvalRunQuery{PlanID: p.ID})
	must(t, err)
	if total != 1 || runs[0].Status != storage.ModelEvalRunBudgetExceeded || runs[0].Error == "" {
		t.Fatalf("runs = %+v", runs)
	}
	got, _ := env.store.FindPlan(p.ID)
	if got.Enabled || got.NextRunAt != nil {
		t.Fatalf("plan must be disabled: %+v", got)
	}
	if !slices.Equal(env.notifier.events(), []storage.NotificationEvent{storage.EventModelEvalBudgetExceeded}) {
		t.Fatalf("events = %v", env.notifier.events())
	}
}

func TestScheduler_FailsStaleRuns(t *testing.T) {
	env := newTestEnv(t)
	old := time.Now().Add(-10 * time.Minute)
	stale := &storage.ModelEvalRun{Trigger: storage.ModelEvalTriggerManual, Status: storage.ModelEvalRunRunning, HeartbeatAt: &old}
	must(t, env.store.CreateRun(stale))
	must(t, env.db.Model(stale).Update("created_at", old).Error)
	NewScheduler(env.store, env.runner, env.runner.log).Tick()
	got, _ := env.store.FindRun(stale.ID)
	if got.Status != storage.ModelEvalRunFailed || got.FinishedAt == nil {
		t.Fatalf("stale run = %+v", got)
	}
}

func TestRunner_ConcurrentStartPlanOnlyOneSucceeds(t *testing.T) {
	env := newTestEnv(t)
	c := env.customCase(t, "busy-plan", 10, false)
	env.upstream.mu.Lock()
	env.upstream.delay = 250 * time.Millisecond
	env.upstream.mu.Unlock()
	p := env.plan(t, PlanInput{Name: "p", RunSpec: RunSpec{
		GatewayKeyID: env.key.ID, Models: []string{"test-model"}, CaseIDs: []uint{c.ID}, Protocols: []string{ProtocolChat},
	}, NotifyPolicy: NotifyNever})

	const workers = 6
	start := make(chan struct{})
	var wg sync.WaitGroup
	var okCount, busyCount, otherErr int32
	for i := range workers {
		wg.Add(1)
		trigger := storage.ModelEvalTriggerManual
		if i%2 == 1 {
			trigger = storage.ModelEvalTriggerSchedule
		}
		go func(tr string) {
			defer wg.Done()
			<-start
			_, err := env.runner.StartPlan(p, tr)
			switch {
			case err == nil:
				atomic.AddInt32(&okCount, 1)
			case errors.Is(err, ErrPlanBusy):
				atomic.AddInt32(&busyCount, 1)
			default:
				t.Errorf("unexpected err: %v", err)
				atomic.AddInt32(&otherErr, 1)
			}
		}(trigger)
	}
	close(start)
	wg.Wait()
	env.runner.Wait()

	if okCount != 1 || busyCount != workers-1 || otherErr != 0 {
		t.Fatalf("ok=%d busy=%d other=%d", okCount, busyCount, otherErr)
	}
	_, total, err := env.store.ListRuns(storage.ModelEvalRunQuery{PlanID: p.ID})
	must(t, err)
	if total != 1 {
		t.Fatalf("runs created = %d, want 1", total)
	}
}

func TestRunner_DailyBudgetReservationConcurrentPlansAndCancelRollover(t *testing.T) {
	env := newTestEnv(t)
	// 单次预估 = 0.6（按次计费方便精确控制），每日预算 = 1.0 → 同时只能跑一个计划
	env.runner.pricer = fakePricer{
		"fixed-model": {BillingMode: pricing.BillingModePerRequest, PerRequestPrice: 0.6},
	}
	must(t, env.store.SaveSettings(&storage.ModelEvalSettings{DailyBudgetUSD: 1.0, MaxItemsPerRun: 50}))

	c := env.customCase(t, "daily-budget", 10, false)
	env.upstream.mu.Lock()
	env.upstream.delay = 2 * time.Second
	env.upstream.mu.Unlock()

	p1 := env.plan(t, PlanInput{Name: "p1", RunSpec: RunSpec{
		GatewayKeyID: env.key.ID, Models: []string{"fixed-model"}, CaseIDs: []uint{c.ID}, Protocols: []string{ProtocolChat},
	}, NotifyPolicy: NotifyNever})
	p2 := env.plan(t, PlanInput{Name: "p2", RunSpec: RunSpec{
		GatewayKeyID: env.key.ID, Models: []string{"fixed-model"}, CaseIDs: []uint{c.ID}, Protocols: []string{ProtocolChat},
	}, NotifyPolicy: NotifyNever})

	start := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	var started []*storage.ModelEvalRun
	var budgetErrs []*BudgetError
	for _, p := range []*storage.ModelEvalPlan{p1, p2} {
		wg.Add(1)
		go func(plan *storage.ModelEvalPlan) {
			defer wg.Done()
			<-start
			run, err := env.runner.StartPlan(plan, storage.ModelEvalTriggerManual)
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				started = append(started, run)
				return
			}
			var berr *BudgetError
			if errors.As(err, &berr) {
				budgetErrs = append(budgetErrs, berr)
			} else {
				t.Errorf("unexpected error: %v", err)
			}
		}(p)
	}
	close(start)
	wg.Wait()

	if len(started) != 1 || len(budgetErrs) != 1 {
		t.Fatalf("started=%d budgetErrs=%d", len(started), len(budgetErrs))
	}
	if budgetErrs[0].Scope != "daily" || !closeTo(budgetErrs[0].Spent, 0.6) {
		t.Fatalf("budgetErr = %+v", budgetErrs[0])
	}
	// 拒绝启动的计划不能留下 run 记录
	_, totalRuns, err := env.store.ListRuns(storage.ModelEvalRunQuery{})
	must(t, err)
	if totalRuns != 1 {
		t.Fatalf("total runs = %d, want 1", totalRuns)
	}
	// Prepare（估价 API）应把在跑的预留计入 DailySpentUSD 与 ExceedsDaily
	prep, err := env.runner.Prepare(SpecFromPlan(p2))
	must(t, err)
	if !prep.Estimate.ExceedsDaily || !closeTo(prep.Estimate.DailySpentUSD, 0.6) {
		t.Fatalf("prepare estimate = %+v", prep.Estimate)
	}

	// 取消在跑的 run 后预留必须释放，另一个计划可立即启动
	_, err = env.runner.Cancel(started[0].ID)
	must(t, err)
	env.runner.Wait()

	// 切到可控时钟测试跨日清零
	var nowMu sync.Mutex
	curNow := time.Date(2026, 12, 16, 23, 59, 0, 0, time.Local)
	env.runner.now = func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return curNow
	}
	runDay1, err := env.runner.StartPlan(p1, storage.ModelEvalTriggerManual)
	must(t, err)
	// 当日再启动 p2 被预留拦截
	if _, err := env.runner.StartPlan(p2, storage.ModelEvalTriggerManual); err == nil {
		t.Fatal("p2 should be blocked by day1 reservation")
	}
	// 跨日到次日 00:01：旧日预留自动清零，p2 可启动；随后取消两个 run 释放无害
	nowMu.Lock()
	curNow = time.Date(2026, 12, 17, 0, 1, 0, 0, time.Local)
	nowMu.Unlock()
	runDay2, err := env.runner.StartPlan(p2, storage.ModelEvalTriggerManual)
	must(t, err)
	_, _ = env.runner.Cancel(runDay1.ID)
	_, _ = env.runner.Cancel(runDay2.ID)
	env.runner.Wait()

	if rem := env.runner.reservedTotal(curNow); rem != 0 {
		t.Fatalf("reservation leaked after cancel/finish: %v", rem)
	}
}

func TestRunner_InflightCostPreventsConcurrentOverspend(t *testing.T) {
	env := newTestEnv(t)
	// 每项预估 $0.15，共 3 项总预估 $0.45 <= MaxCostUSD $0.50（可通过 Start）。
	// 并发=2：
	// - 第 1 项快速完成，实际花费 $0.30（< $0.50，单靠 actualCost 不会停）；
	// - 第 2 项卡在 barrier（在途预估 $0.15）；
	// - 第 3 项（预估 $0.15）准备启动时：actual($0.30) + inflight($0.15) + est($0.15) = $0.60 > $0.50 → 跳过！
	env.runner.pricer = fakePricer{
		"est-model": {BillingMode: pricing.BillingModePerRequest, PerRequestPrice: 0.15},
	}
	item2Started := make(chan struct{})
	releaseItem2 := make(chan struct{})
	item1Done := make(chan struct{})
	var callNum int32
	// 用独立 request_id + stubUsageLookup 给每次调用精确的实际费用（无真实网络、无 sleep 抖动）
	lookup := &stubUsageLookup{}
	lookup.set(
		storage.GatewayUsageLog{RequestID: "req-1", Attempt: 1, Success: true, StatusCode: 200, OutputTokens: 10, TotalCost: 0.30, ActualCost: 0.30},
		storage.GatewayUsageLog{RequestID: "req-2", Attempt: 1, Success: true, StatusCode: 200, OutputTokens: 10, TotalCost: 0.15, ActualCost: 0.15},
		storage.GatewayUsageLog{RequestID: "req-3", Attempt: 1, Success: true, StatusCode: 200, OutputTokens: 10, TotalCost: 0.15, ActualCost: 0.15},
	)
	env.runner.invoker = &Invoker{
		Usage:     lookup,
		UsageWait: 20 * time.Millisecond,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := atomic.AddInt32(&callNum, 1)
			w.Header().Set("Content-Type", "application/json")
			switch n {
			case 1:
				w.Header().Set(gateway.HeaderUpstreamOpsRequestID, "req-1")
				defer close(item1Done)
			case 2:
				w.Header().Set(gateway.HeaderUpstreamOpsRequestID, "req-2")
				close(item2Started)
				<-releaseItem2
			default:
				w.Header().Set(gateway.HeaderUpstreamOpsRequestID, "req-3")
			}
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"id":"c1","object":"chat.completion","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"21"}}]}`)
		}),
	}

	c := env.customCase(t, "inflight-budget", 10, false)
	run, err := env.runner.Start(StartOptions{Spec: RunSpec{
		GatewayKeyID: env.key.ID, Models: []string{"est-model"}, CaseIDs: []uint{c.ID}, Protocols: []string{ProtocolChat},
		Repeat: 3, Concurrency: 2, MaxCostUSD: 0.50,
	}})
	must(t, err)

	// 等第 1 项与第 2 项都已启动，再稍等主循环尝试调度第 3 项（此时第 1 项完成、第 2 项仍在途）
	<-item2Started
	<-item1Done
	// 轮询直到第 3 项被跳过写入库（最多 1s）
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		got, _ := env.store.FindRun(run.ID)
		if got != nil && got.Skipped >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(releaseItem2)

	final := env.waitRun(t, run.ID)
	if gotCalls := atomic.LoadInt32(&callNum); gotCalls != 2 {
		t.Fatalf("upstream calls = %d, want 2 (3rd item must be skipped by inflight budget)", gotCalls)
	}
	if final.Status != storage.ModelEvalRunBudgetExceeded || final.Passed != 2 || final.Skipped != 1 {
		t.Fatalf("run = %+v", final)
	}
	results, err := env.store.ListResults(run.ID)
	must(t, err)
	skippedFound := false
	for _, r := range results {
		if r.Status == storage.ModelEvalResultSkipped {
			skippedFound = true
			if !strings.Contains(r.ErrorMessage, "预估将超过费用上限") {
				t.Fatalf("skipped reason = %q", r.ErrorMessage)
			}
		}
	}
	if !skippedFound {
		t.Fatalf("expected a skipped result: %+v", results)
	}
}

func TestRunner_InflightZeroEstimateItemStillAllowed(t *testing.T) {
	env := newTestEnv(t)
	// unpriced 模型预估=0，即使已花 $0.40 且上限 $0.50，预估=0 的项仍允许执行
	env.runner.pricer = fakePricer{
		"priced-m": {BillingMode: pricing.BillingModePerRequest, PerRequestPrice: 0.40},
	}
	lookup := &stubUsageLookup{}
	lookup.set(
		storage.GatewayUsageLog{RequestID: "req-p", Attempt: 1, Success: true, StatusCode: 200, OutputTokens: 10, TotalCost: 0.40, ActualCost: 0.40},
		storage.GatewayUsageLog{RequestID: "req-f", Attempt: 1, Success: true, StatusCode: 200, OutputTokens: 10, TotalCost: 0, ActualCost: 0},
	)
	var n int32
	env.runner.invoker = &Invoker{
		Usage:     lookup,
		UsageWait: 20 * time.Millisecond,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if atomic.AddInt32(&n, 1) == 1 {
				w.Header().Set(gateway.HeaderUpstreamOpsRequestID, "req-p")
			} else {
				w.Header().Set(gateway.HeaderUpstreamOpsRequestID, "req-f")
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"id":"c1","object":"chat.completion","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"21"}}]}`)
		}),
	}
	c := env.customCase(t, "zero-est", 10, false)
	run, err := env.runner.Start(StartOptions{Spec: RunSpec{
		GatewayKeyID: env.key.ID, Models: []string{"priced-m", "unpriced-m"}, CaseIDs: []uint{c.ID}, Protocols: []string{ProtocolChat},
		Concurrency: 1, MaxCostUSD: 0.50,
	}})
	must(t, err)
	final := env.waitRun(t, run.ID)
	if final.Status != storage.ModelEvalRunSucceeded || final.Passed != 2 || final.Skipped != 0 {
		t.Fatalf("run = %+v", final)
	}
}

func TestRunner_ResultPersistenceFailureMarksRunFailed(t *testing.T) {
	t.Run("runItem save failure turns succeeded run into failed with error", func(t *testing.T) {
		env := newTestEnv(t)
		c := env.customCase(t, "save-fail", 10, false)
		var n int32
		env.runner.saveResultFn = func(res *storage.ModelEvalResult) error {
			if atomic.AddInt32(&n, 1) == 2 {
				return errors.New("disk full")
			}
			return env.store.CreateResult(res)
		}
		run, err := env.runner.Start(StartOptions{Spec: RunSpec{
			GatewayKeyID: env.key.ID, Models: []string{"test-model"}, CaseIDs: []uint{c.ID}, Protocols: []string{ProtocolChat},
			Repeat: 2, Concurrency: 1,
		}})
		must(t, err)
		final := env.waitRun(t, run.ID)
		if final.Status != storage.ModelEvalRunFailed {
			t.Fatalf("status = %s, want failed (run=%+v)", final.Status, final)
		}
		if !strings.Contains(final.Error, "1 条结果写入失败") || !strings.Contains(final.Error, "disk full") {
			t.Fatalf("error = %q", final.Error)
		}
	})

	t.Run("saveSkipped failure preserves budget_exceeded status and records error", func(t *testing.T) {
		env := newTestEnv(t)
		c := env.customCase(t, "skip-save-fail", 10, false)
		env.upstream.set("21", 100000) // 第一项实际 $1 > MaxCostUSD 0.5 → 其余项跳过
		env.runner.saveResultFn = func(res *storage.ModelEvalResult) error {
			if res.Status == storage.ModelEvalResultSkipped {
				return errors.New("insert skipped boom")
			}
			return env.store.CreateResult(res)
		}
		run, err := env.runner.Start(StartOptions{Spec: RunSpec{
			GatewayKeyID: env.key.ID, Models: []string{"test-model"}, CaseIDs: []uint{c.ID}, Protocols: []string{ProtocolChat},
			Repeat: 2, Concurrency: 1, MaxCostUSD: 0.5,
		}})
		must(t, err)
		final := env.waitRun(t, run.ID)
		if final.Status != storage.ModelEvalRunBudgetExceeded {
			t.Fatalf("status = %s, want budget_exceeded", final.Status)
		}
		if !strings.Contains(final.Error, "1 条结果写入失败") || !strings.Contains(final.Error, "insert skipped boom") {
			t.Fatalf("error = %q", final.Error)
		}
	})
}
