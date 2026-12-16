package modeleval

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/bejix/upstream-ops/backend/notify"
	"github.com/bejix/upstream-ops/backend/storage"
)

// 文本字段落库上限。
const (
	maxOutputTextBytes    = 256 << 10
	maxReasoningTextBytes = 64 << 10
	maxRawOutputBytes     = 64 << 10
)

// KeyLookup 网关密钥查询（由 storage.GatewayKeys 实现）。
type KeyLookup interface {
	FindByID(id uint) (*storage.GatewayKey, error)
}

// ErrPlanBusy 计划上一次运行尚未结束。
var ErrPlanBusy = errors.New("该计划上一次运行尚未结束")

// BudgetError 预估费用超过单次上限或当日剩余预算，拒绝启动。
type BudgetError struct {
	// Scope：run（单次上限）| daily（每日预算）
	Scope    string
	Estimate float64
	Limit    float64
	Spent    float64
}

func (e *BudgetError) Error() string {
	if e.Scope == "daily" {
		return fmt.Sprintf("预估费用 $%.4f 加上今日已用 $%.4f 超过每日测试预算 $%.4f", e.Estimate, e.Spent, e.Limit)
	}
	return fmt.Sprintf("预估费用 $%.4f 超过单次费用上限 $%.4f", e.Estimate, e.Limit)
}

// RunnerDeps 运行器依赖。
type RunnerDeps struct {
	Store    *storage.ModelEvals
	Keys     KeyLookup
	Invoker  *Invoker
	Pricer   Pricer
	Notifier Notifier
	Log      *slog.Logger
}

// Runner 执行运行：组合展开、并发上限、单项超时、取消与费用控制。
type Runner struct {
	store    *storage.ModelEvals
	keys     KeyLookup
	invoker  *Invoker
	pricer   Pricer
	notifier Notifier
	log      *slog.Logger

	now            func() time.Time
	heartbeatEvery time.Duration
	saveResultFn   func(*storage.ModelEvalResult) error // 测试用结果持久化钩子；nil 时调用 r.store.CreateResult

	startMu sync.Mutex // 串行化 Start 的每日预算校验、预留与创建

	budgetMu    sync.Mutex
	reserved    map[uint]float64 // 进程内运行中的每日预算预留（runID -> EstimatedCost）
	reservedDay string           // 预留所属本地自然日，跨日清零

	mu     sync.Mutex
	active map[uint]context.CancelFunc
	subs   map[uint]map[chan struct{}]struct{}

	baseCtx    context.Context
	baseCancel context.CancelFunc
	wg         sync.WaitGroup
}

// NewRunner 构造运行器。
func NewRunner(d RunnerDeps) *Runner {
	ctx, cancel := context.WithCancel(context.Background())
	log := d.Log
	if log == nil {
		log = slog.Default()
	}
	return &Runner{
		store: d.Store, keys: d.Keys, invoker: d.Invoker, pricer: d.Pricer, notifier: d.Notifier, log: log,
		now:            time.Now,
		heartbeatEvery: 15 * time.Second,
		reserved:       map[uint]float64{},
		active:         map[uint]context.CancelFunc{},
		subs:           map[uint]map[chan struct{}]struct{}{},
		baseCtx:        ctx,
		baseCancel:     cancel,
	}
}

// Prepared 校验与展开后的运行。
type Prepared struct {
	Spec     RunSpec
	Key      *storage.GatewayKey
	Cases    []storage.ModelEvalCase
	Items    []Item
	PerItem  []float64
	Estimate *Estimate
}

// startOfDay 本地自然日零点（每日预算口径）。
func startOfDay(t time.Time) time.Time {
	y, m, d := t.Date()
	return time.Date(y, m, d, 0, 0, 0, 0, t.Location())
}

func budgetDayKey(t time.Time) string {
	return startOfDay(t).Format("2006-01-02")
}

// reservedTotal 返回当日进程内其它未结束运行的预算预留合计；跨日自动清零旧日预留。
func (r *Runner) reservedTotal(now time.Time) float64 {
	today := budgetDayKey(now)
	r.budgetMu.Lock()
	defer r.budgetMu.Unlock()
	if r.reservedDay != today {
		clear(r.reserved)
		r.reservedDay = today
	}
	var sum float64
	for _, v := range r.reserved {
		sum += v
	}
	return sum
}

func (r *Runner) reserveBudget(runID uint, amount float64, now time.Time) {
	today := budgetDayKey(now)
	r.budgetMu.Lock()
	if r.reserved == nil {
		r.reserved = map[uint]float64{}
	}
	if r.reservedDay != today {
		clear(r.reserved)
		r.reservedDay = today
	}
	r.reserved[runID] = amount
	r.budgetMu.Unlock()
}

func (r *Runner) releaseReservation(runID uint) {
	r.budgetMu.Lock()
	delete(r.reserved, runID)
	r.budgetMu.Unlock()
}

// Prepare 校验规格、密钥与用例，展开组合并预估费用（不检查是否超限）。
func (r *Runner) Prepare(spec RunSpec) (*Prepared, error) {
	if err := spec.Normalize(); err != nil {
		return nil, err
	}
	key, err := r.keys.FindByID(spec.GatewayKeyID)
	if err != nil {
		return nil, fmt.Errorf("网关密钥 %d 不存在", spec.GatewayKeyID)
	}
	if key.Status != storage.GatewayKeyStatusActive {
		return nil, fmt.Errorf("网关密钥「%s」未启用", key.Name)
	}
	cases, err := r.store.FindCasesByIDs(spec.CaseIDs)
	if err != nil {
		return nil, err
	}
	if len(cases) != len(spec.CaseIDs) {
		return nil, errors.New("部分用例不存在")
	}
	for i := range cases {
		if err := validateCaseForRun(&cases[i]); err != nil {
			return nil, err
		}
	}
	settings, err := r.store.GetSettings()
	if err != nil {
		return nil, err
	}
	limit := EffectiveMaxItems(spec.MaxItems, settings.MaxItemsPerRun)
	items, err := Expand(spec, cases, limit)
	if err != nil {
		return nil, err
	}
	est, per, err := EstimateItems(r.pricer, r.store, items)
	if err != nil {
		return nil, err
	}
	est.MaxItems = limit
	est.MaxCostUSD = spec.MaxCostUSD
	est.ExceedsMaxCost = spec.MaxCostUSD > 0 && est.TotalCost > spec.MaxCostUSD
	est.DailyBudgetUSD = settings.DailyBudgetUSD
	if settings.DailyBudgetUSD > 0 {
		now := r.now()
		spent, err := r.store.SumActualCostSince(startOfDay(now))
		if err != nil {
			return nil, err
		}
		spent += r.reservedTotal(now)
		est.DailySpentUSD = spent
		est.ExceedsDaily = spent+est.TotalCost > settings.DailyBudgetUSD
	}
	return &Prepared{Spec: spec, Key: key, Cases: cases, Items: items, PerItem: per, Estimate: est}, nil
}

// StartOptions 启动参数。
type StartOptions struct {
	Spec    RunSpec
	Trigger string
	Plan    *storage.ModelEvalPlan
}

// Start 校验、预估并在后台执行；预估超过单次上限或当日预算时返回 *BudgetError。
func (r *Runner) Start(opts StartOptions) (*storage.ModelEvalRun, error) {
	prep, err := r.Prepare(opts.Spec)
	if err != nil {
		return nil, err
	}
	est := prep.Estimate
	if est.ExceedsMaxCost {
		return nil, &BudgetError{Scope: "run", Estimate: est.TotalCost, Limit: prep.Spec.MaxCostUSD}
	}
	var fpSnap *dubiasSnapshot
	if hasFingerprintCase(prep.Cases) {
		checkCtx, checkCancel := context.WithTimeout(r.baseCtx, 2*time.Minute)
		fpSnap, err = preflightFingerprintSnapshot(checkCtx)
		checkCancel()
		if err != nil {
			return nil, err
		}
	}

	r.startMu.Lock()
	defer r.startMu.Unlock()

	if opts.Plan != nil {
		busy, err := r.store.HasActiveRun(opts.Plan.ID)
		if err != nil {
			return nil, err
		}
		if busy {
			return nil, ErrPlanBusy
		}
	}

	settings, err := r.store.GetSettings()
	if err != nil {
		return nil, err
	}
	now := r.now()
	dailyBudget := settings.DailyBudgetUSD
	var spent, othersReserved float64
	if dailyBudget > 0 {
		spent, err = r.store.SumActualCostSince(startOfDay(now))
		if err != nil {
			return nil, err
		}
		othersReserved = r.reservedTotal(now)
		if spent+othersReserved+est.TotalCost > dailyBudget {
			return nil, &BudgetError{
				Scope: "daily", Estimate: est.TotalCost, Limit: dailyBudget, Spent: spent + othersReserved,
			}
		}
	}

	trigger := opts.Trigger
	if trigger == "" {
		trigger = storage.ModelEvalTriggerManual
	}
	run := &storage.ModelEvalRun{
		Trigger:        trigger,
		Status:         storage.ModelEvalRunRunning,
		GatewayKeyID:   prep.Key.ID,
		GatewayGroupID: prep.Key.GroupID,
		ConfigSnapshot: mustJSON(prep.Spec),
		Total:          len(prep.Items),
		EstimatedCost:  est.TotalCost,
		MaxCost:        prep.Spec.MaxCostUSD,
		StartedAt:      &now,
		HeartbeatAt:    &now,
	}
	if opts.Plan != nil {
		id := opts.Plan.ID
		run.PlanID = &id
		run.PlanName = opts.Plan.Name
		created, err := r.store.CreateRunIfPlanIdle(run)
		if err != nil {
			return nil, err
		}
		if !created {
			return nil, ErrPlanBusy
		}
	} else {
		if err := r.store.CreateRun(run); err != nil {
			return nil, err
		}
	}

	r.reserveBudget(run.ID, est.TotalCost, now)
	dailyRemain := -1.0
	if dailyBudget > 0 {
		dailyRemain = dailyBudget - spent - othersReserved
		if dailyRemain < 0 {
			dailyRemain = 0
		}
	}
	ctx, cancel := context.WithCancel(withDubiasSnapshot(r.baseCtx, fpSnap))
	r.mu.Lock()
	r.active[run.ID] = cancel
	r.mu.Unlock()
	snapshot := *run
	r.wg.Add(1)
	go r.execute(ctx, cancel, run, prep, dailyRemain)
	return &snapshot, nil
}

// StartPlan 运行计划；上一次未结束时返回 ErrPlanBusy。
func (r *Runner) StartPlan(plan *storage.ModelEvalPlan, trigger string) (*storage.ModelEvalRun, error) {
	busy, err := r.store.HasActiveRun(plan.ID)
	if err != nil {
		return nil, err
	}
	if busy {
		return nil, ErrPlanBusy
	}
	run, err := r.Start(StartOptions{Spec: SpecFromPlan(plan), Trigger: trigger, Plan: plan})
	if err != nil {
		return nil, err
	}
	_ = r.store.UpdatePlanFields(plan.ID, map[string]any{"last_run_id": run.ID})
	return run, nil
}

// Cancel 取消运行：本实例执行中的直接取消；同时写入取消标记，其它实例在心跳时读取。
func (r *Runner) Cancel(runID uint) (bool, error) {
	r.mu.Lock()
	cancel, local := r.active[runID]
	r.mu.Unlock()
	marked, err := r.store.RequestCancel(runID)
	if local {
		cancel()
	}
	return local || marked, err
}

// IsActive 运行是否在本实例执行中。
func (r *Runner) IsActive(runID uint) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.active[runID]
	return ok
}

// Subscribe 订阅运行进度（每完成一项发一次信号）。返回的函数用于退订。
func (r *Runner) Subscribe(runID uint) (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	r.mu.Lock()
	if r.subs[runID] == nil {
		r.subs[runID] = map[chan struct{}]struct{}{}
	}
	r.subs[runID][ch] = struct{}{}
	r.mu.Unlock()
	return ch, func() {
		r.mu.Lock()
		delete(r.subs[runID], ch)
		if len(r.subs[runID]) == 0 {
			delete(r.subs, runID)
		}
		r.mu.Unlock()
	}
}

func (r *Runner) publish(runID uint) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for ch := range r.subs[runID] {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// Shutdown 取消所有运行并等待收尾（最多 timeout）。
func (r *Runner) Shutdown(timeout time.Duration) {
	r.baseCancel()
	done := make(chan struct{})
	go func() {
		r.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		r.log.Warn("model eval runner shutdown timeout")
	}
}

// Wait 等待所有运行结束（测试用）。
func (r *Runner) Wait() { r.wg.Wait() }

// tally 运行计数（受 execute 内的互斥锁保护）。
type tally struct {
	done, passed, failed, errored, pending, skipped, info, warnings int
	inTok, outTok, reasonTok                                        int64
	totalCost, actualCost                                           float64
}

func (t *tally) add(res *storage.ModelEvalResult) {
	t.done++
	switch res.Status {
	case storage.ModelEvalResultPass:
		t.passed++
	case storage.ModelEvalResultFail:
		t.failed++
	case storage.ModelEvalResultError:
		t.errored++
	case storage.ModelEvalResultPendingReview:
		t.pending++
	case storage.ModelEvalResultSkipped:
		t.skipped++
	case storage.ModelEvalResultInfo:
		t.info++
	}
	if res.Warning != "" {
		t.warnings++
	}
	t.inTok += int64(res.InputTokens + res.CacheReadTokens)
	t.outTok += int64(res.OutputTokens)
	t.reasonTok += int64(res.ReasoningTokens)
	t.totalCost += res.TotalCost
	t.actualCost += res.ActualCost
}

func (t *tally) fields() map[string]any {
	return map[string]any{
		"done": t.done, "passed": t.passed, "failed": t.failed, "errored": t.errored,
		"pending_review": t.pending, "skipped": t.skipped, "info": t.info, "warnings": t.warnings,
		"input_tokens": t.inTok, "output_tokens": t.outTok, "reasoning_tokens": t.reasonTok,
		"total_cost": t.totalCost, "actual_cost": t.actualCost,
	}
}

// finalRunStatus 运行最终状态。
func finalRunStatus(canceled, budgetHit bool, t *tally) string {
	switch {
	case canceled:
		return storage.ModelEvalRunCanceled
	case budgetHit:
		return storage.ModelEvalRunBudgetExceeded
	}
	// info（只记录不判定）与待复核都不算失败
	ok := t.passed + t.pending + t.info
	bad := t.failed + t.errored
	switch {
	case ok+bad == 0:
		return storage.ModelEvalRunFailed
	case bad == 0:
		return storage.ModelEvalRunSucceeded
	case ok == 0:
		return storage.ModelEvalRunFailed
	}
	return storage.ModelEvalRunPartial
}

// budgetReached 已用费用是否达到单次上限或当日剩余预算（limit / dailyRemain 小于 0 表示不限）。
func budgetReached(spent, limit, dailyRemain float64) bool {
	if limit > 0 && spent >= limit {
		return true
	}
	return dailyRemain >= 0 && spent >= dailyRemain
}

// budgetExceeded 预估累计费用是否会超过单次上限或当日剩余预算（limit / dailyRemain 小于 0 表示不限）。
func budgetExceeded(projected, limit, dailyRemain float64) bool {
	if limit > 0 && projected > limit {
		return true
	}
	return dailyRemain >= 0 && projected > dailyRemain
}

// applyResultSaveFailure 当存在结果落库失败时，避免运行被误标为 succeeded/partial，并拼接明确错误说明。
func applyResultSaveFailure(status, existingErr string, failCount int, firstErr error) (string, string) {
	if failCount <= 0 {
		return status, existingErr
	}
	saveMsg := fmt.Sprintf("%d 条结果写入失败：%v", failCount, firstErr)
	if status != storage.ModelEvalRunCanceled && status != storage.ModelEvalRunBudgetExceeded {
		status = storage.ModelEvalRunFailed
	}
	if existingErr != "" {
		return status, existingErr + "；" + saveMsg
	}
	return status, saveMsg
}

func (r *Runner) saveResult(res *storage.ModelEvalResult) error {
	if r.saveResultFn != nil {
		return r.saveResultFn(res)
	}
	return r.store.CreateResult(res)
}

func (r *Runner) execute(ctx context.Context, cancel context.CancelFunc, run *storage.ModelEvalRun, prep *Prepared, dailyRemain float64) {
	defer r.wg.Done()
	defer func() {
		r.releaseReservation(run.ID)
		r.mu.Lock()
		delete(r.active, run.ID)
		r.mu.Unlock()
		cancel()
		r.publish(run.ID)
	}()
	stopHB := r.startHeartbeat(ctx, cancel, run.ID)

	spec := prep.Spec
	limit := spec.MaxCostUSD
	var (
		mu            sync.Mutex
		writeMu       sync.Mutex // 串行化进度写库，保证落库的计数单调递增
		t             tally
		inflightCost  float64
		budgetHit     bool
		saveFailCount int
		firstSaveErr  error
		wg            sync.WaitGroup
	)
	record := func(res *storage.ModelEvalResult, est float64, saveErr error) {
		mu.Lock()
		if est > 0 {
			inflightCost -= est
			if inflightCost < 0 {
				inflightCost = 0
			}
		}
		if saveErr != nil {
			saveFailCount++
			if firstSaveErr == nil {
				firstSaveErr = saveErr
			}
		}
		t.add(res)
		if budgetReached(t.actualCost, limit, dailyRemain) {
			budgetHit = true
		}
		mu.Unlock()
		writeMu.Lock()
		mu.Lock()
		fields := t.fields()
		mu.Unlock()
		if err := r.store.UpdateRunFields(run.ID, fields); err != nil {
			r.log.Warn("model eval update run progress failed", "run_id", run.ID, "err", err)
		}
		writeMu.Unlock()
		r.publish(run.ID)
	}
	over := func() bool {
		mu.Lock()
		defer mu.Unlock()
		if budgetReached(t.actualCost, limit, dailyRemain) {
			budgetHit = true
			return true
		}
		return false
	}
	tryReserveItem := func(est float64) (bool, string) {
		mu.Lock()
		defer mu.Unlock()
		if budgetReached(t.actualCost, limit, dailyRemain) {
			budgetHit = true
			return false, "已达费用上限，跳过"
		}
		if est > 0 && budgetExceeded(t.actualCost+inflightCost+est, limit, dailyRemain) {
			budgetHit = true
			return false, "预估将超过费用上限，跳过"
		}
		inflightCost += est
		return true, ""
	}
	sem := make(chan struct{}, spec.Concurrency)
	for i, it := range prep.Items {
		est := prep.PerItem[i]
		if ctx.Err() != nil {
			res, err := r.saveSkipped(run, it, est, r.cancelReason())
			record(res, 0, err)
			continue
		}
		if over() {
			res, err := r.saveSkipped(run, it, est, "已达费用上限，跳过")
			record(res, 0, err)
			continue
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			res, err := r.saveSkipped(run, it, est, r.cancelReason())
			record(res, 0, err)
			continue
		}
		if ctx.Err() != nil {
			<-sem
			res, err := r.saveSkipped(run, it, est, r.cancelReason())
			record(res, 0, err)
			continue
		}
		// 等待并发槽期间其它项可能已把费用推过上限，或在途预估叠加当前项将超过上限
		if ok, reason := tryReserveItem(est); !ok {
			<-sem
			res, err := r.saveSkipped(run, it, est, reason)
			record(res, 0, err)
			continue
		}
		wg.Add(1)
		go func(it Item, est float64) {
			defer wg.Done()
			defer func() { <-sem }()
			res, err := r.runItem(ctx, run, it, spec, est)
			record(res, est, err)
		}(it, est)
	}
	wg.Wait()
	stopHB()

	canceled := ctx.Err() != nil
	mu.Lock()
	status := finalRunStatus(canceled, budgetHit, &t)
	fields := t.fields()
	actualCost := t.actualCost
	failedSaves := saveFailCount
	saveErr := firstSaveErr
	mu.Unlock()
	finished := r.now()
	var errMsg string
	switch {
	case canceled && r.baseCtx.Err() != nil:
		errMsg = "服务停止，运行中断"
	case status == storage.ModelEvalRunBudgetExceeded:
		if budgetReached(actualCost, limit, dailyRemain) {
			errMsg = fmt.Sprintf("实际费用 $%.4f 已达上限，剩余项已跳过", actualCost)
		} else {
			errMsg = fmt.Sprintf("预估将超过费用上限（实际费用 $%.4f），部分项已跳过", actualCost)
		}
	}
	if failedSaves > 0 {
		status, errMsg = applyResultSaveFailure(status, errMsg, failedSaves, saveErr)
		r.log.Error("model eval run result persistence failed", "run_id", run.ID, "failed_count", failedSaves, "err", saveErr)
	}
	fields["status"] = status
	fields["finished_at"] = finished
	fields["heartbeat_at"] = finished
	if errMsg != "" {
		fields["error"] = errMsg
	}
	if err := r.store.UpdateRunFields(run.ID, fields); err != nil {
		r.log.Error("model eval finalize run failed", "run_id", run.ID, "err", err)
	}
	if run.PlanID != nil && !canceled {
		r.afterPlanRun(run.ID, *run.PlanID, prep.Spec.Models)
	}
}

func (r *Runner) cancelReason() string {
	if r.baseCtx.Err() != nil {
		return "服务停止，跳过"
	}
	return "运行已取消，跳过"
}

// startHeartbeat 定期写心跳，并读取其它实例写入的取消标记。
func (r *Runner) startHeartbeat(ctx context.Context, cancel context.CancelFunc, runID uint) func() {
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(r.heartbeatEvery)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = r.store.UpdateRunFields(runID, map[string]any{"heartbeat_at": r.now()})
				if requested, err := r.store.IsCancelRequested(runID); err == nil && requested {
					cancel()
				}
			}
		}
	}()
	return func() {
		close(stop)
		<-done
	}
}

// baseResult 结果的公共字段。
func (r *Runner) baseResult(run *storage.ModelEvalRun, it Item, est float64) storage.ModelEvalResult {
	var planID uint
	if run.PlanID != nil {
		planID = *run.PlanID
	}
	return storage.ModelEvalResult{
		RunID: run.ID, PlanID: planID, CaseID: it.Case.ID, CaseKey: it.Case.Key, CaseVersion: it.Case.Version,
		Model: it.Model, Protocol: it.Protocol, ReasoningEffort: it.Effort, RepeatIndex: it.RepeatIndex,
		SeriesKey:     SeriesKey(planID, it.Model, it.Case.Key, it.Protocol, it.Effort),
		ComboKey:      ComboKey(it.Model, it.Case.Key, it.Protocol, it.Effort),
		EstimatedCost: est,
		Stream:        it.Case.Stream,
		CreatedAt:     r.now(),
	}
}

func (r *Runner) saveSkipped(run *storage.ModelEvalRun, it Item, est float64, reason string) (*storage.ModelEvalResult, error) {
	res := r.baseResult(run, it, est)
	res.Status = storage.ModelEvalResultSkipped
	res.ErrorType = "skipped"
	res.ErrorMessage = reason
	err := r.saveResult(&res)
	if err != nil {
		r.log.Error("model eval save skipped result failed", "run_id", run.ID, "err", err)
	}
	return &res, err
}

// runItem 执行一个组合并落库结果；返回结果及落库错误（落库失败不可静默忽略）。
func (r *Runner) runItem(ctx context.Context, run *storage.ModelEvalRun, it Item, spec RunSpec, est float64) (result *storage.ModelEvalResult, saveErr error) {
	res := r.baseResult(run, it, est)
	started := r.now()
	res.StartedAt = &started
	defer func() {
		if err := r.saveResult(&res); err != nil {
			r.log.Error("model eval save result failed", "run_id", run.ID, "err", err)
			saveErr = err
		}
		result = &res
	}()

	exec, err := ExecutorFor(it.Case)
	if err != nil {
		setError(&res, "config", err.Error())
		return &res, nil
	}
	judge, err := JudgeFor(it.Case.JudgeType)
	if err != nil {
		setError(&res, "config", err.Error())
		return &res, nil
	}
	prompts, err := exec.Prompts(ctx, it.Case)
	if err != nil {
		setError(&res, "config", err.Error())
		return &res, nil
	}
	itemCtx, cancel := context.WithTimeout(ctx, time.Duration(spec.TimeoutSec)*time.Second)
	defer cancel()

	outs := make([]ModelOutput, 0, len(prompts))
	var textAll, reasonAll, rawAll strings.Builder
	var warnings []string
	for _, p := range prompts {
		res.Stream = p.Stream
		inv := r.invoker.Invoke(itemCtx, InvokeRequest{
			GatewayKeyID: spec.GatewayKeyID, Protocol: it.Protocol, Model: it.Model, Prompt: p, Effort: it.Effort,
		})
		if w := applyInvoke(&res, inv, it.Effort); w != "" {
			warnings = append(warnings, w)
		}
		textAll.WriteString(inv.Output.Text)
		reasonAll.WriteString(inv.Output.Reasoning)
		rawAll.Write(inv.Body)
		if typ, msg := invokeFailure(inv); typ != "" {
			setError(&res, typ, msg)
			if typ == "canceled" {
				// 用户取消或服务停止中止的项不算模型错误，与未开始的项一样记为跳过
				res.Status = storage.ModelEvalResultSkipped
			}
			break
		}
		outs = append(outs, ModelOutput{
			Text: inv.Output.Text, Reasoning: inv.Output.Reasoning, FinishReason: inv.Output.FinishReason,
			ExpectedCount: p.ExpectedCount,
		})
	}
	full := textAll.String()
	res.OutputSHA256 = SHA256Hex(full)
	var t1, t2, t3 bool
	res.OutputText, t1 = truncateBytes(full, maxOutputTextBytes)
	res.ReasoningText, t2 = truncateBytes(reasonAll.String(), maxReasoningTextBytes)
	res.RawOutput, t3 = truncateBytes(rawAll.String(), maxRawOutputBytes)
	res.OutputTruncated = t1 || t2 || t3
	res.Warning = strings.Join(warnings, "；")
	if res.Status != "" {
		return &res, nil
	}
	judgeCtx := withFingerprintExpect(itemCtx, FingerprintExpect{Families: spec.FingerprintExpect, TopK: spec.FingerprintTopK})
	verdict, err := judge.Judge(judgeCtx, it.Case, outs)
	if err != nil {
		setError(&res, "judge", err.Error())
		return &res, nil
	}
	res.Status = verdict.Status
	res.NeedsReview = verdict.NeedsReview
	if w, _ := verdict.Detail["warning"].(string); w != "" {
		if res.Warning != "" {
			res.Warning += "；"
		}
		res.Warning += w
	}
	if top1, _ := verdict.Detail["top1"].(string); top1 != "" {
		res.FingerprintTop1 = truncateRunes(top1, 200)
	}
	res.Verdict = mustJSON(verdict)
	return &res, nil
}

func setError(res *storage.ModelEvalResult, typ, msg string) {
	res.Status = storage.ModelEvalResultError
	res.ErrorType = typ
	res.ErrorMessage = msg
}

// invokeFailure 判断调用是否失败，返回 (错误类型, 说明)；成功返回空串。
func invokeFailure(inv *InvokeResult) (string, string) {
	if inv.Err != nil {
		switch {
		case errors.Is(inv.Err, context.DeadlineExceeded):
			return "timeout", "请求超时"
		case errors.Is(inv.Err, context.Canceled):
			return "canceled", "运行已取消"
		}
		return "request", inv.Err.Error()
	}
	if inv.HTTPStatus >= 400 {
		msg := inv.Output.ErrorMessage
		if msg == "" {
			msg, _ = truncateBytes(strings.TrimSpace(string(inv.Body)), 512)
		}
		return "http", fmt.Sprintf("HTTP %d：%s", inv.HTTPStatus, msg)
	}
	if inv.Output.ErrorMessage != "" {
		return "upstream", inv.Output.ErrorMessage
	}
	if u := inv.FinalUsage; u != nil && !u.Success && u.ErrorType != "client" {
		msg := u.ErrorMessage
		if msg == "" {
			msg = "网关记录本次请求失败"
		}
		return "upstream", msg
	}
	return "", ""
}

// applyInvoke 把调用结果写入结果行（多次请求时 token 与费用累加），返回强度校验提示。
func applyInvoke(res *storage.ModelEvalResult, inv *InvokeResult, effort string) string {
	res.RequestID = inv.RequestID
	res.HTTPStatus = inv.HTTPStatus
	res.FinishReason = truncateRunes(inv.Output.FinishReason, 60)
	res.ClientDurationMS += inv.ClientDurationMS
	if res.ClientFirstTokenMS == nil {
		res.ClientFirstTokenMS = inv.ClientFirstTokenMS
	}
	res.AttemptCount += len(inv.Attempts)
	for _, a := range inv.Attempts {
		res.TotalCost += a.TotalCost
		res.ActualCost += a.ActualCost
	}
	u := inv.FinalUsage
	if u == nil {
		res.DurationMS += inv.ClientDurationMS
		return ""
	}
	res.InputTokens += u.InputTokens
	res.OutputTokens += u.OutputTokens
	res.ReasoningTokens += u.ReasoningTokens
	res.CacheReadTokens += u.CacheReadTokens
	res.DurationMS += u.DurationMS
	if res.FirstTokenMS == nil {
		res.FirstTokenMS = u.FirstTokenMS
	}
	res.UpstreamModel = u.UpstreamModel
	res.UpstreamProtocol = u.UpstreamProtocol
	res.ProviderName = u.ProviderName
	res.SourceGroupName = u.SourceGroupName
	res.RouteID = u.RouteID
	res.ChannelID = u.ChannelID
	res.GatewayProviderID = u.GatewayProviderID
	res.EffortEcho = u.ReasoningEffort
	res.TPS, res.TPSIncludesFirstToken = computeTPS(res.OutputTokens, res.DurationMS, res.FirstTokenMS, u.Stream)
	mismatch, warn := compareEffort(effort, inv.ExpectedEffort, u.ReasoningEffort)
	if mismatch {
		res.EffortMismatch = true
	}
	return warn
}

// computeTPS 流式：输出 token / (总耗时 - 首字时间)；非流式或缺首字时间：按总耗时（含首字等待）。
func computeTPS(outTokens int, durationMS int64, firstTokenMS *int64, stream bool) (*float64, bool) {
	if outTokens <= 0 || durationMS <= 0 {
		return nil, false
	}
	if stream && firstTokenMS != nil && durationMS > *firstTokenMS {
		v := float64(outTokens) / (float64(durationMS-*firstTokenMS) / 1000)
		return &v, false
	}
	v := float64(outTokens) / (float64(durationMS) / 1000)
	return &v, true
}

// truncateBytes 按字节截断并保持 UTF-8 完整。
func truncateBytes(s string, max int) (string, bool) {
	if len(s) <= max {
		return s, false
	}
	cut := max
	for cut > 0 && cut < len(s) && (s[cut]&0xC0) == 0x80 {
		cut--
	}
	return s[:cut], true
}

// afterPlanRun 计划运行结束后：更新序列状态并按通知策略发送；更新连续失败计数，达到上限自动停用。
func (r *Runner) afterPlanRun(runID, planID uint, models []string) {
	plan, err := r.store.FindPlan(planID)
	if err != nil {
		return
	}
	run, err := r.store.FindRun(runID)
	if err != nil {
		return
	}
	results, err := r.store.ListResults(runID)
	if err != nil {
		r.log.Warn("model eval load results failed", "run_id", runID, "err", err)
		return
	}
	now := r.now()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	policy := plan.NotifyPolicy
	if !validNotifyPolicy(policy) {
		policy = NotifyOnChange
	}
	var failed, recovered []*seriesAgg
	for _, agg := range aggregateSeries(plan.ID, results) {
		prev, err := r.store.FindSeriesState(agg.Key)
		if err != nil {
			continue
		}
		event, next := decideSeries(prev, agg, plan.ID, run.ID, policy, now)
		if err := r.store.UpsertSeriesState(&next); err != nil {
			r.log.Warn("model eval save series state failed", "err", err)
			continue
		}
		switch event {
		case storage.EventModelEvalFailed:
			failed = append(failed, agg)
		case storage.EventModelEvalRecovered:
			recovered = append(recovered, agg)
		}
	}
	var msgs []notify.Message
	for _, m := range buildSeriesMessages(storage.EventModelEvalFailed, run, plan, failed) {
		msgs = append(msgs, m)
	}
	for _, m := range buildSeriesMessages(storage.EventModelEvalRecovered, run, plan, recovered) {
		msgs = append(msgs, m)
	}
	msgs = append(msgs, r.reviewAndFingerprintNotices(plan, run, results, policy, now)...)
	if policy != NotifyNever {
		if run.Status == storage.ModelEvalRunBudgetExceeded {
			msgs = append(msgs, buildBudgetMessage(plan, run.ID, models, run.Error))
		}
		if policy == NotifyAlways {
			msgs = append(msgs, buildRunCompletedMessage(run, plan, models))
		}
	}

	// 连续失败：整次运行没有任何通过（含待复核）记一次失败；通过或部分通过清零；预算触顶不计
	fields := map[string]any{"last_run_id": run.ID}
	switch run.Status {
	case storage.ModelEvalRunFailed:
		plan.ConsecutiveFails++
	case storage.ModelEvalRunSucceeded, storage.ModelEvalRunPartial:
		plan.ConsecutiveFails = 0
	}
	fields["consecutive_fails"] = plan.ConsecutiveFails
	if plan.ConsecutiveFailLimit > 0 && plan.ConsecutiveFails >= plan.ConsecutiveFailLimit && plan.Enabled {
		fields["enabled"] = false
		fields["next_run_at"] = nil
		fields["disabled_reason"] = fmt.Sprintf("连续失败 %d 次，已自动停用", plan.ConsecutiveFails)
		if policy != NotifyNever {
			msgs = append(msgs, buildPlanDisabledMessage(plan, run, models))
		}
	}
	if err := r.store.UpdatePlanFields(plan.ID, fields); err != nil {
		r.log.Warn("model eval update plan failed", "plan_id", plan.ID, "err", err)
	}
	r.send(ctx, msgs)
}

func (r *Runner) send(ctx context.Context, msgs []notify.Message) {
	if r.notifier == nil {
		return
	}
	for _, m := range msgs {
		if err := r.notifier.Dispatch(ctx, m); err != nil {
			r.log.Warn("model eval notify failed", "event", m.Event, "err", err)
		}
	}
}

// notifyBudgetBlocked 定时运行因预算被拒绝时通知（每日预算按自然日去重）。
func (r *Runner) notifyBudgetBlocked(plan *storage.ModelEvalPlan, berr *BudgetError, disabled bool) {
	if r.notifier == nil || plan.NotifyPolicy == NotifyNever {
		return
	}
	now := r.now()
	if berr.Scope == "daily" {
		key := budgetStateKey(plan.ID)
		prev, err := r.store.FindSeriesState(key)
		if err == nil && prev != nil && prev.LastNotifiedAt != nil && startOfDay(prev.LastNotifiedAt.In(now.Location())).Equal(startOfDay(now)) {
			return
		}
		state := storage.ModelEvalSeriesState{SeriesKey: key, PlanID: plan.ID, LastStatus: "budget", LastNotifiedStatus: "budget", LastNotifiedAt: &now}
		if prev != nil {
			state.ID = prev.ID
		}
		_ = r.store.UpsertSeriesState(&state)
	}
	reason := berr.Error() + "，本次定时运行未启动"
	if disabled {
		reason += "；计划已停用，请调整组合或上限后重新启用"
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	r.send(ctx, []notify.Message{buildBudgetMessage(plan, 0, SpecFromPlan(plan).Models, reason)})
}
