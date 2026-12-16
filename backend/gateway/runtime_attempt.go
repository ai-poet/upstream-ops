// 数据面：一次上游尝试。
//
// 解析目标 → 定上游协议 → 转换请求 → 发送 → 成功回包 / 已提交的流收尾 / 失败分类。
// 每次尝试记一条用量；返回值告诉 tryRoute 接下来怎么走（见 attemptNext）。
package gateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/gateway/protocol"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/tidwall/gjson"
)

// runAttempt 一次上游尝试；budget 是本路由剩下的重试次数（失败后由它决定重试还是收尾、冷却）。
func (rt *Runtime) runAttempt(req *relayRequest, at *relayAttempt, st *failoverState, budget *routeTryBudget) attemptNext {
	at.meta = usageRecordMeta{
		InboundEndpoint: req.in.Path,
		InboundProtocol: string(req.in.Kind),
		ServiceTier:     req.serviceTier,
		ReasoningEffort: at.reasoningEffort,
		Attempt:         at.no,
		AttemptKind:     at.kind,
	}
	if next := rt.prepareAttempt(req, at, st); next != attemptProceed {
		return next
	}
	out := rt.sendAttempt(req, at)
	// 已向客户端写出 SSE：不能再重试/顺延，直接记账并结束本次请求。
	if req.stream && out.Committed {
		rt.finishCommittedStream(req, at, out)
		return attemptDone
	}
	if out.failed() {
		return rt.handleAttemptFailure(req, at, st, out, budget)
	}
	rt.writeAttemptSuccess(req, at, out)
	return attemptDone
}

// prepareAttempt 解析上游目标、定上游协议、按协议转换请求。
// 路由配置有误或协议接不住时记一条配置错误并换路由；请求本身有误时结束请求、回 400。
func (rt *Runtime) prepareAttempt(req *relayRequest, at *relayAttempt, st *failoverState) attemptNext {
	c, kind, path := req.c, req.in.Kind, req.in.Path
	target, err := rt.resolveUpstreamTarget(&at.route)
	if err != nil {
		st.lastErr = err
		info := usageErrorInfo{
			Type:    "config",
			Summary: err.Error(),
			Detail:  fmt.Sprintf("config error\nroute_id: %d\nsource_kind: %s\nerror: %s\n", at.route.ID, at.route.NormalizeSourceKind(), err.Error()),
		}
		rt.markTrail(at, &info, failoverReasonConfig, rt.failoverNextAction(req, st))
		rt.recordAttempt(req, at, usageOutcome{errInfo: info})
		// 配置错误：不再重试同路由，进入顺延判断
		return attemptNextRoute
	}
	at.target = target
	// 转发：组+路由 UA 三选一（透传 / 组 / 自定义）
	applyRouteUserAgent(target, req.group, &at.route)

	// 推理意图优先级：映射目标后缀 > 客户端后缀 > 入站 body 显式意图。
	// 兜底确保直接调用 prepareAttempt 时同样剥离映射目标后缀。
	suffixIntent := at.reasoningIntent
	if !suffixIntent.IsSet() && req.reasoningIntent.IsSet() {
		suffixIntent = req.reasoningIntent
	}
	if base, intent := protocol.ParseReasoningSuffix(at.upstreamModel); intent.IsSet() {
		at.upstreamModel, suffixIntent = base, intent
	}
	at.reasoningIntent = suffixIntent
	if !req.bodyReasoningIntentParsed {
		req.bodyReasoningIntent = protocol.RequestIntent(kind, req.body)
		req.bodyReasoningIntentParsed = true
	}
	bodyIntent := req.bodyReasoningIntent
	finalIntent := bodyIntent
	fromSuffix := false
	if suffixIntent.IsSet() {
		finalIntent = suffixIntent
		fromSuffix = true
	}

	// 协议：路由显式优先；route=auto 且为 provider 时用 provider 默认
	at.upstreamKind = routeUpstreamKind(&at.route, target, kind, at.upstreamModel)
	// 透传端点不跨协议：上游协议跟随入站（Gemini 透传的路由已在选路时过滤）
	if protocol.IsPassthroughEndpoint(path) {
		at.upstreamKind = protocol.NormalizeKind(kind)
	}
	// legacy completions 不跨协议
	if protocol.IsOpenAIFamily(kind) && strings.Contains(path, "/completions") && !strings.Contains(path, "/chat/") {
		if at.upstreamKind == protocolAnthropic || at.upstreamKind == protocol.KindOpenAIResponses || at.upstreamKind == protocol.KindGemini {
			return st.fail(newGatewayError(http.StatusBadRequest, "invalid_request_error",
				"protocol conversion for /v1/completions is not supported; use /v1/chat/completions"))
		}
		at.upstreamKind = protocol.KindOpenAIChat
	}

	body := req.body
	if isMultipartContentType(req.contentType) && at.upstreamModel != "" &&
		(at.upstreamModel != req.model || (req.rawModel != "" && at.upstreamModel != req.rawModel)) {
		body = rewriteMultipartModel(req.contentType, req.body, at.upstreamModel)
	}
	// 入站 Anthropic body 原生 thinking.disabled（无模型后缀）转 OpenAI 家族时不下发 reasoning_effort:none，
	// 保持原 anthropicIntentToOpenAIEffort 的旧模型兼容行为；客户端或映射目标显式后缀 (none) 仍按统一语义下发 none。
	omitAnthropicDisabledForOpenAI := !fromSuffix &&
		protocol.NormalizeKind(kind) == protocol.KindAnthropic &&
		finalIntent.Mode == protocol.ReasoningNone &&
		protocol.IsOpenAIFamily(at.upstreamKind)

	// 跨协议转 Anthropic 且存在最终推理意图时，先剥离源推理字段再转换，
	// 避免 relaykit / legacy 提前抬高 max_tokens 或丢掉 temperature / top_p，再由 ApplyReasoningIntentForModel 统一渲染。
	// 入站 Anthropic disabled 转 OpenAI 时也先剥离，确保两引擎都不写入 reasoning_effort:none。
	bodyForPlan := body
	if !protocol.IsPassthroughEndpoint(path) && finalIntent.IsSet() &&
		protocol.NeedsBodyConvert(kind, at.upstreamKind) &&
		(protocol.NormalizeKind(at.upstreamKind) == protocol.KindAnthropic || omitAnthropicDisabledForOpenAI) {
		bodyForPlan = protocol.StripRequestReasoning(kind, body)
	}
	fwdBody, upstreamPath, plan, convErr := planUpstreamRequest(req.convCtx, bodyForPlan, kind, at.upstreamKind, req.model, at.upstreamModel, req.stream, path)
	if convErr == nil && !protocol.IsPassthroughEndpoint(path) && finalIntent.IsSet() && (plan.Converted || fromSuffix) {
		if omitAnthropicDisabledForOpenAI {
			fwdBody = protocol.StripRequestReasoning(at.upstreamKind, fwdBody)
		} else {
			var applyErr error
			fwdBody, applyErr = protocol.ApplyReasoningIntentForModel(at.upstreamKind, fwdBody, finalIntent, at.upstreamModel)
			if applyErr != nil {
				convErr = &errProtocolConvert{err: applyErr}
			}
		}
	}
	if convErr != nil {
		// 这条路由的上游协议接不住该请求：记一条配置错误，换下一条路由
		st.lastErr = convErr
		st.lastStatus = 0
		at.meta.UpstreamProtocol = string(at.upstreamKind)
		at.meta.ProtocolConverted = true
		info := usageErrorInfo{
			Type:    "config",
			Summary: convErr.Error(),
			Detail:  fmt.Sprintf("protocol convert failed\nroute_id: %d\ninbound: %s\nupstream: %s\nerror: %s\n", at.route.ID, kind, at.upstreamKind, convErr.Error()),
		}
		// 请求里的图片 / 文件下载失败：换哪条路由都一样，直接回 400
		mediaErr := mediaFetchFailure(req.convCtx)
		action := rt.failoverNextAction(req, st)
		if mediaErr != nil {
			action = nextActionStop
		}
		rt.markTrail(at, &info, failoverReasonProtocolConvert, action)
		rt.recordAttempt(req, at, usageOutcome{errInfo: info})
		if mediaErr != nil {
			return st.fail(newGatewayError(http.StatusBadRequest, "invalid_request_error", "failed to load media from the request: "+mediaErr.Error()))
		}
		return attemptNextRoute
	}
	plan.GeminiArray = req.in.GeminiArray
	// 上次在这条路由上撞了 thinking 签名错误：去掉 thinking 块再发（同 sub2api FilterThinkingBlocksForRetry）
	if at.stripThinking && protocol.NormalizeKind(at.upstreamKind) == protocol.KindAnthropic {
		fwdBody = filterThinkingBlocksForRetry(fwdBody, at.upstreamModel)
	}
	// 查询串：没做协议转换（同协议、透传端点）时原样带给上游，如 Anthropic 的 ?beta=true、Azure 的 ?api-version=；
	// 跨协议时上游端点换了，原查询串对它没有意义，不带。网关自己的 ?key= / ?api_key= 已在 forwardQuery 去掉
	if req.query != "" && (!plan.Converted || protocol.IsPassthroughEndpoint(path)) {
		upstreamPath = appendQuery(upstreamPath, req.query)
	}

	at.plan = plan
	at.call = upstreamCall{
		target:            target,
		path:              upstreamPath,
		method:            c.Request.Method,
		header:            c.Request.Header,
		body:              fwdBody,
		kind:              at.upstreamKind,
		stream:            req.stream,
		firstTokenTimeout: at.firstTokenTimeout,
	}
	at.meta.UpstreamEndpoint = upstreamPath
	at.meta.UpstreamProtocol = string(at.upstreamKind)
	at.meta.ProtocolConverted = plan.Converted
	at.meta.UpstreamURL = joinUpstreamURL(target.BaseURL, upstreamPath)
	at.meta.BillingInput = req.billing
	if !protocol.IsPassthroughEndpoint(path) && looksLikeJSONObject(fwdBody) {
		at.reasoningEffort = effectiveAttemptReasoningEffort(
			at.upstreamKind, at.upstreamModel, req.model, fwdBody,
			finalIntent, at.stripThinking,
		)
		at.meta.ReasoningEffort = at.reasoningEffort
	}
	return attemptProceed
}

// effectiveAttemptReasoningEffort 从最终发往上游的请求 body 计算本次尝试实际生效的推理强度标签，
// 用于用量日志展示、计费倍率（ReasoningEffortMultipliers）与模型测试回读。
func effectiveAttemptReasoningEffort(
	upstreamKind protocolKind,
	upstreamModel, requestedModel string,
	fwdBody []byte,
	finalIntent protocol.ReasoningIntent,
	strippedThinking bool,
) string {
	upKind := protocol.NormalizeKind(upstreamKind)
	if eff := protocol.EffectiveReasoningFromBody(upKind, fwdBody); eff != "" {
		return eff
	}
	// 签名降级重试已删除 thinking 块：不再沿用原意图或回退模型名，计费倍率回归默认 1x。
	if strippedThinking {
		return ""
	}
	// 最终 body 仍含 thinking.type=enabled/adaptive 且无显式 budget/effort（如国产模型）：按白名单兜底 high。
	if bodyHasThinkingEnabled(fwdBody) {
		return ApplyThinkingEnabledEffortFallback("", true, upstreamModel, requestedModel)
	}
	// 请求带了显式意图但最终 body 未写入（如 Anthropic max_tokens 压掉 thinking、OpenAI auto 或 Anthropic disabled 省略、Gemini 2.0 剥离）：
	// 视为未生效，不回退到模型名推导。
	if finalIntent.IsSet() {
		return ""
	}
	// 未显式指定推理参数：尝试从模型名末段推导（如 o3-high）。
	derived := deriveReasoningEffortFromModel(upstreamModel)
	if derived == "" {
		derived = deriveReasoningEffortFromModel(requestedModel)
	}
	return derived
}

// sendAttempt 发给上游。流式边读上游 SSE 边写客户端（Committed 后禁止 retry/failover）；非流式整包读回。
func (rt *Runtime) sendAttempt(req *relayRequest, at *relayAttempt) attemptOutcome {
	ctx := req.c.Request.Context()
	start := time.Now()
	var out attemptOutcome
	if req.stream {
		rt.metrics.streamStarted()
		out.streamAttemptResult = rt.forwardStreamPlan(ctx, req.c, at.call, at.plan)
		rt.metrics.streamEnded()
	} else {
		r := &out.streamAttemptResult
		r.Status, r.Headers, r.Body, r.FirstTokenMS, r.Err = rt.forwardOnce(ctx, at.call)
	}
	out.durationMS = time.Since(start).Milliseconds()
	return out
}

// writeAttemptSuccess 非流式成功：整包转换后写出，恢复路由调度并记账。
func (rt *Runtime) writeAttemptSuccess(req *relayRequest, at *relayAttempt, out attemptOutcome) {
	c := req.c
	tokens := parseUsageByKind(out.Body, false, at.upstreamKind)
	at.meta.BillingInput = req.billing.WithResponse(out.Body)
	clientBody := rt.convertResponseWithPlan(c.Request.Context(), out.Body, at.plan)
	// 路由开了「生图结果 url 转 base64」：只有 url 的图片由网关下载回填 b64_json（同 sub2api）
	if at.route.ImagesURLToB64JSON && isImagesResultEndpoint(req.in.Path) && !clientWantsImageURL(req.contentType, req.body) {
		clientBody = rt.backfillImagesB64JSON(c.Request.Context(), req.id, clientBody)
	}
	if at.plan.Converted && rt.Log != nil && len(clientBody) == 0 && len(out.Body) > 0 {
		rt.Log.Warn("response convert produced empty body")
	}
	if protocol.IsPassthroughEndpoint(req.in.Path) && c.Request.Method != http.MethodGet {
		rt.tasks.remember(req.group.ID, at.route.ID, taskIDsFromResponse(out.Body))
	}
	copyResponseHeaders(c.Writer.Header(), out.Headers)
	if at.plan.Converted {
		c.Writer.Header().Del("Content-Length")
		c.Header("Content-Type", "application/json")
	}
	c.Status(out.Status)
	_, _ = c.Writer.Write(clientBody)
	// 成功：立刻恢复调度；连续成功达到阈值后自动清除错误残留展示
	rt.noteRouteSuccess(&at.route)
	rt.recordAttempt(req, at, usageOutcome{
		tokens: tokens, status: out.Status, success: true,
		durationMS: out.durationMS, firstTokenMS: out.FirstTokenMS,
	})
}

// finishCommittedStream 已向客户端写出 SSE 的流（成功、出错或客户端断开）：只记账，不再重试/顺延。
// 客户端在 commit 后、终端帧交付前断开：记 success=true + error_type=client。
// 若已写出 [DONE]/message_stop 后客户端才关连接，forwardStream 会清掉 client 标记，记普通成功。
func (rt *Runtime) finishCommittedStream(req *relayRequest, at *relayAttempt, out attemptOutcome) {
	at.meta.BillingInput = req.billing.WithResponse(out.Body)
	onlyClientDisconnect := isClientDisconnectAfterCommit(out.ClientDisconnected, out.StreamErr)
	// 仅客户端断开仍算业务成功；真实 stream 错误才算失败。
	success := out.StreamErr == nil || onlyClientDisconnect
	errInfo := rt.committedStreamErrorInfo(req, at, out, onlyClientDisconnect)
	if success {
		rt.noteRouteSuccess(&at.route)
	} else {
		rt.metrics.streamFailed()
	}
	if !success && rt.Log != nil {
		rt.Log.Warn("gateway stream ended with error after commit",
			"request_id", req.id,
			"attempt", at.no,
			"route_id", at.route.ID,
			"upstream_url", at.meta.UpstreamURL,
			"err", errInfo.Summary,
			"client_disconnected", out.ClientDisconnected,
			"input_tokens", out.Tokens.InputTokens,
			"output_tokens", out.Tokens.OutputTokens,
		)
	}
	// status 通常为 200；保留已 drain 的 tokens（含客户端断开后的用量同步）。
	status := out.Status
	if status == 0 {
		status = http.StatusOK
	}
	rt.recordAttempt(req, at, usageOutcome{
		tokens: out.Tokens, status: status, success: success, errInfo: errInfo,
		durationMS: out.durationMS, firstTokenMS: out.FirstTokenMS,
	})
}

// committedStreamErrorInfo 已提交的流的错误说明：客户端断开记 client，流中途出错记 transport，正常结束为空。
func (rt *Runtime) committedStreamErrorInfo(req *relayRequest, at *relayAttempt, out attemptOutcome, onlyClientDisconnect bool) usageErrorInfo {
	if !onlyClientDisconnect && out.StreamErr == nil {
		return usageErrorInfo{}
	}
	method, upstreamURL := req.c.Request.Method, at.meta.UpstreamURL
	gwCfg := rt.gatewayRuntime()
	headerJSON := formatDebugHeaders(out.Headers, gwCfg.UsageErrorHeadersJSONBytes, gwCfg.UsageErrorHeaderValueRunes)
	headerPlain := formatHeadersPlain(out.Headers, gwCfg.UsageErrorHeaderValueRunes)
	var detail strings.Builder
	if !onlyClientDisconnect {
		fmt.Fprintf(&detail,
			"stream error after commit\nmethod: %s\nurl: %s\nerror: %s\nclient_disconnected: %v\n",
			method, upstreamURL, out.StreamErr.Error(), out.ClientDisconnected,
		)
		appendUpstreamHeadersToDetail(&detail, headerPlain)
		return usageErrorInfo{
			Type:            "transport",
			Summary:         out.StreamErr.Error(),
			Detail:          detail.String(),
			UpstreamHeaders: headerJSON,
		}
	}

	tokens := out.Tokens
	fmt.Fprintf(&detail,
		"client disconnected after stream commit\nmethod: %s\nurl: %s\nnote: 已继续读取上游以同步 usage/计费；上游可能仍完整计费\n",
		method, upstreamURL,
	)
	if out.StreamErr != nil {
		fmt.Fprintf(&detail, "stream_err: %s\n", out.StreamErr.Error())
	}
	fmt.Fprintf(&detail,
		"tokens: input=%d output=%d cache_read=%d cache_creation=%d\n",
		tokens.InputTokens, tokens.OutputTokens, tokens.CacheReadTokens, tokens.CacheCreationTokens,
	)
	appendUpstreamHeadersToDetail(&detail, headerPlain)
	if rt.Log != nil {
		rt.Log.Info("gateway stream client disconnected after commit",
			"request_id", req.id,
			"attempt", at.no,
			"route_id", at.route.ID,
			"upstream_url", upstreamURL,
			"input_tokens", tokens.InputTokens,
			"output_tokens", tokens.OutputTokens,
			"cache_read", tokens.CacheReadTokens,
		)
	}
	return usageErrorInfo{
		Type:            "client",
		Summary:         "客户端主动断开（已尽量同步上游用量）",
		Detail:          detail.String(),
		UpstreamHeaders: headerJSON,
	}
}

// handleAttemptFailure 上游失败（未提交给客户端）：分类后决定回显、同路由重试、顺延或放弃，
// 必要时暂停 / 停用路由，并记一条用量。
func (rt *Runtime) handleAttemptFailure(req *relayRequest, at *relayAttempt, st *failoverState, out attemptOutcome, budget *routeTryBudget) attemptNext {
	c := req.c
	// 200 空流但携带上游结构化 JSON 错误体（如 quota exhausted / overloaded）：
	// 提取语义状态码参与失败分类，避免一律按 transport 重试；对外与详情使用安全转换后的错误体。
	effectiveStatus := out.Status
	effectiveErr := out.Err
	structuredEmptyStream := false
	var safeEmptyBody []byte
	if errors.Is(out.Err, errEmptyUpstreamStream) {
		if semStatus, ok := emptyStreamJSONErrorStatus(out.Body); ok {
			structuredEmptyStream = true
			effectiveStatus = semStatus
			effectiveErr = nil
			safeEmptyBody = safeEmptyStreamErrorBody(out.Body, req.in.Kind, at.upstreamKind, at.plan != nil && at.plan.Converted, semStatus)
		} else {
			// 非结构化或超长截断后无法识别的空流：对外错误与 lastErr 仅保留安全摘要，绝不拼入原始非 SSE 文本。
			effectiveErr = errEmptyUpstreamStream
		}
	}
	var errInfo usageErrorInfo
	if structuredEmptyStream {
		errInfo = rt.buildUpstreamErrorInfoCfg(rt.gatewayRuntime(), nil, effectiveStatus, out.Headers, safeEmptyBody, at.meta.UpstreamURL, c.Request.Method)
	} else {
		errInfo = rt.attemptErrorInfo(req, at, out)
	}
	// 客户端断开 / 请求 context 已取消：父 context 污染会导致后续重试/顺延全部变成
	// "context canceled"，且误伤路由冷却。此类错误应立刻停止，不再重试/顺延/冷却。
	clientCanceled := isClientContextError(out.Err, c) || out.ClientDisconnected
	if clientCanceled {
		annotateClientContextError(&errInfo, c, at.meta.UpstreamURL, c.Request.Method, out.Err)
	}
	decision := rt.classifyFailure(req.group, effectiveStatus, out.Headers, out.Body, effectiveErr, req.in.TaskID != "", req.model, at.upstreamModel)
	// 这条路由没有这个模型：10 分钟内同模型的请求把它排到最后（见 session_affinity.go）
	if decision.Action == failSkipRoute && decision.Reason == "model_unavailable" {
		rt.modelGaps.note(at.route.ID, req.model)
	}
	st.lastEcho, st.lastHeaders = false, nil
	if effectiveErr != nil {
		st.lastErr = effectiveErr
	} else {
		st.lastStatus = effectiveStatus
		if structuredEmptyStream {
			st.lastEcho = decision.Action == failSwitchRoute
			st.lastBody = safeEmptyBody
		} else {
			st.lastEcho, st.lastHeaders = decision.Action == failSwitchRoute, out.Headers
			st.lastBody = convertErrorBody(out.Body, req.in.Kind, at.upstreamKind, at.plan.Converted)
		}
		st.lastErr = fmt.Errorf("upstream status %d: %s", effectiveStatus, errInfo.Summary)
	}
	failed := usageOutcome{
		tokens:       out.Tokens,
		status:       effectiveStatus,
		errInfo:      errInfo,
		durationMS:   out.durationMS,
		firstTokenMS: out.FirstTokenMS,
		err:          effectiveErr,
	}

	// thinking 签名错误：去掉 thinking 块在同一路由补试一次，不占组配置的重试次数（同 sub2api）
	if !clientCanceled && shouldRetryWithoutThinking(at, out) {
		at.stripThinking = true
		rt.markTrail(at, &failed.errInfo, failoverReasonThinkingSignature, nextActionRetryWithoutThinking)
		rt.recordAttempt(req, at, failed)
		budget.backoff = 0
		return attemptRetry
	}

	// 不可重试的错误（默认 4xx、上下文超长等）：直接回显给客户端
	if decision.Action == failStop && !clientCanceled && effectiveErr == nil {
		rt.markTrail(at, &failed.errInfo, decision.Reason, nextActionStop)
		rt.recordAttempt(req, at, failed)
		var echoHeaders http.Header
		if !structuredEmptyStream {
			echoHeaders = out.Headers
		}
		return st.fail(upstreamError(effectiveStatus, st.lastBody, echoHeaders))
	}

	// 还能不能在本路由重试：组配置的次数用完后，传输层瞬时错误还可补试一次
	transient := isTransientTransportError(effectiveErr)
	willRetry := !clientCanceled && req.policy.enabled && decision.Action == failRetry && budget.take(transient)
	if !clientCanceled { // 客户端取消不冷却
		at.meta.CooldownUntil = rt.pauseRouteAfterFailure(req, at, decision, errInfo, effectiveStatus, !willRetry, transient)
	}
	var action string
	switch {
	case clientCanceled:
		action = nextActionClientGone
	case !req.policy.enabled:
		action = nextActionStop
	case willRetry:
		action = nextActionRetrySameRoute
	default:
		action = rt.failoverNextAction(req, st)
	}
	reason := decision.Reason
	if clientCanceled {
		reason = ""
	}
	rt.markTrail(at, &failed.errInfo, reason, action)
	rt.recordAttempt(req, at, failed)
	if rt.Log != nil {
		rt.Log.Warn("gateway upstream fail",
			"request_id", req.id,
			"attempt", at.no,
			"attempt_kind", at.kind,
			"route_id", at.route.ID,
			"status", effectiveStatus,
			"upstream_url", at.meta.UpstreamURL,
			"err", errInfo.Summary,
			"decision", decision.Reason,
			"client_canceled", clientCanceled,
		)
	}
	// 客户端已取消：立刻结束，避免用已取消 context 继续打上游
	if clientCanceled || !req.policy.enabled {
		return attemptGiveUp
	}
	// 只有可重试错误才在同路由重试；其余直接顺延
	if willRetry {
		return attemptRetry
	}
	return attemptNextRoute
}

// maxSafeEmptyStreamErrorBytes 对外回显的空流安全错误消息字节上限。
const maxSafeEmptyStreamErrorBytes = 512

var (
	reTruncJSONErrMarker = regexp.MustCompile(`(?i)"error"\s*:\s*[\{"]|"type"\s*:\s*"error"`)
	reTruncJSONStatusNum = regexp.MustCompile(`(?i)"(?:status_code|status|code)"\s*:\s*"?([45]\d{2})"?`)
	reTruncJSONTypeField = regexp.MustCompile(`(?i)"(?:type|status|code)"\s*:\s*"([^"\\]*(?:\\.[^"\\]*)*)"`)
	reTruncJSONMsgField  = regexp.MustCompile(`(?i)"message"\s*:\s*"([^"\\]*(?:\\.[^"\\]*)*)(?:"|$)`)
	reTruncJSONErrStr    = regexp.MustCompile(`(?i)"error"\s*:\s*"([^"\\]*(?:\\.[^"\\]*)*)(?:"|$)`)
)

func unescapeTruncatedJSONString(raw string) string {
	bs := 0
	for i := len(raw) - 1; i >= 0 && raw[i] == '\\'; i-- {
		bs++
	}
	if bs%2 == 1 {
		raw = raw[:len(raw)-1]
	}
	var out string
	if err := json.Unmarshal([]byte(`"`+raw+`"`), &out); err == nil {
		return out
	}
	return raw
}

// extractTruncatedJSONErrorFields 从被 maxNonSSEErrorText 截断而失效的 JSON 错误前缀中尽力提取错误类型、状态码与消息。
func extractTruncatedJSONErrorFields(raw []byte) (hasMarker bool, statusCode int, types []string, msg string) {
	s := string(raw)
	if !reTruncJSONErrMarker.MatchString(s) {
		return false, 0, nil, ""
	}
	hasMarker = true
	if m := reTruncJSONStatusNum.FindStringSubmatch(s); len(m) > 1 {
		if n, err := strconv.Atoi(m[1]); err == nil && n >= 400 && n <= 599 {
			statusCode = n
		}
	}
	for _, m := range reTruncJSONTypeField.FindAllStringSubmatch(s, -1) {
		if len(m) > 1 {
			if v := strings.TrimSpace(unescapeTruncatedJSONString(m[1])); v != "" {
				types = append(types, v)
			}
		}
	}
	if m := reTruncJSONMsgField.FindStringSubmatch(s); len(m) > 1 {
		msg = strings.TrimSpace(unescapeTruncatedJSONString(m[1]))
	} else if m := reTruncJSONErrStr.FindStringSubmatch(s); len(m) > 1 {
		msg = strings.TrimSpace(unescapeTruncatedJSONString(m[1]))
	}
	return hasMarker, statusCode, types, msg
}

func classifyEmptyStreamErrorStatus(combined string) int {
	combined = strings.ToLower(strings.TrimSpace(combined))
	switch {
	case strings.Contains(combined, "insufficient_quota"),
		strings.Contains(combined, "rate_limit"),
		strings.Contains(combined, "resource_exhausted"):
		return http.StatusTooManyRequests
	case strings.Contains(combined, "authentication"),
		strings.Contains(combined, "unauthenticated"),
		strings.Contains(combined, "invalid_api_key"),
		strings.Contains(combined, "unauthorized"):
		return http.StatusUnauthorized
	case strings.Contains(combined, "permission"),
		strings.Contains(combined, "forbidden"):
		return http.StatusForbidden
	case strings.Contains(combined, "invalid_request"),
		strings.Contains(combined, "invalid_argument"):
		return http.StatusBadRequest
	case strings.Contains(combined, "overloaded"):
		return 529
	case strings.Contains(combined, "not_found"):
		return http.StatusNotFound
	default:
		return http.StatusBadGateway
	}
}

// extractEmptyStreamErrorFields 从完整或超长截断的空流 JSON 错误体中提取 (type, message, code)。
func extractEmptyStreamErrorFields(body []byte) (typ, msg string, code int) {
	trim := bytes.TrimSpace(body)
	if len(trim) == 0 || (trim[0] != '{' && trim[0] != '[') {
		return "", "", 0
	}
	if gjson.ValidBytes(trim) {
		return extractUpstreamError(trim)
	}
	hasMarker, statusCode, types, truncMsg := extractTruncatedJSONErrorFields(trim)
	if !hasMarker {
		return "", "", 0
	}
	for _, t := range types {
		if !strings.EqualFold(t, "error") {
			typ = t
			break
		}
	}
	return typ, truncMsg, statusCode
}

// emptyStreamJSONErrorStatus 解析 200 空流里夹带的上游结构化 JSON 错误体，提取语义 HTTP 状态码。
// 覆盖 OpenAI / Anthropic / Gemini（含数组形态及超 maxNonSSEErrorText 被截断的 JSON 前缀）；
// 非结构化错误体返回 ok=false。
func emptyStreamJSONErrorStatus(body []byte) (int, bool) {
	trim := bytes.TrimSpace(body)
	if len(trim) == 0 || (trim[0] != '{' && trim[0] != '[') {
		return 0, false
	}
	if !gjson.ValidBytes(trim) {
		hasMarker, statusCode, types, _ := extractTruncatedJSONErrorFields(trim)
		if !hasMarker {
			return 0, false
		}
		if statusCode >= 400 && statusCode <= 599 {
			return statusCode, true
		}
		return classifyEmptyStreamErrorStatus(strings.Join(types, " ")), true
	}
	if trim[0] == '[' {
		arr := gjson.ParseBytes(trim).Array()
		if len(arr) == 0 {
			return 0, false
		}
		trim = []byte(arr[0].Raw)
		if !gjson.GetBytes(trim, "@this").IsObject() {
			return 0, false
		}
	}
	errField := gjson.GetBytes(trim, "error")
	hasErrObj := errField.IsObject() || (errField.Type == gjson.String && strings.TrimSpace(errField.Str) != "")
	isErrType := strings.EqualFold(strings.TrimSpace(gjson.GetBytes(trim, "type").String()), "error")
	if !hasErrObj && !isErrType {
		return 0, false
	}
	for _, path := range []string{"error.status_code", "error.status", "error.code", "status_code", "status"} {
		r := gjson.GetBytes(trim, path)
		if !r.Exists() {
			continue
		}
		var code int
		switch r.Type {
		case gjson.Number:
			code = int(r.Int())
		case gjson.String:
			if n, err := strconv.Atoi(strings.TrimSpace(r.Str)); err == nil {
				code = n
			}
		}
		if code >= 400 && code <= 599 {
			return code, true
		}
	}
	codeStr, typStr, _ := upstreamErrorFields(trim)
	return classifyEmptyStreamErrorStatus(typStr + " " + codeStr), true
}

func sanitizeEmptyStreamErrorType(typ string) string {
	typ = strings.TrimSpace(redactSensitiveText(typ))
	if typ == "" || len(typ) > 64 || strings.ContainsAny(typ, " \t\r\n[]{}") {
		return ""
	}
	return typ
}

// safeEmptyStreamErrorBody 把 200 空流夹带的上游 JSON 错误（含超长截断体）转为安全客户端错误体：
// 仅保留脱敏后的错误类型与截断（<=512B）且脱敏后的 message，绝不回显原始非 SSE 文本、header 或密钥。
func safeEmptyStreamErrorBody(body []byte, client, upstream protocolKind, converted bool, status int) []byte {
	var typ, msg string
	var code int
	if gjson.ValidBytes(bytes.TrimSpace(body)) {
		norm := convertErrorBody(body, client, upstream, converted)
		typ, msg, code = extractUpstreamError(norm)
	}
	if msg == "" || typ == "" {
		rawTyp, rawMsg, rawCode := extractEmptyStreamErrorFields(body)
		if typ == "" {
			typ = rawTyp
		}
		if msg == "" {
			msg = rawMsg
		}
		if code == 0 {
			code = rawCode
		}
	}
	typ = sanitizeEmptyStreamErrorType(typ)
	msg = redactSensitiveText(msg)
	if strings.TrimSpace(msg) == "" {
		msg = fmt.Sprintf("upstream returned error status %d", status)
	}
	msg = truncateBytesUTF8(msg, maxSafeEmptyStreamErrorBytes)
	if status >= 400 && status <= 599 {
		code = status
	}
	return renderClientError(client, typ, msg, code)
}

// attemptErrorInfo 失败尝试的错误说明；首字超时单独说明等了多久、可能已计费。
func (rt *Runtime) attemptErrorInfo(req *relayRequest, at *relayAttempt, out attemptOutcome) usageErrorInfo {
	method, upstreamURL := req.c.Request.Method, at.meta.UpstreamURL
	gwCfg := rt.gatewayRuntime()
	errInfo := rt.buildUpstreamErrorInfoCfg(gwCfg, out.Err, out.Status, out.Headers, out.Body, upstreamURL, method)
	if !isFirstTokenTimeout(out.Err) {
		return errInfo
	}
	errInfo.Type = "transport"
	appliedSec := int(at.firstTokenTimeout / time.Second)
	if appliedSec <= 0 {
		appliedSec = req.policy.firstTokenTimeoutSec
	}
	errInfo.Summary = fmt.Sprintf("首字超时（%ds）：未在限定时间内收到上游首字节，已主动断开", appliedSec)
	var detail strings.Builder
	fmt.Fprintf(&detail,
		"first token timeout\nmethod: %s\nurl: %s\ntimeout: %ds\nwaited: %dms\nnote: 上游可能已开始计费；将走重试/顺延，可能增加费用\n",
		method, upstreamURL, appliedSec, out.durationMS,
	)
	// 保留已拿到的上游响应头（若有）
	appendUpstreamHeadersToDetail(&detail, formatHeadersPlain(out.Headers, gwCfg.UsageErrorHeaderValueRunes))
	if errInfo.UpstreamHeaders == "" {
		errInfo.UpstreamHeaders = formatDebugHeaders(out.Headers, gwCfg.UsageErrorHeadersJSONBytes, gwCfg.UsageErrorHeaderValueRunes)
	}
	errInfo.Detail = detail.String()
	return errInfo
}

// pauseRouteAfterFailure 按失败分类停用路由，或在本路由最后一次尝试失败后进冷却；返回冷却截止时间（没冷却为 nil）。
// 传输层瞬时错误（transient）不立刻冷却：连续 transportFailuresBeforeCooldown 个请求都失败才冷却，
// 一次网络抖动不该让整条路由停摆。
func (rt *Runtime) pauseRouteAfterFailure(req *relayRequest, at *relayAttempt, decision failureDecision, errInfo usageErrorInfo, status int, lastTry, transient bool) *time.Time {
	reason := errInfo.Summary
	if strings.TrimSpace(errInfo.Detail) != "" {
		reason = truncateRunes(errInfo.Detail, 4000)
	}
	switch {
	case decision.Action == failSwitchRoute && decision.Cooldown > 0:
		return rt.pauseRouteForAccountFailure(req, at, decision, errInfo, reason)
	case decision.Action == failDisableRoute:
		rt.metrics.routeAutoDisabled()
		at.routeDisabled = true
		_ = rt.Routes.SetAutoDisabled(at.route.ID, reason, time.Now(), req.id)
		if rt.Log != nil {
			rt.Log.Warn("gateway route auto-disabled", "request_id", req.id, "route_id", at.route.ID, "status", status, "err", errInfo.Summary)
		}
	case decision.Action == failRetry && req.policy.enabled && lastTry && req.policy.cooldownSec > 0:
		cause := cooldownReasonHTTP
		switch {
		case transient:
			if !rt.routeHealth.noteTransportFailure(at.route.ID) {
				return nil
			}
			cause = cooldownReasonTransport
		case decision.Reason == "transport":
			cause = cooldownReasonFirstTokenTimeout
		}
		rt.metrics.routeCooledDown(cause)
		// 最后一次同路由尝试失败才进入冷却；Retry-After 更长时以它为准
		cool := time.Duration(req.policy.cooldownSec) * time.Second
		if decision.Cooldown > cool {
			cool = decision.Cooldown
		}
		until := time.Now().Add(cool)
		_ = rt.Routes.SetTempUnschedulable(at.route.ID, until, reason, time.Now(), req.id)
		return &until
	}
	return nil
}

// pauseRouteForAccountFailure 账号级失败（余额 / 鉴权 / 无权限）：照 sub2api handleOpenAI403，路由冷却 10 分钟，
// 180 分钟内第 3 次直接自动禁用（后台恢复探测成功后恢复）。不看组的冷却秒数——那是给瞬时错误的，
// 组冷却为 0 时，余额耗尽的路由以前每个请求都要先打一遍。余额耗尽按上游账号算，同渠道的路由一起冷却。
func (rt *Runtime) pauseRouteForAccountFailure(req *relayRequest, at *relayAttempt, decision failureDecision, errInfo usageErrorInfo, reason string) *time.Time {
	now := time.Now()
	// 原因开头写明分类：余额类冷却要靠它认出来，充值后提前恢复（balance_watch.go）
	reason = "账号级失败：" + decision.Reason + "\n" + reason
	if decision.ChannelWide && at.route.NormalizeSourceKind() == storage.GatewayRouteSourceMonitor {
		rt.watchChannelBalance(at.route.SourceChannelID)
	}
	if strikes := rt.routeHealth.noteAccountFailure(at.route.ID, now); strikes >= accountFailuresBeforeDisable {
		rt.metrics.routeAutoDisabled()
		at.routeDisabled = true
		rt.routeHealth.clearAccountFailures(at.route.ID)
		_ = rt.Routes.SetAutoDisabled(at.route.ID, fmt.Sprintf("累计 %d 次%s", strikes, reason), now, req.id)
		if rt.Log != nil {
			rt.Log.Warn("gateway route auto-disabled after repeated account failures",
				"request_id", req.id, "route_id", at.route.ID, "reason", decision.Reason, "strikes", strikes, "err", errInfo.Summary)
		}
		return nil
	}
	until := now.Add(decision.Cooldown)
	rt.metrics.routeCooledDown(cooldownReasonAccount)
	if decision.ChannelWide {
		kind := at.route.NormalizeSourceKind()
		sourceID := at.route.SourceChannelID
		if kind == storage.GatewayRouteSourceProvider {
			sourceID = at.route.GatewayProviderID
		}
		if n, err := rt.Routes.SetTempUnschedulableForSource(kind, sourceID, until, reason, now, req.id); err == nil && n > 0 {
			if rt.Log != nil {
				rt.Log.Warn("gateway routes paused: upstream account out of balance",
					"request_id", req.id, "route_id", at.route.ID, "source_kind", kind, "source_id", sourceID, "routes", n)
			}
			return &until
		}
	}
	_ = rt.Routes.SetTempUnschedulable(at.route.ID, until, reason, now, req.id)
	return &until
}
