package handler

import (
	"context"
	"math/rand/v2"
	"net/http"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"go.uber.org/zap"
)

// TempUnscheduler 用于 HandleFailoverError 中同账号重试耗尽后的临时封禁。
// GatewayService 隐式实现此接口。
type TempUnscheduler interface {
	TempUnscheduleRetryableError(ctx context.Context, accountID int64, failoverErr *service.UpstreamFailoverError)
}

// FailoverAction 表示 failover 错误处理后的下一步动作
type FailoverAction int

const (
	// FailoverContinue 继续循环（同账号重试或切换账号，调用方统一 continue）
	FailoverContinue FailoverAction = iota
	// FailoverExhausted 切换次数耗尽（调用方应返回错误响应）
	FailoverExhausted
	// FailoverCanceled context 已取消（调用方应直接 return）
	FailoverCanceled
)

const (
	// maxSameAccountRetries 同账号重试次数上限（针对 RetryableOnSameAccount 错误）
	maxSameAccountRetries = 3
	// sameAccountRetryDelay 同账号重试间隔
	sameAccountRetryDelay = 500 * time.Millisecond
	// singleAccountBackoffDelay 单账号分组 503 退避重试固定延时。
	// Service 层在 SingleAccountRetry 模式下已做充分原地重试（最多 3 次、总等待 30s），
	// Handler 层只需短暂间隔后重新进入 Service 层即可。
	singleAccountBackoffDelay = 2 * time.Second
	// semanticEmptyMaxRetries limits semantic-empty recovery to five retries
	// after the initial upstream attempt, regardless of account switching or
	// same-account retry mode.
	semanticEmptyMaxRetries = 5
	// semanticEmptyMaxJitter caps the jitter used for
	// FailoverKindSemanticEmpty account switches. The goal is to spread
	// concurrent semantic-empty failovers a tiny amount (so we don't
	// pile onto the same next-in-line account on the very same
	// microsecond) WITHOUT paying the multi-second linear escalation
	// used for rate-limit / network / auth classes. 25 ms is
	// comfortably below the ~50 ms slog-render granularity of the
	// gateway request log, so the switch looks instantaneous to
	// operators reading `docker logs sub2api`.
	semanticEmptyMaxJitter = 25 * time.Millisecond
)

// semanticEmptyBackoffFn returns the bounded jitter for a
// FailoverKindSemanticEmpty account switch. Overridable in tests to make
// timing assertions deterministic.
var semanticEmptyBackoffFn = func() time.Duration {
	if semanticEmptyMaxJitter <= 0 {
		return 0
	}
	// rand.N returns [0, semanticEmptyMaxJitter); tolerate the exclusive
	// upper bound — 24.999… ms is indistinguishable from 25 ms in prod.
	return rand.N(semanticEmptyMaxJitter)
}

// FailoverState 跨循环迭代共享的 failover 状态
type FailoverState struct {
	SwitchCount             int
	MaxSwitches             int
	SemanticEmptyRetryCount int
	FailedAccountIDs        map[int64]struct{}
	SameAccountRetryCount   map[int64]int
	LastFailoverErr         *service.UpstreamFailoverError
	ForceCacheBilling       bool
	hasBoundSession         bool
	modelUnavailableSkips   int
}

// maxModelUnavailableSkips caps free model-unavailable skips per request.
const maxModelUnavailableSkips = 256

// NewFailoverState 创建 failover 状态
func NewFailoverState(maxSwitches int, hasBoundSession bool) *FailoverState {
	return &FailoverState{
		MaxSwitches:           maxSwitches,
		FailedAccountIDs:      make(map[int64]struct{}),
		SameAccountRetryCount: make(map[int64]int),
		hasBoundSession:       hasBoundSession,
	}
}

// HandleFailoverError 处理 UpstreamFailoverError，返回下一步动作。
// 包含：缓存计费判断、同账号重试、临时封禁、切换计数、Antigravity 延时。
func (s *FailoverState) HandleFailoverError(
	ctx context.Context,
	gatewayService TempUnscheduler,
	accountID int64,
	platform string,
	failoverErr *service.UpstreamFailoverError,
) FailoverAction {
	s.LastFailoverErr = failoverErr

	// 缓存计费判断
	if needForceCacheBilling(s.hasBoundSession, failoverErr) {
		s.ForceCacheBilling = true
	}

	isSemanticEmpty := failoverErr.Kind == service.FailoverKindSemanticEmpty
	if isSemanticEmpty && s.SemanticEmptyRetryCount >= semanticEmptyMaxRetries {
		logger.FromContext(ctx).Warn("gateway.failover_semantic_empty_exhausted",
			zap.Int64("account_id", accountID),
			zap.Int("upstream_status", failoverErr.StatusCode),
			zap.Int("retry_count", s.SemanticEmptyRetryCount),
			zap.Int("retry_max", semanticEmptyMaxRetries),
		)
		return FailoverExhausted
	}

	// This account cannot serve the model; another may. Exclude it and move
	// on at once: no backoff (nothing is degraded) and no charge against the
	// switch budget (a pool where only a few accounts have a newly rolled-out
	// model would otherwise exhaust it before reaching one of them). Each skip
	// excludes a distinct account, so the loop ends when selection runs dry;
	// the cap only guards against a selector that ignores exclusions.
	if failoverErr.Kind == service.FailoverKindModelUnavailable && s.modelUnavailableSkips < maxModelUnavailableSkips {
		s.modelUnavailableSkips++
		s.FailedAccountIDs[accountID] = struct{}{}
		return FailoverContinue
	}

	// 同账号重试：对 RetryableOnSameAccount 的临时性错误，先在同一账号上重试
	if failoverErr.RetryableOnSameAccount && s.SameAccountRetryCount[accountID] < maxSameAccountRetries {
		s.SameAccountRetryCount[accountID]++
		if isSemanticEmpty {
			s.SemanticEmptyRetryCount++
		}
		logger.FromContext(ctx).Warn("gateway.failover_same_account_retry",
			zap.Int64("account_id", accountID),
			zap.Int("upstream_status", failoverErr.StatusCode),
			zap.Int("same_account_retry_count", s.SameAccountRetryCount[accountID]),
			zap.Int("same_account_retry_max", maxSameAccountRetries),
		)
		if !sleepWithContext(ctx, sameAccountRetryDelay) {
			return FailoverCanceled
		}
		return FailoverContinue
	}

	// 同账号重试用尽，执行临时封禁
	if failoverErr.RetryableOnSameAccount {
		gatewayService.TempUnscheduleRetryableError(ctx, accountID, failoverErr)
	}

	// 加入失败列表
	s.FailedAccountIDs[accountID] = struct{}{}

	// 检查是否耗尽
	if s.SwitchCount >= s.MaxSwitches {
		return FailoverExhausted
	}

	// 递增切换计数
	if isSemanticEmpty {
		s.SemanticEmptyRetryCount++
	}
	s.SwitchCount++
	logger.FromContext(ctx).Warn("gateway.failover_switch_account",
		zap.Int64("account_id", accountID),
		zap.Int("upstream_status", failoverErr.StatusCode),
		zap.Int("switch_count", s.SwitchCount),
		zap.Int("max_switches", s.MaxSwitches),
	)

	// Antigravity 平台换号退避策略：
	//   - FailoverKindSemanticEmpty (upstream 200 + STOP-without-content):
	//     tiny bounded jitter only. The old linear (SwitchCount-1) * 1s
	//     schedule penalized clients for what is effectively a soft
	//     schema failure on the upstream side — a healthy next account
	//     usually responds immediately, so the delay is pure user-visible
	//     latency with zero recovery benefit. Bounded jitter (≤25 ms)
	//     keeps concurrent failovers from cocooning on the same account
	//     without escalating.
	//   - all other kinds (rate-limit / network / auth / unspecified):
	//     keep the historical linear escalation. Real 429/5xx classes
	//     benefit from spreading load across time as accounts recover.
	if service.IsAntigravityFamily(platform) {
		var delay time.Duration
		if failoverErr != nil && failoverErr.Kind == service.FailoverKindSemanticEmpty {
			delay = semanticEmptyBackoffFn()
		} else {
			delay = time.Duration(s.SwitchCount-1) * time.Second
		}
		if !sleepWithContext(ctx, delay) {
			return FailoverCanceled
		}
	}

	return FailoverContinue
}

// HandleSelectionExhausted 处理选号失败（所有候选账号都在排除列表中）时的退避重试决策。
// 针对 Antigravity 单账号分组的 503 (MODEL_CAPACITY_EXHAUSTED) 场景：
// 清除排除列表、等待退避后重新选号。
//
// 返回 FailoverContinue 时，调用方应设置 SingleAccountRetry context 并 continue。
// 返回 FailoverExhausted 时，调用方应返回错误响应。
// 返回 FailoverCanceled 时，调用方应直接 return。
func (s *FailoverState) HandleSelectionExhausted(ctx context.Context) FailoverAction {
	if s.LastFailoverErr != nil &&
		s.LastFailoverErr.StatusCode == http.StatusServiceUnavailable &&
		s.SwitchCount <= s.MaxSwitches {

		logger.FromContext(ctx).Warn("gateway.failover_single_account_backoff",
			zap.Duration("backoff_delay", singleAccountBackoffDelay),
			zap.Int("switch_count", s.SwitchCount),
			zap.Int("max_switches", s.MaxSwitches),
		)
		if !sleepWithContext(ctx, singleAccountBackoffDelay) {
			return FailoverCanceled
		}
		logger.FromContext(ctx).Warn("gateway.failover_single_account_retry",
			zap.Int("switch_count", s.SwitchCount),
			zap.Int("max_switches", s.MaxSwitches),
		)
		s.FailedAccountIDs = make(map[int64]struct{})
		return FailoverContinue
	}
	return FailoverExhausted
}

// needForceCacheBilling 判断 failover 时是否需要强制缓存计费。
// 粘性会话切换账号、或上游明确标记时，将 input_tokens 转为 cache_read 计费。
func needForceCacheBilling(hasBoundSession bool, failoverErr *service.UpstreamFailoverError) bool {
	return hasBoundSession || (failoverErr != nil && failoverErr.ForceCacheBilling)
}

// sleepWithContext 等待指定时长，返回 false 表示 context 已取消。
func sleepWithContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return true
	}
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}
