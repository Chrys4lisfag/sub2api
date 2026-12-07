package telemetry

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

// Emitter turns relay-observed call state into encoded LogEvents and queues
// them on the per-account Uploader. The relay calls:
//
//   - StartupBatch once the bootstrap observed tier/region
//   - BeginTurn    when a streamGenerateContent request starts (pre hooks)
//   - FirstContent on the first forwarded content event (ttft)
//   - Observe      with responseId / usageMetadata / tool calls from the SSE
//   - CompleteCall when the stream finished (step, generator, post hooks)
//   - EndExecution when the conversation's execution ended (execution
//     metadata + stop chain)
//
// Nothing here blocks a generation: CompleteCall and EndExecution enqueue a
// flush request on a background worker owned by the Manager (manager-lifetime
// context), so a stalled play.googleapis.com can never delay a response.
// Shutdown drains that worker with a bounded timeout.
type Emitter struct {
	up *Uploader

	mu       sync.Mutex
	traj     string // trajectory the hook_seq belongs to
	hookSeq  int64
	metaIdx  int64 // 1-based model-call index within the execution
	turn     int64
	lastUsed atomic.Int64 // unix nano of the last event enqueued
}

func NewEmitter(up *Uploader) *Emitter {
	e := &Emitter{up: up}
	e.lastUsed.Store(time.Now().UnixNano())
	return e
}

// touch records activity; idleFor reports how long since the last event.
func (e *Emitter) touch() { e.lastUsed.Store(time.Now().UnixNano()) }

func (e *Emitter) idleFor() time.Duration {
	last := e.lastUsed.Load()
	if last == 0 {
		return 0
	}
	return time.Since(time.Unix(0, last))
}

// StartupBatch emits the analytics events a real CLI session sends after its
// stores load. Timings are sampled from the observed distribution (most
// regions 0, a few single-digit ms, total 40-120ms); identity values are the
// relay's own. Nothing here is a captured per-account value.
func (e *Emitter) StartupBatch(cfg *Config) {
	t := now()
	base := t.UnixMilli()
	total := 40 + rand.Int64N(80)
	add := func(offset int64, eventType string, extras []KV) {
		e.up.Add(buildLogEvent(base+offset, 5, buildAnalyticsExt(cfg, eventType, extras)))
	}
	installation := KV{Key: "installation_id", Value: cfg.InstallID}
	add(0, "hub_store_load_succeeded", []KV{installation})
	add(0, "hub_store_load_succeeded", []KV{
		{Key: "file_type", Value: "user_config"},
		installation,
		{Key: "auto_execution_policy", Value: "CASCADE_COMMANDS_AUTO_EXECUTION_OFF"},
	})
	add(0, "hub_store_load_succeeded", []KV{installation})
	add(8, "summary_store_reconcile", []KV{
		{Key: "ideName", Value: "antigravity"},
		{Key: "os", Value: cfg.OS},
		kvInt("duration_ms", 3+rand.Int64N(20)),
	})
	add(30, "LS_BINARY_STARTUP", lsBinaryExtras(cfg, total))
	add(38, "summaries_reconciled", []KV{
		kvInt("cached", rand.Int64N(4)), // relay keeps no summary store: near-zero cache
		kvInt("skipped", 0),
		{Key: "subclientType", Value: "cli"},
	})
	add(41, "summary_store_json_vs_sqlite", []KV{
		{Key: "ideName", Value: "antigravity"},
		{Key: "subclientType", Value: "cli"},
		{Key: "store_read_error", Value: "false"},
	})
	add(44, "env_overrides", []KV{
		{Key: "ideName", Value: "antigravity"},
		{Key: "os", Value: cfg.OS},
		{Key: "subclientType", Value: "cli"},
	})
	add(44, "print_mode_invoked", []KV{
		{Key: "os", Value: cfg.OS},
		{Key: "agent_set", Value: "false"},
		{Key: "resumed", Value: "false"},
	})
	add(44, "startup_completed", []KV{
		{Key: "ideName", Value: "antigravity"},
		{Key: "os", Value: cfg.OS},
		{Key: "surface", Value: "cli"},
	})
	add(45, "model_config_overrides", []KV{
		{Key: "model_provider", Value: "default"},
		{Key: "os", Value: cfg.OS},
		{Key: "gemini_route_active", Value: "false"},
	})
}

// lsBinaryExtras builds the region timing list. All values are sampled from
// the observed distribution: nearly all zero, the handful of populated
// regions 1-40ms, so no captured constant survives verbatim.
func lsBinaryExtras(cfg *Config, total int64) []KV {
	small := func() int64 { return rand.Int64N(8) }
	extras := []KV{
		kvInt("regionSetUpClientsMs", 0),
		kvInt("regionSetUpTelemetryErrorReporterMs", 0),
		kvInt("regionSetUpProjectsStoreMs", 0),
		kvInt("regionSetUpHttpServeMuxMs", 20+rand.Int64N(20)),
		kvInt("regionWatchPluginEnablementForMcpMs", 0),
		{Key: "os", Value: cfg.OS},
		{Key: "environmentType", Value: ""},
		kvInt("regionLoadVoiceContextFilesMs", 0),
		kvInt("regionSetUpConversationAnnotationsManagerMs", 0),
		kvInt("regionSetUpImplicitTrajectorySaverMs", 0),
		kvInt("regionSetUpCustomizationOptionsMs", 0),
		{Key: "ideVersion", Value: cfg.Version},
		kvInt("regionSetUpWorkspaceManagerMs", 0),
		kvInt("regionSetUpCascadeManagerMs", small()),
		kvInt("regionWatchPluginEnablementForDataDirsMs", 0),
		kvInt("durationMs", total),
		{Key: "machineId", Value: ""},
		kvInt("regionSetUpCompletionProviderMs", 0),
		kvInt("regionSetUpInstanceCheckinMs", 0),
		kvInt("regionSetUpStateStoreMs", small()),
		kvInt("regionSetUpLspOrFileWatcherMs", 0),
		{Key: "subclientType", Value: "cli"},
		kvInt("regionSetUpExtraFragmentEnvMs", 0),
		kvInt("regionRunMigrationsMs", 0),
		kvInt("regionSetUpMetadataProviderMs", 0),
		kvInt("regionSetUpTrajectorySaverMs", 0),
		kvInt("regionSetUpInstallationIdMs", 0),
		kvInt("regionSetUpImplicitTrajectoryManagerMs", 0),
		kvInt("regionSetUpSummariesStoreMs", small()),
		kvInt("regionPopulateBuiltinsMs", 0),
		kvInt("regionSetUpMcpManagerMs", 0),
	}
	return extras
}

func kvInt(k string, v int64) KV { return KV{Key: k, Value: u64dec2(v), Int: v, HasInt: true} }

func u64dec2(v int64) string {
	if v <= 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for v > 0 {
		i--
		b[i] = byte('0' + v%10)
		v /= 10
	}
	return string(b[i:])
}

// Call is one in-flight model call being observed.
type Call struct {
	cfg       *Config
	start     time.Time
	first     time.Time
	last      time.Time
	ttftSent  bool
	tools     []ToolCall
	usage     Usage
	respID    string
	system    string
	turnIndex int64
	callIndex int64
	stepIndex int64
}

// BeginTurn books the next call of a conversation execution and emits the
// pre-invocation hook chain. hook_seq is monotonic per TRAJECTORY: it only
// resets when the conversation's trajectory changes, never per prompt.
// stepIndex is the relay's trajectory step for this call; newPrompt marks a
// fresh user turn (which also restarts the per-execution metadata index).
func (e *Emitter) BeginTurn(cfg *Config, system string, stepIndex int64, newPrompt bool) *Call {
	e.touch()
	e.mu.Lock()
	if cfg.TrajectoryID != e.traj {
		e.traj = cfg.TrajectoryID
		e.hookSeq = 0
		e.metaIdx = 0
	}
	if newPrompt {
		e.metaIdx = 0
	}
	e.metaIdx++
	e.turn++
	idx := e.metaIdx
	seq0 := e.hookSeq
	e.hookSeq += 2
	e.mu.Unlock()
	start := now()
	t := start.UnixMilli()
	for _, h := range []struct {
		name string
		dur  int64
	}{
		{"message_delivery", 0},
		{"context_summary", 1},
	} {
		seq0++
		e.up.Add(buildLogEvent(t, 37, buildHookExt(cfg, Hook{
			Type: "pre_invocation", Name: h.name, Source: "builtin", Outcome: "success",
			DurationMs: h.dur, StartedAtMicros: start.UnixMicro(), Seq: seq0, Meta: idx, Step: -1,
		})))
	}
	return &Call{cfg: cfg, start: start, system: system, turnIndex: idx, callIndex: idx, stepIndex: stepIndex}
}

// FirstContent records the first forwarded content event and emits the
// time_to_first_token analytics event with the measured duration.
func (e *Emitter) FirstContent(c *Call) {
	if c.first.IsZero() {
		c.first = now()
	}
	if c.ttftSent {
		return
	}
	c.ttftSent = true
	ttft := c.first.Sub(c.start).Milliseconds()
	if ttft < 0 {
		ttft = 0
	}
	cfg := c.cfg
	e.up.Add(buildLogEvent(now().UnixMilli(), 5, buildAnalyticsExt(cfg, "time_to_first_token", []KV{
		{Key: "model", Value: cfg.Model},
		{Key: "executionMode", Value: "headless"},
		{Key: "surface", Value: "cli"},
		kvInt("duration_ms", ttft),
		{Key: "machineId", Value: ""},
		{Key: "environmentType", Value: ""},
		{Key: "ideVersion", Value: cfg.Version},
		{Key: "os", Value: cfg.OS},
		{Key: "subclientType", Value: "cli"},
	})))
}

// Observe records what the proxied stream carried: the upstream responseId
// and usageMetadata, and the function calls seen in the response.
func (e *Emitter) Observe(c *Call, respID string, usage Usage, tools []ToolCall) {
	c.respID = respID
	c.usage = usage
	c.tools = tools
	if c.last.IsZero() {
		c.last = now()
	}
}

// CompleteCall emits the step, generator snapshot, the tool hooks around a
// tool-call answer, and the post-invocation chain, then asks the background
// worker to flush. hasToolCall selects the tool-hook set (pre_tool
// battle_mode_tool_args + post_tool battle_mode_tool_args, as a stock
// install with no customizations runs); no_tool_call_check reports the
// terminator only on a plain final answer. moreComing tells whether another
// model call follows in this execution.
func (e *Emitter) CompleteCall(c *Call, hasToolCall, moreComing bool) {
	cfg := c.cfg
	e.mu.Lock()
	seq := e.hookSeq
	e.hookSeq += 10 + 3*boolToInt64(hasToolCall)
	meta := e.metaIdx
	e.mu.Unlock()
	t := now().UnixMilli()

	// pre_tool / post_tool pair around a tool-call answer (all builtin in a
	// stock install; durations genuinely 0 for builtin hooks).
	if hasToolCall {
		seq++
		e.up.Add(buildLogEvent(t, 37, buildHookExt(cfg, Hook{
			Type: "pre_tool", Name: "battle_mode_tool_args", Source: "builtin", Outcome: "success",
			DurationMs: 0, StartedAtMicros: now().UnixMicro(), Seq: seq, Meta: meta, Step: c.stepIndex + 1,
		})))
	}

	// cortex_trajectory_step
	spans := []struct {
		ID int64
		At time.Time
	}{{1, c.first}, {2, c.last}, {3, c.last}}
	if !hasToolCall {
		spans = append(spans, struct {
			ID int64
			At time.Time
		}{8, c.last})
	}
	e.up.Add(buildLogEvent(t, 11, buildStepExt(cfg, StepData{
		StepIndex: c.stepIndex, CallIndex: c.callIndex, Final: !moreComing,
		Usage: c.usage, ResponseID: c.respID, ToolCalls: c.tools,
		Timing: CallTiming{Start: c.start, FirstToken: c.first, LastPart: c.last, CallStart: c.start, Finish: c.last},
		Spans:  spans,
	})))

	// cortex_generator_metadata
	idxBytes := make([]byte, 0, 2)
	idxBytes = appendVarintBytes(idxBytes, uint64(c.callIndex))
	if hasToolCall {
		idxBytes = appendVarintBytes(idxBytes, uint64(c.callIndex+1))
	}
	e.up.Add(buildLogEvent(t, 2, buildGeneratorExt(cfg, GeneratorSnapshot{
		CallIndex: c.callIndex, Full: !moreComing, RequestIdx: idxBytes, SystemPrompt: c.system,
	})))

	if hasToolCall {
		seq++
		e.up.Add(buildLogEvent(t, 37, buildHookExt(cfg, Hook{
			Type: "post_tool", Name: "battle_mode_tool_args", Source: "builtin", Outcome: "success",
			DurationMs: 0, StartedAtMicros: now().UnixMicro(), Seq: seq, Meta: meta, Step: c.stepIndex + 1,
		})))
	}

	// post_invocation chain (capture order).
	for _, name := range []string{
		"chain_check", "message_continue_check", "terminal_step_check",
		"max_generator_invocations_check", "content_filter_check", "force_invocation",
		"empty_output_continuation_check", "no_tool_call_check",
	} {
		seq++
		h := Hook{
			Type: "post_invocation", Name: name, Source: "builtin", Outcome: "success",
			DurationMs: 0, StartedAtMicros: now().UnixMicro(), Seq: seq, Meta: c.turnIndex, Step: -1,
		}
		if name == "no_tool_call_check" && !hasToolCall {
			// The stop reason the real CLI reports at the end of an answer.
			h.HasResult = true
			h.Result = noToolCallResult
		}
		e.up.Add(buildLogEvent(t, 37, buildHookExt(cfg, h)))
	}
	e.up.RequestFlush()
}

// EndExecution emits the stop hook chain and the execution metadata when the
// user turn's execution finishes: the answer completed and no tool call
// continues it. Like CompleteCall it only queues; the worker flushes.
func (e *Emitter) EndExecution(cfg *Config) {
	e.mu.Lock()
	seq := e.hookSeq
	e.hookSeq += 3
	meta := e.metaIdx
	e.mu.Unlock()
	t := now().UnixMilli()
	for _, name := range []string{"goal_stop", "idle_subagent_guard", "swarm_park_guard"} {
		seq++
		e.up.Add(buildLogEvent(t, 37, buildHookExt(cfg, Hook{
			Type: "stop", Name: name, Source: "builtin", Outcome: "success",
			DurationMs: 0, StartedAtMicros: now().UnixMicro(), Seq: seq, Meta: meta, Step: -1,
		})))
	}
	// Execution metadata with termination reason NO_TOOL_CALL (4).
	e.up.Add(buildLogEvent(t, 1, buildExecutionExt(cfg, 4)))
	e.up.RequestFlush()
}

func boolToInt64(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// noToolCallResult is {"1":{"1":"EXECUTOR_TERMINATION_REASON_NO_TOOL_CALL"}}
// encoded once; the string is part of the CLI's public wire format.
var noToolCallResult = func() []byte {
	var w buf
	w.msg(1, func(w *buf) { w.str(1, "EXECUTOR_TERMINATION_REASON_NO_TOOL_CALL") })
	return w.raw()
}()

func appendVarintBytes(dst []byte, v uint64) []byte {
	var b [10]byte
	n := putUvarint(b[:], v)
	return append(dst, b[:n]...)
}

func putUvarint(b []byte, v uint64) int {
	n := 0
	for v >= 0x80 {
		b[n] = byte(v) | 0x80
		v >>= 7
		n++
	}
	b[n] = byte(v)
	return n + 1
}
