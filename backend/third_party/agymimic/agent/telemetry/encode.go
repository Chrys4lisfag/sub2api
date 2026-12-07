package telemetry

import (
	"time"
)

// Config is the per-call snapshot the builders need: everything the relay
// knows from its own conversation state, plus the account-scoped fields the
// bootstrap observed. Every value must be real or explicitly synthesized.
type Config struct {
	// Identity.
	InstallID string // persisted installation UUID
	Version   string // advertised agy version (ide_version)
	OS, Arch  string
	HomeDir   string // user home, for customization paths
	Shell     string // terminal shell name (pwsh/bash)

	// Account-scoped ("" until the bootstrap answered, like the real CLI).
	UserTier string
	Region   string

	// Call state, identical to the generate envelope.
	TrajectoryID    string
	CascadeID       string // agent/cascade id the relay labels root_cascade_id
	ExecutionID     string
	SessionID       string // signed decimal, same value as the envelope sessionId
	Model           string // wire SKU, e.g. gemini-4-neon-low
	ModelFamily     string // e.g. gemini-4-neon
	ModelLabel      string // human label, e.g. "Gemini 4 Neon (Low)"
	MaxOutputTokens int
	ThinkingLevel   int
	StepConst       uint64 // observed client-internal constant (usage.1)
	UsageConst      uint64 // observed client-internal constant (usage.6)

	TierModels []TierModel
}

// TierModel is one entry of the model tier list in the config snapshot.
type TierModel struct {
	Tier, Model, Description string
}

// StepConstDefault and UsageConstDefault are the client-internal constants
// observed in the capture (1534 / 24). They carry no account or request
// identity; the server has nothing to cross-check them against.
const (
	StepConstDefault  uint64 = 1534
	UsageConstDefault uint64 = 24
)

// Usage is the per-call token accounting extracted from the SSE stream.
type Usage struct {
	PromptTokens     int64 // uncached prompt tokens (prompt - cached) for the step field
	FullPromptTokens int64 // full promptTokenCount (for the ttft event context)
	Candidates       int64 // final candidatesTokenCount
	Thoughts         int64 // thoughtsTokenCount
	Cached           int64 // cachedContentTokenCount
}

// CallTiming is what the relay measured itself.
type CallTiming struct {
	Start      time.Time // envelope sent
	FirstToken time.Time // first forwarded content event
	LastPart   time.Time // last forwarded content event
	CallStart  time.Time // model call start (same as RequestStart here)
	Finish     time.Time // stream finished
}

// ToolCall is one functionCall part observed in the proxied response.
type ToolCall struct {
	ID, Name, Args string
}

// now is swappable for tests.
var now = time.Now

func stamp(t time.Time) (sec, nanos uint64) {
	if t.IsZero() {
		return 0, 0
	}
	return uint64(t.Unix()), uint64(t.Nanosecond())
}

func msOf(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

// buildLogRequest assembles one LogRequest for the given log source.
func buildLogRequest(logSource uint64, events [][]byte, requestTime int64) []byte {
	var w buf
	w.msg(reqClientInfo, func(w *buf) { w.varint(1, 16) })
	w.varint(reqLogSource, logSource)
	for _, ev := range events {
		w.bytes(reqLogEvent, ev)
	}
	w.varint(reqRequestTimeMs, uint64(requestTime))
	return w.raw()
}

// buildLogEvent wraps one extension body with its time and event code.
func buildLogEvent(timeMs int64, code uint64, ext []byte) []byte {
	var w buf
	w.varint(evTimeMs, uint64(timeMs))
	w.bytes(evExt, ext)
	w.varint(evCode, code)
	return w.raw()
}

// buildJetskiExt writes the common header fields then one body field.
// Field order matches the capture: 16,17,18,19,22,(24),25,27 then body.
func buildJetskiExt(cfg *Config, bodyField uint64, body func(*buf)) []byte {
	var w buf
	w.str(jskIdeName, "antigravity")
	w.str(jskIdeVer, cfg.Version)
	w.str(jskOS, cfg.OS)
	w.str(jskArch, cfg.Arch)
	w.str(jskUserTier, cfg.UserTier)
	if cfg.UserTier == "" || cfg.Region == "" {
		w.varint(jskRedacted, 1)
	}
	w.str(jskRegion, cfg.Region)
	w.str(jskProduct, "cli")
	w.msg(bodyField, body)
	return w.raw()
}

// KV is one analytics extra key/value pair; Int is set when the real client
// sent the integer form too.
type KV struct {
	Key, Value string
	Int        int64
	HasInt     bool
}

func buildAnalyticsExt(cfg *Config, eventType string, extras []KV) []byte {
	return buildJetskiExt(cfg, jskAnalytics, func(w *buf) {
		w.str(aemType, eventType)
		for _, kv := range extras {
			w.msg(aemExtra, func(w *buf) {
				w.str(kvKey, kv.Key)
				w.str(kvStr, kv.Value)
				if kv.HasInt {
					w.signed(kvIntField, kv.Int)
				}
			})
		}
	})
}

// buildHookExt writes one hook_execution event.
type Hook struct {
	Type, Name, Source, Outcome string
	DurationMs                  int64
	StartedAtMicros             int64
	Seq, Meta, Step             int64 // Step: -1 for invocation-level hooks
	Result                      []byte
	HasResult                   bool
}

func buildHookExt(cfg *Config, h Hook) []byte {
	return buildJetskiExt(cfg, jskHook, func(w *buf) {
		w.str(hkType, h.Type)
		w.str(hkName, h.Name)
		w.str(hkSource, h.Source)
		w.str(hkOutcome, h.Outcome)
		w.signed(hkDurMs, h.DurationMs)
		w.signed(hkStart, h.StartedAtMicros)
		w.str(hkTraj, cfg.TrajectoryID)
		w.str(hkExec, cfg.ExecutionID)
		w.signed(hkSeq, h.Seq)
		w.signed(hkMeta, h.Meta)
		w.signed(hkStep, h.Step)
		if h.HasResult {
			w.bytes(hkResult, h.Result)
		}
	})
}

// StepData carries what buildStepExt needs for one model-call step.
type StepData struct {
	StepIndex  int64 // relay's step accounting
	CallIndex  int64 // 1-based model call within the execution
	Final      bool  // last step of the execution (answer step)
	Usage      Usage
	ResponseID string
	ToolCalls  []ToolCall
	Timing     CallTiming
	Spans      []struct {
		ID int64
		At time.Time
	}
}

func buildStepExt(cfg *Config, sd StepData) []byte {
	return buildJetskiExt(cfg, jskStep, func(w *buf) {
		// Outer: 1=reference, 2=traj ref, 3=traj uuid, 4=execution uuid,
		// 5=parent refs, 6=root conversation id (empty), 8=cascade uuid.
		w.msg(stepReference, func(w *buf) {
			w.signed(refIndex, sd.StepIndex)
			w.signed(refKind, 3)
			w.msg(refData, func(w *buf) { buildStepData(w, cfg, sd) })
		})
		w.msg(stepTraj, func(w *buf) {
			w.str(1, cfg.TrajectoryID)
			w.signed(2, sd.CallIndex)
			w.signed(3, 4)
		})
		w.str(stepTrajStr, cfg.TrajectoryID)
		w.str(stepExec, cfg.ExecutionID)
		w.signed(stepParent, sd.CallIndex-1)
		w.bytes(stepEmpty, nil)
		w.str(stepCascade, cfg.CascadeID)
	})
}

func buildStepData(w *buf, cfg *Config, sd StepData) {
	// order: 1,3,4?,6,7,8,9,11,12,20,26,32,(34),(35)
	sec, ns := stamp(sd.Timing.Start)
	w.msg(sdStart, func(w *buf) { w.varint(1, sec); w.varint(2, ns) })
	w.varint(sdKind, 2)
	for _, tc := range sd.ToolCalls {
		w.msg(sdToolCall, func(w *buf) {
			w.str(1, tc.ID)
			w.str(2, tc.Name)
			w.str(3, tc.Args)
		})
	}
	sec, ns = stamp(sd.Timing.CallStart)
	w.msg(sdGenStart, func(w *buf) { w.varint(1, sec); w.varint(2, ns) })
	sec, ns = stamp(sd.Timing.FirstToken)
	w.msg(sdFirstTok, func(w *buf) { w.varint(1, sec); w.varint(2, ns) })
	sec, ns = stamp(sd.Timing.LastPart)
	w.msg(sdLastPart, func(w *buf) { w.varint(1, sec); w.varint(2, ns) })
	w.msg(sdUsage, func(w *buf) {
		w.varint(usA, cfg.StepConst)
		w.signed(usPrompt, sd.Usage.PromptTokens)
		w.signed(usTotal, sd.Usage.Thoughts+sd.Usage.Candidates)
		if sd.Usage.Cached > 0 {
			w.signed(usCached, sd.Usage.Cached)
		}
		w.varint(usB, cfg.UsageConst)
		w.str(usResponseID, sd.ResponseID)
		w.msg(usSessionKey, func(w *buf) {
			w.str(1, "sessionID")
			w.str(2, cfg.SessionID)
		})
		w.signed(usThoughts, sd.Usage.Thoughts)
		w.signed(usCandidates, sd.Usage.Candidates)
		w.str(usRID2, sd.ResponseID)
		w.str(usRID3, sd.ResponseID)
	})
	w.varint(sdConstA, cfg.StepConst)
	w.str(sdExec, cfg.ExecutionID)
	w.msg(sdTrajRef, func(w *buf) {
		w.str(1, cfg.TrajectoryID)
		w.signed(2, sd.CallIndex)
		if sd.Final {
			w.varint(3, 1)
		}
		w.str(4, cfg.CascadeID)
	})
	w.msg(sdSpans, func(w *buf) {
		for _, sp := range sd.Spans {
			w.msg(1, func(w *buf) {
				w.signed(1, sp.ID)
				sec, ns = stamp(sp.At)
				w.msg(2, func(w *buf) { w.varint(1, sec); w.varint(2, ns) })
			})
		}
	})
	sec, ns = stamp(sd.Timing.Finish)
	w.msg(sdFinish, func(w *buf) { w.varint(1, sec); w.varint(2, ns) })
	if len(sd.ToolCalls) > 0 && !sd.Final {
		w.msg(sdAsk, func(w *buf) { w.str(4, "ask") })
	}
	if sd.Final {
		w.str(sdMsgID, sd.ResponseID)
	}
}

// buildGeneratorExt writes one cortex_generator_metadata snapshot.
// One event per model call (the capture shows two per call, differing only
// in a mid-call config refresh; the relay keeps the full one).
type GeneratorSnapshot struct {
	CallIndex    int64
	Full         bool
	RequestIdx   []byte // packed call indexes the request covers
	SystemPrompt string
}

func buildGeneratorExt(cfg *Config, g GeneratorSnapshot) []byte {
	return buildJetskiExt(cfg, jskGenerator, func(w *buf) {
		// outer order: 1,2,3,4,5,6,11,12
		w.str(gmTraj, cfg.TrajectoryID)
		w.str(gmCascade, cfg.CascadeID)
		w.msg(gmBody, func(w *buf) {
			w.str(gmbPrompt, g.SystemPrompt)
			w.bytes(gmbReqIdx, g.RequestIdx)
			w.msg(gmbConfig, func(w *buf) { buildCascadeConfig(w, cfg) })
			w.str(gmbExec, cfg.ExecutionID)
		})
		if g.Full {
			w.varint(gmFull, 1)
		}
		w.signed(gmLastCommon, -1)
		w.signed(gmMeta, g.CallIndex-1)
		w.str(gmExec, cfg.ExecutionID)
		w.str(gmPlanModel, "MODEL_PLACEHOLDER_M534")
	})
}

// buildExecutionExt writes the cortex_execution_metadata event sent when a
// user turn's execution ends. Config parts 16/17/18 of executor_metadata are
// customization/skill inventories the relay does not have; they are omitted
// (documented difference).
func buildExecutionExt(cfg *Config, termination int64) []byte {
	return buildJetskiExt(cfg, jskExecution, func(w *buf) {
		// outer order: 2,3,4,7,8,9,10
		w.str(emExec, cfg.ExecutionID)
		w.str(emCascade, cfg.CascadeID)
		w.str(emTraj, cfg.TrajectoryID)
		w.msg(emConfig, func(w *buf) { buildCascadeConfig(w, cfg) })
		w.signed(emTermination, termination)
		w.msg(emExecutor, func(w *buf) {
			w.varint(1, 4)
			w.varint(2, 2)
			w.varint(3, 3)
			w.str(9, cfg.ExecutionID)
		})
	})
}

// buildWindowExt writes the 2992 window record: our own upload receipts.
type WindowUpload struct {
	StartMs, EndMs    int64
	Attempted, Status int64
	Uploaded, Removed int64
	PayloadSize       int64
	Backlogged        int64
	Final             bool
}

type Window struct {
	Sequence       int64
	StartMs, EndMs int64
	Records        int64
	Final          bool
	LoggerID       uint64
	Uploads        []WindowUpload
}

func buildWindowExt(win Window) []byte {
	var outer buf
	outer.msg(10, func(w *buf) {
		w.varint(winLoggerID, win.LoggerID)
		w.signed(winSeq, win.Sequence)
		w.varint(winLogSource, logSourceJetski)
		w.varint(winStartMs, uint64(win.StartMs))
		w.varint(winEndMs, uint64(win.EndMs))
		w.signed(winRecords, win.Records)
		for _, up := range win.Uploads {
			w.msg(winUploads, func(w *buf) {
				w.varint(upStartMs, uint64(up.StartMs))
				w.signed(upAttempted, up.Attempted)
				w.signed(upHTTPStatus, up.Status)
				w.signed(upUploaded, up.Uploaded)
				w.signed(upRemoved, up.Removed)
				w.varint(upEndMs, uint64(up.EndMs))
				w.signed(upPayloadSize, up.PayloadSize)
				w.signed(upWireSize, up.PayloadSize)
				w.varint(upResult, uploadSuccess)
				if up.Backlogged > 0 {
					w.signed(upBacklog, up.Backlogged)
				}
				if up.Final {
					w.varint(upFinal, 1)
				}
			})
		}
		if win.Final {
			w.varint(winFinal, 1)
		}
	})
	return outer.raw()
}

var _ = msOf
