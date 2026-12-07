package telemetry

// Schema constants for the playlog wire format agy 1.5.25 uses, from the
// embedded FileDescriptorProto blobs and the 2026-12-06 capture. Field
// numbers are public schema; nothing below holds captured values.

// Log sources (LogRequest.log_source, field 2).
const (
	logSourceClientLogging = 327  // frameworks.client.logging — NOT simulated (see README)
	logSourceJetski        = 2747 // devtools.jetski.telemetry
	logSourceMetalog       = 2992 // CLEARCUT_GOLANG_METALOG (our upload receipts)
)

// LogRequest field numbers.
const (
	reqClientInfo    = 1 // {1=client_type, 3=client{3=os,6=version,10=product}}
	reqLogSource     = 2
	reqLogEvent      = 3
	reqRequestTimeMs = 4
)

// LogEvent field numbers (order on the wire: 1, 6, 11).
const (
	evTimeMs = 1
	evExt    = 6 // source_extension: the per-log-source body
	evQtime  = 11
	evCode   = evQtime
)

// JetskiTelemetryExtension (LogEvent.ext for 2747). Common fields are written
// first (16..27), then exactly one body field.
const (
	jskAnalytics = 6  // analytics_event_metadata
	jskExecution = 2  // cortex_execution_metadata
	jskGenerator = 3  // cortex_generator_metadata
	jskStep      = 12 // cortex_trajectory_step
	jskHook      = 38 // hook_execution

	jskIdeName  = 16
	jskIdeVer   = 17
	jskOS       = 18
	jskArch     = 19
	jskUserTier = 22
	jskRegion   = 25
	jskProduct  = 27
	jskRedacted = 24
)

// AnalyticsEventMetadata: {1=event_type, 2=extra{1=key,2=string,3=int}}.
const (
	aemType    = 1
	aemExtra   = 2
	kvKey      = 1
	kvStr      = 2
	kvIntField = 3
)

// HookExecution, wire order 1..12 as captured.
const (
	hkType    = 1
	hkName    = 2
	hkSource  = 3
	hkOutcome = 4
	hkDurMs   = 5
	hkStart   = 6
	hkTraj    = 7
	hkExec    = 8
	hkSeq     = 9
	hkMeta    = 10
	hkStep    = 11
	hkResult  = 12
)

// CortexTrajectoryStep: outer wire order 1,2,3,4,5,6,8 (verified against
// rawC/020 and rawC/022: field 7 does not exist on the wire).
const (
	stepReference = 1 // {1=step_index, 4=kind, 5=step_data, ...}
	stepTraj      = 2 // {1=trajectory uuid, 2=call index, 3=4} trajectory ref
	stepTrajStr   = 3 // trajectory uuid, plain string
	stepExec      = 4 // execution uuid, plain string
	stepParent    = 5 // parent references (varint 0/1)
	stepEmpty     = 6 // root conversation id: present but empty on the wire
	stepCascade   = 8 // cascade uuid, plain string
)

// reference sub-fields (order 1, 4, 5, 158, 20).
const (
	refIndex = 1
	refKind  = 4
	refData  = 5
	refUser  = 158 // chain marker for a user turn step
	refTool  = 20  // tool-call step content
)

// step data (reference.5), wire order observed: 1,3,4?,6,7,8,9,11,12,20,26,32,35.
const (
	sdStart    = 1 // {1=sec,2=nanos}
	sdKind     = 3
	sdToolCall = 4  // {1=call_id,2=name,3=args_json,7={2={1=hash}}}
	sdGenStart = 6  // model call start
	sdFirstTok = 7  // first content event
	sdLastPart = 8  // last content event
	sdUsage    = 9  // {1=?,2=prompt,3=thoughts+candidates,5=cached,6=?,7=responseId,8={1="sessionID",2=sessionId},9=thoughts,10=candidates,11,12=responseId}
	sdConstA   = 11 // observed constant, client-internal
	sdExec     = 12
	sdTrajRef  = 20 // {1=traj uuid,2=call index,3=1 when final,4=cascade uuid}
	sdSpans    = 26 // {1=repeated {1=span_id,2={sec,nanos}}}
	sdFinish   = 32 // {sec,nanos}
	sdMsgID    = 35 // responseId for the final answer step
	sdAsk      = 34 // {4="ask"} on tool steps
)

// usage (step data.9) sub-fields.
const (
	usA          = 1
	usPrompt     = 2
	usTotal      = 3 // thoughts + candidates
	usCached     = 5
	usB          = 6
	usResponseID = 7
	usSessionKey = 8
	usThoughts   = 9
	usCandidates = 10
	usRID2       = 11
	usRID3       = 12
)

// CortexGeneratorMetadata: outer order 1,2,3,4,5,6,11,12.
const (
	gmTraj       = 1
	gmCascade    = 2
	gmBody       = 3 // generator_metadata
	gmFull       = 4
	gmLastCommon = 5
	gmMeta       = 6
	gmExec       = 11
	gmPlanModel  = 12
)

// generator_metadata body: {1=system prompt text, 2=request index bytes,
// 3=cascade config snapshot, 4=execution uuid, 8=mendel ids}.
const (
	gmbPrompt = 1
	gmbReqIdx = 2
	gmbConfig = 3
	gmbExec   = 4
	gmbMendel = 8
)

// CortexExecutionMetadata: outer wire order 2,3,4,7,8,9,10 (verified
// against rawC/022: 2=execution uuid, 3=cascade uuid, 4=trajectory uuid,
// 7=cascade_config, 8=mendel ids, 9=termination_reason (varint),
// 10=executor_metadata{1,2,3 varints, 9=execution uuid, 10=cascade_config,
// 11=mendel, 16,17,18 config parts}).
const (
	emExec        = 2
	emCascade     = 3
	emTraj        = 4
	emConfig      = 7
	emMendel      = 8
	emTermination = 9
	emExecutor    = 10
)

// ClearcutGolangClientTelemetry window (LogEvent.ext.10 for 2992).
const (
	winLoggerID   = 10
	winSeq        = 11
	winLogSource  = 12
	winStartMs    = 13
	winEndMs      = 14
	winRecords    = 15
	winUploads    = 16
	winFinal      = 17
	upStartMs     = 10
	upAttempted   = 11
	upHTTPStatus  = 12
	upUploaded    = 13
	upDropped     = 14
	upNotRetry    = 15
	upReadFail    = 16
	upDeser       = 17
	upRemoved     = 18
	upEndMs       = 19
	upPayloadSize = 20
	upWireSize    = 21
	upResult      = 22
	upBacklog     = 23
	upFinal       = 24
)

// upload_result enum values.
const (
	uploadSuccess = 1
)
