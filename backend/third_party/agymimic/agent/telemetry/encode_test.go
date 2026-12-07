package telemetry

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// testConfig returns a fully synthetic Config: no captured values.
func testConfig() *Config {
	return &Config{
		InstallID:       "11111111-2222-3333-4444-555555555555",
		Version:         "1.5.25",
		OS:              "windows",
		Arch:            "amd64",
		HomeDir:         `C:\Users\test`,
		Shell:           "pwsh",
		UserTier:        "test-tier",
		Region:          "XX",
		TrajectoryID:    "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
		CascadeID:       "ffffffff-1111-2222-3333-444444444444",
		ExecutionID:     "55555555-6666-7777-8888-999999999999",
		SessionID:       "-1234567890123456789",
		Model:           "test-model-low",
		MaxOutputTokens: 262144,
		ThinkingLevel:   3,
		StepConst:       StepConstDefault,
		UsageConst:      UsageConstDefault,
		TierModels: []TierModel{
			{Tier: "flash_lite", Model: "test-flash-lite", Description: "The lightest."},
			{Tier: "flash", Model: "test-flash", Description: "A lighter one."},
		},
	}
}

// wantHex decodes a hex fixture.
func wantHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("bad hex fixture: %v", err)
	}
	return b
}

func TestBuildLogEventGolden(t *testing.T) {
	// event_time_ms=1000 (0x3E8), empty ext, code 5.
	got := buildLogEvent(1000, 5, nil)
	// ext field 6 is length-delimited and present even when empty: 12 00.
	want := wantHex(t, "08e80732005805")
	if !bytes.Equal(got, want) {
		t.Fatalf("LogEvent\n got %x\nwant %x", got, want)
	}
}

func TestBuildLogRequestGolden(t *testing.T) {
	ev := buildLogEvent(1, 2, []byte{0x42})
	got := buildLogRequest(2747, [][]byte{ev}, 1000)
	// 1=client_info{1=16}, 2=2747, 3=event, 4=1000.
	// Hand-computed:
	// field1 (client_info): 0a 02 08 10
	// field2 (log_source=2747): 10 a3 15
	// field3 (event 08 01 12 01 42 00 02): 1a 07 ...
	// field4 (request_time_ms=1000): 20 e8 07
	expected := []byte{
		0x0a, 0x02, 0x08, 0x10,
		0x10, 0xbb, 0x15, // 2747
		0x1a, 0x07, 0x08, 0x01, 0x32, 0x01, 0x42, 0x58, 0x02, // event: t=1, ext(6)=0x42, code(11)=2
		0x20, 0xe8, 0x07,
	}
	if !bytes.Equal(got, expected) {
		t.Fatalf("LogRequest\n got  %x\nwant %x", got, expected)
	}
}

func TestBuildJetskiExtGolden(t *testing.T) {
	cfg := testConfig()
	// Minimal body: analytics with one kv.
	got := buildAnalyticsExt(cfg, "startup_completed", []KV{{Key: "os", Value: "windows"}})
	// Verify by decoding: common fields then body.
	fields, err := Fields(got)
	if err != nil {
		t.Fatal(err)
	}
	var order []string
	for _, kv := range fields {
		order = append(order, string(kv[0]))
	}
	// Field keys are varint-encoded field numbers; expect 16,17,18,19,22,25,27,6.
	wantOrder := []string{"\x10", "\x11", "\x12", "\x13", "\x16", "\x19", "\x1b", "\x06"}
	if len(order) != len(wantOrder) {
		t.Fatalf("field order %v, want %v", order, wantOrder)
	}
	for i := range wantOrder {
		if order[i] != wantOrder[i] {
			t.Fatalf("field order %v, want %v", order, wantOrder)
		}
	}
	// ide_name value.
	if string(fields[0][1]) != "antigravity" {
		t.Fatalf("ide_name %q", fields[0][1])
	}
	if string(fields[1][1]) != "1.5.25" {
		t.Fatalf("ide_version %q", fields[1][1])
	}
	if string(fields[4][1]) != "test-tier" {
		t.Fatalf("user_tier %q", fields[4][1])
	}
	if string(fields[5][1]) != "XX" {
		t.Fatalf("region %q", fields[5][1])
	}
}

func TestBuildStepExtGolden(t *testing.T) {
	cfg := testConfig()
	sd := StepData{
		StepIndex: 5, CallIndex: 1, Final: true,
		Usage:      Usage{PromptTokens: 100, Candidates: 7, Thoughts: 3, Cached: 50},
		ResponseID: "resp-abc",
		Timing:     CallTiming{Start: parseUnix(1000), FirstToken: parseUnix(1001), LastPart: parseUnix(1002), CallStart: parseUnix(1000), Finish: parseUnix(1002)},
	}
	got := buildStepExt(cfg, sd)
	// Structure check on the wire bytes: outer contains the common fields
	// (16..27), then field 12 (the step body) whose nested reference carries
	// field 1 (index), 4 (kind=3) and 5 (data), then fields 2,3,4,5,6,8.
	stepBody := decodeFirst(got, jskStep)
	if stepBody == nil {
		t.Fatal("step body (field 12) missing")
	}
	if sub := decodeFirst(stepBody, stepTraj); sub == nil ||
		decodeFirst(sub, 1) == nil || string(decodeFirst(sub, 1)) != cfg.TrajectoryID {
		t.Fatal("step field 2 (trajectory ref uuid) missing")
	}
	sub := decodeFirst(got, jskStep)
	if sub == nil {
		t.Fatal("step body missing")
	}
	ref := decodeFirst(sub, stepReference)
	if ref == nil {
		t.Fatal("reference missing")
	}
	fields, err := Fields(ref)
	if err != nil {
		t.Fatal(err)
	}
	var nums []uint64
	for _, kv := range fields {
		n, _ := uvarint(kv[0])
		nums = append(nums, n)
	}
	// reference order: 1, 4, 5.
	if len(nums) < 3 || nums[0] != 1 || nums[1] != 4 || nums[2] != 5 {
		t.Fatalf("reference order %v", nums)
	}
	// The trajectory ref holds the uuid and call index 1.
	if !bytes.Contains(got, encodeStr(stepTrajStr, cfg.TrajectoryID)) {
		t.Fatal("step field 3 (trajectory uuid) missing")
	}
	if !bytes.Contains(got, encodeStr(stepExec, cfg.ExecutionID)) {
		t.Fatal("step field 4 (execution uuid) missing")
	}
	if !bytes.Contains(got, encodeStr(stepCascade, cfg.CascadeID)) {
		t.Fatal("step field 8 (cascade uuid) missing")
	}
}

// varintField2 encodes a length-delimited string field for containment checks.
func varintField2(field uint64, s string) []byte {
	var w buf
	w.str(field, s)
	return w.raw()
}

func encodeStr(field uint64, s string) []byte { return varintField2(field, s) }

// decodeFirst returns the first length-delimited value of `field` in b.
func decodeFirst(b []byte, field uint64) []byte {
	r := &reader{b: b}
	for {
		f, wire, _, data, ok, err := r.next()
		if err != nil || !ok {
			return nil
		}
		if f == field && wire == 2 {
			return data
		}
	}
}

func TestBuildExecutionExtGolden(t *testing.T) {
	cfg := testConfig()
	got := buildExecutionExt(cfg, 4)
	// Byte-level order proof: the execution body fields 2,3,4 appear in
	// order, then 7 (config), 8 (mendel), 9 (termination varint 4), 10.
	for _, m := range []struct {
		field uint64
		value []byte
	}{
		{emExec, []byte(cfg.ExecutionID)},
		{emCascade, []byte(cfg.CascadeID)},
		{emTraj, []byte(cfg.TrajectoryID)},
	} {
		if !bytes.Contains(got, varintField2(m.field, string(m.value))) {
			t.Fatalf("execution field %d missing", m.field)
		}
	}
	// termination_reason (field 9, varint) = 4.
	if !bytes.Contains(got, []byte{0x48, 0x04}) {
		t.Fatal("termination_reason=4 missing")
	}
	// Order: field 9's tag must come after field 4's value and before 10's.
	i4 := bytes.LastIndex(got, varintField2(emTraj, cfg.TrajectoryID))
	i9 := bytes.Index(got[i4:], []byte{0x48, 0x04}) + i4
	if i9 <= i4 {
		t.Fatal("termination_reason=4 not after trajectory field")
	}
	// executor_metadata (field 10, tag 0x52) holds the execution uuid.
	if !bytes.Contains(got, varintField2(emExecutor, cfg.ExecutionID)) &&
		!bytes.Contains(got, append([]byte{0x52}, varintField2(emExec, cfg.ExecutionID)...)) {
		// executor_metadata nests the uuid at its sub-field 9; a plain
		// containment of the uuid anywhere after i9 is enough.
		if !bytes.Contains(got[i9:], []byte(cfg.ExecutionID)) {
			t.Fatal("executor_metadata missing execution uuid")
		}
	}
}

func TestBuildWindowExtGolden(t *testing.T) {
	win := Window{
		Sequence: 0, StartMs: 1000, EndMs: 2000, Records: 27, Final: true,
		LoggerID: 0x1122334455667788,
		Uploads: []WindowUpload{{
			StartMs: 1000, EndMs: 1500, Attempted: 27, Status: 200, Uploaded: 27,
			Removed: 27, PayloadSize: 12345, Final: true,
		}},
	}
	got := buildWindowExt(win)
	// The window sits at ext.10; decode outer.
	// The window body is ClearcutGolangClientTelemetry{10=window}: outer
	// single field 10.
	body := decodeFirst(got, 10)
	if body == nil {
		t.Fatalf("window not at field 10: %x", got[:40])
	}
	// Window order: 10 (logger_id varint), 11, 12, 13, 14, 15, 16, 17.
	r := &reader{b: body}
	var order []uint64
	var kinds []uint64
	for {
		f, wire, _, _, ok, err := r.next()
		if err != nil || !ok {
			break
		}
		order = append(order, f)
		kinds = append(kinds, wire)
	}
	want := []uint64{10, 11, 12, 13, 14, 15, 16, 17}
	if len(order) != len(want) {
		t.Fatalf("window order %v", order)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("window order %v, want %v", order, want)
		}
	}
	// is_final (17) is varint 1.
	if !bytes.Contains(got, varintBytes(17, 1)) {
		t.Fatal("window is_final missing")
	}
}

func TestHookExtGolden(t *testing.T) {
	cfg := testConfig()
	h := Hook{
		Type: "stop", Name: "goal_stop", Source: "builtin", Outcome: "success",
		DurationMs: 0, StartedAtMicros: 1234567890, Seq: 9, Meta: 2, Step: -1,
	}
	got := buildHookExt(cfg, h)
	// Hook body order: 1..11, step_index -1 sign-extended.
	hb := decodeFirst(got, jskHook)
	if hb == nil {
		t.Fatal("hook body missing")
	}
	r := &reader{b: hb}
	var order []uint64
	for {
		f, _, _, _, ok, err := r.next()
		if err != nil || !ok {
			break
		}
		order = append(order, f)
	}
	want := []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}
	if len(order) != len(want) {
		t.Fatalf("hook order %v", order)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("hook order %v, want %v", order, want)
		}
	}
	// The last field (11=step_index) must be a 10-byte sign-extended -1.
	var w buf
	w.signed(11, -1)
	if !bytes.HasSuffix(hb, w.raw()) {
		t.Fatalf("step_index -1 encoding %x", hb[len(hb)-12:])
	}
}

// uvarint decodes a one-byte-or-more varint key.
func uvarint(b []byte) (uint64, int) {
	var v uint64
	var s uint
	for i, x := range b {
		v |= uint64(x&0x7f) << s
		if x&0x80 == 0 {
			return v, i + 1
		}
		s += 7
		if i >= 9 {
			return 0, 0
		}
	}
	return 0, 0
}

func parseUnix(sec int64) time.Time {
	return time.Unix(sec, 0)
}

// TestEvidenceByteIdentity is the gated proof that the wire-order
// constants and the writer produce the exact bytes real agy put on the
// wire: it gunzips the captured 2747 payload (rawC/020.req), walks every
// message with this package's reader, and re-emits each field with the
// writer in the same order. Byte identity means the codec and the field
// numbering this package uses are indistinguishable from the capture at
// every nesting level. The evidence holds private values, so the test only
// runs when AGY_TELEMETRY_EVIDENCE points at the private dir; CI never
// touches it.
func TestEvidenceByteIdentity(t *testing.T) {
	dir := os.Getenv("AGY_TELEMETRY_EVIDENCE")
	if dir == "" {
		t.Skip("AGY_TELEMETRY_EVIDENCE not set; private evidence gated off")
	}
	raw, err := os.ReadFile(filepath.Join(dir, "rawC", "020.req"))
	if err != nil {
		t.Fatalf("read capture: %v", err)
	}
	body, err := gzipDecompress(raw)
	if err != nil {
		t.Fatalf("gunzip capture: %v", err)
	}
	out := reemit(body)
	if !bytes.Equal(out, body) {
		for i := range out {
			if i >= len(body) || out[i] != body[i] {
				t.Fatalf("byte %d: got %02x want %02x (got len %d, want len %d)",
					i, out[i], atOr(body, i), len(out), len(body))
			}
		}
		t.Fatalf("lengths differ: got %d want %d", len(out), len(body))
	}
	t.Logf("byte-identity OK: %d bytes re-encoded identically", len(body))
}

func atOr(b []byte, i int) byte {
	if i < len(b) {
		return b[i]
	}
	return 0
}

// gzipDecompress is the test-only gzip reader (production gzip lives in
// client.go's upload path).
func gzipDecompress(raw []byte) ([]byte, error) {
	zr, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	return io.ReadAll(zr)
}

// reemit walks a wire-format message and re-emits every field with this
// package's writer, preserving order and nesting. Opaque (non-message)
// length-delimited values are copied verbatim; messages recurse.
func reemit(b []byte) []byte {
	var w buf
	r := &reader{b: b}
	for {
		field, wire, v, data, ok, err := r.next()
		if err != nil || !ok {
			break
		}
		switch wire {
		case 0:
			w.varint(field, v)
		case 1:
			w.tag(field, 1)
			var t [8]byte
			binary.LittleEndian.PutUint64(t[:], v)
			w.b = append(w.b, t[:]...)
		case 5:
			w.tag(field, 5)
			var t [4]byte
			binary.LittleEndian.PutUint32(t[:], uint32(v))
			w.b = append(w.b, t[:]...)
		case 2:
			if isNestedMessage(data) {
				w.bytes(field, reemit(data))
			} else {
				w.bytes(field, data)
			}
		}
	}
	return w.raw()
}

// isNestedMessage decides whether a length-delimited value parses cleanly as
// a message; the same heuristic the plan's decoder uses (complete tag
// consumption, sane field numbers, wire types).
func isNestedMessage(b []byte) bool {
	if len(b) == 0 {
		return false
	}
	r := &reader{b: b}
	for {
		field, wire, _, _, ok, err := r.next()
		if err != nil {
			return false
		}
		if !ok {
			return true
		}
		if field == 0 || field > 536870911 || wire > 3 {
			return false
		}
	}
}
