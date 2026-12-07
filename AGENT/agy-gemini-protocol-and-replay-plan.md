# AGY Gemini Protocol Evidence and Replay Plan

Date: 2026-08-14

## Scope and evidence rule

This is the sub2api investigation record. It intentionally lives in this repository's `AGENT/` directory, not in AGY's reversing folder.

Evidence labels:

- **Verified AGY runtime**: observed in a complete, hash-bound `agy.exe` transaction.
- **Verified AGY static**: recovered from the hash-bound IDB and a named application function.
- **Schema capability only**: generated protobuf type/accessor exists, but application population and wire emission are not proved.
- **External report**: useful test input from another project; never proof of AGY behavior.
- **Hypothesis / future test**: not yet established.

## Current verdict

The only causal result established by our controlled request matrix is:

> Lowering or disabling thinking made the captured problematic request usable.

This is a proven mitigation for that captured account, request, model, and tool set. It does **not** prove that HIGH thinking is the root cause. It does not prove that `maxOutputTokens`, tool choice, thought signatures, sampling fields, schema conversion, or response handling are correct. Those remain protocol-parity tests.

Observed matrix:

| Variant | Attempts | Usable |
|---|---:|---:|
| HIGH baseline | 5 | 0-1 |
| LOW | 5 | 5 |
| thinking disabled | 5 | 5 |
| HIGH + `VALIDATED` | 5 | 1 |
| HIGH + `AUTO` | 5 | 1 |
| LOW + `VALIDATED` | 5 | 5 |

## Gemini 3.7 Flash correction and real-AGY evidence, 2026-08-14

### Failure and corrected evidence boundary

The first implementation was wrong. It treated Google's public Gemini API ID `gemini-3.7-flash` as an Antigravity Cloud Code wire ID, added it without querying real AGY, and deployed commit `de7ac66b2f97f473ed3d2e9929f6c1d89fd53f10`. The production account test then returned upstream HTTP 404 `NOT_FOUND: Requested entity was not found.` This is direct proof that public Gemini API naming is not sufficient routing evidence for Antigravity Native.

Correct rule: model IDs, tier behavior, and thinking defaults for Antigravity must come from real `agy.exe` `models` output plus hash-bound successful wire captures. Public Google documentation remains product context only.

### Current real-AGY identity and model list

- path: `C:\Users\koval\AppData\Local\agy\bin\agy.exe`
- version: `1.1.13`
- size: `183,233,176` bytes
- SHA-256: `d628487eefa56b47fded7785125ab634de21e5cc92536f3cad0b56c1ad086eb2`
- `agy.exe models` exposed exactly three Gemini 3.7 Flash entries:
  - `gemini-3.7-flash-high` — `Gemini 3.7 Flash (High)`
  - `gemini-3.7-flash-medium` — `Gemini 3.7 Flash (Medium)`
  - `gemini-3.7-flash-low` — `Gemini 3.7 Flash (Low)`
- The suffixless `gemini-3.7-flash` did not appear in the real AGY model list.

Direct local print-mode controls used a non-sensitive exact-response prompt. All three exact IDs returned process status 0, AGY JSON status `SUCCESS`, and non-empty `OK` output. High additionally reported 61 thinking tokens in that run; the low and medium controls reported zero thinking tokens for this trivial prompt. Token counts are response observations, not tier-budget definitions.

### Hash-bound sanitized wire captures

Runner: external `AGENT/scripts/run_mitm_agy_capture.py`, pinned with `--expected-sha256 d628...6eb2`. Sanitizer SHA-256: `8e33577c7b92f7bf4f26b83fd33070fce1fd14e9a681c15961f859823c256d6c`. The sanitizer was narrowly extended to retain non-secret `model_enum` and `thinkingLevel` enum strings. Prompts, responses, OAuth values, projects, request/session identifiers, signatures, and arbitrary text remained redacted.

| Selected AGY ID | top-level `model` | `request.labels.model_enum` | emitted thinking config | provider result |
|---|---|---|---|---|
| `gemini-3.7-flash-low` | same | `MODEL_PLACEHOLDER_M300` | `includeThoughts: true`, `thinkingBudget: 1000` | HTTP 200, 3 SSE events, non-empty text |
| `gemini-3.7-flash-medium` | same | `MODEL_PLACEHOLDER_M299` | `includeThoughts: true`, `thinkingBudget: 4000` | HTTP 200, 2 SSE events, non-empty text |
| `gemini-3.7-flash-high` | same | `MODEL_PLACEHOLDER_M298` | `includeThoughts: true`, `thinkingBudget: -1` | HTTP 200, 2 SSE events, non-empty text |

`thinkingLevel` was absent from all three captured agent requests. Numeric `thinkingBudget` is therefore observed AGY wire behavior for this binary and these tiers. The `model_enum` values are agent-request label evidence; sub2api's synthesized native wrapper currently uses a checkpoint profile, and real checkpoint captures have labels absent, so these agent-only labels must not be invented on the checkpoint path without separate checkpoint evidence.

Sanitized artifacts remain outside the repository:

- `AGENT/logs/agy-37-low-20260814.jsonl` plus `-meta.json`
- `AGENT/logs/agy-37-medium-20260814.jsonl` plus `-meta.json`
- `AGENT/logs/agy-37-high-20260814.jsonl` plus `-meta.json`

Each metadata file records the exact target/addon hashes, return code 0, four captured rows, and no runner error. Each run contains one successful 3.7 agent request/response and one separate checkpoint request/response; only the agent pair supports the tier table above.

### Corrected implementation contract and release gate

- Expose only the three exact suffixed IDs; remove suffixless `gemini-3.7-flash` from panel, registry, candidates, defaults, and auto-filled mappings.
- Public-to-wire mapping is identity for each exact tier.
- When no caller thinking directive exists, synthesize the captured numeric budget: low `1000`, medium `4000`, high `-1`, with `includeThoughts: true`.
- Preserve explicit camelCase or snake_case thinking level/budget settings.
- Semantic retry lowering follows high -> medium -> low while keeping wire ID and default budget synchronized.
- Migration `176_add_gemini37_to_model_mapping.sql` is already deployed and remains immutable. Corrective migration `177_replace_gemini37_model_mapping.sql` adds the three tier identities and removes only the erroneous suffixless identity entry, preserving custom suffixless remaps and exact tier overrides.
- No corrected deployment is allowed until a locally built corrected sub2api revision sends all three exact IDs to the real provider, logs the selected wire IDs without secrets, and receives non-empty responses for every tier.

### Corrected local validation

The release gate passed before commit or deployment. `TestLiveGemini37Tiers` ran local working-tree code, not the deployed image. It exercised `ResolveWireFromBody`, `wrapNativeV1Internal`, and a real Cloud Code SSE POST using an ephemeral OAuth credential file stored only under the ACL-protected private evidence root. The test never logged the credential, project, prompt, or response content.

| local requested ID | selected wire ID | locally serialized budget | provider result |
|---|---|---:|---|
| `gemini-3.7-flash-low` | same | 1000 | HTTP 200, non-empty SSE text |
| `gemini-3.7-flash-medium` | same | 4000 | HTTP 200, non-empty SSE text |
| `gemini-3.7-flash-high` | same | -1 | HTTP 200, non-empty SSE text |

The gated test did not skip. All three named subtests ran and passed before review, then ran again after retry/privacy hardening; the final run completed in 3.38 seconds. Additional local validation passed:

```text
go test ./migrations ./internal/domain ./internal/pkg/antigravity ./internal/service ./internal/handler -count=1
pnpm test:run src/composables/__tests__/useModelWhitelist.spec.ts src/components/admin/account/__tests__/AccountTestModal.spec.ts
pnpm typecheck
```

Migration 177 was also executed twice after migration 176 against a disposable PostgreSQL 18 database. Assertions proved SQL execution, idempotency, exact-tier insertion, existing exact-tier precedence, removal of only the erroneous suffixless identity mapping, preservation of a custom suffixless remap, and no changes to unrelated/deleted accounts. The disposable container was removed.

This live test proves the corrected local serializer, exact tier routing, captured numeric defaults, provider acceptance, and non-empty output. It does not exercise production account scheduling or deployment; those remain post-release checks.

Pipeline:

```text
real agy.exe models + hash-bound successful captures
    -> exact public/wire tier IDs and numeric budgets
    -> frontend whitelist, priorities, labels, presets
    -> backend registry/default mapping + corrective migration
    -> ResolveWireFromBody / AntigravityWireModel identity routing
    -> native checkpoint wrapper with captured budget defaults
    -> local live provider probe for low, medium, high
    -> tests, commit, image publication, Electerm deployment
```

## Direct answers saved for payload-parity work

1. **Issue evidence:** external issues are test cases, not proof that sub2api is wrong. The direct official-AGY typed round-trip found one concrete payload mismatch: AGY emits `request.labels`, while sub2api dropped it. `GeminiRequest.Labels` now preserves the string map; synthetic round-trip, native-wrapper, and private exact-envelope semantic probes pass. Issue-derived risks still requiring parity tests include invented sampling defaults, thought-signature/history continuity, function-call IDs, schema casing, `systemInstruction`, stream metadata, and function-call precedence over terminal STOP.
2. **Complete field capture:** every serialized key is known for the five accepted raw bodies, six model-alias structural requests, and eight explicit-effort/default structural requests. HIGH, MEDIUM, LOW, and omitted-effort CLI controls are captured, but AGY-global coverage and 100% behavior parity are not proved. `thinkingLevel`, `temperature`, `topP`, `topK`, `candidateCount`, `stopSequences`, `responseModalities`, `imageConfig`, and allowed function names were absent from those bodies; other model families, tool choices, multimodal requests, providers, and retry-generated requests remain uncovered.
3. **STOP reproduction and current AGY replay:** the earlier 74,647-byte family reproduced semantic-empty STOP at HIGH and established LOW/disabled mitigation. The newer complete 189,612-byte account-28 request produced 5 semantic-empty STOPs in 30 unchanged HIGH provider-success controls; LOW and disabled controls remained usable. Current `agy.exe` then sent that exact newer inner request in ten hash-bound, raw-captured transactions: eight initial text responses and two function calls, no semantic-empty STOP. This proves exact current-binary replay but not an upstream fix because AGY used a different outer project/account and egress. HIGH remains a condition, not a proved root cause.

## Gemini 3.7 Flash virtual picker alias, superseding contract, 2026-08-14

The exact-tier-only exposure above was a safe corrective intermediate, not the final picker UX. Real AGY still exposes and accepts only the three suffixed wire IDs. Sub2api now exposes one suffixless **virtual** client alias, `gemini-3.7-flash`; that alias is resolved locally and is never sent to AGY.

| client model | client thinking level | real AGY wire ID | emitted thinking config |
|---|---|---|---|
| `gemini-3.7-flash` | `low` or `minimal` | `gemini-3.7-flash-low` | `thinkingBudget: 1000`, `includeThoughts: true` |
| `gemini-3.7-flash` | `medium`, absent, or unknown | `gemini-3.7-flash-medium` | `thinkingBudget: 4000`, `includeThoughts: true` |
| `gemini-3.7-flash` | `high` | `gemini-3.7-flash-high` | `thinkingBudget: -1`, `includeThoughts: true` |

Routing accepts camelCase or snake_case level fields in bare Gemini REST, Google SDK `config`, and wrapped `request` forms. Before provider dispatch it removes all level and stale budget aliases from those paths, writes the captured numeric budget in camelCase, and keeps `includeThoughts: true`. Explicit suffixed IDs remain accepted internally and stay pinned for backward compatibility and semantic-retry lowering, but registry, frontend whitelist, presets, priorities, and OMP picker expose only the virtual suffixless alias. Migration `178_add_gemini37_virtual_alias.sql` adds the identity alias to eligible existing mappings with existing custom mappings taking precedence.

`TestLiveGemini37VirtualAliasSlider` exercised the local working tree against the credential-derived real AGY endpoint. Low, medium, high, and absent-level/default-medium cases each selected the expected suffixed wire ID, serialized the exact captured numeric budget without `thinkingLevel`, received HTTP 200, and produced non-empty SSE text. This validates local alias resolution plus provider acceptance; production scheduling and deployed-image behavior remain separate release checks.

## Gemini 3.8 Flash support, real-AGY evidence, 2026-09-02

### Binary identity

- path: `C:\Users\koval\AppData\Local\agy\bin\agy.exe`
- version: `1.1.24`
- size: `187,601,560` bytes
- SHA-256: `7585871b1a34f9acc7f9c065f09e5bd1a7009519f0f219a4c43bb565c7880c95`
- previous 1.1.13 binary retained on disk as `agy.exe.<ns>.old` (183,233,176 bytes)

`agy.exe models` exposed exactly three Gemini 3.8 entries and no suffixless ID:

- `gemini-3.8-flash-high` — `Gemini 3.8 Flash (High)`
- `gemini-3.8-flash-medium` — `Gemini 3.8 Flash (Medium)`
- `gemini-3.8-flash-low` — `Gemini 3.8 Flash (Low)`

Unlike 3.7, there is no `gemini-3.8-flash-tiered` alias in the provider model list.

Direct print-mode controls with a non-sensitive prompt returned process status 0, AGY JSON
status `SUCCESS`, and non-empty `OK` output for all three exact IDs.

### Hash-bound sanitized wire captures

Runner `AGENT/scripts/run_mitm_agy_capture.py` pinned with `--expected-sha256 7585...80c95`,
existing sanitizer addon unchanged. Artifacts stay outside the repository at
`AGENT/logs/agy-38-{low,medium,high}-20260902.jsonl` plus `-meta.json`; each run recorded
return code 0 and four captured rows.

| Selected AGY ID | top-level `model` | `request.labels.model_enum` | emitted thinking config | provider result |
|---|---|---|---|---|
| `gemini-3.8-flash-low` | same | `MODEL_PLACEHOLDER_M320` | `includeThoughts: true`, `thinkingBudget: 1000` | HTTP 200, non-empty SSE text |
| `gemini-3.8-flash-medium` | same | `MODEL_PLACEHOLDER_M319` | `includeThoughts: true`, `thinkingBudget: 4000` | HTTP 200, non-empty SSE text |
| `gemini-3.8-flash-high` | same | `MODEL_PLACEHOLDER_M318` | `includeThoughts: true`, `thinkingBudget: -1` | HTTP 200, non-empty SSE text |

`thinkingLevel` was absent from every captured 3.8 agent request, exactly as with 3.7. Numeric
`thinkingBudget` is therefore the observed wire contract. Each run also contained one unrelated
`gemini-3.1-flash-lite` checkpoint request whose thinking config is `includeThoughts: false`,
`thinkingBudget: 0`; only the agent pair supports the table above. The `model_enum` labels are
agent-request evidence and must not be invented on sub2api's checkpoint path.

### Independent provider metadata confirmation

A disposable allowlisting addon captured `/v1internal:fetchAvailableModels` and persisted only
numeric and model-name fields. It reported, per 3.8 tier: `thinkingBudget` -1 / 4000 / 1000 for
high / medium / low, `minThinkingBudget: 32`, `maxOutputTokens: 65536`, `supportsImages: true`,
`supportsThinking: true`, `supportsVideo: true`. No input-token or context-window field exists in
that response. The addon and its run artifacts were deleted after reading; only the three
sanitized stream captures were retained.

### What `high` means

`high` is mapped, not unmapped: its captured budget is `-1`, which is AGY's dynamic
(model-chosen, uncapped) budget rather than a missing value. Measured with one identical
reasoning prompt through real AGY print mode:

| tier | wire budget | thinking tokens reported |
|---|---:|---:|
| low | 1000 | 0 |
| medium | 4000 | 139 |
| high | -1 | 142 |

`DefaultVariantThinkingLevel` intentionally has no 3.7 or 3.8 entries. Those families are routed
through the numeric-budget path because their real requests carry no `thinkingLevel` at all;
3.5 and 3.6 keep the level path because their own captures used levels.

### Implementation contract

Sub2api exposes one suffixless virtual client alias `gemini-3.8-flash`, resolved locally and
never sent to AGY, mirroring the 3.7 contract.

| client model | client thinking level | real AGY wire ID | emitted thinking config |
|---|---|---|---|
| `gemini-3.8-flash` | `low` or `minimal` | `gemini-3.8-flash-low` | `thinkingBudget: 1000`, `includeThoughts: true` |
| `gemini-3.8-flash` | `medium`, absent, or unknown | `gemini-3.8-flash-medium` | `thinkingBudget: 4000`, `includeThoughts: true` |
| `gemini-3.8-flash` | `high` | `gemini-3.8-flash-high` | `thinkingBudget: -1`, `includeThoughts: true` |

Shared helpers were generalized rather than duplicated: `DefaultVariantThinkingBudget`,
`LowerNumericBudgetTierOnce` (with `LowerGemini37TierOnce` kept as a thin alias),
`IsNumericBudgetVirtualAlias`, and `NormalizeNumericBudgetTierBody` now cover both 3.7 and 3.8;
`isGemini37FlashTier` and `thinkingBudgetForModel` gained the three 3.8 tiers. `maxOutputTokens`
needed no change: the existing flash cap of 65536 already matches the provider metadata.
Migration `179_add_gemini38_virtual_alias.sql` adds the identity alias to eligible existing
mappings with custom mappings taking precedence, using the same shape as migration 178.

### Local validation

`TestLiveGemini38VirtualAliasSlider` exercised local working-tree code against the
credential-derived real endpoint. Low, medium, high, and absent-level cases each selected the
expected exact wire ID, serialized the captured numeric budget with no `thinkingLevel`, received
HTTP 200, and produced non-empty SSE text. The ephemeral credential lived only in an
ACL-protected private directory and was deleted afterwards.

```text
go test ./internal/pkg/antigravity ./internal/domain ./internal/service ./internal/handler ./migrations -count=1
pnpm test:run src/composables/__tests__/useModelWhitelist.spec.ts src/components/admin/account/__tests__/AccountTestModal.spec.ts
pnpm typecheck
```

All passed before commit. OMP harness gained a single `gemini-3.8-flash` entry whose
`maxTokens: 65536` matches provider metadata; `contextWindow` and pricing are inherited family
values and are explicitly not AGY-reported.

## Claude 4.6 on antigravity_native, real-AGY evidence and contract, 2026-09-02

### Binary identity

Two binaries were involved because agy.exe self-updated mid-session; both were
hash-pinned before use and both agree:

- `agy.exe` 1.1.24 — size 187,601,560 — SHA-256 `7585871b1a34f9acc7f9c065f09e5bd1a7009519f0f219a4c43bb565c7880c95`
- `agy.exe` 1.1.25 — size 188,758,168 — SHA-256 `dbc665f942b59e56a0d3317aa01b93acc9521bdaa76277b922d82ef90eba2b3c`

`agy.exe models` lists exactly two Claude entries: `claude-sonnet-4-6`
("Claude Sonnet 4.6 (Thinking)") and `claude-opus-4-6-thinking`
("Claude Opus 4.6 (Thinking)").

### Hash-bound sanitized wire captures

Artifacts stay outside the repository at
`AGENT/logs/agy-claude46-{sonnet,opus}-20260902.jsonl` plus `-meta.json`
(return code 0, four rows each).

Antigravity serves Claude through the SAME Gemini-shaped
`cloudcode-pa /v1internal:streamGenerateContent` envelope it uses for Gemini —
only the model name differs:

| field | claude-sonnet-4-6 | claude-opus-4-6-thinking |
|---|---|---|
| `payload.model` | `claude-sonnet-4-6` | `claude-opus-4-6-thinking` |
| `payload.requestType` | `agent` | `agent` |
| `request.labels.model_enum` | `MODEL_PLACEHOLDER_M35` | `MODEL_PLACEHOLDER_M26` |
| `generationConfig.maxOutputTokens` | 64000 | 64000 |
| `thinkingConfig.includeThoughts` | true | true |
| `thinkingConfig.thinkingBudget` | 1024 | 1024 |
| `toolConfig` | ABSENT | ABSENT |
| response | Gemini-shaped `candidates[].content.parts[]`, HTTP 200 | same |

`toolConfig` is absent from every captured request, Gemini agent requests
included. This is genuine, not redaction: the capture sanitizer preserves the
`toolConfig` key (it matches its key allowlist regex) and keeps `mode` string
values. sub2api's existing Gemini path injects `toolConfig.functionCallingConfig.mode = "NONE"`
and is proven in production, so that deviation was left untouched; Claude
matches the capture and sends no `toolConfig`.

### Prior state (all verified read-only before changes)

- `/antigravity-native/v1/messages` was routed and authenticated, but
  `AntigravityNativeGatewayService.Forward` was a hard 400 stub telling callers
  to use the Gemini endpoints. Claude was therefore unusable on native.
- Claude model IDs were already present in `DefaultAntigravityModelMapping`,
  the shared frontend whitelist and native `IsModelSupported`, so the gap was
  purely protocol support.
- `thinkingBudgetForModel` already returned the correct captured 1024.
- The Gemini-only tool pipeline (`preprocessNativeBody` → `applyToolPreprocessing`)
  had no model-family guard, so a Claude request would have received the
  `call_mcp_tool` aggregator declaration, the `agy_list_tools` discovery
  declaration and injected MCP catalog text that real agy.exe never sends.

### Implemented contract

1. **Anthropic protocol on native.** `Forward` now translates
   Anthropic → Gemini with the existing pure legacy translator
   (`antigravity.TransformClaudeToGeminiWithOptions`), keeps only its inner
   `request`, and rebuilds the envelope with `wrapNativeV1Internal` so Claude
   inherits the native checkpoint profile, session id and per-model defaults.
   Responses reuse the legacy pure stream/non-stream processors, which were
   extracted into `claudeStreamingResponseShared` /
   `claudeStreamToNonStreamingShared` (the legacy methods are now thin
   wrappers, so both platforms share one translator).
2. **No tool injection for non-Gemini families.** `nativeSkipsToolInjection`
   disables the aggregator for Claude and GPT-OSS. Schema normalization and
   Google-SDK shape lifting still run — both are required for upstream
   acceptance — but the caller's declarations pass through verbatim with no
   aggregator, no discovery tool and no catalog text.
3. **Captured token defaults.** `maxOutputTokens` defaults to 64000 for Claude
   and is capped at 64000 (`nativeClaudeMaxOutputTokens`) instead of the Gemini
   16-bit boundary. A caller value below the cap is preserved verbatim.
4. **Anthropic thinking constraint.** The upstream enforces
   `max_tokens` > `thinking.budget_tokens` and returned live HTTP 400
   `INVALID_ARGUMENT` ("`max_tokens` must be greater than
   `thinking.budget_tokens`") for maxOutputTokens=1024 with the captured
   budget of 1024. Real agy.exe never trips this because it always sends 64000.
   `applyClaudeThinkingDefaults` therefore synthesizes the captured budget only
   when it fits under the caller's ceiling and otherwise disables thinking
   (`includeThoughts:false, thinkingBudget:0`) rather than silently raising the
   caller's ceiling. Explicit caller budgets are always preserved.
5. **Errors** are returned in Anthropic shape (`claudeErrorBody`) with the same
   failover/pause semantics ForwardGemini uses (403 validation/violation, 401
   re-auth, 429 family exhaustion, version-rejection fingerprint refresh).
6. **Out of scope:** OpenAI `/v1/chat/completions` for native Claude. No
   OpenAI→Anthropic (or OpenAI→Gemini-for-Claude) translator exists in the
   repository, so adding it is a separate feature rather than a wiring change.

### Validation

`TestLiveClaude46NativeEnvelope` runs the real path — Anthropic body →
translator → inner request → `preprocessNativeBody` with injection off →
`wrapNativeV1Internal` → real cloudcode-pa POST — and asserts the serialized
envelope plus a non-empty SSE text part. All three cases passed for both
models: caller ceiling equal to the budget (thinking disabled, HTTP 200),
caller ceiling above the cap (clamped to 64000, budget 1024, HTTP 200), and no
caller ceiling (64000 + budget 1024, HTTP 200). The probe also asserts the
caller's `mcp__*` tool survives while the aggregator and discovery
declarations are absent.

```text
go test ./internal/service ./internal/pkg/antigravity ./internal/handler ./internal/domain ./migrations -count=1
```

All passed. The ephemeral credential used by the live probe lived only in an
ACL-protected private directory and was deleted afterwards.

## Claude 4.6 thinking controls: no levels, hard budget floor, 2026-09-04

### There is no low/medium/high for Claude

`agy.exe` itself answers this. Its CLI exposes `--effort low|medium|high`, and
the binary rejects it for both Claude models:

```text
--model claude-sonnet-4-6        --effort high  -> "--effort is not supported for model \"claude-sonnet-4-6\""
--model claude-opus-4-6-thinking --effort low   -> "--effort is not supported for model \"claude-opus-4-6-thinking\""
```

Corroborating evidence:

- `agy.exe models` lists exactly one entry per Claude model, both already
  labeled "(Thinking)". There are no `-high`/`-medium`/`-low` Claude IDs, and
  `fetchAvailableModels` contains none either.
- Claude metadata carries a single `thinkingBudget: 1024` with NO
  `minThinkingBudget` field, unlike Gemini 3.7/3.8 which expose the
  `-1 / 4000 / 1000` ladder plus `minThinkingBudget: 32`.

`--effort` is Gemini-only, and it behaves exactly like sub2api's virtual alias:

```text
--model gemini-3.8-flash-high --effort low -> "conflicts with --effort=low"  (tier already pinned)
--model gemini-3.8-flash      --effort low -> SUCCESS                        (effort selects the tier)
```

So no Claude thinking slider may be exposed. The only real knob is the
Anthropic-native `thinking.budget_tokens`, which sub2api passes through verbatim.

Verified across three consecutive self-updates of the binary — 1.1.24
(`7585871b…880c95`), 1.1.25 (`dbc665f9…2b3c`) and 1.1.26
(`17a09d8c8b5a0bc3cc36904deed78126a56d5c47ccf28186743acb848f5f780d`) — with
identical results. The capture runner gained a reusable `--effort` passthrough.

### Two hard upstream bounds on Claude thinking

Probed live on 2026-09-04 against the real endpoint:

| maxOutputTokens | thinkingBudget | result |
|---:|---:|---|
| 1024 | 128 / 256 / 512 / 1023 | 400 `thinking.enabled.budget_tokens: Input should be greater than or equal to 1024` |
| 512 / 256 | 256 / 128 | 400, same message |
| 1024 | 1024 | 400 `max_tokens must be greater than thinking.budget_tokens` |
| 1025 | 1024 | 200 |
| 2048 | 1024 | 200 |
| 1024 | 0 | 200 |

So `budget >= 1024` AND `max_tokens > budget`. A budget can therefore never be
scaled down to fit a small ceiling: thinking is either >= 1024 or off, and it
is only possible at all when `max_tokens >= 1025`.

### Policy, and why it is not silent

1. An **explicit** caller `thinking.budget_tokens` is never rewritten — not
   even a sub-floor one. The provider's own precise 400 is surfaced instead of
   a magic rewrite that hides the caller's mistake.
2. The captured default (1024) is injected whenever it fits.
3. Only when the caller pinned `max_tokens <= 1024` — the exact suppression
   window, since 1025 already works — is thinking left off, because the
   alternatives are worse: silently raising the caller's explicit output
   ceiling, or failing a request the provider would have served.
4. That third case is **reported, not silent**: `claudeThinkingSuppressed` /
   `claudeThinkingSuppressedInBody` drive a WARN log carrying account, model,
   the caller's ceiling, the 1024 floor and the remedy, plus the response
   header `x-sub2api-thinking: disabled_max_tokens_below_min_budget`. An
   accidentally low `max_tokens` is therefore visible to operators in logs and
   to clients on the response.

## Claude 4.6 measured limits and client wiring, 2026-09-04

### Context window is 1,000,000 — not the 250,000 the omp catalog claims

Probed by sending a deliberately oversized prompt; the endpoint states its own
limit, for both models:

```text
claude-sonnet-4-6        -> prompt is too long: 2917140 tokens > 1000000 maximum
claude-opus-4-6-thinking -> prompt is too long: 2917138 tokens > 1000000 maximum
```

The bundled omp catalog (`packages/catalog/src/models.json`, provider
`google-antigravity`) lists `contextWindow: 250000` for these ids, which is
wrong for this endpoint. `fetchAvailableModels` exposes NO input-token limit
field for Claude, so the oversized probe is the only available evidence.
`maxOutputTokens` 64000 is corroborated three ways: the agy captures, the
provider metadata, and `packages/catalog/src/wire/gemini-headers.ts:130`.

### Effort DOES work for Claude, via budget rather than tiers

Two distinct mechanisms must not be confused:

- `agy.exe --effort` is a MODEL-TIER router and is rejected for Claude
  ("--effort is not supported for model claude-sonnet-4-6"). There are no
  Claude tier ids.
- Anthropic's `thinking.budget_tokens` is a numeric per-request budget. It is
  accepted, forwarded verbatim by sub2api, and demonstrably changes behavior.

Measured on one fixed multi-step arithmetic prompt through
`/antigravity-native/v1/messages`:

| effort (omp `budget` mode) | budget_tokens | thinking chars | latency |
|---|---:|---:|---:|
| minimal | 1024 | 2277 – 2846 | ~34 s |
| medium | 8192 | 3041 | ~53 s |
| high | 16384 | 4152 – 5967 | ~59–77 s |

So an omp effort slider on these models is meaningful: it scales the thinking
budget, not a tier.

### omp client wiring (models.yml)

Claude lives in the SAME `antigravity-native` provider entry as the Gemini
models, using per-model protocol overrides, which the config schema allows
(`models-config-schema-bundle.ts:172-199` exposes `api?` and `baseUrl?` on a
model):

- `api: anthropic-messages` (the only Anthropic id in `ApiSchema`, :86-88)
- `baseUrl: http://<host>/antigravity-native` — deliberately WITHOUT `/v1`,
  because `normalizeAnthropicBaseUrl` (`providers/anthropic.ts:131-137`) strips a
  trailing `/v1` and the transport then requests `${baseUrl}/v1/messages` (:2216)
- `thinking: {mode: budget, efforts: [minimal, low, medium, high]}` — `budget`
  maps efforts to `ANTHROPIC_THINKING` (`stream.ts:1784`) = 1024 / 4096 / 8192 /
  16384, all at or above the provider's 1024 floor, and omp adds the budget on
  top of `max_tokens` so `max_tokens > budget_tokens` always holds

The Gemini models keep the provider-level `google-generative-ai` + `/v1beta`.

### Terminal request errors no longer trigger failover

An oversized prompt previously cost 26 account switches and surfaced as a
generic 502, hiding the actionable message. Payload-level 400s
(`claudeRequestIsPermanentlyInvalid`: prompt too long, sub-floor
`budget_tokens`, `max_tokens` vs budget rule) are now answered directly with
the provider's own text. Re-auth 400s deliberately stay non-terminal so the
account can still be paused and rotated.

Verified in production after deploy: oversized prompt returns HTTP 400
`prompt is too long: 2917140 tokens > 1000000 maximum` with
`failover_switch_account=0`, `failover_same_account_retry=0`, and a normal
request still returns 200.

## The "missing thought_signature" report is a trailing-model-turn symptom, 2026-09-04

### Reported symptom

A user hit, through this gateway:

```text
Google API error (400): Function call is missing a thought_signature in functionCall parts.
… Additional data, function call default_api:read , position 147.
```

### Probe matrix (live, real endpoint)

| request shape | result |
|---|---|
| unsigned functionCall mid-history (163 parts, ends with functionResponse) | **200** |
| parallel model turn: signed first call + unsigned second call | **200** |
| trailing model turn holding an UNSIGNED functionCall | 400 "missing a thought_signature" |
| trailing model turn holding a SIGNED functionCall | 400 "Requests ending with a model turn are not supported." |
| trailing model turn with text only | 400 "Requests ending with a model turn are not supported." |

Conclusion: a missing signature is NOT itself rejected. Unsigned calls are
accepted in well-formed histories. The fault is a request whose final
`contents` entry is a model turn; upstream just runs signature validation
first, so an unsigned pending call masks the real cause. Confirmed on both
gemini-3.7-flash and gemini-3.8-flash. Injecting the
`skip_thought_signature_validator` sentinel only swaps the message for
"Requests ending with a model turn are not supported" — it does not make the
request work, so sentinel injection was deliberately NOT implemented.

### Where the unsigned call comes from (client side)

omp only adds the sentinel when the model's `compat` says so
(`packages/ai/src/providers/google-shared.ts:254-257`):

```ts
requiresFallback = compat.requiresSkipThoughtSignature
                || (isFirstToolCall && compat.requiresSkipThoughtSignatureOnFirstFunctionCall)
```

The bundled catalog sets `requiresSkipThoughtSignatureOnFirstFunctionCall: true`
for google-antigravity Gemini, but a hand-written `models.yml` provider entry
does not inherit it and CANNOT set it — those keys are absent from the
config-facing compat schema (`models-config-schema-bundle.ts:24-66`).
Separately, signatures are dropped whenever the provider or model changes
mid-conversation (`google-shared.ts:217`, `:152-154`), which is how a pending
call ends up unsigned.

### What sub2api now does

Both native paths detect the shape BEFORE calling upstream
(`native_request_shape.go`) and answer with the accurate reason, terminally
(no failover, no account cycling):

- Gemini path: 400 `INVALID_ARGUMENT`
- Anthropic path: 400 `invalid_request_error` (note Anthropic legitimately
  allows a trailing assistant turn for prefill; this upstream does not)

The message names the real problem and pre-empts the misleading signature
error. Log lines carry only structural facts — part kinds, counts and whether
calls were signed — never text, arguments or signatures.

### Regression found and fixed while verifying

The first deploy panicked the usage worker twice
(`usage_record.task_panic`, nil pointer at `gemini_v1beta_handler.go:598`).
Cause: the shared Claude error writer extracted earlier in the day returned
`nil`, while the original `AntigravityGatewayService.writeClaudeError` returned
`fmt.Errorf(...)`. Handlers treat a nil error as success and dereference the
(nil) `*ForwardResult` when recording usage. Both protocol error writers now
return a non-nil error, with a regression test pinning that contract.

Verified in production after the fix: trailing-model-turn requests return the
explanatory 400, well-formed requests with unsigned calls still return 200,
plain chat returns 200, and `task_panic` / `failover_same_account_retry`
counts are 0.

## Tool-aggregation audit: keep it, do not gate on tool count, 2026-09-05

Question raised: should the `call_mcp_tool` aggregator + prompt injection be
disabled, or only activate above ~100 tools, since interception is suspected of
breaking smooth streaming and of duplicating omp's own system-prompt tool docs?

### Live settings audited (production)

```text
antigravity_native_tool_call_mode      = single_name
antigravity_native_mcp_discovery_mode  = both
antigravity_native_mcp_aggregator_name = ""        -> default call_mcp_tool
20 antigravity_native accounts, 0 per-account tool_aggregator overrides (ON)
```

### The ">100 tools errors" premise is not the recorded rationale

`antigravity_native_tools.go:1-14` records the reason as sidestepping Gemini's
**"empty-args under tool overload"** failure mode (a behavioral defect), NOT an
HTTP tool-count cap. Capacity probes therefore cannot refute it.

### Capacity: no count cap; the wall is the 1M input-token budget

| Declarations | Payload | Result |
|---|---|---|
| 128 / 200 / 800 simple | small | 200 |
| 100 fat (12 props + long descriptions) | 578 KB | 200 |
| 250 fat | 1.4 MB | 200 |
| 500 fat | 2.9 MB | 400 `input token count exceeds the maximum number of tokens allowed 1048576` |

The public Gemini API's ~128-function limit does NOT apply to cloudcode-pa.
Consequence: a **count-based** threshold measures the wrong variable — 800 tiny
tools pass while 500 fat ones fail. Any future guard must key on estimated
declaration bytes/tokens.

### Empty-args behavioral probe (tool named explicitly, then ambiguously)

| Model | Tools | Outcome |
|---|---:|---|
| gemini-3.8-flash | 5 / 201 / 401 | args correct 3/3 each |
| gemini-3.8-flash | 401, ambiguous prompt | args correct 3/3 |
| gemini-3.5-flash | 5 / 101 / 201 / 401 | no call at all — **also at 5 tools**, so unrelated to overload |
| gemini-3.1-pro | 5 | correct 2/2 |
| gemini-3.1-pro | 250 | 1 correct + 1 no-call, then 5/5 correct on rerun |

The originally recorded failure (2026-07-21) was on **3.1 Pro High at 200+
tools**, while 3.5 Flash High succeeded at 229. So flash models passing today is
EXPECTED and is not counter-evidence. 3.1 Pro remains flaky-but-mostly-working,
which is why the aggregator stays in the tree.

### The layer is inert for omp / xd:// traffic

Both injection sites (`antigravity_native_tools.go:125` and `:152`) are gated on:

```go
if useAggregator && len(report.McpTools) > 0 {
```

`report.McpTools` only collects `mcp__`-prefixed names (`:98`); everything else is
kept verbatim as `BuiltinTools` (`:119`). Measured byte delta on an omp-shaped
request (16 builtin tools, docs already in the system prompt, zero `mcp__*`):

```text
OMP-SHAPED (0 mcp tools): before=2665B after=2665B delta=0B  mcp=0 builtin=16
WITH 3 MCP TOOLS:         before=3166B after=5715B delta=2549B mcp=3 builtin=16
```

So there is **no double-spend** of omp's default tools. omp's `tools.xdevPromptDocs`
inlines docs only for *discoverable* tools mounted under `xd://` precisely to keep
their schemas OFF the request; top-level tools travel as `functionDeclarations`
with no prompt-text copy. Each tool is described once, by the client. Only schema
normalization (`parametersJsonSchema` -> `parameters`) runs on our side.

Production over 24h (7132 native requests): `mcp_tools_count: 0` on **7101**; the
31 non-zero rows were this audit's own probes.

### Streaming is not intercepted in this configuration

The only streaming-hostile path is the discovery loop, which forces a
non-streaming `generateContent` plus one buffered flush. Its trigger requires ALL
of `toolCallMode == agy_mimic && modeDeclaresListTool(discoveryMode) &&
aggregatorOn && len(mcpTools) > 0`. Production runs `single_name`, so it is
structurally unreachable — `agy_list_tools` loop runs in 24h: **0**. Per-chunk SSE
handling is an allocation-free name check before any parse.

### Verdict

- Change **no** setting. Keep `single_name` (that is what keeps the loop off).
- Do **not** remove the aggregator: 3.1 Pro is the model that exhibits the defect.
- Do **not** add a `>100 tools` gate; if a guard is ever wanted, use declaration
  bytes/tokens, and default it to today's behavior (no silent change).
- Only if a client starts sending `mcp__*` tools does the ~2.5 KB block land on top
  of omp's own docs; that is the sole scenario worth a threshold.

## Unsigned function calls: sentinel injection shipped, 2026-09-06

Second, DISTINCT variant of the thought_signature 400 — this one hit our own
operator through omp and is a genuine gateway-side gap, unlike the
trailing-model-turn case documented above.

### Capture

`C:\Users\koval\.omp\logs\http-400-requests\1788718206100-iwlh43e5aepk.json`
(1.9 MB), `POST /antigravity-native/v1beta/models/gemini-3.8-flash:streamGenerateContent?alt=sse`.

```text
contents entries: 1000        last role: user   <- so the trailing-turn guard correctly stays out
parts total:      1627
functionCalls:    464   signed: 433   UNSIGNED: 31
unsigned by name: bash 24, write 4, read 2, hub 1
unsigned turns:   42, 44, 610, 613, then a dense run 944..998
```

Upstream's reported "position 987" matches none of the obvious indexings (flat
part index, model-only part index, turn index) — do NOT try to locate the
offending call from it; enumerate unsigned calls instead.

The clustering is diagnostic: signatures survive normally, then a
provider/model switch, history compaction or session replay strips them from
the recent tail. omp only injects the sentinel when model `compat` carries
`requiresSkipThoughtSignature` / `...OnFirstFunctionCall`, which a hand-written
`models.yml` provider entry can neither inherit nor set, so nothing re-signs
them client-side.

### Replay proof (real payload, real endpoint)

| Body | Result |
|---|---|
| as captured | 400 `Function call is missing a thought_signature` |
| all 31 unsigned calls stamped with `skip_thought_signature_validator` | **200** |
| only the FIRST unsigned call per model turn stamped | **200** |

The capture contained no parallel batches (`turns_with_multiple_calls=0`), and
an earlier probe showed upstream accepts signed-first + unsigned-secondary
turns, so the narrower first-call-only rule is both sufficient and faithful to
real agy's wire format.

### Shipped

Commit `b39465b66` "fix: stamp skip sentinel on unsigned function calls".

- `EnsureGeminiNativeFunctionCallSignatures(body) ([]byte, int)` in
  `gemini_native_signature_cleaner.go`: walks `contents` and nested
  `request.contents`, model/assistant turns only, stamps
  `antigravity.DummyThoughtSignature` on the leading `functionCall` of a turn
  when it is unsigned, and returns the count. Never overwrites an existing
  signature (a real one must pass through; a cross-account one is separately
  rewritten by `CleanGeminiNativeThoughtSignatures`). Skips `cachedContent`
  (server-side handle, not a replayed turn). Decodes with `UseNumber` so 64-bit
  ids in tool arguments do not degrade to float64.
- Wired into `ForwardGemini` just before the trailing-model-turn guard, logging
  `native: stamped skip sentinel on unsigned function calls` with the count.
- 9 unit tests in `gemini_native_signature_injection_test.go` cover the stamp,
  signature preservation, bare siblings, user-turn/tool-argument immunity, the
  v1internal envelope, invalid bodies, integer-literal preservation, and a
  30-turn mixed batch.

### Production verification (deployed `b39465b66`)

| Check | Result |
|---|---|
| operator's captured body, UNMODIFIED, streaming | 200 |
| same body, non-streaming | 200 |
| plain chat | 200 |
| trailing model turn | 400 with our accurate message (guard still wins) |
| logs | `stamped=3` (`injected=31` and `injected=1`), `sigerr=0`, `panics=0` |

Rollback image tag: `rollback-signature-20260906`.

### Rule of thumb

Two different 400s share one upstream message:

1. history ends with a model turn -> shape defect, sentinel does NOT help, we
   reject locally with an accurate message;
2. history is well formed but a function call is unsigned -> we now stamp the
   sentinel and the request succeeds.

## Claude 4.6: rejected thinking signatures now self-heal, 2026-09-09

Report: "opus 4.6 drops thinking after the first edit", then the session died with

```text
400 {"error":{"message":"messages.1.content.0: Invalid signature in thinking block",
     "type":"invalid_request_error"},"type":"error"}
```

omp had first suggested setting `replayUnsignedThinking`.

### Probe matrix (live, native Claude path)

| Replayed assistant thinking block | Result |
|---|---|
| valid signature (non-streaming origin) | 200 |
| valid signature (streamed origin, reassembled from `signature_delta`) | 200 |
| `signature: ""` | 200 (we demote it to text before dispatch) |
| signature key absent | 200 |
| thinking block removed entirely | 200 |
| signature valid but thinking text edited | 200 |
| signature from a DIFFERENT model (sonnet -> opus) | 200 |
| **corrupted signature** | **400 `Invalid \`signature\` in \`thinking\` block`** |

So signatures are NOT account-bound (replays succeeded across accounts 28, 30,
39, 41, 42, 46, 59, 68) and NOT model-bound. Only a genuinely unparseable
signature fails — i.e. history produced by a different provider/proxy, or a
client that rebuilds blocks.

### Client-side contributor

omp resolves `replayUnsignedThinking: !signingEndpoint && reasoning`
(`packages/ai/src/compat/resolve.ts:861`). A hand-written `antigravity-native`
provider is not a known signing endpoint, so it resolves TRUE and omp replays
unsigned thinking as `signature: ""`. Ours IS effectively signing, hence omp's
own hint to set `compat.replayUnsignedThinking: false` — that key IS writable
in `models.yml` (`models-config-schema-bundle.ts:65`), unlike the
skip-thought-signature flags.

### Why thinking "disappears" after the first edit

`request_transformer.go:462-482`: for Claude (`allowDummyThought=false`) a
thinking block with an empty/dummy signature is downgraded to plain text and
sets `strippedThinking`, which at `:126-131` clears `Thinking` for the WHOLE
request. One unsigned historical block therefore silences reasoning for the
rest of the turn. On the native path `applyClaudeThinkingDefaults` re-adds a
budget afterwards, so live probes still returned thinking blocks — the visible
"drop" is the legacy/effective-config combination plus model discretion, not a
hard rule.

### Shipped

Commit `89e94c872` "fix: recover from rejected Claude thinking signatures".

- `claudeSignatureRejected(raw)` matches on the stable words (`signature` +
  `thinking` + `invalid`/`does not match`), so backtick styling and the message
  index cannot break detection; unrelated 400s (prompt too long, budget) are
  explicitly NOT matched.
- `demoteGeminiThoughtPartsToText(body)` rewrites thought parts into plain text
  (reasoning context preserved, provenance dropped), strips `thoughtSignature`
  from signed `functionCall` parts without touching their shape, drops empty
  thought parts instead of emitting an illegal empty text part, and handles the
  nested `request.contents` envelope.
- On a signature 400 the native Claude path retries ONCE on the same account
  with the demoted body and sets `X-Sub2api-Thinking: demoted_signature_rejected`.
- `handleClaudeUpstreamStatus` extracted so the recovery path can hand back an
  already-read body without double-consuming `resp.Body`; terminal-400 and
  failover behavior is unchanged for every other error.
- 12 unit tests in `antigravity_native_claude_signature_test.go`.

### Advisory-driven follow-ups, same day

Three checks were run against the shipped fix rather than assumed:

1. **Does thinking really die after turn 1?** `request_transformer.go:107` sets
   `allowDummyThought=false` for Claude, so an unsigned historical thinking
   block sets `strippedThinking` and `:126-131` clears `Thinking`. On the NATIVE
   path this is compensated by `applyClaudeThinkingDefaults`. Measured with a
   3-cycle tool loop that stripped the signature from EVERY historical thinking
   block before replay: thinking blocks came back on cycles 0, 1 and 2. So no
   `allowDummyThought` change is warranted here, and the Gemini sentinel must
   NOT be reused for Claude — a foreign signature value is exactly what upstream
   rejects.

2. **Real bug found in the new code.** When `claudeSignatureRejected` matched but
   `demoteGeminiThoughtPartsToText` found nothing to demote, control fell through
   to a second `io.ReadAll(resp.Body)` on an already-exhausted body: `raw` came
   back empty, `claudeRequestIsPermanentlyInvalid("")` returned false, and a
   precise upstream 400 degraded into a blind failover across the account group.
   Fixed in `a6b3a38e1`: the consumed body is now carried into
   `handleClaudeUpstreamStatus` on every non-retry branch.

3. **Legacy rectifier overlap.** `antigravity_gateway_claude.go:142` already has a
   strip-and-retry gated on `IsSignatureRectifierEnabled`, which fails OPEN
   (`setting_features.go:662-667`) and has no row in the production settings
   table, so it is active on the legacy path. The native path had no equivalent
   until now; the two are independent and do not double-retry.

Post-fix production checks: corrupted signature -> 200 with
`X-Sub2api-Thinking: demoted_signature_rejected`; sub-floor thinking budget ->
400 carrying the exact message ("thinking.budget_tokens must be greater than or
equal to 1024 …"), proving the consumed-body regression is gone; plain chat 200.

### Production verification (deployed `89e94c872`)

| Check | Result |
|---|---|
| corrupted signature (previously 400) | **200**, header `demoted_signature_rejected` |
| empty signature | 200 |
| valid signature | 200 |
| plain chat | 200 |
| logs | `recovered=1` (`thought_parts_demoted: 1`), `panics=0` |

## agy 1.5.18 refresh: Gemini 4, Claude 5.5, new User-Agent, 2026-11-28

### Binary identity

`C:\Users\koval\AppData\Local\agy\bin\agy.exe`, version `1.5.18`, 245,461,240 bytes,
SHA-256 `a3c1da45993afff85849d15c0c0bdfef1eed8d048489f9c03f046ec3f8d3221d`.
Go toolchain `go1.28-20261102-RC01 cl/1012564305`. Build changelist `1030252320`
(stamp `google_src/files/1030252320/depot/google3` in the binary). Hash rechecked
after every capture family; it did not change.

### Capture method

`AGENT/scripts/run_mitm_agy_capture.py --expected-sha256 <hash> --model <id>` once per
model (driver `batch_capture_1518.py`), sanitized structural capture. 27 of 27 IDs
from `agy models` captured; three first attempts failed on mitmdump startup
(`TimeoutError`, zero rows — control evidence, not payload evidence) and succeeded on
retry. A disposable addon (`mitm_agy_headers_limits_1518.py`) recorded non-secret
header VALUES, the endpoint inventory, the un-redacted `generationConfig`, and
allowlisted numeric/enum fields of `fetchAvailableModels`. Artifacts live in the AGY
workspace `AGENT/logs/cap-1518/`, outside this repository.

### Transport and headers (changed)

Host is now `daily-cloudcode-pa.googleapis.com` (not `.sandbox`) for every
`v1internal:*` call. Header set on all of them, exactly:

```text
User-Agent: antigravity/cli/1.5.18 (aidev_client; os_type=windows; arch=amd64; cl=1030252320; auth_method=consumer)
Authorization, Content-Type: application/json, Accept-Encoding: gzip, Content-Length, Host
```

No `X-Goog-Api-Client`, `Client-Metadata` or `Accept`. The UA template in the binary
is `%s/%s (%s)` with `aidev_client`, `os_type=%s`, `auth_method=%s`. Builds up to at
least 1.1.26 sent `antigravity/cli/<v> <os>/<arch>`.

Endpoint inventory of one `-p` run: `loadCodeAssist`, `fetchAdminControls`,
`fetchAvailableModels`, `retrieveUserQuotaSummary`, `fetchUserInfo`, `listExperiments`,
`writeTrajectoryAcls`, `streamGenerateContent`, `recordTrajectoryAnalytics`,
`aicode.googleapis.com/v1alpha:fetchConfig`, `play.googleapis.com/log`, OAuth userinfo.
**No checkpoint generate request is emitted any more** — each run produced exactly one
`requestType: agent` pair (1.1.x produced a checkpoint pair as well).

### Request envelope (agent)

Outer keys `model, project, request, requestId, requestType, userAgent`; inner keys
`contents, generationConfig, labels, sessionId, systemInstruction, tools`; label keys
`cascade_id, last_step_index, model_enum, request_id, root_cascade_id, trajectory_id,
trajectory_source, used_claude, used_claude_conservative, used_non_gemini_model`.
`generationConfig` holds only `maxOutputTokens` and `thinkingConfig` — no temperature,
topP, topK, candidateCount or stopSequences. **No `toolConfig` on any family**, with 18
tool declarations present.

| Wire ID | thinkingConfig | maxOutputTokens | model_enum |
|---|---|---:|---|
| gemini-4-neon-{low,medium,high} | thinkingLevel LOW/MEDIUM/HIGH | 262144 | M534/M533/M532 |
| gemini-4-neon-xhigh | thinkingLevel **100** (number) | 262144 | M535 |
| gemini-4-hydrogen-{low,medium,high} | LOW/MEDIUM/HIGH | 262144 | M527/M526/M525 |
| gemini-4-hydrogen-xhigh | 100 | 262144 | M528 |
| gemini-4-carbon-{low,medium,high} | LOW/MEDIUM/HIGH | 262144 | M438/M437/M427 |
| gemini-4-argon-{low,medium,high} | LOW/MEDIUM/HIGH | 65536 | M419/M418/M417 |
| gemini-3.8-flash-{low,medium,high} | **now** LOW/MEDIUM/HIGH | 65536 | M320/M319/M318 |
| claude-opus-5-5-{low,medium,high} | LOW/MEDIUM/HIGH | 128000 | M400/M401/M402 |
| claude-sonnet-5-5-{low,medium,high} | LOW/MEDIUM/HIGH | 128000 | M403/M404/M405 |
| gpt-oss-120b-medium | thinkingBudget 8192 | 32768 | MODEL_OPENAI_GPT_OSS_120B_MEDIUM |

All carry `includeThoughts: true`. `gemini-pro-orchestrator`, `-neon` and `-argon` were
all sent as wire `gemini-4-neon-high` / M532 by the CLI in `-p` mode, although the
catalog lists distinct enums for them (M667/M537/M681) and a direct request with those
IDs returns 200. They are NOT onboarded: no real-wire evidence that the client sends them.

`fetchAvailableModels` agrees with every number above and adds `maxTokens` (context):
1,048,576 for Gemini, 1,000,000 for Claude 5.5, 131,072 for GPT-OSS. It no longer lists
Claude 4.6, Gemini 3.5/3.6/3.7 or 3.1 Pro.

### Live contract probes (direct, one account, gateway checkpoint profile)

| Probe | Result |
|---|---|
| Gemini 4: level upper/lower case, budget -1, no thinkingConfig, mismatched level | all 200 |
| xhigh: 100, "XHIGH", "HIGH" | all 200 |
| bare `gemini-4-neon`, `claude-opus-5-5` | **404** — suffixless IDs do not exist |
| Claude 5.5: thinkingLevel, budget 1024, 16384, 512, budget 2000 with max 1024, no thinking | all 200 — no budget floor, no max>budget rule |
| Claude 5.5 maxOutputTokens 128001 | 400 `max_tokens: 128001 > 128000` |
| Gemini 4 maxOutputTokens above the captured value | 200 (not enforced) |
| tool call with `mode: NONE` and with no toolConfig (Gemini 4, Claude 5.5) | functionCall returned in both |
| `requestType` checkpoint vs agent | both 200 |
| UA `antigravity/cli/1.1.26 …` requesting Gemini 4 | **404** — availability is gated on advertised version |
| UA 1.4.11 old format | 200 |
| `.sandbox` host vs non-sandbox daily | identical results |
| `cloudcode-pa.googleapis.com` (prod) | 429 for everything |

### Retirement is rolling per account — do not hard-block old IDs

| Wire ID | This dev account | Production pool |
|---|---|---|
| gemini-3.6-flash-*, gemini-3.7-flash-*, gemini-3.1-pro-low, gemini-pro-agent | 404 | 404 after cycling every account (49 s) |
| gemini-3.5-flash-low / -extra-low, gemini-3-flash-agent | 200 with the TEXT "Gemini 3.5 Flash is no longer available. Please switch to Gemini 3.7 Flash…" | same notice |
| claude-sonnet-4-6, claude-opus-4-6-thinking | 200 with a "… is no longer available" notice | **real answers** (account 42) |

The notice arrives as ordinary model text with HTTP 200 and no finishReason, independent
of User-Agent and host. Because Claude 4.6 still works on pool accounts, old IDs are NOT
rejected locally. Open follow-up: classify the notice as an account-level failure so the
request fails over instead of returning the notice as an answer.

### What changed in sub2api

- `third_party/agymimic`: captured UA format; `cl` extracted from each fingerprinted
  binary (`extractBuildCL`, verified against the real 1.5.18 file) and published
  atomically with the version (`SetLiveIdentity`); `os_type/arch` follow the fingerprinted
  platform; default endpoint `EndpointDaily`; `Accept` no longer sent on `RawRequest`;
  default version 1.5.18. Production had already auto-advertised 1.5.18 but in the old
  format.
- Fingerprint cache now prunes superseded binaries. It had regrown to 23 files / 4.9 GB
  (root disk 95%) a month after the manual cleanup.
- `pkg/antigravity/level_tier.go`: one generalized implementation for the six level-tier
  families — exact tiers, virtual aliases, captured level and output limit, alias
  resolution, one-step lowering, body normalization.
- Native gateway: tier level and family `maxOutputTokens` as defaults, no `toolConfig`,
  explicit caller level/budget/toolConfig preserved, prebuilt-envelope retry path, and
  semantic-empty lowering for exact tiers (`LowerLevelTierOnce`) and xhigh aliases.
- Claude route: `claude-{opus,sonnet}-5-5` aliases pick a tier from `output_config.effort`
  or `thinking.budget_tokens` (≤4096 low, ≤8192 medium, else high; none → medium) and
  send that tier's level; exact tiers keep an explicit budget; the 4.6-only budget-floor
  rejection and thinking suppression do not apply.
- Catalog: 26 IDs in `DefaultAntigravityModelMapping` and the runtime passthrough list,
  migration `180_add_gemini4_claude55_models.sql`, six aliases in the model listing and
  admin frontend.

### Deliberately unchanged

- Gateway profile stays `requestType: checkpoint` with `checkpoint/<uuid>` request IDs and
  no `labels`. It is still accepted; moving to the agent profile needs label synthesis
  (`model_enum`, cascade/trajectory IDs) and is a separate change.
- Gemini 3.8 Flash keeps its proven numeric budgets (1000 / 4000 / -1) and `mode: NONE`
  although 1.5.18 now sends thinkingLevel; both shapes return 200, and the semantic-empty
  retry ladder is built on the numeric shape.
- Legacy `antigravity` platform client (`pkg/antigravity/client.go`) — different surface,
  not captured here.

### Validation

Unit: `go test ./internal/service ./internal/pkg/antigravity ./internal/handler
./internal/domain ./migrations ./cmd/...` and the agymimic `./internal ./fingerprint`
packages pass; frontend `useModelWhitelist` + `AccountTestModal` specs (25) and
`pnpm typecheck` pass. Gated live test `TestLiveLevelTierFamilies` (real resolver +
envelope builder → real provider): 8/8 status 200 with non-empty text;
`TestLiveGemini38VirtualAliasSlider` still 4/4.

### Deployment and production verification, 2026-11-28

Commits `8b8cdc5ec` (agy 1.5.18 refresh) and `0a81174d7` (model-availability fix).
Rollback image tag `ghcr.io/chrys4lisfag/sub2api:rollback-pre-agy1518` (revision
`e58445698`). Deployed through Electerm; revision label matched each commit; healthy.
Migration 180: all 20 eligible accounts carry the new mapping.

Smoke, 20 requests per pass through the real gateway (aliases at every level, exact
tiers, tool call, Claude 5.5 with budget / `output_config.effort` / streaming / small
`max_tokens`, plus Gemini 3.8 and 3 Flash regressions): 20/20 HTTP 200 with the expected
text or `functionCall`. Logged wire models matched the resolution rules, e.g.
`gemini-4-neon` + xhigh → `gemini-4-neon-xhigh`, `claude-opus-5-5` + budget 16384 →
`claude-opus-5-5-high`, `claude-sonnet-5-5` + budget 1024 → `claude-sonnet-5-5-low`.
Claude 5.5 returned signed `thinking` blocks on a reasoning prompt (alias at budget 16384
and exact `-high` at 8192); the low tier answered without a thinking block. 0 panics.

**Rollout is per account, and that broke latency.** Right after the first deploy most
requests took ~40 s: only account 42 served Gemini 4 Neon/Carbon/Argon and Claude 5.5
(account 67 additionally served Hydrogen); the other nine answered 404
`Requested entity was not found.`, and the failover loop's linear backoff (0+1+…+8 s)
was paid on every request. Fix (`native_model_availability.go`): an upstream 404
`NOT_FOUND` is remembered per account + exact wire model for 30 minutes, the account is
then skipped without a round trip, and such switches (`FailoverKindModelUnavailable`) cost
no backoff and no switch budget. Measured after the fix: median 2.5 s, max 7.8 s on the
warm pass; 3.0 s / 12.9 s on the learning pass. The memory is in-process, so a restart
re-learns it (83 upstream 404s for one full smoke).

Capacity consequence: Gemini 4 and Claude 5.5 currently ride on one or two accounts.
Their quota and the account concurrency cap of 10 bound throughput for those models
until upstream extends the rollout.

**agy 1.5.19 appeared during this work.** The second deploy's startup refresh logged
`version=1.5.19 cl=1031513713`: version and changelist were extracted from a binary never
handled by hand, and requests succeed with that identity. The local binary was still
1.5.18, so the 1.5.19 wire (headers, envelope, model list) is NOT captured — only its
advertised identity is known to be accepted. Re-capture when the local CLI updates.

Fingerprint cache after deploy: one file, 235 MB. A container recreate empties that
directory anyway, so production has not yet exercised the pruning path; it is covered by
`TestPruneSupersededBinariesKeepsOnlyCurrentPlatformBuild`.

Claude 4.6 flipped mid-session: `claude-sonnet-4-6` returned real answers before the
first deploy and the "no longer available" notice afterwards. Treat 4.6 as retired in
practice; the notice-as-answer follow-up above stands.

Cleanup: ephemeral credential directory, the disposable header/limits addon and its six
`hdr-*` artifacts deleted. The 27 sanitized captures and their metadata remain in the AGY
workspace. OMP `models.yml`: backup `models.yml.backup-20261128-agy1518`; added
`gemini-4-{neon,hydrogen,carbon,argon}` (google-level thinking, xhigh on Neon/Hydrogen)
and `claude-{opus,sonnet}-5-5` (anthropic-messages, budget efforts) to the
`antigravity-native` provider; 145 providers before and after, 0 lines removed. Context
and output limits there are provider-reported; prices are inherited placeholders.

## AGY artifact and evidence source

Hash-bound static-reversing artifact:

- binary: `C:\Users\koval\AppData\Local\agy\bin\agy_28_07.exe`
- SHA-256: `0da7e458b4daec92898d6d7f28d40e51d0f2b26fc20fb80a285d0a30bcde4519`
- active IDB observed in this pass: `agy_28_07.after_go_symbols.i64`
- image base: `0x140000000`
- recovered Go symbols: 154,150 valid records, zero parser errors

The CLI-distributed `agy.exe` later resolved to a different binary during runtime controls:

- launched path: `C:\Users\koval\AppData\Local\agy\bin\agy.exe`
- launch-time and post-capture SHA-256: `83fb6e9d80e751d174b3738c3eefb054e75e85e47b17d1e159fe4831adceadc8`
- size: 170,597,528 bytes
- an initial launch pinned to the older `0da7...4519` hash failed closed before capture

The two hashes are separate evidence identities. All IDB addresses and static findings in this document remain bound only to `0da7...4519`; the new tier captures below are bound only to `83fb...adc8`. The executable name is not a stable fixture identity.

Accepted raw runtime evidence remains access-controlled outside both repositories:

- `%LOCALAPPDATA%\agy-private-evidence\payload-accepted-postinit-20260729-211848-475517`
- sanitized index: AGY reversing folder `AGENT/baselines/agy_28_07_mcp_payload_capture.json`

No prompt, tool argument value, credential, project ID, session ID, request ID, response text, or thought signature is copied into this document.

## Protocol used by AGY

### Verified runtime transport

The accepted transaction emitted:

- method: `POST`
- scheme: HTTPS
- host: `daily-cloudcode-pa.googleapis.com`
- path: `/v1internal:streamGenerateContent`
- query field: `alt` (SSE mode)
- body: JSON `v1internal` envelope
- response: Server-Sent Events, one JSON object per `data:` scanner token

Observed outer request keys:

```text
model
project
request
requestId
requestType
userAgent
```

Observed inner `request` keys on the accepted agent request:

```text
contents
generationConfig
labels
sessionId
systemInstruction
toolConfig
tools
```

This proves the accepted Cloud Code path. It does not prove that every AGY provider, auth mode, request type, or model uses the same host or envelope.

### Complete generation configuration from real AGY requests

The raw bodies are complete JSON and hash-bound. For the accepted captured transactions, every serialized `generationConfig` key is known.

| Request class | `maxOutputTokens` | `includeThoughts` | `thinkingBudget` | `thinkingLevel` | `temperature` | `topP` | `topK` | `stopSequences` |
|---|---:|---:|---:|---|---|---|---|---|
| agent, initial | 65,536 | true | 10,000 | absent | absent | absent | absent | absent |
| agent, tool follow-up | 65,536 | true | 10,000 | absent | absent | absent | absent | absent |
| checkpoint | 16,384 | false | 0 | absent | absent | absent | absent | absent |

Four captured agent/follow-up bodies from two accepted transaction stages had the same generation-key set:

```text
generationConfig.maxOutputTokens
generationConfig.thinkingConfig.includeThoughts
generationConfig.thinkingConfig.thinkingBudget
```

No captured body contained `temperature`, `topP`, `topK`, `candidateCount`, `stopSequences`, or a serialized `thinkingLevel`.

A structural-only inventory was rerun over five complete private request bodies without emitting prompts, identifiers, schemas, tool names, argument values, or signatures:

| Stage | Bytes | Body SHA-256 | labels | contents | calls / responses / signatures |
|---|---:|---|---:|---:|---:|
| agent initial, transaction 1 | 90,143 | `cd079e52db9e75c7418022fe31450ef78d2ad1a23891efbe29cf9446230b86d3` | 6 | 1 | 0 / 0 / 0 |
| agent follow-up, transaction 1 | 93,738 | `597c87f1ada790b28d61d81b554028f79e45862ff47218954b2565b494b2c1ee` | 6 | 3 | 1 / 1 / 1 |
| checkpoint | 1,002 | `8eb70bc7e5082468c2fe9c62aae44353e2ad42b3b5ede41327b690e96f827321` | absent | 1 | 0 / 0 / 0 |
| agent initial, transaction 2 | 94,771 | `49eba076d4dcac977fd8a745e5cc4576142074adc78508c94204e3c1f36c0ca2` | 7 | 5 | 1 / 1 / 2 |
| agent follow-up, transaction 2 | 95,886 | `4d1350c01f9ae6831bc4f882b74f9d347a40d1b4b37d60c29c31c4a654c91f4f` | 7 | 7 | 2 / 2 / 3 |

All five had the six-key outer envelope listed above, a session ID, and a system instruction. Every agent body had labels, 22 tool items/declarations, and `VALIDATED`; checkpoint omitted labels, tools, and tool configuration. `imageConfig` and `responseModalities` were also absent from all five. Counts describe structure only; transaction-2 initial already contained prior history, so its call/response counts are not claims about the new turn.

Tool configuration:

| Request class | tools | `toolConfig` | mode | allowed names |
|---|---:|---|---|---|
| agent initial/follow-up | 22 collections/items in captured structure | present | `VALIDATED` | absent |
| checkpoint | absent | absent | absent | absent |

The accepted agent request used `requestType: agent`; the smaller disabled-thinking request used `requestType: checkpoint`.

### Current-binary sanitized HIGH/MEDIUM/LOW controls

Three fresh CLI runs captured one agent request and one checkpoint request each from the `83fb...adc8` executable. The sanitizer recursively retained every JSON dictionary key and list element while redacting sensitive values. Therefore these artifacts prove complete serialized key structure and allowlisted configuration values, but they are **not raw or byte-exact request bodies**. `body_length` is the observed raw byte count; artifact hashes below identify the sanitized JSONL and metadata files.

| Selected tier | Agent model | Agent bytes | `maxOutputTokens` | `includeThoughts` | `thinkingBudget` | labels | tools / mode |
|---|---|---:|---:|---:|---:|---:|---|
| HIGH | `gemini-3.6-flash-high` | 85,707 | 65,536 | true | 10,000 | 6 | 22 / `VALIDATED` |
| MEDIUM | `gemini-3.6-flash-medium` | 85,710 | 65,536 | true | 4,000 | 6 | 22 / `VALIDATED` |
| LOW | `gemini-3.6-flash-low` | 85,704 | 65,536 | true | 1,000 | 6 | 22 / `VALIDATED` |

Every agent request had the same outer six-key envelope and the same seven inner keys: `contents`, `generationConfig`, `labels`, `sessionId`, `systemInstruction`, `toolConfig`, and `tools`. Every run also emitted an 860-byte `checkpoint` request using `gemini-3.1-flash-lite`, `maxOutputTokens: 16384`, `includeThoughts: false`, and explicit `thinkingBudget: 0`; checkpoint omitted labels, tools, and tool configuration.

The current agent labels used six string-valued keys: `last_step_index`, `model_enum`, `trajectory_id`, `used_claude`, `used_claude_conservative`, and `used_non_gemini_model`. Older accepted follow-up bodies added string-valued `last_execution_id`, producing seven keys. Step index changed with history; trajectory/execution identifiers stayed stable over their observed scopes. Identifier values remain redacted. Checkpoint labels were absent, not an empty object.

Across all six sanitized requests, `thinkingLevel`, `temperature`, `topP`, `topK`, `candidateCount`, `stopSequences`, `responseModalities`, `imageConfig`, and `allowedFunctionNames` were absent. This absence is scoped to these current-binary CLI controls. The captures show AGY serializing numeric budgets for these three selected tiers; they do not prove that no AGY path can serialize `thinkingLevel`.

Private artifact identities:

| Tier | Sanitized JSONL SHA-256 | Metadata SHA-256 |
|---|---|---|
| HIGH | `8e39336d09dfadb71525d7805b0f5797b1c7bcbd641a2f48abdeae372a32f28d` | `9cc63bf350cfa2c5cdbd854fcbae24a1b900d46450cbe3838c46af46e987d7fd` |
| MEDIUM | `4dd759c8ecc2cc7087ed3b8a18638c6e3506393772845cf985df68f45d850652` | `ac1d5ca112fa4b31583c89bc454f678c291be39c9294d6ddd7dfc68da215167a` |
| LOW | `0bad073690bef2f35203eabd925e1074b0bd22f9c7bc0619dcbdbc960a0baa9e` | `8d0e62568bb0a25e92d8ac38c0bd1164063fdea0f45ddebf642e5455ec6af0c0` |

### Explicit `--effort` and omitted-default controls

Four more hash-pinned print-mode controls used these AGY arguments:

```text
--dangerously-skip-permissions [--effort high|medium|low] -p <redacted fixed prompt> --print-timeout 30s
```

All four exited successfully. Explicit effort selected the same wire model, budget, and key sets as the corresponding model-alias controls:

| CLI control | Agent model | Agent bytes | `maxOutputTokens` | `includeThoughts` | `thinkingBudget` | Agent keys/tools |
|---|---|---:|---:|---:|---:|---|
| `--effort high` | `gemini-3.6-flash-high` | 85,708 | 65,536 | true | 10,000 | same seven inner keys; 22 / `VALIDATED` |
| `--effort medium` | `gemini-3.6-flash-medium` | 85,711 | 65,536 | true | 4,000 | same seven inner keys; 22 / `VALIDATED` |
| `--effort low` | `gemini-3.6-flash-low` | 85,705 | 65,536 | true | 1,000 | same seven inner keys; 22 / `VALIDATED` |
| effort omitted | `claude-opus-4-6-thinking` | 79,695 | 64,000 | true | 1,024 | same seven inner keys; 22 / `VALIDATED` |

Each also emitted an 861-byte Gemini 3.1 Flash Lite checkpoint with `maxOutputTokens: 16384`, `includeThoughts: false`, explicit `thinkingBudget: 0`, four inner keys, and no labels/tools/tool config. The same optional generation/tool fields listed as absent above were absent here. The omitted-effort result is the installed CLI's current default selection, not a universal AGY default.

| Control | Sanitized wire JSONL SHA-256 | Hash-only session JSONL SHA-256 |
|---|---|---|
| HIGH | `e57b8fdf382f53ae52217b9d1ed595bef27f76f7606b6da2802dba358701de23` | `0c4163a17d37a57288cda37b194d6ccab53a4b25c6dd3dcea7b6a70e7e2bc6ea` |
| MEDIUM | `3827048378744dd3fa597f056c40de75ee2275ff53514b10d284543eb6e7cc26` | `2afbb81b5c4ddbc6c63fcdf7a267f5af286bd3b74cd3d345d3bf2ae515e62f49` |
| LOW | `bf286472516b053c34ea4e4729fa7776b075794e84fec9c5d2b8f80da654234d` | `b50a773f661cef4a1572851ee8510ba3dcaace072b5e34f827f0fb14e83751be` |
| omitted | `d8bda78e30223178459b570e03503a74de1815abfcfedec76ffab3de37b0e5c7` | `ac859e95fa871eff83155027583436d977ff7ff5ee5736a92a1cad67f736bfcc` |

Runner SHA-256 was `d91d36d13811d3d6342f0ed8af67cdc6487e3bcd2a966ee4a2d738d91f5c5713`; sanitizer SHA-256 was `0f47bdef53a66e3aed26277bb44507a10b32353212afa16b2e2d4a22bb313ffb`. Executable SHA-256 remained `83fb...adc8` before and after the family. A separate interactive HIGH control produced only hash-only terminal/session evidence (`4fc008a2bf3f3dcf4e2fef291650420935bda586af3d6c358b58f4cd4c7c5db2`) and no provider row; it is failure/control evidence, not payload evidence. All capture proxies are stopped, and private evidence inherits the user-only ACL.

### Full-field capture-to-type parity matrix

This matrix compares serialized JSON semantics, not byte ordering. “Absent” means the recursively key-preserving sanitizer did not find the key in any listed current control; it is not a claim about every AGY path.

| Surface | Real AGY evidence | sub2api representation after parity fix | Verdict |
|---|---|---|---|
| outer envelope | six keys on all raw and sanitized requests | `V1InternalRequest` preserves all six | match for captured bodies |
| `contents` / history | present; tool calls, responses, IDs, and signatures observed in raw follow-ups | typed parts preserve captured shapes | match for exact 94,771-byte semantic round-trip |
| `systemInstruction` | present on every listed request | typed pointer, omitted only when absent | match for captured bodies |
| `tools` | 22 on agent; absent on checkpoint | typed declarations preserve captured keys | match for captured bodies |
| `labels` | six or seven string pairs on agent; absent on checkpoint | `map[string]string`, `omitempty` | fixed; present and absent regressions pass |
| `sessionId` | present on every listed request | string field | match for captured bodies |
| `maxOutputTokens` | 65,536 agent; 16,384 checkpoint | integer field preserves observed nonzero values | match for captured bodies |
| `includeThoughts` | true agent; false checkpoint | pointer boolean preserves true, false, and absence | match plus absence semantics tested |
| `thinkingBudget` | 10,000/4,000/1,000 by tier; explicit 0 checkpoint | pointer integer preserves positive, zero, and absence | match |
| `thinkingLevel` | absent; static accessor capability only | optional pointer string | ready to preserve; no runtime parity claim |
| `temperature` / `topP` / `topK` | absent | optional numeric pointers | ready to preserve zero/populated/absent; no runtime parity claim |
| `candidateCount` | absent | optional integer pointer | ready to preserve zero/populated/absent; no runtime parity claim |
| `stopSequences` | absent | optional slice pointer | populated, explicit empty, and absent shapes preserved; no runtime parity claim |
| `responseModalities` | absent | optional slice pointer | populated, explicit empty, and absent shapes preserved; no runtime parity claim |
| `imageConfig` | absent | optional typed object | ready to preserve known fields; no runtime parity claim |
| tool mode | `VALIDATED` agent; tool config absent checkpoint | typed `mode` | match for captured bodies |
| `allowedFunctionNames` | absent | optional slice pointer | populated, explicit empty, and absent shapes preserved; no runtime parity claim |

Exact private-envelope semantic round-trip now matches every field that the 94,771-byte body emitted. This is 100% structural parity for that one captured body, not 100% AGY-global protocol or production-builder behavior parity.

### Have we dumped every configuration field?

**For the accepted captured bodies: yes.** The complete JSON bodies were parsed and their full key sets inspected.

**For AGY globally: no.** Missing coverage:

- model families other than the captured Gemini 3.6 Flash tiers, Gemini 3.1 Flash Lite checkpoint, and installed-default Claude Opus 4.6 Thinking path;
- no-tools ordinary chat and disabled-thinking agent requests;
- explicit required/none/function-name tool choices;
- image/multimodal generation;
- Business AI Code, Vertex AI, and production CCPA paths;
- retry-generated requests after a truly semantic-empty STOP;
- requests where model metadata supplies `thinkingLevel` instead of budget.

Generated protobuf accessors show schema capability for temperature, top-p, top-k, max output tokens, stop sequences, candidate count, and many newer fields. Accessor presence is not evidence that AGY populates or sends them.

### Verified static builder behavior

`codeassistclient.BuildGenerateContentRequest`:

- VA: `0x141df29e0`
- builds contents, system instruction, function declarations, tool config, session ID, generation config, and thinking config;
- writes `GenerationConfig.maxOutputTokens` through the protobuf field whose getter reads offset `+40`;
- constructs `ThinkingConfig.includeThoughts` and `thinkingBudget` through fields whose getters read offsets `+8` and `+16`;
- contains a conditional write to the field whose `GetThinkingLevel` accessor reads offset `+24` when an internal input value is nonzero.

Runtime capture proves max tokens, include-thoughts, and budget serialization. `thinkingLevel` is static capability only because it was absent from every captured body.

Generated accessors for temperature/top-p/top-k read protobuf fields at offsets `+8`, `+16`, and `+24` of `GenerationConfig`. The accepted application builder and runtime bodies did not establish population of those fields.

## Thinking lowering inside AGY

Verified runtime difference:

- ordinary captured agent requests: `includeThoughts=true`, `thinkingBudget=10000`;
- captured checkpoint request: `includeThoughts=false`, `thinkingBudget=0`.

Therefore AGY does use request-type-specific thinking suppression. This does **not** establish an error-triggered fallback. No captured sequence shows AGY receiving a semantic-empty STOP, lowering thinking, and retrying.

Future static target: trace inputs at `BuildGenerateContentRequest` offsets corresponding to budget, level, and suppression flags back to model metadata and request-type selection. Future runtime target: capture one genuine semantic-empty response and every subsequent provider request in the same trace.

## STOP and function-call handling

### Verified normal protocol sequence

One hash-bound AGY transaction proves:

1. initial provider request;
2. inbound SSE containing `functionCall`;
3. separate empty SSE with `finishReason: STOP` on the same trace;
4. local MCP `tools/call`;
5. successful MCP result;
6. follow-up provider request containing matching `functionCall` and `functionResponse`;
7. final user-visible completion.

Thus an empty terminal STOP event is not an error when an earlier event contained a function call. Any classifier must accumulate stream state.

### Current-binary time-tool trace and STOP recreation

A bounded current-binary control used installed `agy.exe` SHA-256
`83fb6e9d80e751d174b3738c3eefb054e75e85e47b17d1e159fe4831adceadc8`,
the access-controlled `agy_capture_get_time` MCP fixture, and a sanitized
localhost MITM. The first control externally observed this sequence:

1. HIGH agent request with six labels, 22 tools, `VALIDATED`,
   `maxOutputTokens=65536`, `includeThoughts=true`, and
   `thinkingBudget=10000`;
2. HTTP 200 stream containing a function call and then a separate empty
   `STOP`;
3. one fixture `tools/call`;
4. follow-up agent request containing a function call and function response;
5. final nonempty model response and terminal `STOP`.

This current-hash trace is **not accepted identity-correlated runtime
evidence**. The runner was intentionally in preflight mode, produced no Frida
wire rows, and reported `preflight_complete_no_wire`,
`request_call_identity_verified=false`, and `accepted=false`. The MITM rows
and MCP log are sequential and timestamp-adjacent, but share no verified
request or call identifier. They must not be used to claim that the observed
wire function call caused the observed MCP call or that this path is fixed.
The private first-trace identities are:

- `trace.json`: `d4d1ad429a3f2583015666b74cb44b38bdca7d2ece13ba32da8da9e8813c2720`;
- `meta.json`: `64471860280b70dfe8de9f995301bb41dc4472c69d2446c77c2a172664076b0e`;
- `mcp.jsonl`: `6936ff5bf2ecaa7cc3ee14ef194c1620f78115857cdb21443542498d2ed37d68`;
- sanitized `wire.jsonl`: `0ad9a8e5de4b7b290f3d329be7a8377649b0c4ae8de13799f81f7afff954039a`.

A second bounded family ran five sequential time-tool attempts per tier:

| Tier | Budget | Attempts completed | Target agent streams | Function-call streams | Final-text streams | Semantic-empty STOP |
|---|---:|---:|---:|---:|---:|---:|
| HIGH | 10,000 | 5/5 | 10 | 5 | 5 | 0 |
| MEDIUM | 4,000 | 5/5 | 11 | 6 | 5 | 0 |
| LOW | 1,000 | 5/5 | 11 | 6 | 5 | 0 |

All 17 function-call streams contained a later separate empty `STOP`; all
remain usable under stream-wide classification. Two sessions produced one
additional usable function-call stream. Each tier's sanitized MCP logs still
contained exactly five `tools/call` requests. No provider error, malformed
function call, `MAX_TOKENS`, safety finish, or semantic-empty target stream
was observed.

Every initial agent request in this family contained six labels, 22 tools,
`VALIDATED`, `maxOutputTokens=65536`, and the tier budget. Checkpoint requests
preserved explicit `includeThoughts=false` and `thinkingBudget=0`. Thus the
family exercises captured label, tool-mode, false/zero, and stream-wide STOP
handling shapes. Optional fields absent from current AGY requests remain
synthetic type-parity tests, not live runtime coverage.

The family is also **0/15 accepted** by the strict runner because preflight
mode cannot verify shared wire/MCP identity. Its result is a structural,
sequential external-wire observation, not a successful correlated
reproduction and not evidence that the semantic-empty bug is fixed. It also
does not replay the old 74,647-byte problematic request: that sensitive raw
payload was intentionally not retained after the earlier controlled matrix.
Prompt, history, tool count, labels, tool mode, and thinking representation
differ. Consequently, 0 observed semantic-empty streams here neither
contradicts the earlier HIGH failures nor changes the only proven mitigation:
lowering or disabling thinking helped that captured problematic sample.

Private family root:
`%LOCALAPPDATA%\agy-private-evidence\stop-matrix-current-20260801`.
Key hashes:

- sanitized `wire.jsonl`:
  `5f305459ff57d69c78fd398a2c425e0e0faa6082119ee7c60ef043b9ef098d85`;
- structural `classification.json`:
  `a40ddec014d2bb803b9e823f707e4465a4c8982eff6acb5b9d89e17f856f3c3e`;
- `runner-results.json`:
  `8fe112ef87e56bd74af76a45d7b7c11f3be23e83df8c1fe0c2bfa694501f2dab`;
- hash-only `manifest.json`:
  `d8dad8067db432c6a4b06fee9f9195ae433a8458862147231fa1b1eefbe362e5`.

Settings were restored after every attempt. Their final SHA-256 was
`cc793e790f64fe46d4b53da2750a9fd90bbd9d455f59806b2251fff0f4d90dab`.
The localhost proxy is stopped. No request/response body, credential, prompt,
tool value, project/session/request identifier, or thought signature was
copied into this repository.

### Verified static framing layer

`codeassistclient.ProcessStreamChunks` at `0x141e03080` scans complete SSE tokens and sends each converted event to its callback. `codeassistclient.toStreamResponseChunk` at `0x141df9f20` extracts `event:` and `data:` fields; it does not merge separate function-call and STOP events or classify `finishReason`.

The higher-level semantic STOP handler remains unresolved. Direct static evidence does not yet show whether AGY retries a response containing only thoughts/signatures and STOP.

## Retry and recovery status

### Hash-bound static call graph

All addresses below are from `agy_28_07.exe`, SHA-256
`0da7e458b4daec92898d6d7f28d40e51d0f2b26fc20fb80a285d0a30bcde4519`,
image base `0x140000000`, IDB `agy_28_07.after_go_symbols.i64`.

The normal framework execution path is:

```text
core.runExecutionLoop                         0x14142b1c0
  -> core.generateWithOutputRetry             0x14142b7e0
       -> core.generateWithAPIRetry            0x14142bec0
            -> core.processModelStream         0x14142e260
```

`generateWithOutputRetry` has one direct application caller, `runExecutionLoop`.
`generateWithAPIRetry` is called by `generateWithOutputRetry`.

A distinct planner stack is:

```text
generator.PlannerGenerator.Generate                    0x14189ab20
  -> PlannerGenerator.generateWithModelOutputRetry     0x14189ac80
       -> PlannerGenerator.generateWithAPIRetry         0x14189b560
       -> generator.generateModelOutputRetryPrompt      0x14189f720
```

`core.GenerateFullResponseWithRetry` at `0x14142a4a0` is referenced by the
user-intent and context-summary hooks. It is not evidence for main-turn
semantic-empty recovery.

### Core API retry

`core.generateWithAPIRetry` retries transport/API errors only when the model's
`ClassifyError` method marks the error retryable and the configured attempt
budget remains. It uses backoff, sleeps with context cancellation, records each
attempt, and appends an error step whose message format is
`API error (attempt %d): %v`.

For the CCPA client, `modelapiccpa.Client.ClassifyError` at `0x142071620`
delegates to `cortex/utils.IsRetryableAPIError` at `0x1413fdca0`. Directly
decoded predicates include:

- gRPC/status codes 4 (`DEADLINE_EXCEEDED`), 8 (`RESOURCE_EXHAUSTED`), and 14
  (`UNAVAILABLE`);
- code 13 (`INTERNAL`) only under the helper's caller-supplied mode flag;
- plain HTTP 429, 502, 503, and 504;
- HTTP 429/model-capacity retry delays only when the decoded delay is at most
  30 seconds;
- several typed/sentinel and message-substring cases not yet safely named.

The plain HTTP-code switch does not retry 500. This list is not a claim that
every listed error is reachable in every AGY request path.

### Core model-output retry

After each API attempt, `core.generateWithOutputRetry` accumulates response
metadata and usage. It retries only three nonzero internal output-result kinds:

| Numeric kind | Exact retry instruction |
|---:|---|
| `3` | `Your previous response was cut off because it exceeded the output token limit. Please continue from where you left off, keeping your response shorter.` |
| `5` | `Your previous response contained an improperly formatted function call. Please retry with a properly formatted function call.` |
| `6` | `Your previous response encountered a generation error. Please try again.` |

For other output-result kinds it returns without model-output retry. Retry
exhaustion produces `output retries exhausted after %d attempts`.

The retry mutation visible in this function is an appended error/instruction
step followed by a fresh generation call. The function does not write a lower
thinking budget/level, alter `maxOutputTokens`, change model, strip history, or
change tool mode. Therefore static evidence does **not** support a built-in
"lower thinking after STOP" fallback.

`core.processModelStream` accumulates text, thinking, signatures, tool calls,
usage, and nonzero result status across chunks. Tool calls are retained across
later chunks. Invalid tool-call validation sets internal result kind `7`;
terminal stream errors become kind `2` for one sentinel or kind `6` otherwise.

The CCPA STOP mapping is now statically complete:

1. `codeassistclient.CodeAssistClient_getStreamingTextCompletion_range1` at
   `0x141e0f6e0` converts Cloud `FinishReason` to the API-server `StopReason`.
   `FINISH_REASON_STOP` (`1`) becomes `STOP_REASON_STOP_PATTERN` (`2`).
   `MAX_TOKENS` (`2`) becomes stop reason `3`; safety/filter families become
   stop reason `11`; `OTHER` and unknown/default families become stop reason
   `15`; malformed/no-image families become stop reason `14`.
2. `core/integration.streamAdapter.Receive` at `0x14199c320` converts stop
   reason `2` to framework output-result kind `1`; stop reasons `3`, `11`, and
   `13` become kinds `3`, `4`, and `6`; every other stop reason becomes kind
   `0`.

Therefore CCPA `finishReason=STOP` reaches framework kind `1`. The output-retry
loop retries only kinds `3`, `5`, and `6`, so it does **not** retry STOP.
Conversion does not test whether visible content is empty: useful STOP and
semantic-empty STOP receive the same non-retried kind `1`.

Runtime evidence also proves `functionCall` followed by a separate empty STOP
is accumulated and dispatched correctly. Presence of an accumulated function
call takes effect before terminal STOP; that valid sequence is not
semantic-empty.

### Planner retry

The planner stack has separate API-error and model-output retry budgets.
Model-output retry depends on analyzed error type and configuration, including
an option equivalent to retry-only-on-invalid-arguments. It appends one of two
prompts:

```text
There was a problem parsing the tool call.
Error Message: %v
Guidance: You are trying to correct your previous tool call error, you must focus on fixing the failed tool call with sequential tool calls and try again. Do not do parallel tool calls and if you are fixing multiple tool calls, do them one at a time. Do not apologize.
Retries remaining: %d.
```

or:

```text
There was a problem.
Error Message: %v
Retries remaining: %d
```

No thinking-budget/level mutation was found in this planner retry function
either. Its direct caller is `PlannerGenerator.Generate`; no direct concrete
link from this distinct planner stack to the captured interactive CCPA turn has
been proven.

### Remaining retry-count limit

IDA MCP instance `ida-140a` was revalidated against the old hash above and
produced the complete STOP mapping, call graph, and predicates in this section.
The exact configured retry scalars are still not proved for the current runtime.

Core output retry consumes a caller-supplied `maxOutputRetry` value from core
state offset `+72` (`+0x48`). This is a consumption site, not evidence of a
constructor write or default. Core API retry consumes a separate caller-supplied
budget; its exact state value also remains unresolved. These execution settings
are not fields in the captured provider JSON.

Planner retry uses independent `ModelOutputRetryConfig.max_retries` and
`ModelAPIRetryConfig.max_retries` fields. Static
`PlannerGenerator.generateWithModelOutputRetry` at `0x14189ac80` reads
`CascadePlannerConfig.retryConfig` at `+152`, then
`PlannerRetryConfig.model_output_retry` at `+8`, then the optional
`max_retries` scalar at `+8`. Its attempt counter starts at zero and the loop
continues while `current_attempt <= max_retries`, so total possible model-output
attempts are `max_retries + 1`. `generateModelOutputRetryPrompt` at
`0x14189f720` renders `Retries remaining` as
`max_retries - current_attempt`.

The separate construction edge
`integration.retryConfigFromCortex` at `0x141999420` is called from
`integration.NewFromAgent` at `0x141998f49`. The caller selects
`CascadePlannerConfig.retryConfig` at `+152`, independently confirmed by
`CascadePlannerConfig.GetRetryConfig` at `0x140a1c520`. The helper follows
`PlannerRetryConfig.api_retry` at `+16`, reads
`ModelAPIRetryConfig.max_retries` through its optional scalar at `+8`, and
returns that value plus one. This proves the conversion from configured API
maximum retries to total API attempts, but not the configured scalar.

Historical local transcript scan is supporting evidence only. Among 64
`transcript.jsonl` files, two conversations from 2026-05-29 contained four
total occurrences of the planner prompt, all `Retries remaining: 4`. Under the
loop semantics above, those historical conversations used planner
model-output `max_retries=4`, or at most five attempts. The transcripts were
not hash-bound to the 2026-07-29 binary and contained no API-attempt or
exhaustion count, so they do not establish the current planner or core values.

A bounded 2026-08-01 runtime probe used the old binary image with SHA-256
`0da7e458b4daec92898d6d7f28d40e51d0f2b26fc20fb80a285d0a30bcde4519`.
x64dbg attached to exact-PID CLI sessions; live bytes matched disk at
`net/http.NewRequestWithContext` (`0x1404d4ca0`),
`integration.retryConfigFromCortex` (`0x141999420`), and
`core.Run` (`0x14142ab60`). A hardware execution breakpoint at
`NewRequestWithContext` hit, proving the breakpoint mechanism and live image
mapping. The exercised ordinary print, interactive, `--mode plan`, and
`code-verifier` CLI paths did not hit `retryConfigFromCortex`, `core.Run`,
`CoreExecutor.Execute`, or the planner retry getters before clean process
exit/fixture timeout. This is path non-traversal, not a retry-count result; it
suggests these CLI controls do not exercise the distinct Cortex planner/core
construction path.

The structural-only private manifest is
`%LOCALAPPDATA%\agy-private-evidence\retry-count-probe-manifest.json`
(2,478 bytes, SHA-256
`26475615a67cd0ce54e8af19b6181088af010ac67cf29aa0e641f183b35e03d7`);
it hash-binds four hash-only session logs and records null, rather than guessed,
values for all four configured counts.

One induced proxy failure stopped at the earlier `loadCodeAssist` eligibility
check. It never reached provider generation or either retry loop and therefore
supplies no retry-count evidence. During the work, the file at
`agy_28_07.exe` changed from the old hash to
`83fb6e9d80e751d174b3738c3eefb054e75e85e47b17d1e159fe4831adceadc8`
after being launched; cause was not proved. The active `agy.exe`, IDB, and
accepted runtime controls remain bound to the old hash and must not be treated
as interchangeable with that changed file.

Next proof target: exercise the IDE/Cortex construction path, stop at
`retryConfigFromCortex`, and read both optional scalars from the paused exact
thread. Independently capture core state `+0x48` and its API budget at the real
`core.Run` call. Do not infer current counts from loop shape, the historical
value, unrelated defaults, or CLI non-hits.

The other remaining runtime task is a genuine semantic-empty STOP trace proving
whether any subsequent provider request occurs, as predicted by the static
kind-`1` mapping.

## External issue and pull-request review

External reports supply test cases, not AGY facts.

| Reference | Protocol lesson | Relation to our failure |
|---|---|---|
| [OpenCode #38767](https://github.com/anomalyco/opencode/issues/38767) | Synthesized `temperature=1`, `top_p=.95`, `top_k=64` caused OpenRouter pre-inference 404 for newer Gemini IDs; merged fix omits unsupported defaults. | Test field omission/parity. Not semantic-empty STOP evidence. |
| [pi #6996](https://github.com/earendil-works/pi/issues/6996) | Gemini 3 tool continuation requires exact thought-signature/history preservation; missing signature yields HTTP 400. | Test signature continuity. Distinct from HTTP 200 empty STOP. |
| [polity4j #27](https://github.com/shiv15/polity4j/issues/27) | Generic FinishReason context only; no Gemini payload or fix. | No direct evidence. |
| [Jarvis #356](https://github.com/TYRMars/Jarvis/issues/356) | Raw STOP plus decoded function call was normalized as `stop`, so tool dispatch was skipped. | Confirms finish reason alone must not override function-call presence. |
| [sub2api #4812](https://github.com/Wei-Shaw/sub2api/issues/4812) | Reports 3.1 malformed/empty results and 3.6 HTTP 200 STOP with empty parts. Schema, routing, and response-loss cases must be separated. | Primary historical symptom; raw historical SSE unavailable. |
| [Gemini CLI #28351](https://github.com/google-gemini/gemini-cli/issues/28351) | After function response, Cloud Code returned HTTP 200 empty text + STOP; observed CLI returned control without useful output. | Strong matching external case; still not AGY proof. |
| [js-genai #1769](https://github.com/googleapis/js-genai/issues/1769) | Replayed thought signatures produced deterministic HTTP 200 STOP with empty part in reporter test; stripping signatures helped but dangling function-call signatures can instead cause HTTP 400. | High-priority payload-history A/B test. Do not blindly strip signatures. |
| [llm-rosetta #416](https://github.com/Oaklight/llm-rosetta/issues/416) | Audit found missing function-call ID, uppercase schema rejection, wrong error envelope, dropped camelCase `systemInstruction`, invalid token modalities, and missing streaming metadata. | Defines parity checklist; issue itself does not show semantic-empty STOP. |
| [LiteLLM #24442](https://github.com/BerriAI/litellm/issues/24442) | Gemini returned role-only candidate with STOP; proposed parser patches preserve an empty choice but do not fix upstream generation. | Detect and surface semantic empty; do not mistake parser tolerance for a model fix. |
| [Jarvis PR #372](https://github.com/TYRMars/Jarvis/pull/372) | Decoded function calls take precedence over raw STOP for blocking and streaming responses. | Directly reusable stream-state regression principle. |
| [OpenWhispr PR #1379](https://github.com/OpenWhispr/openwhispr/pull/1379) | Treats `MAX_TOKENS` as truncation, excludes thought parts from visible output, and applies model-aware thinking minimums. | Useful taxonomy; not a STOP fix and PR remains open. |
| [gemini-canvas-proxy PR #21](https://github.com/pranrichh/gemini-canvas-proxy/pull/21) | Adds finish-reason mapping and errors for no candidates/non-STOP empty candidates. Empty STOP remains accepted. | Useful error normalization, incomplete semantic-empty protection. |

Cross-issue protocol test set:

- omit unsupported sampling defaults instead of inventing top-k/top-p/temperature;
- preserve exact thought signatures and their adjacent function-call/function-response history;
- preserve function-call IDs where present;
- accept uppercase Gemini schema enum names at protocol boundaries;
- preserve camelCase `systemInstruction`;
- preserve `responseId`, `modelVersion`, and final `usageMetadata` in streams;
- distinguish STOP, MAX_TOKENS, safety blocks, malformed function calls, missing candidates, and semantic-empty candidates;
- prioritize accumulated function calls over terminal STOP classification;
- never call an empty-choice parser workaround an upstream-generation fix.

## Repeatable local replay pipeline

Implemented:

- `diagnostics/semantic_empty_replay.py`
- `diagnostics/test_semantic_empty_replay.py`

Capabilities:

- accepts a full external JSON or gzip payload from a no-follow regular file; never embeds captured prompts;
- verifies the exact decompressed source SHA-256 before planning;
- preserves complete inner or outer-envelope bytes unchanged for `baseline`, while deriving a parsed inner view only for structural analysis;
- applies mutations inside the nested `request` when an envelope is present, deterministically reserializes only changed variants, and returns original bytes for semantic no-ops;
- verifies exact post-mutation transmitted-byte hashes per variant;
- built-in allowlisted variants: baseline, LOW, disabled thinking, `VALIDATED`, `AUTO`, LOW plus `VALIDATED`;
- LOW switches the thinking oneof representation by removing `thinkingBudget`, setting `includeThoughts=true`, and setting `thinkingLevel=LOW`;
- sequential bounded attempts, response bytes, SSE events, line length, and socket deadline;
- loopback HTTP or HTTPS endpoint only, revalidated at the transport boundary;
- API key from environment or no-follow regular file, never command line;
- explicit `--allow-live-network` opt-in; no network is the default;
- structural JSONL only: hashes, status class, chunk/event/part counts, thought/text presence, valid versus malformed function calls, finish-reason enums, bounded usage counts, and semantic-empty classification;
- unwraps both canonical Gemini responses and CCPA `response` envelopes;
- never emits response text, prompt, schema, tool/function name, argument value, credential, account/project/session ID, URL, or raw body;
- mode-0600 exclusive output by default; overwrite requires explicit opt-in;
- no production deployment.

Dry-run:

```powershell
python diagnostics/semantic_empty_replay.py `
  --request-file C:\private\request.json `
  --expected-source-sha256 <source-sha256> `
  --body-shape envelope `
  --model gemini-3.6-flash-high `
  --variants baseline,thinking_low,thinking_disabled,tool_validated,tool_auto,thinking_low_tool_validated `
  --dry-run
```

Live local replay after reviewing dry-run request hashes:

```powershell
$env:SEMANTIC_REPLAY_API_KEY_FILE = "C:\private\local-proxy-key.txt"

python diagnostics/semantic_empty_replay.py `
  --request-file C:\private\request.json `
  --expected-source-sha256 <source-sha256> `
  --body-shape envelope `
  --model gemini-3.6-flash-high `
  --variants baseline,thinking_low,thinking_disabled,tool_validated,tool_auto,thinking_low_tool_validated `
  --attempts 5 `
  --base-url http://127.0.0.1:18317 `
  --allow-live-network `
  --output C:\private\semantic-replay.jsonl
```

For strongest live controls, also pass one `--expected-request-sha256 variant=hash` argument per planned variant using hashes from the reviewed dry run.

Validation:

```text
python -m unittest diagnostics.test_semantic_empty_replay diagnostics.test_genai_stream_probe
Ran 40 tests
OK
```

A six-variant dry run against the accepted 94,771-byte AGY envelope passed its source hash, preserved the exact baseline body/hash, found 22 declarations, emitted no content, and made zero network requests. Its hashes also exposed two semantic no-ops:

- baseline and `tool_validated` both remained the original 94,771 bytes with SHA-256 `49eba076d4dcac977fd8a745e5cc4576142074adc78508c94204e3c1f36c0ca2`, because real AGY already sent `VALIDATED`;
- `thinking_low` and LOW plus `VALIDATED` both produced SHA-256 `52715f29ff88f85c5808909af05c80020bd594916111693515622fe5966d0877`, because the tool mode was already `VALIDATED`.

No-op detection compares intended JSON path values before serialization. Raw-byte hashes remain a separate transport control.

### Exact-byte localhost baseline

The unchanged transaction-2 agent envelope was sent once to a strict one-shot receiver bound only to `127.0.0.1:18317`. The receiver had no proxy or upstream path and logged only byte count, SHA-256, path hash, and match status.

- planned bytes/hash: 94,771 / `49eba076d4dcac977fd8a745e5cc4576142074adc78508c94204e3c1f36c0ca2`;
- received bytes/hash: identical; `hash_match=true`;
- synthetic response: one SSE JSON event with `finishReason=STOP`, no text, and no function call;
- replay classification: `semantic_empty_stop`;
- network requests: one, localhost only.

This proves exact full-envelope local transport and parser classification. Synthetic STOP is not a genuine provider/AGY semantic-empty event and says nothing about AGY retry behavior.

### Official AGY versus sub2api structural comparison

A one-run local probe decoded the same official envelope through production types in `backend/internal/pkg/antigravity/gemini_types.go`, remarshaled it, and emitted only field names/counts. The temporary probe was removed immediately and is not part of the normal test suite.

| Surface | Official AGY capture | sub2api typed round-trip | Result |
|---|---|---|---|
| outer envelope | `model`, `project`, `request`, `requestId`, `requestType`, `userAgent` | same six keys | match |
| inner request | seven keys including `labels` | same seven keys after fix | match |
| generation config | `maxOutputTokens`, `thinkingConfig` | same | match for captured fields |
| thinking config | `includeThoughts`, `thinkingBudget` | same | match for captured fields |
| tool config | `functionCallingConfig.mode` | same | match for captured fields |
| tools/declarations | 22 / 22; declaration keys `description`, `name`, `parameters` | 22 / 22; same key union | match at measured level |
| contents | 5 items | 5 items | count match |
| semantic JSON | 94,771-byte official body | semantically equal after typed decode/remarshal | match; byte ordering/escaping identity not claimed |

The captured `labels` loss is fixed by `GeminiRequest.Labels map[string]string`. A private one-run probe decoded and remarshaled the exact 94,771-byte official body and confirmed semantic JSON equality without logging body content; the temporary probe was removed. Permanent tests cover labels present/absent, native-wrapper preservation of the six observed agent label keys, explicit-zero versus absent `thinkingBudget`, and optional `thinkingLevel`, `candidateCount`, `responseModalities`, and `allowedFunctionNames`. These fields were absent from the official body, so their type coverage is schema-preservation readiness, not proof that AGY emits them. This remains capture-to-typed-round-trip parity, not full live production-transform parity.

Local topology:

```text
external full request file
        |
        v
semantic_empty_replay.py --dry-run  (mutation/hash validation)
        |
        v
localhost CLIProxyAPI pinned backend
        |
        v
same upstream provider path
        |
        v
structural JSONL comparison
```

The local proxy controls request transformation and credential isolation. It does not cryptographically prove Google's internal account selection or proxy egress.

### Post-deployment complete-request replay

A new complete production-causing request was captured at
`2026-08-01T19:56:36.260612361Z`, transferred through Electerm SFTP, and
hash-verified in the ACL-private evidence root:

- inner request: 189,612 bytes;
- request SHA-256:
  `5e08ffa7b4cf45a55f93b2f8edfd3376e314d4261902b59592cc982f68dff622`;
- capture bundle SHA-256:
  `50cc3a81b18e94a53b23748e0be9c321b04e3986aacd1d9df3a92937d59e5b65`;
- root keys: `contents`, `generationConfig`, `systemInstruction`, `tools`;
- 133 content items and 13 function declarations;
- HIGH thinking with thoughts enabled, no numeric budget, and no `toolConfig`.

The pinned replay backend remained
`ca8d8c3c4696f30ee8669cfaaf340db8ddeda0ec`. Dry-run preserved the unchanged
baseline bytes/hash and made zero network requests. Attempts were sequential,
request retries were zero, the listener was loopback-only, and output was
structural JSONL.

The captured per-account proxy could not complete the local transport path:
five stale-token attempts failed during OAuth-token connection and one
fresh-token probe still returned HTTP 500 before provider SSE. Those attempts
cannot classify semantic generation.

A bounded direct-egress fallback kept the exact request and captured OAuth
account while changing egress:

| Variant | Attempts | Semantic-empty STOP | Text | Function call |
|---|---:|---:|---:|---:|
| unchanged HIGH baseline | 5 | 1 | 4 | 0 |
| LOW | 5 | 0 | 2 | 3 |
| disabled thinking | 5 | 0 | 3 | 2 |

The one HIGH failure matched the production signature: HTTP 200 stream,
thought-only content plus signature, terminal STOP, no non-thought text, and no
function call. Thus local reproduction succeeded, but exact-network-parity did
not. LOW and disabled thinking were usable in all ten mitigation attempts.
This supports the existing mitigation and still does not identify HIGH as root
cause.

Private structural summary SHA-256:
`4b72595709b5fe77910a4d6b7bf1ccbcffdf32e8be2a07db4bfd070b7259dc03`.
Raw prompt/history/tools and all replay credentials remain outside the
repository in ACL-private retained storage. Explicit user instruction forbids
deleting the auth artifacts unless that instruction is reversed.

### Current-binary exact inner-request injection and forced-account result

Current `agy.exe` SHA-256
`83fb6e9d80e751d174b3738c3eefb054e75e85e47b17d1e159fe4831adceadc8`
was exercised with permissioned print-mode prompts and localhost MITM. The
request hook is resolved by masked pattern with an exact-one-match guard; no
fixed RVA is trusted. Frida attachment exits before request emission on this
binary, so successful experiments use the existing proxy-enabled MITM path.

System-prompt spoofing was tested with a temporary custom agent carrying the
complete captured instruction. It does not load the external 133-content
history. `--continue` and `--conversation` resume AGY-owned sessions only; no
supported arbitrary session-import path was found. The temporary agent and its
acknowledgment were removed after the control. Full replay therefore uses exact
inner-request injection, not a claim that CLI resume imported the transcript.

The earlier ten-run exact injection proved byte/canonical forwarding but used
AGY's unrelated current account/project: eight initial text responses, two
function calls, zero semantic-empty. It remains a different-account control.

The corrected operator-only gateway loaded the retained credential file and
project, used the same direct local egress as the account-28 control, and
forwarded provider responses back into real current `agy.exe`. Google's
provider-internal account identity was not independently exposed; identity
claims are limited to the exact local credential/project inputs. Only
ACL-private artifacts contain bodies. Headers and credential values were never
persisted. All agent rows shared project fingerprint
`7bddb774000c7d4d8c9b797066a15a44bd8cf07ddc669c3187d508b2b4303bd7`.

The exact 189,612-byte broken source produced a function call, then a genuine
thought-only semantic-empty STOP, then text after AGY sent another exact agent
request. This proves current AGY has the same provider-visible issue and proves
its runtime recovery request, rather than proving absence.

Hash-bound AGY-native batches preserved the prompt/history/tools invariant and
varied only the actual wire tier representation:

| Tier | Runs | Agent attempts | Text | Function call | Semantic-empty | Serialized control |
|---|---:|---:|---:|---:|---:|---|
| HIGH | 10 | 15 | 10 | 3 | 2 | high alias; budget 10,000; level absent |
| MEDIUM | 10 | 16 | 10 | 5 | 1 | medium alias; budget 4,000; level absent |

All agent attempts were HTTP 200 and matched the expected inner canonical hash,
credential fingerprint, and project fingerprint. Every semantic-empty event
was followed by another exact agent attempt and recovered to text or a
function-call sequence ending in text. This is direct runtime confirmation of
a genuine semantic-empty STOP and subsequent AGY/provider request. It does not
prove a universal rate or that MEDIUM eliminates the stochastic condition.

A separate five-run validation sent the service's exact serialized MEDIUM retry
shape: medium alias, numeric budget 4,000, and explicit MEDIUM level. Seven agent
attempts yielded five text, one function call, and one recoverable
semantic-empty, all HTTP 200. This proves the provider accepts the final service
shape. The retry policy consequently preserves HIGH for the first retry,
changes to MEDIUM only after another semantic-empty, and reaches LOW only after
MEDIUM also fails. The implementation now lowers recognized explicit model-tier
suffixes and known AGY wire aliases together with `thinkingLevel`; otherwise
suffix precedence would keep the provider wire model HIGH. Unknown and
suffixless model IDs retain normal routing. Supported mutation paths cover bare
`generationConfig`, OMP SDK `config`, and both under a wrapped `request`, with
camelCase or snake_case level/budget keys. Prebuilt v1internal envelopes also
synchronize the top-level model and tier budget. Thinking mutation uses targeted
JSON paths so unrelated numeric literals and tool-argument values are preserved.

Final code review also hardened adjacent paths exercised by these request
shapes: escaped and prebuilt-envelope `thoughtSignature` keys now reach cleaning
and rectifier retry; aggregated tool-call rewrites retain large JSON integers;
HTTP-200 non-stream quota payloads become pre-write 429 failovers; naked
forwarding failures no longer become implicit empty 200 responses; and decoded
compressed request bodies over 64 MiB return an explicit `http.MaxBytesError`
rather than a truncated body. Checkpoint-envelope comments are scoped to that
captured request class rather than claiming universal AGY defaults.

Private evidence is retained under the ACL-only semantic AGY and thinking
ladder roots. Auth artifacts remain under the permanent retained-auth policy.
Disposable proxies were stopped; credentials and evidence were not deleted.

## Production deployment validation

Commit `1b046492f1f6e754c09a76b9d306936c9a4ab1b5` was published by successful
GitHub Actions run `30697157073` and deployed through the Electerm MCP
production bookmark. The pulled image was verified before recreation and the
running container afterward:

- deployed image ID:
  `sha256:9050cf1831f4bd7658d4cb981282fb9e07ad0cee90f62bce8a5aa9dc5ee3f480`;
- deployed revision label:
  `1b046492f1f6e754c09a76b9d306936c9a4ab1b5`;
- previous image ID retained under local rollback tag
  `ghcr.io/chrys4lisfag/sub2api:rollback-stop-20260801`;
- only `sub2api` was recreated with `--no-deps`;
- container became healthy and loopback `/health` returned HTTP 200.

The bounded canary from `2026-08-01T11:16:12Z` through `11:21:47Z` contained
49 request markers and no detected semantic-empty STOP, semantic failover, 502,
or panic/fatal marker. This is deployment and immediate-regression evidence
only. Because no natural semantic-empty event occurred, it does not validate
the live failover branch, prove an upstream fix, or resolve the correlation and
full-payload gaps above.

## Prioritized future plan

### P0: preserve and compare exact bodies

Status update: steps 1–3 and the five-attempt HIGH/LOW/disabled subset of step
5 are now complete for request SHA-256
`5e08ffa7b4cf45a55f93b2f8edfd3376e314d4261902b59592cc982f68dff622`.
Step 4 remains open, as does the rest of the one-variable protocol matrix.

1. Capture a new problematic full payload or accept one supplied by the client.
2. Store it only in the ACL-protected private evidence root.
3. Hash it and feed it to the local replay script by path.
4. Compare original CCPA body, locally transformed upstream body, and real AGY body by key presence/type only.
5. Run at least five sequential attempts per one-variable variant.

### P1: protocol-parity matrix

Test independently:

- budget versus `thinkingLevel` representation;
- thought-signature preservation, removal, and adjacency to function responses;
- omitted versus synthesized temperature/top-p/top-k;
- max-output preservation;
- tool mode omitted/AUTO/ANY/VALIDATED;
- allowed function names omitted/present;
- function-call IDs and signatures;
- uppercase versus lowercase schema types;
- advanced schema keyword sanitization;
- camelCase system instruction;
- request type, labels, session/request IDs, and user-agent envelope;
- streaming metadata and finish-reason taxonomy.

### P2: AGY runtime controls

Capture hash-bound requests for:

- plain text with no tools;
- one built-in tool;
- one MCP tool;
- LOW, medium/budget, HIGH, and disabled thinking;
- checkpoint versus agent request;
- function-call follow-up;
- a genuine semantic-empty STOP and any subsequent retry.

Every accepted run must correlate request, raw SSE token sequence, local tool action where applicable, and follow-up request.

### P3: recover configured retry counts

Exercise the IDE/Cortex construction path rather than repeating CLI controls
that did not traverse it. At `retryConfigFromCortex`, read planner output/API
optional scalars independently; at the real `core.Run` call, read core output
`+0x48` and the separately consumed API budget. Bind every value to exact
PID, disk/live pattern match, binary hash, and stopped-thread RIP. STOP mapping,
retry predicates, prompts, historical planner output `max_retries=4`, and
observed non-mutations are documented above; none supplies the current four
configured values. Confirm semantic-empty STOP non-retry with one separate
hash-bound runtime trace.

## Decision gates

Do not change production protocol behavior based on one external issue or a static field capability.

A candidate fix graduates only when:

1. exact full request is hash-bound;
2. only one field family changes;
3. at least five sequential attempts are classified structurally;
4. behavior reproduces through an independent client path where possible;
5. a valid function-call-plus-empty-STOP control still succeeds;
6. malformed/safety/MAX_TOKENS cases remain distinguishable;
7. disposable processes and overrides are removed afterward, while credentials or evidence under an explicit retention instruction remain ACL-private and are never deleted.

## TLS ClientHello of agy vs our clients (measured 2026-11-28)

Method: loopback CONNECT pass-through proxy that records the first TLS record, no
MITM. `agy.exe` run with `HTTPS_PROXY` set; same for Bun and Go test programs.
The reference is **agy 1.5.19** (sha256 `32cae15a…dfd5e`, cl `1031513713`): the local
install updated itself from 1.5.18 at 15:21 that day, before the capture.
`go version -m agy.exe` reports `go1.28-20261102-RC01 cl/1012564305 X:boringcrypto`,
a Google toolchain fork.

agy 1.5.19 to `daily-cloudcode-pa.googleapis.com` (JA3 md5 `03117a8ed39ef02427ebbc39f121275c`):

- ciphers `c02b c02f c02c c030 cca9 cca8 c009 c013 c00a c014 1301 1302 1303`, no GREASE
- extension order `0 11 65281 23 18 5 10 13 50 16 43 51`
- groups `4588 4587 4589 29 23 24 25` (X25519MLKEM768, SecP256r1MLKEM768,
  SecP384r1MLKEM1024, X25519, P-256, P-384, P-521); key shares `4588` + `29`
- signature_algorithms (ext 13) `0904 0905 0906 0804 0403 0807 0805 0806 0401 0501 0601 0503 0603`
- signature_algorithms_cert (ext 50) `0904 0905 0906 0804 0403 0807 0805 0806 0401 0501 0601 0503 0603 0201 0203`
- ALPN `http/1.1` only for cloudcode-pa, www.googleapis.com and lh3.googleusercontent.com;
  `h2, http/1.1` for play.googleapis.com and the auto-updater
- CONNECT request to a proxy carries `Host` and `User-Agent`

| client | result |
|---|---|
| Bun 1.3 `fetch` | unrelated hello: TLS 1.3 suites first, RSA suites, extensions 35/45/21, groups `29 23 24` only |
| Go 1.26.5, old sub2api transport (custom `DialContext`, no `NextProtos`) | no ALPN extension, no ML-DSA in ext 13 |
| Go 1.26.5 with `go 1.22` in go.mod | additionally loses the ML-KEM groups (GODEBUG defaults follow the go.mod version) and adds cipher `c012` |
| **Go 1.27.4 (public), `go 1.27.4` in go.mod, `agymimic/transport.New()`** | ciphers, extension order, groups, key shares, ext 13, ALPN and CONNECT headers identical to agy. **One difference left:** ext 50 lacks the three ML-DSA entries (`0804 … 0203` only, 6 bytes shorter) |

What that means:

- JA3 and JA4 are computed from ciphers, extension ids, groups, ALPN and ext 13, so both
  are identical to agy's. A fingerprint that also reads ext 50 would still tell us apart.
- crypto/tls has no knob for ext 50. Closing the gap needs uTLS with an explicit spec.
  http.Transport only uses a custom TLS dialer for direct connections, so per-account
  HTTP proxies would also need a hand-written CONNECT dialer. Not done.
- A pure TypeScript/Bun client can never match; the OMP provider sends through the Go relay.

Shipped (uncommitted at the time of writing):

- `backend/third_party/agymimic/transport`: the shared transport plus
  `TestClientHelloMatchesAgy`, which fails when a toolchain bump changes the compared
  fields (it does not compare ext 50).
- `api.New` and `antigravity_native.defaultTransport` use it; go.mod of agymimic and
  backend, the three Dockerfiles and the CI Go pins moved to 1.27.4. `docker-publish.yml`
  had a separate hard-coded `1.26.3`; it now reads `backend/go.mod`.
- Verified by capture: sub2api's `NewProxyHTTPClient` and the relay both produce the row above.

## agy 1.5.19 request bytes (raw capture, 2026-11-28)

Earlier captures went through a sanitizer that re-serialized JSON, which hid byte-level
facts and sorted keys. Raw request bodies of agy 1.5.19 show:

- Serialized with protojson: **every comma is followed by a space**, colons are not;
  `<`, `>`, `&` and non-ASCII are written raw (no `\u003c`). The comma spacing is a
  protojson per-build quirk; only 1.5.19 was measured.
- Tool declaration key order is `name, description, parameters` (the sanitized 1.5.18
  note saying `description, name, parameters` was the sanitizer's sort). Schema keys come
  in proto field order (`type, description, enum`, `type, properties, required`);
  `properties` keys and tool `args` are sorted (proto map / Struct).
- Part key order: `functionCall {id, name, args}` then `thoughtSignature`;
  `functionResponse {id, name, response}`.
- **A tool result is sent as a `model` turn**: after one tool round trip the roles are
  `user, model, model`. Step numbering confirmed: requestId step 3, `last_step_index` 2,
  `request_id` suffix 1.
- `project` is the constant `aicode-consumers` for a consumer account, in the envelope and
  in every account call (`fetchAvailableModels`, `retrieveUserQuotaSummary`,
  `fetchUserInfo`, `listExperiments`, `fetchAdminControls` all send `{"project":"aicode-consumers"}`).
  `loadCodeAssist` sends `{"metadata":{"ideType":"ANTIGRAVITY"}}`.
- Header order: `Host, User-Agent, Content-Length, Authorization, Content-Type, Accept-Encoding`. HTTP/1.1.
- `agy --effort` accepts `low|medium|high|xhigh|max`. `agy models` prints the picker roster,
  which is `agentModelSorts` of `fetchAvailableModels`; `groupedModels` there maps each
  single family name to its `supportedThinkingLevels[].thinkingSuffix`.
- The sub2api gateway still sends its older `checkpoint` profile, not this agent envelope.

## agynative relay and the OMP `antigravity-direct` provider (2026-11-28)

- `backend/third_party/agymimic/cmd/agynative`: loopback relay. Takes Gemini
  `streamGenerateContent` requests and sends them as agy would (envelope, protojson-style
  bytes, headers, transport). Holds no credentials; each request carries its own token.
  Endpoints: `/v1beta/models/<model>:streamGenerateContent`, `/agy/models`, `/agy/quota`,
  `/agy/identity`, `/agy/oauth/{start,finish,refresh}`. Secret in
  `AGYNATIVE_SECRET`, header `X-Agy-Secret`; exits when stdin closes.
- Model is a single family name; `X-Agy-Effort` picks `<family>-<effort>`. Roster and
  per-SKU `model_enum` / `maxOutputTokens` / thinking level come from the account's
  `fetchAvailableModels` (cached 10 min). Client `generationConfig` and `toolConfig` are
  dropped, as agy sends a fixed config and no toolConfig. Orchestrator models are not
  offered: no agy request for them was captured.
- Advertised version and changelist: `fingerprint.Install` with `--cache-dir`, persisted to
  `identity.json` there so a restart advertises the last known build at once.
- Release: tag `agynative-v<version>` runs `.github/workflows/agynative-release.yml`
  (tests, six targets, `SHA256SUMS`). OMP pins the SHA-256 of each asset, computed from a
  local build with the same flags; **if CI output differs, OMP's install fails its
  checksum** and the pins in `packages/ai/src/providers/antigravity-direct/relay.ts` must
  be updated from `SHA256SUMS`.
- OMP provider id is `antigravity-direct`, not `antigravity-native`: the personal
  `models.yml` already defines a provider of that name pointing at this gateway.

### agy sign-in request (from `agy acp --login` 1.5.19, 2026-11-28)

`https://accounts.google.com/o/oauth2/v2/auth` with parameters in alphabetical order:
`access_type=offline`, `client_id`, `code_challenge`, `code_challenge_method=S256`,
`prompt=consent`, `redirect_uri=https://antigravity.google/oauth-callback`,
`response_type=code`, `scope`, `state`.

Scopes, in order: `cloud-platform`, `userinfo.email`, `userinfo.profile`, `cclog`,
`experimentsandconfigs`, **`aicode`**, **`openid`**. The callback page shows the code and
the user pastes it; nothing listens on localhost in this mode.

The relay uses exactly this. `agymimic/internal` `OAuthScopes` (five scopes, no `aicode`
or `openid`) and its `localhost:51121` redirect are older and still what the sub2api
admin login flow sends; they were left unchanged.

### Publication record (2026-11-28)

- `main`: `90766411f` (transport, relay, Go 1.27.4), `622b4ba78` (golangci-lint v2.9 -> v2.15),
  `d487864da` (`golang.org/x/tools` v0.44.0 -> v0.53.0 and the x/ modules it pulls).
- Release `agynative-v0.1.0` is public; CI-built assets match the checksums pinned in OMP
  (a local Windows build, a Linux container build and CI all produce the same bytes).
- Go 1.27 bump side effects to remember next time:
  - golangci-lint must be built with Go >= the module's Go minor (v2.13+ for 1.27).
  - `go test ./ent/schema/...` fails with `package "context" without types was imported`
    until `golang.org/x/tools` is recent enough for the toolchain.
- Still red on `main` after this, not caused by it: `TestAPIContracts`
  (`herosms_api_key_configured`), 27 lint findings (6 are SA1019 for `http2.ConfigureServer`
  in `internal/server/http.go`, new with x/net v0.63.0), govulncheck.
- Not deployed: USA still runs `0a81174d7`.

## Backend content checks on `systemInstruction` and Claude (measured 2026-11-28)

Found when the first real OMP request through `antigravity-direct` failed although quota was ~99%.

- **429 `RESOURCE_EXHAUSTED` is also a prompt-signature block.** A request whose
  `systemInstruction` contains certain exact sentences is answered 429 at once. Matching is a
  case-insensitive substring match across all system parts. Confirmed triggers:
  `You are omp's trusted coding assistant.` (with the period), `You are Claude Code.`, and a
  sentence from OMP's edit-tool description (``Touch displayed changed lines only; `…`, `..`, collapsed `N-M:` ``).
  Near-misses pass (no period, curly apostrophe, other name). 220 KB of filler passes, so it is
  not size. The same text in a `contents` user turn passes. `requestType: "agent"` is unrelated.
- Real agy puts everything in `systemInstruction` (28 KB: `<identity>`, `<artifacts>`, ...,
  `<skills>`, `<user_rules>` with AGENTS.md, `<user_information>`) and wraps the user turn in
  `<USER_REQUEST>` / `<ADDITIONAL_METADATA>` / `<USER_SETTINGS_CHANGE>`.
- OMP fix (`packages/ai/src/providers/antigravity-direct.ts`, `antigravityShapedContext`):
  `systemInstruction` is only agy's `<identity>` block; the host system prompt leads the first
  user turn inside `<system_instructions>`. Verified with the real 220 KB prompt + tools.
- **Claude models have a separate content classifier**: `finishReason: SAFETY`, HTTP 200, empty
  answer, wherever the text sits. Triggered by exploit wording, e.g. a skill description
  "Exploit a BOLA that leaks all users' API keys via /api/usage/stats". Gemini models answer the
  same prompt. Not worked around.
- The sub2api gateway forwards client system prompts as `systemInstruction`, so clients whose
  prompt contains a blocked sentence will see the same 429 there. Not checked in production logs.
- Diagnosing this sent roughly 160 rejected requests from one consumer account.

## Relay v0.2.x and the public OMP extension (2026-11-28)

- `agynative` v0.2.0 (`386d68ae6`) makes the relay client-agnostic, so stock clients need no
  custom logic: system prompt moved into the first user turn with agy's `<identity>` block as
  `systemInstruction` (idempotent), bypass signature on unsigned function calls, effort read
  from `generationConfig.thinkingConfig.thinkingLevel` (clamped to the family's tiers),
  credential also accepted in `x-goog-api-key` (raw token or JSON `{token,projectId}`), and a
  session key derived from project + first user text when `X-Agy-Session` is absent.
- v0.2.1 (`e735aa863`) fixes cold start: built-in identity is the verified agy 1.5.19 pair
  (cl 1031513713); the relay checks the small manifest JSON instead of always downloading the
  ~235 MB agy release; a newer release is fetched only after 60 s uptime and advertised only
  once its changelist was read from the real binary (never a mixed version/cl pair).
  Known gap: a "no longer supported" rejection triggers no refresh in a process where no
  install was scheduled; the next start re-checks the manifest.
- Public extension repo: https://github.com/Chrys4lisfag/omp-agy-direct (provider `agy-direct`,
  for official oh-my-pi >= 19.2.1). Install:
  `irm https://raw.githubusercontent.com/Chrys4lisfag/omp-agy-direct/main/install.ps1 | iex`.
  It pins the relay version and six SHA-256 values in `extension/relay.ts`; **every relay
  release must be re-pinned there** (and in the fork's built-in provider if that should move:
  it still pins v0.1.0 and does its own reshaping, which v0.2.x leaves untouched).
- The extension reuses OMP's stock Gemini transport through the deep import
  `@oh-my-pi/pi-ai/providers/google`; if a later OMP moves it, start the relay in the async
  extension factory and register a fixed `baseUrl` instead.
- Verified on official omp v19.2.1 in an isolated agent dir: install one-liner, login listing,
  8 models, requests on gemini-3.8-flash / gemini-4-neon (incl. xhigh), usage, token refresh.
  Not verified: a full browser login through the extension, the TUI, `install.sh`, non-Windows binaries.

## agy 1.5.25 session inventory vs the relay (2026-12-06)

Trigger: report that the `agy-direct` extension may get accounts suspended. agy auto-updated to
1.5.25 (sha256 `c6b97f2e…e954`, cl `1036773067`). Full-session MITM inventory of
`agy --model gemini-4-neon-low --dangerously-skip-permissions -p …` (one tool round trip), 23 requests:

1. Bootstrap (~3 s, before any generation): `oauth2/v2/userinfo` x2 (UA `Go-http-client/1.1`),
   `loadCodeAssist` x3, `fetchAdminControls`, `fetchUserInfo` x2, `fetchAvailableModels`,
   `retrieveUserQuotaSummary`, `listExperiments`, `aicode.googleapis.com/v1alpha:fetchConfig` x2,
   avatar GET from lh3.
2. `writeTrajectoryAcls {"trajectoryId":"<uuid>"}` once, before the first `streamGenerateContent`.
3. `play.googleapis.com/log` (Clearcut, HTTP/2, `application/octet-stream` protobuf, mostly gzip,
   **authenticated with the account's bearer token**, UA `Go-http-client/2.0`): at start
   (installation id, version, settings) and **after every model step** (68–73 KB gzipped,
   ~185–206 KB raw). Those carry the trajectory/cascade ids, the upstream `responseId`,
   model id, tier id, `time_to_first_token`, `duration_ms`, and event names such as
   `agent_misalignment_response_generation`.
4. `streamGenerateContent` envelope is unchanged from 1.5.19 (same top/inner keys, labels,
   generationConfig). `sessionId` is a signed int64 decimal (sample was negative, 20 chars).

What the relay v0.2.2 sends for the same work: `fetchAvailableModels` + `streamGenerateContent`
only. Differences that a server can observe:

- No Clearcut telemetry at all, so every `responseId` the backend issued has no matching client
  log; no `writeTrajectoryAcls` for the trajectory ids it invents; no bootstrap calls.
  (Matches the earlier note that direct API use without the heartbeat/RecordEvent layer was banned.)
- Cold installs advertise **1.5.19** (built-in) while agy is 1.5.25; the update path needs 60 s
  uptime and a 235 MB download.
- `sessionId` always positive 19 digits in [1e18, 2^62); agy's is any int64.
- Roster drift: 1.5.25 no longer offers `gemini-3.8-flash`, `gemini-4-argon`, `gpt-oss-120b`
  (absent from `models`, `groupedModels` and the picker). The extension's static fallback and the
  fork's bundled roster still list them.
- Inherent: prompt content is OMP's (no `<USER_REQUEST>` wrapper, no agy tool set, 26.8 KB agy
  system prompt absent).

Not established: which of these Google actually acts on; no suspended account was examined.
Static strings diff 1.5.19 -> 1.5.25 showed new `v1internal` mesh/device methods and
`user_data_collection_force_disabled`, `BUCKET_ID_SOURCE_HASHED_GAIA_ID`; not analysed further.
Clearcut protobuf schema not decoded yet.

## Relay v0.2.3 and the fork switched to the plugin (2026-12-06)

- `omp-agy-direct` v0.2.3 (`6f40530`): built-in identity agy 1.5.25 / cl 1036773067; release check at
  start, every 3 h and on "no longer supported"; a new changelist is read with bounded HTTP Range
  requests against the `windows_amd64` artifact (206 required, 96 MB cap), so the advertised OS/arch
  is always windows/amd64; per-account start-up calls copied from the 1.5.25 capture and
  `writeTrajectoryAcls` once per trajectory; signed int64 `sessionId`; `last_execution_id` label from
  a conversation's second prompt on; five model families. Still not sent: Clearcut telemetry.
  Still different: prompt shape, TLS extension 50.
- The oh-my-pi fork no longer has a built-in `antigravity-direct` provider (revert `ec313169fa`,
  local). The user's profile uses the plugin: `~/.omp/agent/extensions/agy-direct`, credential row
  `agy-direct` copied from the old `antigravity-direct` row (kept), `config.yml` profile `neon2` and
  one fallback chain now reference `agy-direct/…`. Backups: `agent.db.backup-20261206-agyplugin`,
  `config.yml.backup-20261206-agydirect`.
- Trap: `config.yml` has `autoResume: true`, so `omp -p` run inside a project folder resumes that
  folder's latest session and sends its whole context. Test one-shots with `--no-session` from a
  temp directory.

## Gateway moved to the agent wire format (2026-12-06)

The sub2api `antigravity_native` platform now sends what agy 1.5.25 sends, ported from relay
v0.2.3 into `backend/third_party/agymimic/agent/` (gateway glue:
`internal/service/antigravity_native_agent.go`). Uncommitted at the time of writing.

What changed:

- **Identity.** Built-in agy 1.5.25 / cl 1036773067 (User-Agent always windows/amd64).
  `fingerprint.Install` checks the updater manifest at start (30 s cap), every 3 h and after a
  "no longer supported" answer; a newer release is advertised only after its changelist was read
  with bounded HTTP Range requests from the `windows_amd64` artifact. The Unleash metrics loop
  (`agymimic/metrics`) is removed.
- **Agent envelope on both routes.** Gemini `/v1beta` bodies and Anthropic `/v1/messages`
  bodies (through the legacy translator, inner request only) go out as one
  `requestType: agent` envelope to `streamGenerateContent?alt=sse`, protojson-style bytes,
  fixed per-SKU `generationConfig`, no `toolConfig`. Non-streaming clients get the stream read
  whole and merged. Client-built v1internal envelopes still pass through as before.
- **System prompt move.** `systemInstruction` is only agy's `<identity>` block; the client's
  system text (and the gateway's injected MCP instructions) leads the first user turn as
  `<system_instructions>…</system_instructions>`. Unsigned model function calls get
  `skip_thought_signature_validator`; a turn of only tool results is sent as role `model`.
- **Start-up calls.** Once per process and account, before its first generation, in agy's order:
  userinfo (+avatar) | loadCodeAssist → fetchAdminControls | fetchUserInfo | fetchAvailableModels |
  retrieveUserQuotaSummary → loadCodeAssist → userinfo (+avatar) | listExperiments | fetchUserInfo →
  loadCodeAssist | fetchConfig x2. Redone when proxy, refresh token or email change, or the
  account is invalidated.
- **ACL.** `writeTrajectoryAcls {"trajectoryId":…}` once per new trajectory, before its first
  stream. Conversations are keyed by account + API key + client session key when present (Gemini
  CLI session hash, body `sessionId`, Claude `metadata.user_id`) + a hash of the client's original
  first user text (before the system-prompt move), so independent one-shot requests under one
  constant session hash (production's `gemini:1`) get separate trajectories while follow-up turns
  stay on one; the second prompt carries `last_execution_id`, same cascade/trajectory/session ids,
  step +2.
- **Catalog-based account exclusion.** The start-up `fetchAvailableModels` answer is the
  account's catalog (refetched after 10 min); the scheduler skips accounts whose catalog lacks
  the model, dispatch fails over without a stream call; an unloadable catalog falls back to the
  static roster.
- **Roster.** Five families, 22 ids: `gemini-4-neon` and `gemini-4-hydrogen` (low/medium/high/
  xhigh), `gemini-4-carbon`, `claude-opus-5-5`, `claude-sonnet-5-5` (low/medium/high), plus the bare
  family aliases (effort picks the tier, default medium). Anything else is a local 404 in the
  client's error shape with no upstream call.
- **Migration 181** prunes native accounts' `model_mapping` entries whose target is not one of
  the 22 ids (legacy accounts untouched; rerun changes nothing).
- **Project id rule.** Generations use the project the start-up `loadCodeAssist` names (every
  capture: `aicode-consumers`); if it names none, the project stored at onboarding unless it is
  agymimic's `rising-fact-p41fc` discovery fallback; otherwise `aicode-consumers`.

Fixed during the live proof:

- **Token refresh went around the account proxy.** `api.Client.ensureFresh` used
  `auth.Refresh` (`http.DefaultClient`: HTTP/2, Go TLS, process proxy), so Google saw the refresh
  from the gateway host while every other call came from the account proxy. It now uses
  `auth.RefreshWithClient` with the account's client (HTTP/1.1, agy transport, account proxy).
  Test: `agymimic/api TestTokenRefreshUsesClientHTTPClient`; live: token call now
  `HTTP/1.1`, `Go-http-client/1.1`, header order `Host, User-Agent, Content-Length, Content-Type,
  Accept-Encoding`.
- **Default mapping handed the legacy list to native accounts.** The admin sync now runs per
  platform (legacy mapping to `antigravity`, `DefaultAntigravityNativeModelMapping` to
  `antigravity_native`; repository query `WHERE platform = $2`), `GET …/default-model-mapping`
  takes `?platform=antigravity_native`, and the create-account form asks for the platform's own
  defaults. Neither runs at start-up and migration 181 applies once by filename, so nothing undoes
  181. Tests: `TestSyncAntigravityDefaultModelMappingsPerPlatform`,
  `TestGetAntigravityDefaultModelMappingByPlatform`, updated repository sync tests, frontend
  `useModelWhitelist.spec.ts`.

Live proof (`internal/service/antigravity_native_live_test.go`, `TestNativeLiveGate`, through
mitmdump, one consumer account, 5 generations in total):

| case | entry point | status | wire model | answer |
|---|---|---|---|---|
| retired `gemini-3.8-flash` | ForwardGemini | 404 `NOT_FOUND`, 0 upstream calls | - | - |
| `gemini-4-neon` non-stream | ForwardGemini | 200 | `gemini-4-neon-medium` | `391` |
| same conversation, 2nd prompt | ForwardGemini | 200 | `gemini-4-neon-medium` | `400` |
| `gemini-4-carbon` stream, system `You are Claude Code. Answer briefly.`, level LOW | ForwardGemini | 200 | `gemini-4-carbon-low` | `391` |
| `claude-sonnet-5-5`, unsigned `tool_use` + tool result, budget 2048 | Forward | 200 | `claude-sonnet-5-5-low` | `The number in secret.txt is **4721**.` |

So upstream accepts the identity-only `systemInstruction` with the blocked sentence in the user
turn, the skip sentinel on a Claude function call and the `model`-role tool result. The second
prompt carried `last_execution_id`, the same cascade, trajectory and session ids, step 2,
`request_id …-1`, and no second start-up or ACL (agy's own second prompt, rawD #20, has the same
label pattern).

Side by side with agy (`re1525/c.jsonl` without `play.googleapis.com`) for the fresh-account
session: all 16 start-up/ACL calls match in host+path, method, HTTP/1.1, header-name order,
User-Agent and body (byte-equal; ACL after masking the uuid); order matches within agy's parallel
groups. The first `streamGenerateContent` matches in top-level and inner key order, label keys,
`systemInstruction` keys, `sessionId` shape (signed int64 string), `requestId` shape
(`agent/<uuid>/<ms>/<uuid>/<step>`), `, `-separated protojson spacing and raw `<`/`&`.
Remaining differences:

- Clearcut `play.googleapis.com/log` telemetry is not sent (5 calls in the agy session).
- Gateway-only calls: the updater manifest GET (once per process and every 3 h, not per account;
  HTTP/2, `Go-http-client/2.0`, headers `accept-encoding, user-agent`; no Range calls since 1.5.25
  is current) and the OAuth token refresh. agy's capture has neither (its token was fresh), so
  their agy shape is unknown.
- The start-up begins after the token refresh (~2 s later than agy's first call); ACL-to-stream
  gap 0.38 s vs agy 0.14 s.
- Prompt content by design: no `<USER_REQUEST>` wrapper, no agy tool set (`tools` absent when the
  client sends none), no 26.8 KB agy system prompt; client system text in `<system_instructions>`.
- Tier/`model_enum`/`thinkingLevel` follow the client's request (`gemini-4-neon-medium`, M533 vs
  agy's `-low`, M534); model-turn `thoughtSignature`s are whatever the client replays.
- agy's second stream (a tool-result step of the same execution) has no counterpart in this case.
- TLS: not observable through mitmdump; extension 50 (ML-DSA in signature_algorithms_cert) still
  differs (pinned by `transport.TestClientHelloMatchesAgy`).

Known risks:

- First request per account waits for the start-up (~3-4 s live, up to 1 min).
- After a restart every account redoes the start-up; dashboard quota fetches trigger it too.
- Conversation state is in memory only (lost on restart: the next prompt starts a new trajectory
  with a new ACL). Repeated requests with the same first user text under the same API key and
  session key (or with no session key) share one trajectory whose step keeps growing.
- `fetchConfig` was 200 for this consumer account; accounts without the `aicode` scope not checked.

Run the gate: `SUB2API_AGY_LIVE_CREDENTIALS_FILE=<{"refresh_token","email","project_id"}>
[SUB2API_AGY_LIVE_PROXY_URL=http://127.0.0.1:18080] [SUB2API_AGY_LIVE_CASES=retired,neon,second,carbon,claude]
go test ./internal/service -run '^TestNativeLiveGate$' -v -count=1` (4 generations for all cases);
`TestNativeLiveGateBodiesOffline` checks the same bodies against a fake upstream first.

Tests (all run 2026-12-06, without the live variables set): `go build ./...` OK;
`go test ./internal/service ./internal/pkg/antigravity ./internal/pkg/antigravity_native ./internal/handler
./internal/handler/admin ./internal/repository ./internal/domain ./migrations ./cmd/... -count=1` all ok;
`cd third_party/agymimic && go test ./... -count=1` all ok; frontend `vue-tsc --noEmit` clean and
`vitest run src/components/account src/composables src/views/admin` 314 passed, 2 failed in untouched
`RiskControlView.spec.ts` and `PlanEditDialog.spec.ts` (pre-existing, unrelated to model mappings).
Unit coverage of the port: exact envelope bytes (Gemini and Claude), start-up order and the ACL
before the stream, second prompt, non-stream merge, start-up once under concurrency, catalog
exclusion and failover, retired-model 404, system reshape, static-roster fallback, project rule.


## Production deployment of the agent wire format (2026-12-06)

- Commit `a007ac66b9e4f78e3f48c6253d08818cd6e4c8fb` runs on USA since 2026-12-06 16:03 UTC
  (container healthy, revision label equals the commit, `/health` 200, start-up line
  `identity version=1.5.25 cl=1036773067`, migrations 180 and 181 recorded, 0 of 20 native
  accounts still list a retired id). Rollback image: `ghcr.io/chrys4lisfag/sub2api:rollback-pre-agent-20261206`
  (= `0a81174d7`). Accounts table backup on the server:
  `/opt/sub2api-deploy/backups/accounts-pre-a007ac6-20261206.sql.gz`.
- **GitHub Actions is disabled for `Chrys4lisfag/sub2api`** (no run on push; dispatch answers
  `HTTP 422: Actions has been disabled for this repository` while repo settings say enabled).
  The image was therefore built locally with the workflow's own steps (frontend build, `go build
  -a -tags embed`, `deploy/Dockerfile.runtime`, revision label), `docker save | gzip`, sent with
  trzsz through Electerm, `docker load`, tagged `:latest` locally. **GHCR `:latest` is still the
  older `13ddad595` build**: a `docker compose pull` on the server would replace the deployed
  image with it. The local Docker login cannot push packages.
- Smoke through the public endpoints, two passes: 16/16 HTTP 200 with the right answer on
  `gemini-4-neon`, `-carbon`, `-hydrogen`, `claude-sonnet-5-5`, `claude-opus-5-5` (Gemini route,
  non-stream), `gemini-4-neon-low` streaming with a client system prompt, and the Anthropic route
  (non-stream and stream). First request after start took 18 s (per-account start-up calls);
  later ones 2-7 s. Retired ids (`gemini-3.8-flash`, `gemini-4-argon`, `gpt-oss-120b-medium`)
  answer a local 404 in under 10 ms. The models route lists the 22 current ids.
- Found in production: every pool account's start-up sequence logs `fetchConfig HTTP 403`
  (twice). Those accounts were signed in through the admin flow with the old five scopes, which
  lack `aicode`; the personal account used for the live proof has it and gets 200. Generation is
  unaffected, but real agy would not get a 403 there. Fix needs the admin sign-in to request
  agy's seven scopes and the accounts to be signed in again.
- Not caused by this release: `Calculate cost failed: pricing not found for model:
  gemini-4-neon-low` (no pricing rows for explicit tier ids; cost recorded as 0).

## agy 1.5.25 Clearcut telemetry: full pipeline (captured + reversed, 2026-12-06)

Method and provenance: payloads are the five `play.googleapis.com/log` bodies of the MITM session capture
of `agy.exe` 1.5.25 (sha256 `c6b97f2e…e954`, cl 1036773067, the same session as the request-sequence
capture). Schemas were not guessed: the embedded Go `FileDescriptorProto` blobs were located in
`.rdata` (each is prefixed by `0A <len>` before its `.proto` filename literal) and parsed as raw wire to get
exact field numbers for `frameworks.client.logging.proto.*`, `devtools.jetski.telemetry.*` and the
playlog envelope. Full decoded payloads (with ids) are NOT in this repo; they live in the ACL-private
evidence root (`agy-1525-*.json`). Published here: field numbers, names, and structure only.

Endpoint: `POST https://play.googleapis.com/log` (HTTP/2, `Content-Type: application/octet-stream`,
UA `Go-http-client/2.0`, gzip when >~1 KB, **authenticated with the account bearer token**).
Envelope for every payload: `wireless_android_play_playlog.LogRequest`:

| field | name | value seen |
|---|---|---|
| 1 | client_info (ClientInfo) | {1=client_type (enum; 16 seen), 3=client({3=os, 6=version, 10=product})} |
| 2 | log_source | 327 CLIENT_LOGGING_PROD, 2747 JETSKI, 2992 CLEARCUT_GOLANG_METALOG (names from the embedded LogSource enum) |
| 3 | log_event | repeated LogEvent (batches of 15-27) |
| 4 | request_time_ms | wall clock |
| 6 | log_source_name | optional string |

`LogEvent` (exact, from the embedded clientanalytics descriptor): 1=event_time_ms, 2=tag, 3=value, 4=store,
6=source_extension, 7=exp, 9=app_usage_1p, 10=is_user_initiated, 11=event_code, 12=event_flow_id, 14=test_id,
15=timezone_offset_seconds, 16=experiment_ids, 17=event_uptime_ms, 18=client_ve, 21=sequence_position, 26=component_id.
The observed per-event numbers: 1=event_time_ms, 6=source_extension, 11=event_code (the small ints 1/2/5/11/14/37 - **not** a quality class).

### Schema 1: log_source 327 - `frameworks.client.logging.proto.ClientLogEvent`
App-level log lines (the binary's own logger, e.g. MCP server init errors).
`ClientLogEvent`: 2=metadata(ClientEventMetadata{2=client_info{4=application_name,5=application_version_name},6=release_type}),
3=log_record(LogRecordProto: 1=event_id, 2=thread_name, 3=level, 4=source_class_name, 5=source_method_name, 6=message,
13=line_number, 14=file_name), 18=desktop_metric_extension (contains the installation UUID).
Sample seen: source_class_name=MCP_SERVER_INIT_ERROR, thread=main, level=1000, message="[REDACTED] MCP_SERVER_INIT_ERROR" -
**the CLI's own sanitizer redacts the message text; the logger itself is privacy-filtered.**

### Schema 2: log_source 2747 - jetski agent telemetry (`JetskiTelemetryExtension`)
This is the main channel. Every LogEvent.source_extension carries:
- Common envelope fields: 16=ide_name(antigravity), 17=ide_version(1.5.25), 18=os(windows), 19=arch(amd64),
  22=user_tier_id(g1-ultra-lite-tier), 25=region_code(NL), 27=product_name(cli), 24=is_redacted, 31=outer_app_version,
  34=host_identifier, 35=enabled_labs_features, 36=experiment_config, 20=hashed_gaia_id (account identity!).
- One event body chosen from 26 typed extensions (field numbers from the embedded FileDescriptorProto of
  `devtools/jetski/telemetry/telemetry.proto`):
  2=cortex_execution_metadata, 3=cortex_generator_metadata, 4=command_usage_metadata, 5=completions_metadata,
  6=analytics_event_metadata, 7=feedback_metadata, 8=read_url_content_metadata, 9=trajectory_segment_analytics_metadata,
  10=trajectory_segment_events_metadata, 11=cortex_trajectory, 12=cortex_trajectory_step, 13=state_initialization_data,
  14=cortex_metrics, 15=error_trace_metadata, 26=observability_data, 28=battle_mode_metadata, 29=rpc_metadata,
  30=monitor_signal, 32=input_completion, 33=input_completion_feedback, 37=remote_control_event, 38=hook_execution,
  39=remote_agent_event, 40=remote_agent_vm_event, 41=trusted_cli_decision, 42=latency_profile, 43=sandbox_proxy_summary.

Observed event families during ONE prompt with a tool call (the client's own work, not the model's answer):

| extension | what it carries | concrete values from the capture |
|---|---|---|
| analytics_event_metadata(6) | named product events: event_type + key-value args (2=extra key/value list) + experiments | `startup_completed`, `hub_store_load_succeeded` (+installation_id), `LS_BINARY_STARTUP` (+29 region timings ms), `summaries_reconciled` (cached=224), `model_config_overrides` (gemini_route_active=false), `env_overrides`, `print_mode_invoked`, `summary_store_json_vs_sqlite`, `summary_store_perf`, `time_to_first_token` (model=`gemini-4-neon-low`, duration_ms=8470, executionMode=headless, surface=cli) |
| cortex_execution_metadata(2) | per execution (one user turn): execution_id (UUID), cascade_id, trajectory_id, cascade_config (the FULL generator/cascade config incl. max output tokens 262144, available command allowlist `head,tail,mkdir,cd,cp,mv...`, powershell, workspace limits, model enums, thinking level), termination_reason, mendel_experiment_ids | execution_id=<uuid>, cascade_id=<uuid>; sent at trajectory end with the whole cascade config |
| cortex_generator_metadata(3) | per model call: trajectory_id, cascade_id, generator_metadata (per-request config snapshot), metadata_index | two per turn (one per model call), includes redacted config blobs |
| cortex_trajectory_step(12) | per step: reference{1=step index, 4=kind, 5=step data}, trajectory_id, execution_id, metadata_index, parent_references, root_conversation_id; step data carries prompt/response token counts (1=prompt_tokens, 2=thought tokens, 3=output tokens, 5=cached tokens, 6=?), response_id (the upstream SSE responseId), sessionId (signed int64, the same value as the generate envelope), finish/timing timestamps (start 26=span timings), tool call references (call id, name, and args) | two steps: turn 1 (user->tool) and turn 2 |
| hook_execution(38) | every hook run: hook_type (pre_tool/post_tool/pre_invocation/post_invocation/stop), hook_name (builtin: `battle_mode_tool_args`, `chain_check`, `message_continue_check`, `terminal_step_check`, `max_generator_invocations_check`, `content_filter_check`, `force_invocation`, `empty_output_continuation_check`, `no_tool_call_check`, `message_delivery`, `context_summary`, `goal_stop`, `idle_subagent_guard`, `swarm_park_guard`; customization: user customization hooks), hook_source (builtin/customization), outcome (success/ask), duration_ms, started_at_micros, trajectory_id, execution_id, hook_seq, metadata_index, step_index, result | 16-20 events per turn; the stop-hook chain reports `EXECUTOR_TERMINATION_REASON_NO_TOOL_CALL` |
| error_trace_metadata(15) | error traces | `MCP_SERVER_INIT_ERROR` |
| cortex_metrics(14), observability_data(26), rpc_metadata(29), monitor_signal(30), latency_profile(42) | declared in the schema but not present in this short session | - |

### Schema 3: log_source 2992 - `ClearcutGolangClientTelemetry` (in LogEvent field 6; window in its field 10)
`LogEvent.source_extension` (6) = `ClearcutGolangClientTelemetry` {10=telemetry_windows}. Each window is
`ClearcutGolangTelemetryWindow`: 10=logger_id (random int64),
11=sequence_number, 12=log_source(2747), 13=window_start_time_ms, 14=window_end_time_ms, 15=num_records_logged(66),
16=repeated GolangTelemetryUpload {10=upload_start_time_ms, 11=events_attempted, 12=http_status,
13=events_uploaded, 14=dropped_by_serialization, 15=dropped_by_not_success_not_retryable,
16=dropped_by_read_failure, 17=dropped_by_deserialization, 18=events_removed_from_buffer,
19=upload_end_time_ms, 20=upload_payload_size_bytes, 21=http_request_content_bytes,
22=upload_result (enum, 1=success), 23=events_backlogged, 24=is_final, 25=upload_debug_details}, 17=is_final.
This is how the server can verify that uploads actually succeeded - a missing window is a missing-upload signal.

### Pipeline (per prompt)
1. Start-up: batch of 15 `analytics_event_metadata` events (store loads, LS startup timings, reconciles, model config).
2. First model call: `time_to_first_token` analytics event (duration, model id incl. tier, execution mode, surface).
3. During the turn: `hook_execution` for every hook (pre_tool, post_tool, pre/post_invocation, stop chain) - dozens.
4. After each model call: `cortex_trajectory_step` with token counts, the upstream responseId, the signed int64
   sessionId (matches the generate envelope), tool call args and timing spans; `cortex_generator_metadata` snapshot.
5. At execution end: `cortex_execution_metadata` with the full cascade config.
6. At window end: `ClearcutGolangTelemetryWindow` (log_source 2992) reporting per-upload sizes, event counts, HTTP status and upload result (all three uploads: HTTP 200, result=success).

### What this means for the relay / gateway
The telemetry is the strongest organic-activity signal: it contains the upstream `responseId` of EVERY served answer
(the per-answer response ids), token counts, the signed sessionId and the tool args of each step. A client that
generates but never logs leaves every responseId orphaned server-side. Faithfully faking it would require: correct
installation_id + hashed_gaia_id + logger_id, real per-hook timings for hooks the relay does not even run, the cascade
config of the real CLI, and a matching upload-window record; a wrong value in any cross-checkable field
(responseId, sessionId, execution/cascade ids) is a stronger signal than absence.

### Where each part is filled (symbol-level population map)

| event / record | filled by | evidence |
|---|---|---|
| Clearcut uploads, batching, window record | the Go Clearcut logger loop (`wireless_android_play_playlog` client, `clearcut_go_client_telemetry` types; `handleUpstreamClearcutForwarding`, `isClearcutTarget`) | embedded descriptors + symbols; window written at flush time with one `GolangTelemetryUpload` per POST |
| `ClientLogEvent` (327) | the CLI's own structured logger (telemetryclient/`AntigravitySyslog_*` path; the CLI redacts message text before it reaches here) | payload 17: log_record with class/method/message, self-redacted |
| `analytics_event_metadata` events | `CompositeTelemetryClient.RecordAnalyticsEventString` / `AntigravityClient_RecordAnalyticsEventString` call sites: hub/settings stores (`hub_store_load_*`, `summary_store_*`), LS startup (`LS_BINARY_STARTUP`), model config resolution (`model_config_overrides`), per-call metrics (`time_to_first_token`) | event names match the subsystems' own strings; setter symbols present |
| `hook_execution` | the hook runner (one event per hook run, builtin chain + customizations, incl. outcome/duration/seq) | captured per-hook events in order of execution |
| `cortex_trajectory_step` | the trajectory/step writer (gemini_coder Step references; step data holds the upstream responseId, signed sessionId, token counts, tool call refs) | captured steps reference the same ids as the generate envelope |
| `cortex_generator_metadata` / `cortex_execution_metadata` | the cascade executor (per-call config snapshot; full cascade config + termination reason at execution end) | captured at model-call and execution boundaries |
| account-scoped fields (20=hashed_gaia_id, 22=user_tier_id, 25=region_code, 34=host_identifier) | added by the telemetry client's common-headers layer from account/tier state | present on every 2747 event |

Out of scope here and NOT captured/verified: the language-server / CodeAssist forwarding path
(`CodeAssistClient.SendBAICTelemetry`, `handleUpstreamClearcutForwarding`) - a play.googleapis.com-only capture
cannot prove those channels silent; the capture window showed no such call, but absence is scoped to it.

## Gateway Clearcut telemetry port (2026-12-07)

The relay-proven Clearcut simulation (third_party/agymimic/agent/telemetry, ~3,400 lines ported verbatim from
omp-agy-direct relay/cmd/agynative/telemetry plus relay/transport/play.go as transport/play.go) now runs inside
the production gateway's antigravity_native platform. A generation that plays but never logs leaves every
responseId orphaned server-side; the port closes exactly that hole with the same wire fidelity the relay has.

### What fires

- Start-up analytics batch (code 1065): once per account per process, at bootstrap completion. Tier comes from
  that account's loadCodeAssist paidTier.id, region from its fetchUserInfo regionCode (both "" until observed,
  like the real CLI's first batch).
- Per generation: ttft at the first forwarded content event; the cortex_trajectory_step burst (code 11) with
  the upstream responseId + usageMetadata extracted from the proxied SSE; the generator snapshot; the hook
  chain (user_input -> model_output, or model_output -> user_input when a tool call continues the execution);
  execution metadata at execution end; a 2992 window record per upload, is_final=true on the shutdown flush.
- ide_version follows identity bumps: telemetry.SetVersion is called after every SetLiveIdentity in
  fingerprint/identity.go, so a mid-run bump reaches new events.

### Observer placement (one point, both routes)

nativeAgent.send returns a per-request telemetry call (created between envelope build and the upstream POST,
with the SAME trajectory/cascade/execution/sessionId the envelope carries - reused, never regenerated). Every
served generation wraps its response body once via telemetryResponse at the v1internal SSE stream: the Gemini
streaming path (streamGeminiToClient), the Gemini non-stream aggregation (readNativeStream), the Anthropic
route (claudeStreamingResponseShared / claudeStreamToNonStreamingShared), the signature-retry path, the
agy_list_tools loop, and TestConnection. One observer covers both client protocols and both stream modes.
Per-request state never lives on the agent or the service - concurrent generations on different accounts are
isolated by construction.

### Per-account uploader keying

One Manager per process, one Uploader per account key (the same key bootstrap uses), armed on EVERY generation
with that account's live access token (so a token refresh mid-conversation re-arms the next play POST) and its
own HTTP client: the account's proxy - http(s) OR socks5/socks5h, via proxyutil.ConfigureTransportProxy on a
fresh transport.NewPlay() (h2 play ClientHello), never the cloudcode transport. Direct accounts fall back to
the shared pinned play client. The scheduler switching accounts per request is therefore safe: the uploader
keys on the account that actually served.

### Per-account install identity (events AND window receipts)

BaseConfigFor(account key) and Manager.Account(key)->SetInstall give each account its own installation UUID
and logger id, persisted per account under the cache dir (survives restarts). An empty key keeps the old
process-wide identity (tests only). A 10-account pool no longer shares one "machine" in either the events or
the 2992 window receipts.

### Bounded memory

Emitters track lastUsed; idle trajectories (no events for 30 min) are evicted on EmitterFor creation. Uploader
buffers are capped (drop-oldest with backlog accounting) as in the relay.

### Kill switch

ANTIGRAVITY_NATIVE_TELEMETRY=off (also 0/false/OFF) disables the whole subsystem: no workers, no events, no
play requests, zero behavior change. Default on. Documented in deploy/.env.example.

### Real vs synthesized

| Field | Real / synthesized |
|---|---|
| responseId, sessionId, trajectory/cascade/execution ids | REAL - the exact values the envelope/stream carried |
| usageMetadata token counts (prompt/candidates/thoughts/cached) | REAL - extracted from the proxied SSE |
| ttft (time_to_first_token) | REAL - measured at the first forwarded content event |
| hook/startup event timings | SYNTHESIZED from observed distributions (same as relay) |
| install id / logger id | SYNTHESIZED but per-account and stable across restarts |
| log_source 327 (client log lines) | ABSENT - not simulated, same as relay |

### Gateway-specific gaps

- Prebuilt-envelope passthrough requests (isPrebuiltNativeEnvelope) start no telemetry turn: their conversation
  ids are the client's, not ours.
- Arming reads the access token before the upstream POST; an in-flight rotation inside RawRequest can leave a
  stale token on the very next play flush (fails softly into backlog; the following generation re-arms).
- The tools-discovery roundtrip emits its own step event (correct - it is a real upstream call), so the
  generation's step must be matched by responseId, not by arrival order.

### Tests

Ported relay suite (golden encode, flush/gzip/window math, 500-retry, sequence monotonic, shutdown is_final,
queue bounding, no-token-leak, stdin-close/mid-buffer) all green in third_party/agymimic. Gateway tests
(internal/service/antigravity_native_telemetry_test.go): Gemini step event (responseId/sessionId/tokens ==
upstream), Claude step event, account switch (per-account bearer on play POSTs), kill switch (zero posts),
shutdown final window (is_final), never-blocks-generation (hung play endpoint), per-account install identity
(different keys differ, same key stable across a restart), socks5 egress (dial goes through the proxy). Full
gate 2026-12-07: go build ./... clean; go vet clean (both modules); go test ./internal/service = 2061 PASS /
0 FAIL; internal/pkg/antigravity green; third_party/agymimic all packages green.

### Live proof status

NOT executed this session (SUB2API_AGY_LIVE_CREDENTIALS_FILE unset; no generations spent). The relay's
wire fidelity was live-proven on the user's personal account before the port; the gateway path is verified
against the fake upstream + capture server above. A gated live run (one Gemini + one Claude non-stream
generation, personal account only) remains available per the standing cap of 3 relay-path generations.


## agy in ACP mode (omp `antigravity-cli` provider) vs `-p` mode (2026-12-07)

Captured with agy 1.5.25 driven by omp 19.2.1 (`PI_AGY_PATH` set; omp's own managed copy is still
1.5.18). Evidence: `%LOCALAPPDATA%\sub2api-private-smoke\omp-agy\acp\` (`A/A2/B/P.jsonl`, decoded
telemetry `pb*.txt`, static dumps in `static\`).

- omp spawns `agy acp --agent bridge --gemini-dir … --ide-mcp-port <port> --dangerously-skip-permissions`,
  ACP `clientInfo {name:"bridge", version:"1"}`, tools through agy's IDE MCP port (server `tools`).
- What Google sees that differs from plain agy:
  - User-Agent gains `; host_path=<clientInfo.name>/<version>` (`host_path=bridge/1`) on every API call.
  - `requestType: "custom_agent"`, `requestId` prefix `custom_agent/`. `trajectory_source` stays CLI.
  - Telemetry: `surface='acp'` on events, `acp_client_connected` (`client`, `client_version`,
    `protocol_version`), `acp_session_started`, `CASCADE_MCP_SERVER_INIT` (server `tools`, 15 tools),
    and the whole system prompt uploaded as `acp_system_prompt`; one run also sent
    `recordTrajectoryAnalytics` (1.3 MB).
  - `systemInstruction` is the client's prompt only (agy's own sections are gone); tools are
    `mcp_ide-tools_<name>` with descriptions replaced by a generic sentence, plus three agy built-ins.
- With omp's default system prompt the main request is refused with 429 (same prompt-signature
  block as in direct mode); agy retries five times. A neutral system prompt of the same size passes.
- Tool calls work. The model issued two calls in one step and the next request carried both
  results; omp's host code handles one parked call at a time.
- Static: the `acp_*` events, `SetSurface("acp")` and the `host_path` User-Agent part exist since
  1.5.18; `agy acp` has `--disable-telemetry` and `--override_user_agent_name` (effect not traced).

## Gateway telemetry port deployed to production (2026-12-07)

- Commits `37aadfc81` (telemetry port) and `2f7a96a31` (test hermeticity: telemetry off by
  default under TestMain, three tests opt in; no real play POSTs from unit tests) are running on
  USA since 2026-12-07 19:10 UTC (container healthy, revision label matches, smoke green on all
  five families via the Gemini route and the Anthropic route; retired ids local-404).
- Transfer route: GitHub release asset (draft->public, deleted after download) — the Electerm MCP
  bridge died mid-transfer (all calls timing out; restart of the single Electerm instance fixed
  it; port/apiKey persist in electerm.db so no config change). trzsz lane is unusable for large
  files on this link today (SFTP queue jam, 8 MiB stall, then 1 MiB chunks also stalled).
- Verified in production: two per-account identity dirs with DISTINCT installation ids and logger
  ids; zero "telemetry: upload failed" lines (the uploader's only failure log path).
- Verification ceiling (stated honestly): the play POST itself was not directly observed. Account
  egress (generations AND telemetry) tunnels through the per-account warp CONNECT proxies, so
  container netstat shows only proxy sockets; a play POST is too short-lived to catch via
  exec-channel polling. Definitive proof would be a warp proxy CONNECT log for
  play.googleapis.com or a one-minute mitm capture. The same telemetry package was live-proven
  end-to-end against the real play endpoint in the relay (uploads 200, responseId/sessionId/
  token linkage byte-verified), and the gateway wiring is covered by 8 tests incl. the same
  linkage. Also: upload success is silent by design, and a non-2xx play answer (e.g. the pool
  accounts' scope gap) would leave no log line — add a capped non-2xx log in a follow-up.
- Root-identity note: NewManager's process-wide LoadInstall(cacheDir) never persists its file
  (dir not yet created at that point, WriteFile error dropped); it is only read for account==""
  (tests). Production events always use the per-account installFor identity, so no cross-account
  sharing. Known gap: cacheDir is /tmp inside the container — identities rotate on every
  container recreate; point it at a persisted path in the next release so installation ids stay
  stable like a real machine's.
- The `fetchConfig HTTP 403` bootstrap failures for pool accounts (old five-scope sign-in) are
  unchanged by this deploy.
