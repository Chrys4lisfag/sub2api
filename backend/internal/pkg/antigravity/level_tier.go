package antigravity

import (
	"strings"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// Level-tier families are the model lines real agy.exe 1.5.18 exposes as
// exact per-effort wire IDs whose requests carry
// generationConfig.thinkingConfig.thinkingLevel instead of a numeric budget.
//
// Evidence (hash-bound MITM captures of agy.exe 1.5.18, sha256 a3c1da45…3221d,
// 2026-11-28, one agent request per ID, cross-checked against the provider's
// fetchAvailableModels catalog):
//
//	family             tiers                    maxOutputTokens  thinkingLevel on the wire
//	gemini-4-neon      low medium high xhigh    262144           "LOW" "MEDIUM" "HIGH" 100
//	gemini-4-hydrogen  low medium high xhigh    262144           "LOW" "MEDIUM" "HIGH" 100
//	gemini-4-carbon    low medium high          262144           "LOW" "MEDIUM" "HIGH"
//	gemini-4-argon     low medium high           65536           "LOW" "MEDIUM" "HIGH"
//	claude-opus-5-5    low medium high          128000           "LOW" "MEDIUM" "HIGH"
//	claude-sonnet-5-5  low medium high          128000           "LOW" "MEDIUM" "HIGH"
//
// xhigh is sent as the NUMBER 100, not a string. Every captured request also
// carried includeThoughts:true and no toolConfig.
//
// Only the suffixed IDs exist upstream: a live probe of the bare family name
// ("gemini-4-neon", "claude-opus-5-5") returns 404. The bare names are
// therefore sub2api virtual picker aliases, resolved locally to one exact
// tier and never sent upstream.
type levelTierFamily struct {
	base            string
	hasXHigh        bool
	maxOutputTokens int
}

var levelTierFamilies = []levelTierFamily{
	{base: "gemini-4-neon", hasXHigh: true, maxOutputTokens: 262144},
	{base: "gemini-4-hydrogen", hasXHigh: true, maxOutputTokens: 262144},
	{base: "gemini-4-carbon", maxOutputTokens: 262144},
	{base: "gemini-4-argon", maxOutputTokens: 65536},
	{base: "claude-opus-5-5", maxOutputTokens: 128000},
	{base: "claude-sonnet-5-5", maxOutputTokens: 128000},
}

const (
	levelTierLow    = "low"
	levelTierMedium = "medium"
	levelTierHigh   = "high"
	levelTierXHigh  = "xhigh"
)

// levelTierXHighWireValue is the thinkingLevel real agy sends for an xhigh tier.
const levelTierXHighWireValue = 100

func normalizeModelID(name string) string {
	return strings.ToLower(strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(name), "models/")))
}

// splitLevelTier decomposes an exact tier ID into its family and tier.
func splitLevelTier(model string) (levelTierFamily, string, bool) {
	normalized := normalizeModelID(model)
	for _, family := range levelTierFamilies {
		rest, found := strings.CutPrefix(normalized, family.base+"-")
		if !found {
			continue
		}
		switch rest {
		case levelTierLow, levelTierMedium, levelTierHigh:
			return family, rest, true
		case levelTierXHigh:
			if family.hasXHigh {
				return family, rest, true
			}
		}
		return levelTierFamily{}, "", false
	}
	return levelTierFamily{}, "", false
}

func levelTierFamilyForAlias(publicName string) (levelTierFamily, bool) {
	normalized := normalizeModelID(publicName)
	for _, family := range levelTierFamilies {
		if normalized == family.base {
			return family, true
		}
	}
	return levelTierFamily{}, false
}

// IsLevelTierModel reports whether model is an exact level-tier wire ID.
func IsLevelTierModel(model string) bool {
	_, _, ok := splitLevelTier(model)
	return ok
}

// IsLevelTierVirtualAlias reports whether publicName is a bare family name
// that must be resolved to an exact tier before dispatch.
func IsLevelTierVirtualAlias(publicName string) bool {
	_, ok := levelTierFamilyForAlias(publicName)
	return ok
}

// LevelTierThinkingLevel returns the thinkingLevel real agy sends for an exact
// tier ID: "LOW", "MEDIUM", "HIGH", or the number 100 for xhigh.
func LevelTierThinkingLevel(model string) (any, bool) {
	_, tier, ok := splitLevelTier(model)
	if !ok {
		return nil, false
	}
	if tier == levelTierXHigh {
		return levelTierXHighWireValue, true
	}
	return strings.ToUpper(tier), true
}

// LevelTierMaxOutputTokens returns the generationConfig.maxOutputTokens real
// agy sends for the family of an exact tier ID or a virtual alias.
func LevelTierMaxOutputTokens(model string) (int, bool) {
	if family, _, ok := splitLevelTier(model); ok {
		return family.maxOutputTokens, true
	}
	if family, ok := levelTierFamilyForAlias(model); ok {
		return family.maxOutputTokens, true
	}
	return 0, false
}

// ResolveLevelTierAlias maps a virtual alias plus a caller effort level onto
// one exact tier ID. Unknown and absent levels select medium; xhigh selects
// high for families without an xhigh tier. Non-alias names are returned
// unchanged.
func ResolveLevelTierAlias(publicName, level string) string {
	family, ok := levelTierFamilyForAlias(publicName)
	if !ok {
		return publicName
	}
	tier := levelTierMedium
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "minimal", levelTierLow:
		tier = levelTierLow
	case levelTierHigh:
		tier = levelTierHigh
	case levelTierXHigh, "max", "100":
		tier = levelTierHigh
		if family.hasXHigh {
			tier = levelTierXHigh
		}
	}
	return family.base + "-" + tier
}

// LowerLevelTierOnce returns the next lower exact tier of the same family
// (xhigh → high → medium → low). Used by the semantic-empty retry policy, whose
// only proven mitigation is lowering thinking. Aliases, the low tier and
// non-level-tier names are not lowerable.
func LowerLevelTierOnce(model string) (string, bool) {
	family, tier, ok := splitLevelTier(model)
	if !ok {
		return model, false
	}
	switch tier {
	case levelTierXHigh:
		return family.base + "-" + levelTierHigh, true
	case levelTierHigh:
		return family.base + "-" + levelTierMedium, true
	case levelTierMedium:
		return family.base + "-" + levelTierLow, true
	}
	return model, false
}

// LevelTierPublicModelIDs lists every level-tier ID a caller may request: each
// family's virtual alias followed by its exact tiers.
func LevelTierPublicModelIDs() []string {
	ids := make([]string, 0, len(levelTierFamilies)*5)
	for _, family := range levelTierFamilies {
		ids = append(ids, family.base, family.base+"-"+levelTierLow, family.base+"-"+levelTierMedium, family.base+"-"+levelTierHigh)
		if family.hasXHigh {
			ids = append(ids, family.base+"-"+levelTierXHigh)
		}
	}
	return ids
}

var thinkingDirectiveKeys = []string{"thinkingLevel", "thinking_level", "thinkingBudget", "thinking_budget"}

var thinkingConfigBases = []string{
	"generationConfig.thinkingConfig",
	"config.thinkingConfig",
	"request.generationConfig.thinkingConfig",
	"request.config.thinkingConfig",
}

// NormalizeLevelTierBody rewrites the request's thinking directive to the exact
// shape real agy sends for wireModel: any caller level or budget is replaced by
// the tier's thinkingLevel and includeThoughts is set. Use it only where the
// tier — not the caller's literal directive — is authoritative: after a
// virtual alias has been resolved, or after the retry policy lowered a tier.
// Bodies for non-level-tier models are returned unchanged.
func NormalizeLevelTierBody(body []byte, wireModel string) []byte {
	level, ok := LevelTierThinkingLevel(wireModel)
	if !ok || len(body) == 0 || !gjson.ValidBytes(body) {
		return body
	}
	thinkingPath := geminiThinkingConfigPath(body)
	out := body
	for _, base := range thinkingConfigBases {
		for _, key := range thinkingDirectiveKeys {
			path := base + "." + key
			if !gjson.GetBytes(out, path).Exists() {
				continue
			}
			updated, err := sjson.DeleteBytes(out, path)
			if err != nil {
				return body
			}
			out = updated
		}
	}
	updated, err := sjson.SetBytes(out, thinkingPath+".thinkingLevel", level)
	if err != nil {
		return body
	}
	updated, err = sjson.SetBytes(updated, thinkingPath+".includeThoughts", true)
	if err != nil {
		return body
	}
	return updated
}
