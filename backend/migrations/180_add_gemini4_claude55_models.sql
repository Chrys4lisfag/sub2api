-- Gemini 4 and Claude 5.5 (real agy.exe 1.5.18, hash-bound captures 2026-11-28).
-- Bare family names are virtual picker aliases resolved to one exact tier
-- before provider dispatch. Existing per-account mappings win over these
-- defaults, so a custom mapping is never overridden.
WITH defaults(mapping) AS (
    VALUES ('{
        "gemini-4-neon": "gemini-4-neon",
        "gemini-4-neon-low": "gemini-4-neon-low",
        "gemini-4-neon-medium": "gemini-4-neon-medium",
        "gemini-4-neon-high": "gemini-4-neon-high",
        "gemini-4-neon-xhigh": "gemini-4-neon-xhigh",
        "gemini-4-hydrogen": "gemini-4-hydrogen",
        "gemini-4-hydrogen-low": "gemini-4-hydrogen-low",
        "gemini-4-hydrogen-medium": "gemini-4-hydrogen-medium",
        "gemini-4-hydrogen-high": "gemini-4-hydrogen-high",
        "gemini-4-hydrogen-xhigh": "gemini-4-hydrogen-xhigh",
        "gemini-4-carbon": "gemini-4-carbon",
        "gemini-4-carbon-low": "gemini-4-carbon-low",
        "gemini-4-carbon-medium": "gemini-4-carbon-medium",
        "gemini-4-carbon-high": "gemini-4-carbon-high",
        "gemini-4-argon": "gemini-4-argon",
        "gemini-4-argon-low": "gemini-4-argon-low",
        "gemini-4-argon-medium": "gemini-4-argon-medium",
        "gemini-4-argon-high": "gemini-4-argon-high",
        "claude-opus-5-5": "claude-opus-5-5",
        "claude-opus-5-5-low": "claude-opus-5-5-low",
        "claude-opus-5-5-medium": "claude-opus-5-5-medium",
        "claude-opus-5-5-high": "claude-opus-5-5-high",
        "claude-sonnet-5-5": "claude-sonnet-5-5",
        "claude-sonnet-5-5-low": "claude-sonnet-5-5-low",
        "claude-sonnet-5-5-medium": "claude-sonnet-5-5-medium",
        "claude-sonnet-5-5-high": "claude-sonnet-5-5-high"
    }'::jsonb)
)
UPDATE accounts AS a
SET credentials = jsonb_set(
        a.credentials,
        '{model_mapping}',
        defaults.mapping || (a.credentials->'model_mapping'),
        false
    ),
    updated_at = NOW()
FROM defaults
WHERE a.platform IN ('antigravity', 'antigravity_native')
  AND a.deleted_at IS NULL
  AND jsonb_typeof(a.credentials->'model_mapping') = 'object'
  AND a.credentials->'model_mapping' <> '{}'::jsonb;
