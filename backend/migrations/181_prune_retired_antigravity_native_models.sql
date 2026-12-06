-- antigravity_native serves only the model families real agy.exe 1.5.25
-- offers (2026-12-06): gemini-4-neon, gemini-4-hydrogen, gemini-4-carbon,
-- claude-opus-5-5 and claude-sonnet-5-5, as bare aliases or per-effort tiers.
-- gemini-3.8-flash, gemini-4-argon, gpt-oss-120b and every older Gemini and
-- Claude ID answer 404 upstream on every account.
--
-- For antigravity_native accounts only, drop each stored model_mapping entry
-- (whitelist entries are identity mappings) whose target is not a current
-- model. Entries targeting a current model stay, whatever their key, so custom
-- aliases and redirects survive. An account left with an empty mapping uses
-- the platform defaults (all current models). Re-running changes nothing.
WITH current_models(id) AS (
    VALUES
        ('gemini-4-neon'), ('gemini-4-neon-low'), ('gemini-4-neon-medium'), ('gemini-4-neon-high'), ('gemini-4-neon-xhigh'),
        ('gemini-4-hydrogen'), ('gemini-4-hydrogen-low'), ('gemini-4-hydrogen-medium'), ('gemini-4-hydrogen-high'), ('gemini-4-hydrogen-xhigh'),
        ('gemini-4-carbon'), ('gemini-4-carbon-low'), ('gemini-4-carbon-medium'), ('gemini-4-carbon-high'),
        ('claude-opus-5-5'), ('claude-opus-5-5-low'), ('claude-opus-5-5-medium'), ('claude-opus-5-5-high'),
        ('claude-sonnet-5-5'), ('claude-sonnet-5-5-low'), ('claude-sonnet-5-5-medium'), ('claude-sonnet-5-5-high')
),
pruned AS (
    SELECT a.id,
           COALESCE(
               (SELECT jsonb_object_agg(e.key, e.value)
                FROM jsonb_each(a.credentials->'model_mapping') AS e(key, value)
                WHERE jsonb_typeof(e.value) = 'string'
                  AND (e.value #>> '{}') IN (SELECT id FROM current_models)),
               '{}'::jsonb
           ) AS mapping
    FROM accounts AS a
    WHERE a.platform = 'antigravity_native'
      AND a.deleted_at IS NULL
      AND jsonb_typeof(a.credentials->'model_mapping') = 'object'
)
UPDATE accounts AS a
SET credentials = jsonb_set(a.credentials, '{model_mapping}', pruned.mapping, false),
    updated_at = NOW()
FROM pruned
WHERE a.id = pruned.id
  AND pruned.mapping IS DISTINCT FROM (a.credentials->'model_mapping');
