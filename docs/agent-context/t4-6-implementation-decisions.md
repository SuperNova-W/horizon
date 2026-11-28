# T4.6 implementation decisions — 2026-11-15

Root's `expanded-scope-2026-11-14/t4-6-next-review-guide.md` is the binding contract.
The feature reuses T4.5 `member_scores`, `publish_ranking`, the private JSONB explanation
column, the existing Anthropic factory and `public_explanation` allowlist.

- The provider input is a strict JSON object containing role, comparison-group label and
  size, status, overall score and coverage, rubric bucket labels/weights/scores, and metric
  labels/units/raw values/percentiles/missing reasons. It contains no identity, metric key,
  source evidence, answer, contact, respondent, or arbitrary nested JSON. Sorted compact
  UTF-8 JSON supplies `input_sha256`.
- Cache compatibility requires the exact input hash, `explain-v1`, and the configured
  requested model. The private result keeps the provider's actual response model separately
  from the requested model and preserves the first `generated_at` when a validated cached
  result is copied. Deterministic fallback results are cached under the same rules.
- The structured response accepts only a non-empty summary up to 120 words, exactly the
  current role's bucket keys with non-empty notes up to 40 words, and at most 32 non-empty
  data gaps up to 40 words each. Unknown fields, malformed output and provider errors share
  the two-attempt limit; a second failure uses the deterministic numeric restatement. The
  existing SDK factory has retries disabled. Requests run with four workers; one retry waits
  one second, or a valid `Retry-After` capped at two seconds. No actual API call is used in
  tests.
- Explanation writes update only `member_scores.explanation`. Scoring fields remain owned by
  T4.5. Published/final runs validate their complete stored explanation set and return
  accurate replay counts without writing. The public document still receives only summary,
  gaps, model/generated and approved per-bucket notes from the existing adapter.
- The group-23 `member_explanations` asset sits after scores and before publishing. It keeps
  the existing direct score-to-publisher edge and adds the requested explanation-to-publish
  edge. Empty score sets complete with zero rows and zero provider calls.
- Finalization uses a per-semester transaction lock and requires a published run, matching
  immutable ranking ledger, and matching leaderboard/detail identities. It changes only the
  target run's final metadata, the old run's `is_final` on `--replace`, and the single
  `ranking_final` pointer. Same-target retries preserve the original actor/time. Ranking
  publication timestamps, documents, ledger rows, weekly current pointer, and replaced-run
  provenance remain unchanged. Every path reads the immutable semester scope without a row
  lock, takes the semester advisory lock, and only then locks/revalidates candidate rows so
  retries and replacements share one lock order.
- Numeric explanation inputs accept integer, float, and database `Decimal` values, normalize
  them to floats, and reject booleans or string coercion before provider work or explanation
  writes. The deterministic fallback shortens only the prose reference to long comparison
  labels; the canonical input and hash keep the full original label.
- Both the blocking explanation integrity check and the publisher call the same canonical
  member-input builder. The publisher rebuilds and verifies every explanation hash and exact
  role bucket set inside its publication transaction before writing serving rows, the immutable
  ledger, or pointer. A direct publisher subset therefore retains this guard even when its
  upstream check is not selected.
- `compare` aligns rows by full Authentik user PK and project PK. NULL scores/ranks remain
  unavailable; added and removed identities are explicit. CSV uses `csv.writer` with formula
  guarding; Markdown escapes table-sensitive text. Output names default to a concrete
  current-directory prefix using the first eight UUID characters, and existing files are
  never overwritten.
- The local `add-note` command records an explicit reviewer PK and requires a published run
  plus an existing member/project context in that run. It validates bounded comments and an
  optional JSON object before inserting into the existing private `calibration_notes` table.
  It adds no API role, authorization system, or website writer.

No T6.7 UI/API changes, scoring changes, public generated timestamp, new final ledger, or
serving-document copy are part of this implementation.
