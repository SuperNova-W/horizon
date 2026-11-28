# Horizon: start here (for any coding agent or new contributor)

Horizon is the AppDev club's internal tool. Since 2026-11-28 it lives in its own private repository
(`SuperNova-W/horizon`), extracted with full history from `horizon/` in the TechOps monorepo. It ranks engineers and tech leads
with deterministic math, and tracks each project against its Statement of Work (SOW). Yash
Ponnaganti (GitHub `SuperNova-W`) leads it. Ian Coutinho (GitHub `IanCou`) maintains the repo and
merges PRs.

Everything a new agent needs is written down in this repo. Nothing important lives only in a chat
history or a private tool. Read in this order:

Start with [`docs/agent-context/autonomous-delivery.md`](docs/agent-context/autonomous-delivery.md)
for Yash's latest 2026-11-14 overrides: public reads, live spreadsheet authority, deferred aliases,
skipped T7.D/hosting and the explicitly open complete-pipeline gate. These supersede conflicting
older statements below and in the existing context/spec mirror.

1. [`docs/agent-context/status.md`](docs/agent-context/status.md): what is merged, what is open,
   what is waiting on whom, and the next actions. **Read this first.**
2. [`features/README.md`](features/README.md): all 41 feature specs (T1.1 to T7.D). This is the
   source of truth for what to build. Each spec ends with a "Done when" list.
3. [`docs/agent-context/workflow.md`](docs/agent-context/workflow.md): how to branch, test,
   commit, open PRs and get them merged here (branch rules, CI, authorship rule).
4. [`docs/agent-context/tracker.md`](docs/agent-context/tracker.md): the Google Sheet tracker
   ("Horizon PR Ladder"): structure, a snapshot of every feature's status and dates, and how the
   spec text in the sheet is kept in sync with `features/README.md`.
5. [`docs/agent-context/decisions.md`](docs/agent-context/decisions.md): product decisions and
   the questions still open.
6. [`docs/agent-context/team.md`](docs/agent-context/team.md): who owns what, GitHub handles,
   meeting cadence, how to write messages to the team.
7. [`docs/agent-context/review-notes.md`](docs/agent-context/review-notes.md): findings from
   testing teammates' PRs (bugs found, what was fixed, what is still outstanding).
8. [`docs/agent-context/staging.md`](docs/agent-context/staging.md): the shared staging
   environment for People Portal and how to test a branch on it.
9. [`docs/agent-context/session-log.md`](docs/agent-context/session-log.md): a dated log of
   the work done so far and why, so you don't redo or undo it.

Other Horizon docs: [`docs/blame-pipeline-plan.md`](docs/blame-pipeline-plan.md) (pipeline
architecture), `dev/local-debug/` (local Postgres and Dagster stack), `server/README.md` (API),
`webui/README.md` (web app).

## Hard rules

- **Never commit secrets.** Not in code, docs, fixtures or PR text. New settings go into
  `.env.example` with empty values.
- **Don't break production.** Horizon reads People Portal, Gitea and Authentik, which stay in
  TechOps; changes there still go through TechOps PRs. Test first (see `workflow.md`).
- **Commits are authored by the human who owns the work** (Yash for his tracks). Do not add
  `Co-Authored-By:` lines for an AI, AI session links, or "generated with" footers to commits or
  PR descriptions. This is Yash's standing rule.
- **Schema changes are additive only.** Use `CREATE ... IF NOT EXISTS` / `ADD COLUMN IF NOT
  EXISTS`; never drop or rename objects that the live Supabase database already has.
- **The specs win.** If code and `features/README.md` disagree, fix one of them on purpose and say
  which in the PR. Deliberate deviations already made are listed in `review-notes.md`.

## Keeping this context current

When you finish a piece of work, update `docs/agent-context/status.md` (and the session log if it
was a decision or something surprising) in the same PR. Keep dates absolute (for example
2026-11-14), not relative.
