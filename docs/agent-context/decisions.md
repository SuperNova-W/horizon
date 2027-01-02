# Horizon Fall 2026 pilot: decisions

**Latest overrides:** read [`autonomous-delivery.md`](autonomous-delivery.md) first. Public reads,
spreadsheet authority, revised delivery scope, approved missing-data policies and the no-hosting
instruction supersede conflicting historical decisions below.

Decided by Yash on 2026-11-08 while the specs were rewritten, plus later decisions as dated. The
specs in `../../features/README.md` implement all of this; this page explains the why.

## Ranking (Track 4)

- Ranked roles: engineers (compared with engineers on the same project) and tech leads (compared
  with all tech leads in the club). PMs, designers and project leads are not ranked yet.
- Scores are deterministic. Per metric, a percentile inside the comparison group; buckets are
  share-weighted means of their metric percentiles; buckets combine by bucket weight into a 0 to
  100 score. Claude only writes explanations; it never produces or changes a score.
- Normalization (T4.5): average-rank percentile p = 100·(r−1)/(n−1) inside the group, flipped for
  lower-is-better metrics, NULL when n = 1. coverage = Σ weight × bucket coverage. Competition
  ranks with a 1e-9 tie tolerance. The T4.5 worked example (A 91.25, B 61.67, C 30.33, D 6.70) is
  the unit-test fixture.
- Weights (from the Horizon Weights Draft "at a glance" table):
  - Engineer: code ownership 30, delivery 20, consistency 15, review and collaboration 15, peer
    ratings 10, club engagement 10.
  - Tech lead: team delivery 30, review and unblocking 25, leadership ratings 25, team
    consistency 10, own code 5, club engagement 5.
- Dropped for now: event attendance (future feature) and weekly-report regularity (no weekly
  reports exist). Their shares were redistributed inside each bucket.
- Tenure = number of distinct project-team seasons, archived teams included.
- On-time rate = matched PRs merged before the SOW task's due date (not Gitea issues or
  milestones).
- Publish a score only if at least 60% of its weight has data. Minimum group size 2. Missing data
  is never a zero; it is NULL with a reason and lowers coverage.
- Every weekly run writes a provisional ranking; the exec board finalizes one at semester end.
- Rankings are visible to the exec board only (`ExecutiveBoardMembers` group in Authentik).

## Source data (Tracks 1 and 2)

- T1.3: commits are linked to members with facts from Gitea only: club email, who pushed the
  commits, who opened the pull request. No manual aliases and no name matching (Yash, 2027-01-01).
  See [`docs/commit-authors.md`](../commit-authors.md).
- T2.5: `blame_commit_summary`, with line-level `blame_records` kept only for each repository's
  latest run (the line table would otherwise outgrow Supabase's storage within the semester).
- T2.6: default-branch commit history (`git_commits`, `git_commit_coauthors`) and the
  `member_commit_activity` view, which also counts PR-branch commits so squash merges don't hide
  work.
- Consistency metrics and Track 5's active contributors read commit history, never blame. T4.2
  and T5.7 never read `blame_records`.
- Deferred: `.git-blame-ignore-revs` support and PR changed-file lists.

## Survey (Track 3)

- Monthly, anonymous to the person rated, 1 to 3 scale with N/A (N/A is never a low score).
- Engineers rate their tech lead and project lead (four lead questions); the project lead rates
  tech leads (no guidance question); tech leads rate their engineers (four engineer questions);
  engineers do not rate each other.
- Stored in People Portal (Mongo) and exported to Supabase through the service API.

## SOW (Tracks 5 and 6)

- One SOW per project per semester, uploaded in People Portal at the start of the semester (S3 +
  Mongo).
- Claude breaks it into dated tasks and matches PRs to tasks; owners come from PR authors.
- The project page shows a vertical SOW progress timeline on the right, visible to the project's
  members and the exec board. Leads can correct a task's status (T6.7).

## Platform

- Data lives in Supabase Postgres. Schemas: `horizon_gt_features` (sources and features),
  `horizon_ranking` and `horizon_projects` (calculation), `horizon_api` (published read models;
  the only schema the API reads), `horizon_access` (audit log, T7.1).
- Each weekly run publishes atomically: read models plus a pointer row in
  `horizon_api.publications`, in one transaction.
- LLM: Anthropic Claude API only.
- People Portal owns role mapping (role titles to engineer, tech lead and so on) and exposes it to
  Horizon through a service-token API (T3.1).
- Weekly schedule (T7.3): Sunday 23:59 America/New_York; sources, then per-repository blame runs,
  then projects, then ranking.
- API (T6.2): `/api/v1`, `season=FALL-2026`, `run=current|final|<id>`, `{data, meta, page}`
  envelope, ETag, and 404 rather than 403 for projects a user can't see.

## Later decisions

- 2026-11-13: when fixing bugs found while testing teammates' code, it is fine for the code to
  drift from the spec if that is the better fix. Record each deliberate drift in
  `review-notes.md`.
- 2026-11-14: use the shared staging environment (`staging.md`) for end-to-end tests of People
  Portal changes before they reach master.

## Still open

See "Open questions for Yash" in `status.md`: the T5.1 health rubric, missing delivery data as 0
or NULL, real zeros for members with no surviving code, delivery bias from merged-PR-only owners,
production hosting, and the placeholder semester dates (2026-08-31 to 2026-12-11).
