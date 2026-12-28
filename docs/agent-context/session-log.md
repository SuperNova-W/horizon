# Work log

What was done, in order, and why. Newest last. Add to it when you make a decision or hit
something surprising.

## 2026-12-05: pool source health and write guards

- Added a distinct unhealthy-upstream preflight result and fail-fast source checks. Authentik health
  endpoint failures, source connection failures and protection aborts skip before source work;
  401/403 and configuration errors remain ordinary failures. Mid-pool protection aborts print a
  stop line and remain nonzero.
- Routed Gitea shared pagination through `safe_http`; the existing source/storage design stages
  complete inputs before its one-transaction asset writer. Project/SOW deletion decisions depend
  on completed successful listings or exports, and repository run completion stays last.
- GitHub Actions turns only pool exit 78 into a successful job output `skipped=true`, which prevents
  the downstream signals job from running. No real source service or database was contacted.
- Fakes-only checks: full suite 692 passed / 70 skipped; Ruff and workflow YAML parsing passed.

## 2026-11-08: specs rewrite

- All 41 feature specs (T1.1 to T7.D) were rewritten with Yash so each can be handed to an
  engineer or a coding agent as-is: exact formulas, worked examples used as test fixtures, table
  definitions, "Done when" lists. T1.3, T2.5 and T2.6 were added; a signal reference card was
  added to T4.1.
- The specs went into the sheet's Scope column (see `tracker.md`) and into a 4-commit patch for
  `horizon/features/README.md`. That patch was never applied, so master kept an older README
  until this context PR replaced it with the current text.
- Schedule tightened to 2 features per person between the Monday/Friday meetings.
- Team update and personal messages drafted for the Nov 9 meeting (Yash sends them himself).

## 2026-11-12: landing the Horizon branch on master

- Diffed the long-running `horizon` branch against master and checked for production risk. The
  Horizon code is separate from People Portal, but the branch also touched shared config, so it
  was landed carefully.
- A direct push to master was rejected (PRs are required), and one 22,000-line PR was not
  reviewable, so the branch was replayed as 8 segmented commits and opened as stacked PRs #126 to
  #133, each tested before opening. Ian squash-merged all 8 on 2026-11-12. #125 (the unsplit
  attempt) was closed.
- Side effect: squash merges deleted the stacked base branches, which auto-closed Michael's T4.1
  PR #135. It must be rebased onto master and re-opened (see `status.md`).
- Thank-you messages to each teammate were drafted, personalized to what each had shipped.

## 2026-11-13: testing teammates' code

- Checked access: Yash has write access, can approve others' PRs, cannot approve his own; Ian
  approves his. See `workflow.md`.
- Michael's T4.1 was tested in a container; it works on top of T1.1 data. One bug found (tech
  lead counted twice in the club-wide group). It could not be merged because the PR had closed.
- Taran's API and web UI were tested against a local Postgres with Track 4 shaped data. Several
  integration bugs were found and fixed (Yash: "fine if it drifts from the specifications"). The
  result is PR #140, merged 2026-11-14. Details in `review-notes.md`.

## 2026-11-13 to 14: T1.1 and T7.1 built

- T1.1 (project roster and Gitea PR source tables) and T7.1 (access control) were overdue against
  the sheet, so they were built immediately and tested (45 and 65 tests). Both are committed as
  Yash but not pushed: the agent sandbox cannot push to GitHub, so they were handed over as git
  bundles. See `status.md` for the push and rebase steps.
- Two open decisions that came out of this work were handled next. One involved a change to the
  Supabase `public` schema; whether that change has been applied to the live database is still
  unconfirmed (ask Yash).

## 2026-11-14: staging and Arshia's #134

- Ian's staging environment was set up for use (Yash confirmed SSH access). Its details are kept
  out of this public repo; the procedures are in `staging.md`.
- A local dev stack for People Portal + Slack was started and then put on hold by Yash.
- #134 (T5.2 SOW upload) was deployed to staging from a temporary branch and tested end to end
  with a real PDF upload, S3 check, delete and service-token checks. An Authentik recovery link
  (10 minutes) was used to get admin access to staging's Authentik. Yash approved #134. It is not
  merged yet (CI approval, prettier fix, S3 delete error handling).
- Staging still runs the #134 build; rollback steps are in `status.md`.
- This context (the `docs/agent-context/` folder, `horizon/AGENTS.md`, and the current specs in
  `features/README.md`) was written into the repo so any agent, not only the one that did the
  work, can pick it up.

## 2026-11-14: T6.3 project API reconciliation

- Reconciled Taran's existing project handlers to the shared async API database/cache and used
  the actual T5.4 `feature_store_schema` asset in the guarded local API fixture. The API reads the
  real pending projection, keeps the correction live outside the immutable payload cache, and
  includes it in conditional ETags.
- Root-approved project semantics and the T6.3 test evidence are recorded in
  `docs/agent-context/T6.3-handoff.md`. The API suite passes with 58 tests and no skips; only the
  future actual T5.8 publisher-row integration gate remains.

## 2026-11-15: T6.8 shortlist acceptance

- Added missing event shortlist on the existing public rankings/API seams, preserving teammate history and components.
- One context per canonical person; filter/page changes retain visible selected contexts, season/publication changes clear them, context replacement is explicit. No persisted selections or contact details.
- Explicit UUID survives omitted-season default; invalid numeric minima visibly block candidate reads and export. CSV uses original published scores/ranks/date and six columns with formula neutralization.
- Master/Sol each verified75 API and197 UI tests plus all required gates; original native desktop/mobile/download evidence and actual retained ranking-publisher read passed. Feature acceptance does not close complete weekly/generated-type/live-schema gates.
## 2026-12-04: Authentik scheduled roster and database SOW imports

- The scheduled pipeline now accepts `peopleportal` and `authentik`; GitHub Actions defaults to
  the repository variable value or `authentik`. Preflight labels and checks the chosen export
  source, and does not invoke People Portal in Authentik mode.
- Added private additive `horizon_projects.sow_files` storage and `scripts/upload_sows.py`. The
  Authentik resource reads that table when no local `HORIZON_SOW_DIR` override is configured;
  missing/unreadable/empty-season SOW sources raise `SowSourceUnavailable`.
- Focused tests: 42 passed. Full non-DB suite: 633 passed, 66 skipped. DB integration tests were
  skipped because `TEST_POSTGRES_URL` was unset. No live database operation or upload was run.
