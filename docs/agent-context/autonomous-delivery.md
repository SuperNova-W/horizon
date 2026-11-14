# Binding delivery decisions — 2026-11-14

These are Yash's latest instructions and supersede conflicting earlier context and specifications.

- The live Horizon PR Ladder spreadsheet is authoritative. The older `features/README.md` still contains superseded access language; use the sheet's current Scope cells. Do not edit the sheet or its Done checkboxes.
- Horizon's published read experience is public. No sign-in, executive-only rankings, per-project read gates or audit log. T7.1 is cancelled; do not revive `access.sql` or create new login roles. Public reads never expose survey respondent attribution, private contacts or credentials.
- T6.7 corrections remains on hold. T6.8 returns no email addresses. People Portal retains its own authentication and Horizon service-token source API.
- Current delivery scope is T1.1, T2.5, T2.6, T7.2 and the non-hosting orchestration portion of T7.3. Reuse the existing T1.1 and open-access work. T1.3 manual aliases/identity edge cases are deferred. T7.D is skipped. Teammates' feature implementations remain outside this scope.
- Do no hosting, production app deployment or container/hosting packaging. Existing disposable local Docker database tests remain the verification environment. T7.3's scheduling and readable shared asset graph remain in scope; its hosting/container acceptance items are excluded.
- The real complete-pipeline acceptance gate stays open until missing project/ranking/survey implementations land. Exact contract fixtures can verify interfaces but never constitute production project/ranking publishers or real scoring.
- Missing delivery evidence is NULL. A member with resolved Git activity but no surviving eligible code has real zero code metrics. Future SOW ingestion should retain assignees so unfinished tasks can have owners.
- The project-health rubric is approved. Treat the current proposal as an approved dependency reference; health scoring itself is not part of this delivery scope.
- Keep semester dates configurable; the current fall defaults remain 2026-08-31 through 2026-12-11 until separately revised.
- Necessary additive live Supabase changes are authorized. Apply schema only through `feature_store_schema`, preserve existing data, and keep raw source/calculation data private. No live deletion, pruning, dropping, renaming or VACUUM is authorized. Existing legacy Horizon tables in `public` are preserved; new feature contracts use the schemas specified in the spreadsheet.
- No further questions. Infer remaining implementation details and record material assumptions, spec differences and remaining dependencies in the final handoff.
- Deliver verified feature bundles and PR descriptions. Do not push, open PRs, merge, edit the tracker or message teammates. Use the required Sol track reviewers and Luna feature implementers, with independent Master verification.

The existing paused Supabase Horizon project was resumed during this work. Database connectivity was verified; this is separate from schema application and does not certify that project/ranking publications exist. Record each subsequently applied schema change with its time and exact source revision.
