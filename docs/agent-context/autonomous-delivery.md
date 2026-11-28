# Binding delivery decisions — 2026-11-14

## Latest user clarification: reuse everyone's Horizon work

The user explicitly added: “Use everyone's existing code and features already part of horizon, including arshia's existing SOW upload feature. Do the rest of the project.” Reuse merged features, supplied bundles and existing implementations as the base, including Arshia's PR134 SOW upload, Michael's PR135 ranking setup and Taran's frontend/backend. Complete the missing features and end-to-end integration. Limit changes to reused features to necessary integration/contract/behavior fixes; do not redesign or recreate completed functionality. Preserve peer history and use existing components/infrastructure.

## Latest user instruction: reuse Taran's code

The user explicitly reiterated: “Use Taran's existing frontend and backend code. Dont redo any work that was already part of the repo.” Keep the existing Horizon frontend/backend as the base. Extend existing components, routes, providers, transport, query hooks and FastAPI lifecycle/database seams; implement only missing features and necessary contract/bug fixes. Audit and consolidate duplicate interfaces/adapters instead of creating parallel stacks or redesigning completed work. Previously approved public-access removals and all other session exclusions remain in force. The Track6 reuse audit must map changes to the existing source before further frontend/backend work.

## Scope correction from Yash — 2026-11-14

Yash clarified that completion means the entire active Horizon feature ladder, not only the five features delivered previously. All remaining active Tracks3–6 features are now authorized, including local integration and fixes to reused peer work. Reuse merged code, supplied bundles and existing PR implementations; do not duplicate or overwrite remote work. The prior exclusion of teammate features is superseded. The previous delivery remains a verified dependency baseline at641d8fa.

The goal now includes actual survey/SOW ingestion, project calculations, rankings, publication, APIs and web flows, with a complete local end-to-end pipeline through real implementations. Boundary fixtures/stubbed APIs remain allowed; fake computed-stage outputs or no-op publishers do not count. The real implemented-code integration gate must close when those implementations pass, rather than remain open merely because they were formerly outside scope. Hosting remains excluded, so a local complete pipeline does not claim a hosted live app.

Dagster must read sequentially LEFT TO RIGHT. Use horizontal orientation and real declared stage dependencies; preserve valid concurrency inside a stage and never invent dependencies solely to draw arrows. The final full graph must connect real source ingestion through project/ranking publication.

Prior exclusions still apply: defer T1.3 identity aliases/edges, skip T7.D and removedT7.1, holdT6.7, and do no hosting/container packaging/deployment. Continue without questions. No pushes, PR creation, merges, tracker writes or teammate messages. Local synthetic sources only; stub Claude/Slack; additive live Supabase schema changes through the schema asset only. Preserve secrets, raw respondent attribution and existing live rows. New agent commits use Yash's required authorship; preserve reused peers' original history rather than rewriting their remote branches.

These are Yash's latest instructions and supersede conflicting earlier context and specifications.

- The live Horizon PR Ladder spreadsheet is authoritative. The older `features/README.md` still contains superseded access language; use the sheet's current Scope cells. Do not edit the sheet or its Done checkboxes.
- Horizon's published read experience is public. No sign-in, executive-only rankings, per-project read gates or audit log. T7.1 is cancelled; do not revive `access.sql` or create new login roles. Public reads never expose survey respondent attribution, private contacts or credentials.
- T6.7 corrections remains on hold. T6.8 returns no email addresses. People Portal retains its own authentication and Horizon service-token source API.
- Track 6 must reuse Taran's latest existing work. PR123 at reviewed head32f424f contains the T6.1–T6.6 pages/API plus shared styling, motion, lazy loading, caching and previews. Preserve its authorship and components, repair public-access/exact-publication integration, and implement missing T6.8/T6.9. Do not rebuild those existing pages. Recheck upstream before final handoff; retain the held T6.7 exclusion.
- Current delivery scope is all 37 active rows across the 41-feature ladder, including the complete survey, project, ranking, publication and web experience. Reuse all existing teammate implementations and fill the actual gaps. T1.3 is deferred, T6.7 is held, T7.1 is removed and T7.D is skipped. Hosting remains excluded.
- Do no hosting, production app deployment or container/hosting packaging. Existing disposable local Docker database tests remain the verification environment. T7.3's scheduling and readable shared asset graph remain in scope; its hosting/container acceptance items are excluded.
- Complete the real source-to-project-to-ranking-to-publication pipeline and close its gate only after independent verification of every active feature and the full local weekly flow. Exact contract fixtures can verify interfaces but never substitute for actual scoring or publishers.
- Missing delivery evidence is NULL. A member with resolved Git activity but no surviving eligible code has real zero code metrics. Future SOW ingestion should retain assignees so unfinished tasks can have owners.
- The project-health rubric project-health-v1 is approved. Implement its deterministic scoring and published read models in T5.8 using that reference; LLMs never produce scores.
- Keep semester dates configurable; the current fall defaults remain 2026-08-31 through 2026-12-11 until separately revised.
- Necessary additive live Supabase changes are authorized. Apply schema only through `feature_store_schema`, preserve existing data, and keep raw source/calculation data private. No live deletion, pruning, dropping, renaming or VACUUM is authorized. Existing legacy Horizon tables in `public` are preserved; new feature contracts use the schemas specified in the spreadsheet.
- No further questions. Infer remaining implementation details and record material assumptions, spec differences and remaining dependencies in the final handoff.
- Deliver verified feature bundles and PR descriptions. Do not push, open PRs, merge, edit the tracker or message teammates. Use the required Sol track reviewers and Luna feature implementers, with independent Master verification.

The existing paused Supabase Horizon project was resumed during this work. Database connectivity was verified; this is separate from schema application and does not certify that project/ranking publications exist. Record each subsequently applied schema change with its time and exact source revision.
