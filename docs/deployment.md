# Vercel and Render deployment

Requested hosting: Vercel **Hobby** for the frontend and a Render **Free** web service for the API.
Use the provider subdomains. Keep the existing Supabase database; this configuration creates no
Render database, paid worker, persistent disk, custom domain or paid preview service.

## Render API

`render.yaml` declares exactly one `plan: free` Python web service. Its repository root must stay
at the top level: `server/requirements.txt` installs `-e ..`, and the API imports shared `pipeline`
modules. The build command enters `server/` before installing the requirements. `.python-version`
selects the newest available Python 3.11 patch.

The API starts with:

```sh
python -m uvicorn app.main:app --app-dir server --host 0.0.0.0 --port "$PORT"
```

Set `HORIZON_API_DATABASE_URL` in Render to a working Horizon Supabase connection. Database
credentials stay on the backend. API requests read published `horizon_api` data under the existing
read-only transaction and `anon` role. The API does not run schema migrations or pipeline jobs.

Health checks use `/`, which checks the API process. Verify `/api/v1/semesters` separately to
confirm database access; a successful process health check alone does not verify data availability.
Published LLM findings and explanations are read from PostgreSQL without requiring a model key.

## Vercel frontend

Import the GitHub repository into a Hobby project with **Root Directory `webui`**, Node **22.x**,
and the build/output settings in `webui/vercel.json`. Production builds explicitly exclude demo
fixtures. The SPA rewrite supports direct navigation to project and member pages.

The API rewrite is configured **before** the SPA rewrite, using the actual Render service URL:

```json
{ "source": "/api/:path*", "destination": "https://horizon-api-utf6.onrender.com/api/:path*" }
```

This is a Vercel server-side proxy. Browser requests remain same-origin, matching the existing
transport and avoiding a browser CORS change. No database URL or service token belongs in a
`VITE_` environment variable. Rewrite caching is disabled so publication selection and ETag
validation continue to reach the API.

## Free hosting verification

- Confirm Vercel shows **Hobby**, with no Pro trial or paid add-on.
- Confirm Render shows **Free** for this service. Inspect the workspace's billing and build
  spending settings before deployment: Render can bill bandwidth/build overages when a payment
  method exists. Do not enable billable overages for this deployment.
- Render Free sleeps after 15 minutes without inbound traffic and can take roughly a minute to
  wake. Do not add a paid always-on instance or a synthetic keep-alive schedule.
- Recheck the actual frontend URL, direct SPA routes, the proxied API and its published data.

Provider references: [Vercel Hobby](https://vercel.com/docs/plans/hobby),
[Render Free](https://render.com/docs/free),
[Vercel external rewrites](https://vercel.com/docs/routing/rewrites#rewrites-to-external-origins).

Status on 2026-12-03: The frontend is live at https://horizon-livid-gamma.vercel.app on
Vercel's RoadLens Hobby scope, with Vite and root directory `webui`. Render service `horizon-api`
(`srv-dc91q3e8bjmc73fk99o0`) is live at https://horizon-api-utf6.onrender.com on Free in Ohio.
The Render workspace is Hobby with no card on file. Both use main commit
`63c68f9682ef201cb65bc3f7acff100bc8ef7601` from merged PR #2.

The user resumed the existing Horizon Supabase Free project. After explicit user approval, its
connection from local `.env` was saved as `HORIZON_API_DATABASE_URL` in Render through Brave.
Environment deploy `dep-dc92ifvavr4c73brbk0g` succeeded at approximately 21:46 New York time.
Supabase reported restoration complete and Healthy; the original connection works again.
A read-only connection under `anon` confirmed Fall 2026 project and ranking publications.
Vercel-proxied semesters, portfolio, projects and ranking-run endpoints all returned HTTP 200.
Brave showed eight dashboard projects, 42 open PRs and populated member ranking tables.

The project snapshot is from November 15; the ranking snapshot is from November 21 (published
November 20 New York time). Missing activity fields and weekly changes still require a new
pipeline publication. The app correctly marks existing publications stale. No database migration
or pipeline materialization was started by this hosting repair. Both temporary local PostgreSQL
test clusters were stopped and removed.
