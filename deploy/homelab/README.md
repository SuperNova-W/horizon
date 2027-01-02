# Horizon on yash-server

Postgres, the read API and the nightly pipeline run here; the public website stays on Vercel
(https://horizon-livid-gamma.vercel.app), whose `/api/*` rewrite in `webui/vercel.json` points at
the API published with Tailscale Funnel: https://yash-server.tailb73983.ts.net:8443 → 127.0.0.1:8060.
(Port 443 on this host's Funnel belongs to another app.) Funnel config: `tailscale funnel status`;
turn off with `sudo tailscale funnel --https=8443 off`. A copy of the web UI also runs locally on
127.0.0.1:8061 for checks. Directory on the server: `~/apps/horizon`.

```
~/apps/horizon/
  compose.yml  api.Dockerfile  web.Dockerfile  nginx.conf  pipeline.Dockerfile  run-pipeline.sh  init-db.sh
  src/                      copy of the Horizon repo (build context)
  api.env                   HORIZON_API_DATABASE_URL=postgresql://horizon_api:…@db:5432/horizon
  pipeline.env              HORIZON_DATABASE_URL (owner role) + Gitea/Authentik/Gemini settings
  tunnel.env                unused (Cloudflare Tunnel option, not configured)
  secrets/                  db_owner_password, api_password (generated on the server)
  backups/                  pg dumps
```

- Web UI: `127.0.0.1:8061` on the host (nginx; serves the built site and proxies `/api/` to the API).
  Health: `curl -fsS http://127.0.0.1:8061/healthz`. From a laptop: `ssh -L 8061:127.0.0.1:8061 <user>@yash-server`,
  then open http://localhost:8061.
- API: `127.0.0.1:8060` on the host (health: `curl -fsS http://127.0.0.1:8060/`), public at
  https://yash-server.tailb73983.ts.net:8443 via Tailscale Funnel.
- Database: only on the `horizon_app` Docker network; no host port.
- Database restored 2026-12-25 from the local Dec 24 copy (Supabase was abandoned; 59/59 tables verified).
  `./init-db.sh` creates the API roles and applies `src/pipeline/schema.sql`; re-run it after updates that
  change the schema.
- Pipeline: user-level systemd timer (lingering enabled), 23:59 America/New_York, gated to every 4th day.
  `systemctl --user list-timers horizon-pipeline.timer`; logs `journalctl --user -u horizon-pipeline`;
  manual run `./run-pipeline.sh --manual`; credentials check
  `docker compose --profile jobs run --rm pipeline pipeline.automation --check`.

## Data flow pages

Two read-only pages show the pipeline and its run history ([`docs/data-flow.md`](../../docs/data-flow.md)).
They are published under the same Tailscale Funnel port (`8443`) as the API and proxied from Vercel
(`webui/vercel.json`) at `/dagster-ui` and `/dagster`:

| Page | On the host | Via Funnel | On Vercel |
|---|---|---|---|
| Horizon data flow (`data-flow`) | `127.0.0.1:8062` | https://yash-server.tailb73983.ts.net:8443/dagster-ui | https://horizon-livid-gamma.vercel.app/dagster-ui |
| Dagster (`dagster`) | `127.0.0.1:8063/dagster` | https://yash-server.tailb73983.ts.net:8443/dagster | https://horizon-livid-gamma.vercel.app/dagster |

```bash
sudo tailscale funnel --bg --https=8443 --set-path=/dagster-ui http://127.0.0.1:8062
sudo tailscale funnel --bg --https=8443 --set-path=/dagster http://127.0.0.1:8063/dagster
echo 'HORIZON_DAGSTER_URL=/dagster' >> .env    # then: docker compose up -d
```

Note: Funnel makes error messages and Dagster's read-only event logs public (Yash chose this on 2027-01-02
so both pages load directly under the Vercel site). Both UIs remain strictly read-only. The history is in
the `dagster-home` volume; deleting it loses only the history.

## Update

Update (after copying the new code into `src/`): `cd ~/apps/horizon && docker compose build && docker compose --profile jobs build && ./init-db.sh && docker compose up -d`
Backup: `docker compose exec -T db pg_dump -U horizon -Fc horizon > backups/horizon-$(date +%F).dump`
