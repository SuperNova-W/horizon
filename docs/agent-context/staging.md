# Staging environment for People Portal (and Horizon tests)

Ian Coutinho runs a staging copy of People Portal from this repo on his own server, as a Coolify
service. Use it for end-to-end tests of People Portal changes before they reach `master`.

**This repo is public, so this page leaves out hostnames, IP addresses, service IDs and every
credential.** Ask Yash or Ian for the connection details. Never commit them here, and never paste
an admin password into a PR, doc or chat that gets saved.

## What runs there

| Container | Purpose | Reachable |
|---|---|---|
| `people-portal-<service id>` | People Portal server + web UI | host port 3000 and a public staging URL |
| `authentik-*` | OIDC provider (server + worker) | host port 9000 and a public auth URL |
| `gitea` | Git service | host port 3001 |
| `postgres` | database for Authentik and Gitea (**not** Horizon's) | Docker network only |
| `mongo` | People Portal database | Docker network only |
| `redis` | cache | Docker network only |
| `mailpit` | catches outgoing mail | localhost 8025 (UI), 1025 (SMTP) |
| `coolify-proxy` | Traefik, TLS for the public hostnames | 80, 443 |

- There is no Horizon / Supabase on staging. Horizon pipeline tests need their own Postgres
  container; never use the stack's `postgres`.
- Node is not installed on the host; builds run in a `node:23` container.
- S3 for SOW and resume uploads on staging uses a test bucket.

## Access

- SSH is key-only (your public key must be added by Ian) through a Cloudflare Access tunnel
  (`brew install cloudflared`, then an `~/.ssh/config` entry with
  `ProxyCommand cloudflared access ssh --hostname %h`). The login is root on Ian's server.
- Internal tools through a tunnel:
  `ssh -N -L 3000:127.0.0.1:3000 -L 9000:127.0.0.1:9000 -L 3001:127.0.0.1:3001 -L 8025:127.0.0.1:8025 <staging host alias>`
  then open localhost:3000 (People Portal), :9000 (Authentik), :3001 (Gitea), :8025 (Mailpit).
- Databases are not published. To reach one, forward to the container IP from
  `docker inspect <name> --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}'`
  (it changes when the container is recreated).
- Agent sandboxes generally cannot reach it (no SSH egress, no key). The working pattern: the
  agent writes exact commands, Yash runs them and pastes back the output.
- Closing your SSH session or tunnel does not stop anything on the server; containers keep
  running.

## Deploying a People Portal branch

The deploy scripts on the host build the branch, tag `people-portal:branch-<name>`, point the
service's `PP_IMAGE` env var at it and redeploy.

- On the host: `cd /opt/pp-deploy && ./pp-build.sh --list | --no-deploy <branch> | <branch>`.
- **Known issue:** the scripts call Coolify's deploy endpoint with GET; Coolify now needs POST
  with `force=true`. Until fixed, trigger the deploy by hand with
  `curl -X POST -H "Authorization: Bearer $COOLIFY_API_TOKEN" "<coolify url>/api/v1/deploy?uuid=<service id>&force=true"`.
- A deploy restarts the whole stack. People Portal may restart a few times until Authentik is
  healthy; wait a couple of minutes.
- Branches from before the monorepo migration (no `nx` file at the root) are rejected; rebase
  onto master.
- If the checkout fails with "local changes would be overwritten" on
  `peopleportal/server/package-lock.json`:
  `git -C /opt/pp-deploy/src checkout -- peopleportal/server/package-lock.json`.
- Config lives in the Coolify service env vars, followed by a forced redeploy. Mailpit SMTP:
  `SMTP_HOST=mailpit`, `SMTP_PORT=1025`, `SMTP_SECURE=false`.
- To test a PR from a fork, push its head to a temporary branch on origin (for example
  `staging/pr-134-sow-upload`), deploy that, and delete the branch afterwards.
- Roll back by setting `PP_IMAGE` to `people-portal:branch-master` and forcing a redeploy.

## Health checks (on the host)

```
docker ps --format 'table {{.Names}}\t{{.Status}}\t{{.Image}}'
docker inspect <people-portal container> --format '{{.Config.Image}} {{.State.Status}} restarts={{.RestartCount}}'
curl -s -o /dev/null -w '%{http_code}\n' http://localhost:3000/api/ats/openteams   # expect 200
docker logs --since 5m <people-portal container> 2>&1 | tail -30
```

## Signing in to staging Authentik as admin

If the admin password is unknown, create a short-lived recovery link on the host:
`docker exec <authentik server container> ak create_recovery_key 10 akadmin` (the number is
minutes). Tell Ian whenever you do this.

## Rules

- It is Ian's server and the login is root. Ask Yash (and Ian) before anything destructive or
  shared: redeploys restart the whole stack; dropping volumes or changing Coolify env affects
  everyone.
- No backups are configured on the host; don't rely on its volumes.
- Ports 3000, 3001 and 9000 are bound on all interfaces with no host firewall: don't load real
  member data.
- Staging only: never point anything at the production Supabase and never use real secrets.

## What staging is good for in Horizon work

- People Portal PRs, for example #134 (SOW upload) and T3.1's `/api/horizon/projects` endpoint.
- T1.1 against a real Gitea, and T7.1 against a real Authentik (create a "Horizon" OIDC
  application there first; see `../auth-setup.md` once T7.1 lands).
