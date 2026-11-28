# How work gets into `master`

## Repository rules (GitHub "Primary Ruleset" on `master`)

- No direct pushes. Every change goes through a PR.
- 1 approving review required, and the approval must come after the last push
  (`require_last_push_approval`): whoever pushed last cannot be the approver, and a new push
  dismisses earlier approvals.
- Code-owner review is required, but `.github/CODEOWNERS` only covers `.github/` (owner
  `candiedoperation`). Changing workflows needs that owner.
- Yash has write access: he can approve teammates' PRs and merge once rules pass, but he cannot
  approve his own PRs. Ian (`IanCou`) approves and merges Yash's.
- PRs from forks need someone with write access to click **Approve workflows to run** before CI
  runs.
- PRs are squash-merged. A squash creates a new commit, so a PR stacked on another PR's branch
  closes automatically when that base branch is deleted after merge. To land a stack, retarget each
  PR to `master` before merging the one below it, or rebase it afterwards:
  `git rebase --onto origin/master <old-base-tip> <branch>`.
- Prefer small PRs. A 22,000-line PR is not reviewable; the original Horizon branch was split into
  8 PRs (#126 to #133).

## What CI runs (`.github/workflows/pr_checks.yml`, `gitleaks.yml`)

- Path-filtered build and test jobs per project.
- Prettier, pinned: `npx --yes prettier@3.9.10 --check peopleportal/webui/src peopleportal/server/src`.
  Fix with the same command and `--write`. It covers People Portal sources only.
- gitleaks secret scanning on every PR (`.gitleaks.toml` extends the default rules).

**Merging to `master` deploys People Portal to production** (`deploy_peopleportal.yml`). Test
People Portal changes on staging first (`staging.md`).

## Branches and commits

- Branch per feature: `<feature-id>-<short-name>`, for example `t4-1-ranking-schema`. One PR per
  feature.
- Author commits as the person who owns the work. For Yash's features that is Yash's own git
  identity on his machine. Never add `Co-Authored-By:` lines for an AI, AI session links, or
  "Generated with ..." footers to commits or PR descriptions.
- PR description: what changed, how it was tested (commands and results), and any deliberate
  difference from the spec.

## Testing

Always run tasks through Nx from the repo root (see the root `AGENTS.md`).

```
./nx run horizon-dag:check        # pipeline: compile, ruff, pytest
./nx run horizonserver:test       # API pytest
./nx run horizonserver:lint
./nx run horizonui:lint
./nx run horizonui:test
./nx run horizonui:build
./nx run pplserver:test-unit      # People Portal server
./nx run pplui:test
```

Database tests are skipped unless `HORIZON_TEST_DATABASE_URL` points at a throwaway Postgres 16.
Quick local one (no Docker needed):

```
initdb -D /tmp/pgdata -U postgres --auth=trust
pg_ctl -D /tmp/pgdata -o "-p 55432" -l /tmp/pg.log start
export HORIZON_TEST_DATABASE_URL=postgresql://postgres@localhost:55432/postgres
```

Or use the compose stack in `horizon/dev/local-debug/`. Never point tests at Supabase or at the
staging stack's own `postgres` container.

Testing a teammate's PR "in a container": check out the PR branch in a clean worktree, run the
Nx targets above, then run the affected Dagster job end to end against a local Postgres with
fake upstream servers (People Portal and Gitea JSON fixtures) before approving.

## Getting commits from an agent's sandbox to GitHub

Some agent sandboxes (including the one used for the November 2026 work) cannot push to GitHub.
The route that works:

1. The agent commits on a branch and writes a git bundle into a folder Yash can reach, for
   example `~/Documents/App Dev/Infra/horizon-land/<name>.bundle`.
2. Yash fetches the bundle into his clone and pushes:
   ```
   cd ~/Documents/App\ Dev/Infra/TechOps
   git fetch ../horizon-land/<name>.bundle <branch>:<branch>
   git push -u origin <branch>
   ```
3. The agent (or Yash) opens the PR in the browser. Yash uses Brave, not Chrome, for GitHub.

Watch out for zsh: write refspecs as `"${branch}:refs/heads/${branch}"`. An unquoted `$c:r...`
is read as a zsh history modifier.
