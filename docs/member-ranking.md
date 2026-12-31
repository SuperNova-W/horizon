# Why a member is ranked, or not

A member is ranked when at least 60% of their score could be measured (`min_coverage` in
`pipeline/ranking/rubrics/v2.yaml`). Otherwise the status says why:

| Label | Meaning | What to do |
|---|---|---|
| No code repository | The project has no repository in Gitea | Move the code to Gitea, or leave the project unranked |
| No linked commits | No commit could be traced to this member | Link their commit email, as shown below |

## How a commit finds its author

Code: `pipeline/identity.py`. The first rule that applies wins:

1. A link somebody confirmed.
2. The club email.
3. The full name, when exactly one member has it. Names under 8 letters count only when typed as separate words.
4. The person who opened the pull request the commit is in.

Nicknames, first names and initials are never guessed.

## Linking a nickname

On the homelab, in `~/apps/horizon`:

```bash
ids() { docker compose --profile jobs run --rm pipeline scripts.identities "$@"; }
ids list                                  # unlinked authors, and members without commits
ids link someone@example.com jdoe12 --by yash
ids unlink someone@example.com
```

A link takes effect at the next pool run. Links live only in the database
(`horizon_gt_features.git_identity_links`). Never put a member's personal email in this repository.
