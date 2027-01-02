# Why a member is ranked, or not

A member is ranked when at least 60% of their score could be measured (`min_coverage` in
`pipeline/ranking/rubrics/v2.yaml`). Otherwise the status says why:

| Label | Meaning | What to do |
|---|---|---|
| No code repository | The project has no repository in Gitea | Move the code to Gitea, or leave the project unranked |
| No linked commits | No commit could be traced to this member | Check that they push with their own Gitea account |

How Horizon finds the author of a commit: [`commit-authors.md`](commit-authors.md).
