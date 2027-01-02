# How members are ranked

Engineers are compared with the other engineers on their project. Tech leads are compared with
all tech leads. Every number becomes a place from 0 to 100 inside that group, and the parts below
add up to the score. The exact rules are in `pipeline/ranking/rubrics/v3.yaml`.

| Engineers | Weight | Measured by |
|---|---|---|
| Code | 33% | Lines written this semester, lines still there, files mostly theirs, commits with code still there |
| Delivery against the SOW | 22% | Finished SOW tasks. Each task is one point, split over the people who did it |
| Consistency | 17% | Weeks with commits, longest inactive stretch |
| Review and collaboration | 17% | Teammate PRs reviewed, time to review, PRs with several authors |
| Club engagement | 11% | Semesters in AppDev |

| Tech leads | Weight | Measured by |
|---|---|---|
| Team delivery against the SOW | 40% | Share of the project's due tasks that are finished |
| Review and unblocking | 33% | Team PRs reviewed, time to review, share of engineers reviewed |
| Team consistency | 13% | Share of the team's code added in the last three weeks (less is better) |
| Own code | 7% | Lines written this semester, lines still there |
| Club engagement | 7% | Semesters in AppDev |

## What counts as code

- Only source code on the default branch, written between the project's start and the last day of
  classes. Config files, experiment results, generated files and open PRs do not count.
- A commit with co-authors is split evenly between them.
- Merge commits do not count, not even lines changed to resolve a conflict. The merged commits do.
- A repository's first commit does not count. It is usually a template or copied code.

How Horizon finds the author of a commit: [`commit-authors.md`](commit-authors.md).

## When data is missing

- **Nobody on the team has it.** If a team recorded too little review activity, the part shows
  "No data yet", counts for nobody on that team, and its weight moves to the other parts.
- **One person does not have it.** That part is left out for them. They are ranked when at least
  60% of their score could be measured.
- **Having none of something is not missing data.** No finished tasks scores 0 for that part.

A member who is not ranked gets one of these labels:

| Label | Meaning | What to do |
|---|---|---|
| No code repository | The project has no repository in Gitea | Move the code to Gitea, or leave the project unranked |
| No linked commits | No commit could be traced to this member | Check that they push with their own Gitea account |
| No merged code | No source code of theirs was merged this semester and no finished task is linked to them | Merge their open PRs |
| No SOW yet | A tech lead's project has no SOW, so 40% of their score is missing | Add the SOW |

## Changing the rules

Never edit a published rubric file: every stored score points at the version it used, and a run
stops when a published file changed. Copy it to the next version, change the copy, and set the
default in `pipeline/assets/ranking.py`. `python -m pipeline.ranking.admin compare` shows who moves.
