# How members are ranked

Engineers are compared with the other engineers on their project. Tech leads are compared with
all tech leads. Every number becomes a place from 0 to 100 inside that group, and the parts below
add up to the score. The exact rules are in `pipeline/ranking/rubrics/v3.yaml`.

| Engineers | Weight | Measured by |
|---|---|---|
| Code | 33% | Lines written this semester, lines still there, files mostly theirs, commits with code still there |
| Delivery against the SOW | 22% | Finished SOW tasks. Each task is one point, split over the people who did it |
| Consistency | 17% | Weeks with merged commits, longest inactive stretch |
| Review and collaboration | 17% | Teammate PRs reviewed, time to review, PRs with several authors |
| Club engagement | 11% | Semesters in AppDev |

| Tech leads | Weight | Measured by |
|---|---|---|
| Team delivery against the SOW | 60% | Share of the project's due tasks that are finished |
| Review and unblocking | 20% | Team PRs reviewed, time to review, share of engineers reviewed |
| Team consistency | 10% | Share of the team's code added in the last three weeks (less is better) |
| Own code | 5% | Lines written this semester, lines still there |
| Club engagement | 5% | Semesters in AppDev |

Scores are whole numbers. Equal scores share a rank and the next ranks are skipped (1, 2, 2, 4), as
in the US News college rankings. So two people with the same number for every part always tie.

## What counts as code

- Only source code on the default branch, written between the project's start and the last day of
  classes. Config files, experiment results, generated files and open PRs do not count.
- Work that was never merged counts for nothing, in any part of the score. Commits of a merged PR keep
  the days they were made on, even after a squash merge.
- A commit with co-authors is split evenly between them.
- Merge commits do not count, not even lines changed to resolve a conflict. The merged commits do.
- A repository's first commit does not count. It is usually a template or copied code.

How Horizon finds the author of a commit: [`commit-authors.md`](commit-authors.md).

## When data is missing

Everyone is ranked. There is no "not ranked" label.

- **Nobody in the group has it.** The part shows a dash, counts for nobody, and its weight
  moves to the other parts. Reviews also do this when a team recorded too few to compare.
- **Only some people are missing it.** They score 0 for that part. This is what happens to an
  engineer with no linked commits, and to a tech lead whose project has no SOW.
- **Having none of something** also scores 0.

The page shows how much of the rubric has data for each member. When that is low, the rank says
little: a project without a repository is ranked on club engagement alone.

To give someone a fair score: move the code to Gitea, push with their own Gitea account, merge open
PRs, or add the project's SOW.

## Changing the rules

Never edit a published rubric file: every stored score points at the version it used, and a run
stops when a published file changed. Copy it to the next version, change the copy, and set the
default in `pipeline/assets/ranking.py`. `python -m pipeline.ranking.admin compare` shows who moves.
