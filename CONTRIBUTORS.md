# Contributors

Horizon was built by the AppDev Horizon team in Fall 2026. This page records who built what, so
credit doesn't depend on reading the commit history. The history keeps every original author: each
teammate's commits are linked to their GitHub account.

When the code was integrated on 2026-11-28, the rule was **team code first**: wherever a teammate
and Yash built the same thing, the teammate's version was kept, and Yash's code only filled the
gaps.

| Person | GitHub | Built |
|---|---|---|
| Michael McCarroll | [@MichaelHiddenMB](https://github.com/MichaelHiddenMB) | Track 4, member ranking (below) |
| Arshia Mamidanna | [@mamidannaarshia](https://github.com/mamidannaarshia) | T5.1 rubric proposal, T5.5 and T5.6 project metrics (below) |
| Ben | | T5.5 engineering flow metrics, with Arshia |
| Farhan | | T4.5 scoring math, with Michael |
| Taran Vijay | [@tvworks22](https://github.com/tvworks22) | Track 6, the web app and the API's first version (below) |
| Atheesh Thirumalairajan | [@candiedoperation](https://github.com/candiedoperation) | The original `horizon/` folder, the People Portal Python SDK and the sample Horizon server (Sep 2026) |
| Ian Coutinho | [@IanCou](https://github.com/IanCou) | Repository maintainer: reviews, merges and the App Dev staging server |
| Yash Ponnaganti | [@SuperNova-W](https://github.com/SuperNova-W) | Lead. Tracks 1, 2 and 7, the Track 3 survey, T5.3, T5.4, T5.7–T5.9, T6.7–T6.9, and the integration |

## Michael McCarroll: Track 4, member ranking

TechOps PRs #147–#153. Michael's ranking logic is what runs: `pipeline/ranking/` and the
`ranking*` assets in `pipeline/assets/`.

- **T4.1:** ranking schema, rubric and ranking runs, plus the rubric review changes (per-team
  engineer reviews, simpler delivery and consistency).
- **T4.2:** code, consistency and tenure metrics.
- **T4.3:** review, collaboration and survey-rating metrics.
- **T4.4:** delivery against the SOW, including the tie rule for overrides.

The T4.5 scoring and T4.6 explanation work, and the fixes stacked on his PRs, were built on top of
his code without changing his files.

## Arshia Mamidanna: Track 5, project health

TechOps PRs #124, #154 and #155.

- **T5.1:** the project health rubric proposal (`docs/project-health-rubric-proposal.md`), which
  shaped the approved rubric.
- **T5.5 and T5.6:** the engineering flow and review quality metrics
  (`pipeline/projects/metrics_flow.py` and `metrics_review.py`). Every number on the project health
  pages comes from her functions. Yash's `run_metrics.py` only feeds them the real, run-pinned
  data; her asset layer read a sample file until T1.1 landed.
- **T5.2:** SOW upload and the Horizon SOW API. This is People Portal code, so it lives in TechOps
  rather than in this repository.

## Taran Vijay: Track 6, the web app and the API

TechOps PR #123, plus the Nov 8 work merged as #132 and #133, where he is credited as co-author.

- **Web app:** the shell and design (T6.1), the rankings explorer (T6.4), member ranking pages
  (T6.5), and project pages with the SOW timeline (T6.6).
- **Look and feel:** People Portal design tokens and the inset workspace, motion and interactions,
  responsive layouts, route and chart bundle splitting, and publication caching.
- **API:** the first version of the read API, including the fail-closed ranking foundation and the
  project and SOW reads (T6.2 and T6.3).

About 4,700 lines of his web app are in `webui/src` today.

Only about 140 of his API lines remain, and that is deliberate:

- His sign-in code came out because of the Nov 14 decision that Horizon has no sign-in.
- His API didn't return the `{data, meta}` format the T6.2 spec requires, and the web app depends on
  that format.
- Yash's later commits kept his design and adapted it to the spec, then added the shortlist, lead
  matching and portfolio endpoints.

Putting his API back would break the web app and go against the spec.

## Not in this repository

- **People Portal code stays in TechOps,** because it is part of People Portal: the Track 3 survey
  and role API, and Arshia's T5.2 SOW upload.
- **Mohammed (Track 3) and Vishal (T5.3, T5.4)** have not pushed code yet. Their PRs will be merged
  here with their code first, the same way.
