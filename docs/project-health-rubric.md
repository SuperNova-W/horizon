# Project health rubric

**Status:** approved 2026-11-14; `project-health-v2` approved 2026-12-03; `project-health-v3`
proposed 2026-12-23; `project-health-v4` proposed 2026-12-31

**Version:** `project-health-v4` (current). Earlier versions stay as published for their runs.

## Changes in project-health-v4 (2026-12-31)

**Evidence gap past due** counts only tasks whose date the SOW states (`due_date_source` other than
`none`), as a share of the due tasks with a stated date. When no due task has one, the measure is
skipped with `no_stated_deadlines`. Every fall 2026 date is Horizon's recommended pace, so v3 scored
a finished project as if it had missed deadlines nobody set, and counted each unproven task twice.
Unproven tasks still lower **supported share**. Weights and bands are unchanged.

**Risk trend** counts only the rule-based risk flags. Earlier versions also counted the findings the
model wrote, so describing the same gaps in three sentences instead of two moved one project from 82
to 71 with no change in its work. The dimension is now missing only without a SOW or a previous
published run, no longer when the model had nothing to report.

## Changes in project-health-v3 (2026-12-23)

v2 scored every measure 100, 50 or 0 and gave a dimension its worst measure, so one missed
threshold zeroed a whole dimension and scores jumped between weeks. A backtest over 104
project-weeks (2026-09-21 to 2026-12-14) found 168 zeroed dimensions and 33 at-risk/off-track
statuses. v3 keeps the weights, thresholds, coverage rule and status cutoffs, and changes how
measures are turned into scores:

- **Gradual scores.** A measure on track scores 100. Inside the at-risk band it scores 50 to 99.9,
  in proportion to where it sits between the two thresholds. Past the off-track threshold it scores
  under 50, falling toward 0 the further it is (for example, a lower-is-better measure at twice the
  off-track threshold scores 25).
- **Dimension = mean of its measures**, not the worst one. A single weak measure lowers the
  dimension instead of zeroing it.
- **Minimum samples.** A measure is skipped (shown with its reason, never scored) when the sample is
  too small to mean anything: open PR age with fewer than 2 open PRs (`too_few_open_prs`), time to
  first review with fewer than 3 reviewed PRs (`too_few_reviews`), approved share with fewer than 3
  merged PRs (`too_few_merged_prs`), and active engineer share on a team of fewer than 2
  (`small_team`).
- **Teaching calendar.** On the UMD calendar (`pipeline/academic_calendar.py`):
  - PRs merged is the merged total divided by the teaching weeks in the window (teaching days / 5),
    so a break week no longer drags the average down.
  - When fewer than half of the weekdays in a window are teaching days (Thanksgiving week, finals,
    winter break), open PR age, time to first review, PRs merged and active engineer share are
    skipped with `outside_teaching_weeks`.
- **Evidence gap past due** scores gradually on the 0.10 / 0.25 bands; 3 or more gap tasks cap it
  just under 50.
- **Wording.** The web app labels `at_risk` as **Watch** and `off_track` as **Needs attention**; the
  API values are unchanged. Active engineer share is labelled "Engineers active (last 2 weeks)",
  which is the window T5.7 actually measures.

The same backtest with v3: 0 zeroed dimensions, 19 watch/needs-attention statuses (down from 33),
8 status changes between weeks (down from 12), and a mean weekly score change of 3.4 points (down
from 6.9; largest 9.7, down from 23.5). Projects with real delivery problems still end the semester
below 50.

The available backtest is not sufficient to recalibrate coverage or ownership: 65 of 104
project-weeks remain below 60% coverage: 26 at 50%, 13 at 30%, 13 at 0%, 8 at 55%, and 5 at
40%. The ownership history is not week-specific: it reuses the newest 14-day activity snapshot
for every historical week. The backtest also does not reconstruct historical risk deltas. The
resulting 104 off-track active-engineer-share observations and missing risk dimension cannot
support reliable threshold changes. Keep the 60% coverage rule and current thresholds until a
week-specific backtest is available.

When coverage is below 60%, the project page says **Not enough data yet** and explains that a
score appears once at least 60% of the rubric has data. This describes a measurement gap without
presenting it as a project warning.

The v2 description below still holds except where this section changes it.

## Changes in project-health-v2 (2026-12-03)

Decided by Yash on 2026-12-03, after the Thanksgiving week (Nov 23–29) left every project with zero PRs
and therefore no Flow or Quality score:

- **Trailing 4 weeks.** Engineering flow and Quality read the trailing **4 complete weeks** instead
  of the last complete week:
  - PRs merged is the weekly average over those weeks, so the bands below still apply.
  - Activity (`prs_touched`) is summed over the 4 weeks.
  - Approved and changes-requested shares are ratios of the summed weekly counts.
  - Time to first review is the weekly medians weighted by the PRs reviewed each week.
  - Open PRs and their age are read at the end of the newest week.
- **No repository.** A project with no Gitea repository gets `missingReason = "no_repository"` on
  Flow, Quality and Ownership. The API and web app show **No code yet** rather than "insufficient
  data". A project without a SOW and without a score shows **No SOW yet**.
- **Delivery follows a recommended pace.** SOWs rarely state deadlines, so T5.3 (prompt
  `sow-breakdown-v3`) also recommends a finish date for every task. The dates fall on the
  University of Maryland calendar (`pipeline/academic_calendar.py`): teaching days only, no breaks,
  ending on the last day of classes.
  - A date the SOW states always wins.
  - The task stores the paced date in `due_date` with `schedule_basis = 'recommended_pace'`, and the
    API marks it `dueDateSource = "recommended"`.
  - Member ranking (T4.4) still uses only SOW-stated dates.

Weights, bands, thresholds and the 60% coverage rule are unchanged.

This page defines the approved project health rubric. T5.8 implements scoring in
`horizon/pipeline/health_rubric.py`; if this page and that code disagree, the code wins. A change
to any weight, measure, threshold, or rule requires a new rubric version (for example,
`project-health-v2`). Never edit a published rubric version.

## What the rubric decides

Project health has five dimensions, each scored from 0 to 100, where 100 is healthiest:

| Dimension | Weight |
|---|---:|
| Delivery and scope | 30% |
| Engineering flow | 20% |
| Quality and reliability | 15% |
| Ownership and capacity | 20% |
| Blocker and risk trends | 15% |

Each measure with evidence receives a band: on track, at risk, or off track. In v1 and v2 the bands scored **100**, **50** and **0** and a dimension took the score of its worst scored measure. In v3 the score is gradual within each band and a dimension is the mean of its scored measures (see the v3 section above). Missing measures are skipped, never scored as zero. A dimension is missing when its rule below applies or none of its measures has a value.

Coverage is the sum of the weights of dimensions with scores, divided by 100. The overall health score is the weighted average of present dimensions, with their weights scaled to 100%. Horizon publishes a combined score only when coverage is at least 60%; below 60%, the score is NULL and the status is **insufficient data**, while available dimension results and coverage remain visible.

| Overall score | Status |
|---|---|
| 75 or more | On track |
| 50 to under 75 | At risk |
| Under 50 | Off track |
| NULL (coverage below 60%) | Insufficient data |

Measures use the last complete week. The reporting week is the latest T5.5 week whose Sunday is on or before today in America/New_York. With the scheduled Sunday 23:59 run, this is the week that just ended. Flow and Quality measures use project metrics for that week; Ownership uses T5.7 metrics from the current run. Delivery uses tasks after T5.4 overrides. Risk uses current and previous published project runs for the same season.

## Thresholds

All ranges below are inclusive/exclusive as stated. A value exactly on a boundary follows the listed band.

| Dimension | Measure | Direction | On track (100) | At risk (50) | Off track (0) |
|---|---|---|---|---|---|
| Delivery and scope | `supported_share` | Higher | ≥ 0.80 | ≥ 0.50 and < 0.80 | < 0.50 |
| Delivery and scope | `evidence_gap_past_due` | Lower | ≤ 0.10 | ≤ 0.25 and fewer than 3 gap tasks | Otherwise |
| Engineering flow | `median_open_pr_age_days` | Lower | < 4 | 4 through 7 | > 7 |
| Engineering flow | `median_time_to_first_review_hours` | Lower | ≤ 48 | > 48 through 72 | > 72 |
| Engineering flow | `prs_merged` | Higher | ≥ 2 | 1 | 0 |
| Engineering flow | `open_prs_per_active_contributor` | Lower | ≤ 2 | > 2 through 4 | > 4 |
| Quality and reliability | `merged_prs_approved_share` | Higher | ≥ 0.90 | ≥ 0.70 and < 0.90 | < 0.70 |
| Ownership and capacity | `top_owner_share` | Lower | ≤ 0.50 | > 0.50 through 0.70 | > 0.70 |
| Ownership and capacity | `former_member_line_share` | Lower | ≤ 0.20 | > 0.20 through 0.40 | > 0.40 |
| Ownership and capacity | `active_engineer_share` | Higher | ≥ 0.60 | ≥ 0.40 and < 0.60 | < 0.40 |
| Blocker and risk trends | `risk_delta` | Lower | ≤ 0 | 1 | ≥ 2 |

## 1. Delivery and scope (30%)

Use dated SOW tasks after overrides, as in T5.4. Let `today` be the local date in America/New_York, `D_due` be tasks with `due_date ≤ today`, and `D_past` be tasks with `due_date < today`.

- **Supported share** (higher is healthier): among `D_due`, count tasks whose `evidence_state` is `supported`, or whose latest override sets completion to `done`; divide by `|D_due|`.
- **Evidence gap past due** (lower is healthier): let `G` contain tasks in `D_past` whose completion is not `done` and whose evidence state is `uncertain` or `none`. Divide `|G|` by `|D_due|`. The at-risk band requires both a share at most 0.25 and fewer than 3 gap tasks; otherwise the measure is off track.

**Missing:** there is no SOW for the project and semester, or `|D_due| = 0`.

Never claim that a PR proves a task is done or that missing PR evidence proves a delay. Describe absent evidence as “no supported PR evidence.”

## 2. Engineering flow (20%)

Use project metrics for the reporting week. `open_prs_per_active_contributor` is `open_prs_end_of_week / active_contributors` from T5.7.

- `median_open_pr_age_days`, `median_time_to_first_review_hours`, and `prs_merged` use the threshold bands above.
- `open_prs_per_active_contributor` is skipped with reason `no_active_contributors` when `active_contributors = 0`.
- The dimension is **missing** when `prs_touched` for the reporting week is less than 3.

The v1 bands are fixed starting values and will be recalibrated after 3 to 4 weeks of real runs. The project page shows each measure's weekly trend next to its band. Explanations never compare a project with other projects.

## 3. Quality and reliability (15%)

This dimension measures the review process only.

- `merged_prs_approved_share` uses the threshold bands above.
- `changes_requested_share` is context only: show it, never score it.
- `build_success_rate` and `incident_count` are unavailable: never score or estimate them.
- The dimension is **missing** when `prs_merged` for the reporting week is 0.

Never claim anything about builds, production quality, or incidents.

## 4. Ownership and capacity (20%)

Use T5.7 ownership metrics from this run.

- `top_owner_share` is skipped with reason `small_team` when `team_size_engineering < 3`.
- `active_engineer_share` is `active_engineers / team_size_engineering`; skip it when `team_size_engineering = 0`.
- `former_member_line_share` uses the threshold bands above.
- The dimension is **missing** when the run has no complete ownership run for any project repository (`project_runs.source_runs` has none), or there are no rows in `project_members`.

Never claim anything about an individual's performance.

## 5. Blocker and risk trends (15%)

For a run, `N(run)` is the number of project risk flags with severity `warning` or `critical`. (Before v4 it also counted open `evidence_gap` findings.) `risk_delta` is `N(this run) − N(the previous published project run of the same season)` and uses the threshold bands above.

**Missing:** the project has no SOW, or there is no previous published run.

Never call a finding a confirmed defect or blocker.

## Worked examples

### Example A: sufficient coverage and a score

Five engineers; today is 2026-11-08; reporting week is 2026-11-02.

- Delivery: 8 tasks are due and 5 have supported evidence: `5/8 = 0.625`, at risk (50). There are 2 past-due evidence-gap tasks: `2/8 = 0.25` and fewer than 3, at risk (50). Delivery is 50.
- Flow: 6 PRs were touched, so the dimension is present. Median open PR age is 4.6 days (50); first review is 30 hours (100); 3 PRs merged (100); 6 open PRs / 4 active contributors = 1.5 (100). Flow is 50, the worst measure.
- Quality: all 3 merged PRs were approved before merge, so the share is 1.0 (100). Quality is 100.
- Ownership: top owner share is 0.45 (100), former-member share is 0.10 (100), and 4 of 5 engineers are active (0.80, 100). Ownership is 100.
- Risk: `N` is 3 this run (3 warning flags), versus 2 in the previous run. Delta is 1 (50).

Coverage is 1.0. Health score is `(30×50 + 20×50 + 15×100 + 20×100 + 15×50) / 100 = 67.5`, status **at risk**.

### Example B: insufficient coverage

The same project has no SOW. Delivery and Risk are missing (no SOW). Flow is 50, Quality is 100, and Ownership is 100.

Coverage is `(20 + 15 + 20) / 100 = 0.55`, below 0.60. Health score is NULL and status is **insufficient data**. The dimension scores remain stored and visible.
