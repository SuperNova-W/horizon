# Project health rubric

**Status:** approved 2026-11-14; `project-health-v2` approved 2026-12-03

**Version:** `project-health-v2` (current). `project-health-v1` stays as published for its runs.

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

Each measure with evidence receives a band: **on track = 100**, **at risk = 50**, or **off track = 0**. A dimension takes the score of its worst scored measure, so a healthy measure cannot hide a problem. Missing measures are skipped, never scored as zero. A dimension is missing when its rule below applies or none of its measures has a value.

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

For a run, `N(run)` is the number of project risk flags with severity `warning` or `critical`, plus the number of that run's `sow_findings` with `finding_type = 'evidence_gap'` and `review_status = 'open'`. `risk_delta` is `N(this run) − N(the previous published project run of the same season)` and uses the threshold bands above.

**Missing:** there are no `sow_findings` rows in this run, or there is no previous published run.

Never call a finding a confirmed defect or blocker.

## Worked examples

### Example A: sufficient coverage and a score

Five engineers; today is 2026-11-08; reporting week is 2026-11-02.

- Delivery: 8 tasks are due and 5 have supported evidence: `5/8 = 0.625`, at risk (50). There are 2 past-due evidence-gap tasks: `2/8 = 0.25` and fewer than 3, at risk (50). Delivery is 50.
- Flow: 6 PRs were touched, so the dimension is present. Median open PR age is 4.6 days (50); first review is 30 hours (100); 3 PRs merged (100); 6 open PRs / 4 active contributors = 1.5 (100). Flow is 50, the worst measure.
- Quality: all 3 merged PRs were approved before merge, so the share is 1.0 (100). Quality is 100.
- Ownership: top owner share is 0.45 (100), former-member share is 0.10 (100), and 4 of 5 engineers are active (0.80, 100). Ownership is 100.
- Risk: `N` is 3 this run (2 warning flags and 1 open evidence-gap finding), versus 2 in the previous run. Delta is 1 (50).

Coverage is 1.0. Health score is `(30×50 + 20×50 + 15×100 + 20×100 + 15×50) / 100 = 67.5`, status **at risk**.

### Example B: insufficient coverage

The same project has no SOW, so T5.9 wrote no findings. Delivery is missing (no SOW), and Risk is missing (no findings this run). Flow is 50, Quality is 100, and Ownership is 100.

Coverage is `(20 + 15 + 20) / 100 = 0.55`, below 0.60. Health score is NULL and status is **insufficient data**. The dimension scores remain stored and visible.
