"""T4.3 ranking review, collaboration and survey rating persistence."""
from collections import Counter

from dagster import AssetCheckExecutionContext, AssetCheckResult, AssetExecutionContext, AssetKey, MetadataValue, asset, asset_check

from ..commit_log_parser import GitCommitCoauthor, parse_coauthor_trailers_with_counts
from ..identity import resolve_git_identities
from ..resources import AuthentikRoster, AuthentikUser
from ..ranking import store
from ..ranking.metrics_code import MetricValue
from ..ranking.metrics_reviews import ENGINEER_REVIEW_KEYS, LEAD_REVIEW_KEYS, compute_review_metrics
from ..ranking.metrics_survey import ENGINEER_RATING_KEYS, LEAD_RATING_KEYS, compute_survey_metrics
from ..storage import PostgresResource

T43_KEYS = tuple(dict.fromkeys(ENGINEER_REVIEW_KEYS + ENGINEER_RATING_KEYS + LEAD_REVIEW_KEYS + LEAD_RATING_KEYS))
_EXPECTED = {"engineer": set(ENGINEER_REVIEW_KEYS + ENGINEER_RATING_KEYS), "tech_lead": set(LEAD_REVIEW_KEYS + LEAD_RATING_KEYS)}
_ENGINEER_BUCKET = {"prs_reviewed": "review_collaboration", "review_turnaround_hours": "review_collaboration", "collaborative_prs": "review_collaboration", "eng_timeliness": "peer_ratings", "eng_proactiveness": "peer_ratings", "eng_design": "peer_ratings", "eng_collaboration": "peer_ratings"}
_LEAD_BUCKET = {"team_prs_reviewed": "review_unblocking", "review_turnaround_hours": "review_unblocking", "review_spread": "review_unblocking", "lead_proactiveness": "leadership_ratings", "lead_design": "leadership_ratings", "lead_stakeholder": "leadership_ratings", "lead_guidance": "leadership_ratings"}


def _terminal_replay(connection, run, context):
    if not run.snapshot_complete:
        raise RuntimeError("Terminal ranking run has an incomplete T4.1 member snapshot.")
    members = connection.execute("SELECT authentik_user_pk,project_pk,role FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s", (run.ranking_run_id,)).fetchall()
    prior = connection.execute("SELECT authentik_user_pk,project_pk,array_agg(metric_key),count(*) FILTER(WHERE raw_value IS NULL),count(*) FILTER(WHERE raw_value IS NULL AND (missing_reason IS NULL OR btrim(missing_reason)='')) FROM horizon_ranking.metric_values WHERE ranking_run_id=%s AND metric_key=ANY(%s) GROUP BY authentik_user_pk,project_pk", (run.ranking_run_id, list(T43_KEYS))).fetchall()
    by_member = {(pk, project): set(keys) for pk, project, keys, _, _ in prior}
    expected_members = {(pk, project) for pk, project, _ in members}
    if members and (set(by_member) != expected_members or any(by_member.get((pk, project), set()) != _EXPECTED[role] for pk, project, role in members)):
        raise RuntimeError("Terminal ranking run has incomplete T4.3 rows; refusing immutable replay.")
    if not members and prior:
        raise RuntimeError("Terminal empty ranking snapshot unexpectedly has T4.3 rows.")
    nulls = sum(row[3] for row in prior)
    if any(row[4] for row in prior):
        raise RuntimeError("Terminal T4.3 NULL rows lack missing reasons.")
    context.add_output_metadata({"ranking_run_id": MetadataValue.text(run.ranking_run_id), "persisted_rows": MetadataValue.int(sum(len(keys) for keys in by_member.values())), "ranked_members": MetadataValue.int(len(members)), "null_rows": MetadataValue.int(nulls), "retry": MetadataValue.text("read-only terminal replay")})
    return sum(len(keys) for keys in by_member.values())


@asset(key=AssetKey(["horizon_ranking", "review_and_rating_metrics"]), deps=[AssetKey(["horizon_ranking", "ranked_members"]), AssetKey(["horizon_gt_features", "persist_survey_responses"]), AssetKey(["horizon_gt_features", "persist_project_sources"]), AssetKey(["horizon_gt_features", "persist_pr_linked_commit_messages"]), AssetKey(["horizon_gt_features", "persist_authentik_roster_snapshot"])], group_name="21_ranking_metrics", kinds={"python", "postgres"}, owners=["team:MichaelHiddenMB"], tags={"spec": "T4.3"}, description="T4.3: Calculates review, collaboration, review-spread and semester rating metrics for every ranked member.", metadata={"table": "horizon_ranking.metric_values", "track_owner": "team:MichaelHiddenMB", "feature": "T4.3", "privacy": "private source proof and aggregate evidence only"})
def review_and_rating_metrics(context: AssetExecutionContext, feature_store_schema: str, postgres: PostgresResource) -> int:
    del feature_store_schema
    with postgres.connect() as connection:
        run = store.read_ranking_run(connection, context.run.run_id, for_update=True)
        if run is None:
            raise RuntimeError(f"No T4.1 ranking run for Dagster run {context.run.run_id}.")
        if run.status != "running" or run.is_final:
            return _terminal_replay(connection, run, context)
        if not run.snapshot_complete:
            raise RuntimeError("T4.3 requires a complete frozen T4.1 member snapshot.")
        run = store.assert_run_writable(connection, run.ranking_run_id)
        ranked = connection.execute("""SELECT r.authentik_user_pk,r.project_pk,r.role,r.window_start,r.window_end,m.username
            FROM horizon_ranking.ranked_members r LEFT JOIN horizon_gt_features.project_members m
            USING(project_pk,authentik_user_pk) WHERE r.ranking_run_id=%s ORDER BY r.project_pk,r.authentik_user_pk""", (run.ranking_run_id,)).fetchall()
        members = [dict(authentik_user_pk=x[0], project_pk=x[1], role=x[2], window_start=x[3], window_end=x[4], username=x[5]) for x in ranked]
        if not members:
            count = 0
            context.add_output_metadata({"ranking_run_id": MetadataValue.text(run.ranking_run_id), "persisted_rows": MetadataValue.int(count), "ranked_members": MetadataValue.int(0), "null_rows": MetadataValue.int(0), "null_reasons": MetadataValue.json({}), "survey_source_proof_id": MetadataValue.text("none (empty ranking snapshot)")})
            return count
        project_ids = sorted({m["project_pk"] for m in members})
        projects = connection.execute("SELECT project_pk,season_type,season_year FROM horizon_gt_features.projects WHERE project_pk=ANY(%s)", (project_ids,)).fetchall()
        project_seasons = {project: (season_type, season_year) for project, season_type, season_year in projects}
        expected_projects = set(project_ids)
        if set(project_seasons) != expected_projects or any(
            season != (run.season_type, run.season_year) for season in project_seasons.values()
        ):
            raise RuntimeError("Current project season does not match the immutable ranked snapshot season.")
        # Survey proof selection is anchored to the T4.1 frozen run contract,
        # never mutable current project metadata.
        season_type, season_year = run.season_type, run.season_year
        proof = connection.execute("""SELECT dagster_run_id,row_counts FROM horizon_gt_features.source_fetch_runs
            WHERE source_key='survey' AND season_type=%s AND season_year=%s AND status='complete'
            ORDER BY retrieved_at DESC,completed_at DESC,dagster_run_id DESC LIMIT 1""", (season_type, season_year)).fetchone()
        if proof is None:
            raise RuntimeError(f"No completed survey source proof for {season_type} {season_year}.")
        proof_id, proof_counts = proof
        actual_rounds = connection.execute("SELECT count(*) FROM horizon_gt_features.survey_rounds WHERE season_type=%s AND season_year=%s AND last_seen_fetch_run_id=%s", (season_type, season_year, proof_id)).fetchone()[0]
        actual_answers = connection.execute("""SELECT count(*) FROM horizon_gt_features.survey_answers a JOIN horizon_gt_features.survey_rounds r USING(round_id)
            WHERE r.season_type=%s AND r.season_year=%s AND r.last_seen_fetch_run_id=%s AND a.last_seen_fetch_run_id=%s""", (season_type, season_year, proof_id, proof_id)).fetchone()[0]
        if proof_counts.get("survey_rounds") != actual_rounds or proof_counts.get("survey_answers") != actual_answers:
            raise RuntimeError("Latest completed survey proof does not reconcile to current round/answer markers.")
        answers = [dict(project_pk=x[0], ratee_pk=x[1], question_key=x[2], round_id=x[3], respondent_pk=x[4], value=x[5]) for x in connection.execute("""SELECT a.project_pk,a.ratee_pk,a.question_key,a.round_id,a.respondent_pk,a.value
            FROM horizon_gt_features.survey_answers a JOIN horizon_gt_features.survey_rounds r USING(round_id)
            WHERE r.season_type=%s AND r.season_year=%s AND r.last_seen_fetch_run_id=%s AND a.last_seen_fetch_run_id=%s AND a.submitted_at<=%s""", (season_type, season_year, proof_id, proof_id, run.as_of)).fetchall()]
        all_project_ids = project_ids
        project_members = [dict(project_pk=x[0], authentik_user_pk=x[1], username=x[2], roles=x[3]) for x in connection.execute("SELECT project_pk,authentik_user_pk,username,roles FROM horizon_gt_features.project_members WHERE project_pk=ANY(%s)", (all_project_ids,)).fetchall()]
        repo_rows = connection.execute("SELECT project_pk,organization,repository FROM horizon_gt_features.project_repositories WHERE project_pk=ANY(%s) ORDER BY project_pk,organization,repository", (project_ids,)).fetchall()
        repos_by_project = {}
        for project, org, repo in repo_rows:
            repos_by_project.setdefault(project, []).append(dict(organization=org, repository=repo))
        out = []
        trailer_counts = Counter()
        processed_messages = set()
        processed_trailers = set()
        roster_by_project = {project: [m for m in project_members if m["project_pk"] == project] for project in project_ids}
        for member in members:
            project = member["project_pk"]
            repos = repos_by_project.get(project, [])
            pairs = [(r["organization"], r["repository"]) for r in repos]
            if not pairs:
                prs = reviews = requests = commits = []
            else:
                prs = [dict(organization=x[0], repository=x[1], number=x[2], author_login=x[3], author_pk=x[4], created_at=x[5], merged=x[6], merged_at=x[7], html_url=x[8]) for x in connection.execute("SELECT organization,repository,number,author_login,author_pk,created_at,merged,merged_at,html_url FROM horizon_gt_features.gitea_pull_requests WHERE (organization,repository) IN (SELECT * FROM unnest(%s::text[],%s::text[]))", ([p[0] for p in pairs], [p[1] for p in pairs])).fetchall()]
                reviews = [dict(organization=x[0], repository=x[1], pr_number=x[2], reviewer_login=x[3], reviewer_pk=x[4], state=x[5], submitted_at=x[6]) for x in connection.execute("SELECT organization,repository,pr_number,reviewer_login,reviewer_pk,state,submitted_at FROM horizon_gt_features.gitea_pr_reviews WHERE (organization,repository) IN (SELECT * FROM unnest(%s::text[],%s::text[]))", ([p[0] for p in pairs], [p[1] for p in pairs])).fetchall()]
                requests = [dict(organization=x[0], repository=x[1], pr_number=x[2], event_id=x[3], requested_login=x[4], requested_pk=x[5], requested_at=x[6]) for x in connection.execute("SELECT organization,repository,pr_number,event_id,requested_login,requested_pk,requested_at FROM horizon_gt_features.gitea_pr_review_requests WHERE (organization,repository) IN (SELECT * FROM unnest(%s::text[],%s::text[]))", ([p[0] for p in pairs], [p[1] for p in pairs])).fetchall()]
                commits = []
                for org, repo in pairs:
                    slug = f"{org}/{repo}"
                    source_run = run.source_runs.get(slug)
                    if not source_run:
                        raise RuntimeError(f"Pinned source run missing for {slug}.")
                    pinned = connection.execute("SELECT count(*) FROM horizon_gt_features.pipeline_runs WHERE run_id=%s AND organization=%s AND repository=%s AND status='complete'", (source_run, org, repo)).fetchone()[0]
                    if pinned != 1:
                        raise RuntimeError(f"Pinned complete source run does not match full repository identity for {slug}.")
                    directory = connection.execute("SELECT authentik_user_pk,username,email,display_name,is_active,retrieved_at FROM horizon_gt_features.member_roster_snapshot WHERE run_id=%s", (source_run,)).fetchall()
                    if not directory:
                        raise RuntimeError(f"Pinned full directory resolver is missing for {slug}/{source_run}.")
                    roster = AuthentikRoster([AuthentikUser(str(x[0]),x[1],x[2],x[3],x[4],x[5]) for x in directory], directory[0][5])
                    raw = connection.execute("SELECT pull_request_number,commit_sha,authentik_user_pk,committed_at,message FROM horizon_gt_features.pr_linked_commit_messages WHERE dagster_run_id=%s AND organization=%s AND repository=%s", (source_run, org, repo)).fetchall()
                    for number, sha, author_pk, committed_at, message in raw:
                        trailer_pks = []
                        trailers, malformed, duplicates = parse_coauthor_trailers_with_counts(message)
                        message_key = (source_run, org, repo, sha)
                        if message_key not in processed_messages:
                            trailer_counts["malformed"] += malformed
                            trailer_counts["duplicate"] += duplicates
                            processed_messages.add(message_key)
                        for trailer in trailers:
                            fake_commit = type("CommitInput", (), {"author_name": "", "author_email": "", "coauthors": (GitCommitCoauthor(trailer.name, trailer.email),)})()
                            resolved = resolve_git_identities([], roster, commit_history=[fake_commit])
                            match = next((identity for identity in resolved if identity.author_email == trailer.email), None)
                            if match is not None and match.authentik_user_pk is not None:
                                trailer_pks.append(match.authentik_user_pk)
                            elif message_key + (trailer.email,) not in processed_trailers:
                                trailer_counts[match.match_method if match else "unmatched"] += 1
                            processed_trailers.add(message_key + (trailer.email,))
                        commits.append(dict(organization=org, repository=repo, pull_request_number=number, commit_sha=sha, authentik_user_pk=author_pk, committed_at=committed_at, trailer_pks=trailer_pks, message=message))
            metric_member = {**member, "username": member["username"]}
            values = compute_review_metrics(member=metric_member, project_members=roster_by_project[project], repositories=repos, pull_requests=prs, reviews=reviews, requests=requests, commits=commits, as_of=run.as_of)
            ratings = compute_survey_metrics(member=member, answers=answers)
            for value in values + ratings:
                bucket = (_ENGINEER_BUCKET if member["role"] == "engineer" else _LEAD_BUCKET)[value.metric_key]
                out.append((member["authentik_user_pk"], project, bucket, value))
        count = store.replace_metric_values(connection, run.ranking_run_id, out, metric_keys=T43_KEYS)
        nulls = [v for *_row, v in out if v.raw_value is None]
        context.add_output_metadata({"ranking_run_id": MetadataValue.text(run.ranking_run_id), "persisted_rows": MetadataValue.int(count), "ranked_members": MetadataValue.int(len(members)), "null_rows": MetadataValue.int(len(nulls)), "null_reasons": MetadataValue.json(dict(Counter(v.missing_reason for v in nulls if v.missing_reason))), "survey_source_proof_id": MetadataValue.text(proof_id), "coauthor_trailer_resolution": MetadataValue.json(dict(trailer_counts)), "integrity": MetadataValue.text("exactly seven role-applicable T4.3 rows per ranked member")})
    return count


@asset_check(asset=review_and_rating_metrics, name="review_rating_metric_integrity", description="Every ranked member has exactly seven applicable T4.3 values; NULL values carry reasons and all finite values are bounded.")
def review_rating_metric_integrity(context: AssetCheckExecutionContext, postgres: PostgresResource) -> AssetCheckResult:
    with postgres.connect() as connection:
        run = store.read_ranking_run(connection, context.run.run_id)
        if run is None:
            return AssetCheckResult(passed=False, description="Ranking run is missing.")
        rows = connection.execute("""SELECT r.authentik_user_pk,r.project_pk,r.role,array_agg(m.metric_key),count(m.metric_key),
             count(*) FILTER(WHERE m.raw_value IS NULL AND (m.missing_reason IS NULL OR btrim(m.missing_reason)='')),
             count(*) FILTER(WHERE m.raw_value IS NOT NULL AND (m.raw_value='NaN'::float8 OR m.raw_value='Infinity'::float8 OR m.raw_value='-Infinity'::float8))
          FROM horizon_ranking.ranked_members r LEFT JOIN horizon_ranking.metric_values m ON m.ranking_run_id=r.ranking_run_id AND m.authentik_user_pk=r.authentik_user_pk AND m.project_pk=r.project_pk AND m.metric_key=ANY(%s)
          WHERE r.ranking_run_id=%s GROUP BY r.authentik_user_pk,r.project_pk,r.role""", (list(T43_KEYS),run.ranking_run_id)).fetchall()
        members = connection.execute("SELECT count(*) FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s", (run.ranking_run_id,)).fetchone()[0]
        proof_id = None
        proof_valid = members == 0
        if members:
            project_ids = [row[0] for row in connection.execute(
                "SELECT DISTINCT project_pk FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s",
                (run.ranking_run_id,),
            ).fetchall()]
            project_seasons = connection.execute(
                "SELECT project_pk,season_type,season_year FROM horizon_gt_features.projects WHERE project_pk=ANY(%s)",
                (project_ids,),
            ).fetchall()
            project_seasons = {project: (season_type, season_year) for project, season_type, season_year in project_seasons}
            season_valid = set(project_seasons) == set(project_ids) and not any(
                season != (run.season_type, run.season_year) for season in project_seasons.values()
            )
            proof = connection.execute("""SELECT dagster_run_id,row_counts FROM horizon_gt_features.source_fetch_runs
                WHERE source_key='survey' AND season_type=%s AND season_year=%s AND status='complete'
                ORDER BY retrieved_at DESC,completed_at DESC,dagster_run_id DESC LIMIT 1""", (run.season_type, run.season_year)).fetchone()
            if proof is not None:
                proof_id, expected = proof
                counts = connection.execute("SELECT count(*) FROM horizon_gt_features.survey_rounds WHERE season_type=%s AND season_year=%s AND last_seen_fetch_run_id=%s", (run.season_type, run.season_year, proof_id)).fetchone()[0]
                answer_count = connection.execute("""SELECT count(*) FROM horizon_gt_features.survey_answers a JOIN horizon_gt_features.survey_rounds r USING(round_id)
                    WHERE r.season_type=%s AND r.season_year=%s AND r.last_seen_fetch_run_id=%s AND a.last_seen_fetch_run_id=%s""", (run.season_type, run.season_year, proof_id, proof_id)).fetchone()[0]
                proof_valid = season_valid and expected.get("survey_rounds") == counts and expected.get("survey_answers") == answer_count
    bad = sum(set(row[3] or []) != _EXPECTED[row[2]] or row[4] != 7 or row[5] or row[6] for row in rows)
    if not proof_valid:
        bad += 1
    return AssetCheckResult(passed=bad == 0, description="T4.3 metric and source-proof integrity passed." if bad == 0 else "T4.3 role-key, value, or source-proof integrity failed.", metadata={"ranked_members": MetadataValue.int(len(rows)), "metric_rows": MetadataValue.int(sum(row[4] for row in rows)), "source_proof_valid": MetadataValue.bool(proof_valid), "source_proof_id": MetadataValue.text(proof_id or "none"), "integrity_violations": MetadataValue.int(bad)})
