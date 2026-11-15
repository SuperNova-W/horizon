"""T4.5 scoring and atomic public ranking publication assets."""

from collections import defaultdict

import psycopg
from dagster import (
    AssetCheckExecutionContext, AssetCheckResult, AssetExecutionContext, AssetIn, AssetKey,
    Failure, MetadataValue, asset, asset_check,
)
from psycopg.types.json import Jsonb

from ..ranking import store
from ..ranking.explanations import is_valid_stored
from ..ranking.metrics_code import MetricValue
from ..ranking.read_models import RankingDocument, public_explanation, public_metric_evidence
from ..ranking.read_models import validate_file_type_evidence
from ..ranking.rubric import Rubric
from ..ranking.scoring import MemberScore, score_group
from .ranking_explanations import validated_member_inputs
from ..storage import PostgresResource


def _role_metric_keys(role_rubric):
    return {metric.key for bucket in role_rubric.buckets for metric in bucket.metrics}


def _load_score_input(connection, run_id: str, rubric: Rubric):
    members = connection.execute(
        """SELECT authentik_user_pk, project_pk, role, comparison_group
           FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s
           ORDER BY comparison_group, project_pk, authentik_user_pk""",
        (run_id,),
    ).fetchall()
    metric_rows = connection.execute(
        """SELECT authentik_user_pk, project_pk, metric_key, raw_value, missing_reason,
                  evidence, percentile, group_size
           FROM horizon_ranking.metric_values WHERE ranking_run_id=%s
           ORDER BY authentik_user_pk, project_pk, metric_key""",
        (run_id,),
    ).fetchall()
    rows_by_member: dict[tuple[str, str], dict[str, MetricValue]] = defaultdict(dict)
    derived = {}
    for user_pk, project_pk, key, raw, reason, evidence, percentile, group_size in metric_rows:
        rows_by_member[(user_pk, project_pk)][key] = MetricValue(key, raw, reason, dict(evidence or {}))
        derived[(user_pk, project_pk, key)] = (percentile, group_size)
    expected_keys = {role: _role_metric_keys(spec) for role, spec in rubric.roles.items()}
    groups = defaultdict(dict)
    member_roles = {}
    for user_pk, project_pk, role, group in members:
        if role not in rubric.roles:
            raise ValueError(f"Unsupported ranking role {role!r} in stored run.")
        key = (user_pk, project_pk)
        actual = set(rows_by_member[key])
        if actual != expected_keys[role]:
            raise ValueError("T4.5 requires one metric row per applicable rubric metric for every member.")
        member_roles[key] = role
        groups[(role, group)][f"{user_pk}\0{project_pk}"] = rows_by_member[key]
    return members, groups, member_roles, derived


def _drop_metrics_outside_rubric(connection, run_id: str, rubric) -> int:
    """Remove metric rows the run's rubric does not score.

    Upstream metric assets compute every known metric (for example survey
    ratings). A rubric version can leave some out (v2 ignores surveys), so the
    unused rows are removed from this non-final run before scoring; every
    later check then sees exactly the rubric's metrics.
    """
    removed = 0
    for role, spec in rubric.roles.items():
        removed += connection.execute(
            """DELETE FROM horizon_ranking.metric_values v
               USING horizon_ranking.ranked_members m
               WHERE v.ranking_run_id=%s AND m.ranking_run_id=v.ranking_run_id
                 AND m.authentik_user_pk=v.authentik_user_pk AND m.project_pk=v.project_pk
                 AND m.role=%s AND NOT (v.metric_key = ANY(%s))""",
            (run_id, role, sorted(_role_metric_keys(spec))),
        ).rowcount
    return removed


def _write_scores(connection, run_id: str, members, groups, rubric):
    scores_by_identity: dict[tuple[str, str], MemberScore] = {}
    for (role, _group), rows in groups.items():
        scores = score_group(rows, rubric.roles[role], rubric.rules)
        for compound_key, score in scores.items():
            user_pk, project_pk = compound_key.split("\0", 1)
            scores_by_identity[(user_pk, project_pk)] = score

    metric_updates = []
    score_inserts = []
    for user_pk, project_pk, role, _group in members:
        identity = (user_pk, project_pk)
        score = scores_by_identity[identity]
        for metric_key, metric_score in score.metrics.items():
            metric_updates.append((metric_score.percentile, metric_score.group_size,
                                   metric_score.missing_reason, run_id, user_pk, project_pk, metric_key))
        buckets = {
            key: {"score": value.score, "metricCoverage": value.metric_coverage}
            for key, value in score.buckets.items()
        }
        score_inserts.append((run_id, user_pk, project_pk, Jsonb(buckets), score.overall_score,
                              score.coverage, score.status, score.rank_in_group, score.ranked_in_group))
    if metric_updates:
        with connection.cursor() as cursor:
            cursor.executemany(
                """UPDATE horizon_ranking.metric_values
                   SET percentile=%s, group_size=%s, missing_reason=%s
                   WHERE ranking_run_id=%s AND authentik_user_pk=%s AND project_pk=%s AND metric_key=%s""",
                metric_updates,
            )
    if score_inserts:
        with connection.cursor() as cursor:
            cursor.executemany(
                """INSERT INTO horizon_ranking.member_scores
                   (ranking_run_id,authentik_user_pk,project_pk,buckets,overall_score,coverage,status,
                    rank_in_group,ranked_in_group)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                score_inserts,
            )
    connection.execute(
        "UPDATE horizon_ranking.ranking_runs SET status='scored' WHERE ranking_run_id=%s AND status='running'",
        (run_id,),
    )
    if connection.execute("SELECT status FROM horizon_ranking.ranking_runs WHERE ranking_run_id=%s", (run_id,)).fetchone()[0] != "scored":
        raise RuntimeError("Ranking run did not transition to scored.")
    return scores_by_identity


def _verify_scored_terminal(connection, run_id: str, rubric: Rubric):
    rows = connection.execute(
        """SELECT r.authentik_user_pk,r.project_pk,r.role,m.status,m.overall_score,m.coverage,
                  m.rank_in_group,m.ranked_in_group,m.buckets
           FROM horizon_ranking.ranked_members r
           LEFT JOIN horizon_ranking.member_scores m USING (ranking_run_id,authentik_user_pk,project_pk)
           WHERE r.ranking_run_id=%s""", (run_id,),
    ).fetchall()
    metric_rows = connection.execute(
        """SELECT authentik_user_pk,project_pk,metric_key,percentile,group_size
           FROM horizon_ranking.metric_values WHERE ranking_run_id=%s""", (run_id,),
    ).fetchall()
    by_member = defaultdict(set)
    for user, project, metric, _percentile, group_size in metric_rows:
        if group_size is None:
            raise ValueError("Terminal score is missing persisted metric group sizes.")
        by_member[(user, project)].add(metric)
    for user, project, role, status, overall, coverage, rank, count, buckets in rows:
        if status is None or not isinstance(buckets, dict) or not isinstance(coverage, (int, float)):
            raise ValueError("Terminal scored run has incomplete member scores.")
        if role not in rubric.roles or by_member[(user, project)] != _role_metric_keys(rubric.roles[role]):
            raise ValueError("Terminal scored run has incomplete or role-inapplicable metrics.")
        expected_buckets = {bucket.key for bucket in rubric.roles[role].buckets}
        if set(buckets) != expected_buckets:
            raise ValueError("Terminal scored run has incomplete rubric buckets.")
        for bucket_value in buckets.values():
            if not isinstance(bucket_value, dict) or set(bucket_value) != {"score", "metricCoverage"}:
                raise ValueError("Terminal scored run has malformed bucket score data.")
            bucket_score = bucket_value["score"]
            bucket_coverage = bucket_value["metricCoverage"]
            if bucket_score is not None and not (0 <= bucket_score <= 100):
                raise ValueError("Terminal scored run contains an out-of-range bucket score.")
            if not isinstance(bucket_coverage, (int, float)) or not (0 <= bucket_coverage <= 1):
                raise ValueError("Terminal scored run contains invalid bucket coverage.")
        if status == "ranked" and (overall is None or rank is None or count is None):
            raise ValueError("Terminal ranked row is missing its score or rank.")
        if status != "ranked" and (overall is not None or rank is not None or count is not None):
            raise ValueError("Terminal unranked row has rank fields or an overall score.")
    if len(rows) != connection.execute("SELECT count(*) FROM horizon_ranking.member_scores WHERE ranking_run_id=%s", (run_id,)).fetchone()[0]:
        raise ValueError("Terminal scored run contains orphan member scores.")
    return len(rows)


def _score_integrity_report(connection, run_id: str) -> dict[str, int]:
    member_count = connection.execute(
        "SELECT count(*) FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s", (run_id,)
    ).fetchone()[0]
    score_count = connection.execute(
        "SELECT count(*) FROM horizon_ranking.member_scores WHERE ranking_run_id=%s", (run_id,)
    ).fetchone()[0]
    missing_scores = connection.execute("""SELECT count(*) FROM horizon_ranking.ranked_members r
        LEFT JOIN horizon_ranking.member_scores s USING (ranking_run_id,authentik_user_pk,project_pk)
        WHERE r.ranking_run_id=%s AND s.ranking_run_id IS NULL""",(run_id,)).fetchone()[0]
    bad_fields = connection.execute("""SELECT count(*) FROM horizon_ranking.member_scores s
        WHERE s.ranking_run_id=%s AND (
          (s.status='ranked' AND (s.overall_score IS NULL OR s.rank_in_group IS NULL OR s.ranked_in_group IS NULL)) OR
          (s.status<>'ranked' AND (s.overall_score IS NOT NULL OR s.rank_in_group IS NOT NULL OR s.ranked_in_group IS NOT NULL)))""",(run_id,)).fetchone()[0]
    bad_ranks = connection.execute("""SELECT count(*) FROM horizon_ranking.member_scores s
        JOIN horizon_ranking.ranked_members r USING (ranking_run_id,authentik_user_pk,project_pk)
        WHERE s.ranking_run_id=%s AND s.status='ranked' AND (
          s.rank_in_group <> 1 + (SELECT count(*) FROM horizon_ranking.member_scores x
            JOIN horizon_ranking.ranked_members y USING (ranking_run_id,authentik_user_pk,project_pk)
            WHERE x.ranking_run_id=s.ranking_run_id AND x.status='ranked'
              AND y.comparison_group=r.comparison_group AND x.overall_score>s.overall_score+1e-9)
          OR s.ranked_in_group <> (SELECT count(*) FROM horizon_ranking.member_scores x
            JOIN horizon_ranking.ranked_members y USING (ranking_run_id,authentik_user_pk,project_pk)
            WHERE x.ranking_run_id=s.ranking_run_id AND x.status='ranked'
              AND y.comparison_group=r.comparison_group))""",(run_id,)).fetchone()[0]
    nulls = connection.execute("SELECT count(*) FROM horizon_ranking.metric_values WHERE ranking_run_id=%s AND raw_value IS NULL",(run_id,)).fetchone()[0]
    groups = connection.execute("SELECT count(DISTINCT comparison_group) FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s",(run_id,)).fetchone()[0]
    return {"member_rows":member_count,"score_rows":score_count,"missing_scores":missing_scores,
            "bad_fields":bad_fields,"bad_ranks":bad_ranks,"null_metric_rows":nulls,
            "comparison_groups":groups,"integrity_violations":missing_scores+abs(member_count-score_count)+bad_fields+bad_ranks}


def _published_read_models_match(connection, run_id: str) -> tuple[bool, int, int]:
    expected = set(connection.execute("""SELECT authentik_user_pk,project_pk
        FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s""",(run_id,)).fetchall())
    leaders = set(connection.execute("""SELECT authentik_user_pk,project_pk
        FROM horizon_api.ranking_leaderboard WHERE ranking_run_id=%s""",(run_id,)).fetchall())
    docs = connection.execute("""SELECT authentik_user_pk,project_pk,document
        FROM horizon_api.ranking_member_detail WHERE ranking_run_id=%s""",(run_id,)).fetchall()
    document_ids = set()
    valid_documents = True
    for user_pk, project_pk, document in docs:
        document_ids.add((user_pk,project_pk))
        try:
            parsed = RankingDocument.model_validate(document)
        except Exception:
            valid_documents = False
            continue
        valid_documents = valid_documents and parsed.ranking_run_id == run_id
        valid_documents = valid_documents and parsed.member.user_pk == user_pk and parsed.member.project_pk == project_pk
    private_evidence = {(user, project): evidence for user, project, evidence in connection.execute("SELECT authentik_user_pk,project_pk,file_type_evidence FROM horizon_ranking.ranked_members WHERE ranking_run_id=%s",(run_id,)).fetchall()}
    serving_evidence = {(user, project): evidence for user, project, evidence in connection.execute("SELECT authentik_user_pk,project_pk,file_type_evidence FROM horizon_api.ranking_leaderboard WHERE ranking_run_id=%s",(run_id,)).fetchall()}
    capability_matches = private_evidence.keys() == serving_evidence.keys()
    if capability_matches:
        for key, value in private_evidence.items():
            try:
                capability_matches = capability_matches and validate_file_type_evidence(value) == validate_file_type_evidence(serving_evidence[key])
            except (TypeError, ValueError):
                capability_matches = False
                break
    return leaders == expected and document_ids == expected and valid_documents and capability_matches, len(leaders), len(docs)


def _pointer_preserves_published_run(connection, run_id: str, pointer_id: str | None) -> bool:
    if pointer_id is None:
        return False
    if pointer_id == run_id:
        return True
    prior = connection.execute("""SELECT season_type,season_year,published_at FROM horizon_api.publication_runs
        WHERE domain='ranking' AND run_id=%s""", (run_id,)).fetchone()
    current = connection.execute("""SELECT season_type,season_year,published_at FROM horizon_api.publication_runs
        WHERE domain='ranking' AND run_id=%s""", (pointer_id,)).fetchone()
    return prior is not None and current is not None and prior[:2] == current[:2] and current[2] >= prior[2]


@asset(
    key=AssetKey(["horizon_ranking", "member_scores"]),
    deps=[AssetKey(["horizon_ranking", "code_and_tenure_metrics"]), AssetKey(["horizon_ranking", "review_and_rating_metrics"]), AssetKey(["horizon_ranking", "delivery_metrics"]), AssetKey(["horizon_ranking", "ranked_members"])],
    group_name="22_ranking_scoring", kinds={"python", "postgres"},
    owners=["team:MichaelHiddenMB"], tags={"spec": "T4.5"},
    description="T4.5: Scores complete role-applicable metric rows without rounding and persists immutable percentiles and member scores.",
    metadata={"table": "horizon_ranking.member_scores", "track_owner": "team:MichaelHiddenMB", "feature": "T4.5"},
)
def member_scores(context: AssetExecutionContext, postgres: PostgresResource) -> int:
    try:
        with postgres.connect() as connection:
            run = store.read_ranking_run(connection, context.run.run_id, for_update=True)
            if run is None:
                raise ValueError("No T4.1 ranking run exists for this Dagster run.")
            definition_row = connection.execute(
                "SELECT definition FROM horizon_ranking.rubric_versions WHERE rubric_version=%s",
                (run.rubric_version,),
            ).fetchone()
            if definition_row is None:
                raise ValueError("The persisted rubric version is missing.")
            rubric = Rubric.model_validate(definition_row[0])
            if run.status in {"scored", "published"}:
                count = _verify_scored_terminal(connection, run.ranking_run_id, rubric)
                context.add_output_metadata({"ranking_run_id": MetadataValue.text(run.ranking_run_id),
                                             "member_rows": MetadataValue.int(count),
                                             "retry": MetadataValue.text("read-only terminal verification"),
                                             "null_rows": MetadataValue.int(connection.execute("SELECT count(*) FROM horizon_ranking.metric_values WHERE ranking_run_id=%s AND raw_value IS NULL", (run.ranking_run_id,)).fetchone()[0])})
                return count
            if run.status != "running" or run.is_final:
                raise ValueError("Only a non-final running ranking run can be scored.")
            _drop_metrics_outside_rubric(connection, run.ranking_run_id, rubric)
            members, groups, _roles, derived = _load_score_input(connection, run.ranking_run_id, rubric)
            _write_scores(connection, run.ranking_run_id, members, groups, rubric)
            null_count = connection.execute("SELECT count(*) FROM horizon_ranking.metric_values WHERE ranking_run_id=%s AND raw_value IS NULL", (run.ranking_run_id,)).fetchone()[0]
            context.add_output_metadata({"ranking_run_id": MetadataValue.text(run.ranking_run_id),
                                         "member_rows": MetadataValue.int(len(members)),
                                         "metric_rows": MetadataValue.int(len(derived)),
                                         "null_rows": MetadataValue.int(null_count),
                                         "comparison_groups": MetadataValue.int(len(groups)),
                                         "rubric_version": MetadataValue.text(run.rubric_version)})
            return len(members)
    except Exception:
        # The scoring transaction rolls back. Do not expose database or private
        # source details through persisted failure_reason.
        try:
            with postgres.connect() as connection:
                connection.execute("""UPDATE horizon_ranking.ranking_runs SET status='failed',failure_reason=%s
                    WHERE dagster_run_id=%s AND status='running'""",
                    ("T4.5 scoring failed; inspect the Dagster event log.", context.run.run_id))
        except Exception:
            pass
        raise


@asset_check(asset=member_scores, name="member_score_integrity", description="Checks role metric coverage, rank fields and score row integrity.")
def member_score_integrity(context: AssetCheckExecutionContext, postgres: PostgresResource) -> AssetCheckResult:
    with postgres.connect() as connection:
        run = store.read_ranking_run(connection, context.run.run_id)
        if run is None:
            return AssetCheckResult(passed=False, description="Ranking run is missing.")
        report = _score_integrity_report(connection, run.ranking_run_id)
    passed = report["integrity_violations"] == 0 and run.status in {"scored", "published"}
    return AssetCheckResult(passed=passed,
        description="Score rows and ranks are structurally complete." if passed else "Score rows contain missing members, rank or status violations.",
        metadata={"member_rows": MetadataValue.int(report["member_rows"]),
                  "score_rows": MetadataValue.int(report["score_rows"]),
                  "null_metric_rows": MetadataValue.int(report["null_metric_rows"]),
                  "comparison_groups": MetadataValue.int(report["comparison_groups"]),
                  "integrity_violations": MetadataValue.int(report["integrity_violations"])})


def _document_rows(connection, run, rubric: Rubric):
    # Rebuild the exact explanation allowlist from the current scored rows while
    # still inside the publisher's transaction. This protects direct publisher
    # subsets as well as the blocking asset check in the complete job.
    explanation_inputs = {
        (item["user_pk"], item["project_pk"]): item
        for item in validated_member_inputs(connection, run.ranking_run_id, rubric)
    }
    member_rows = connection.execute("""SELECT r.authentik_user_pk,r.project_pk,r.role,r.display_name,
              r.role_title,r.project_name,r.comparison_group,r.tenure_semesters,r.file_type_evidence,
              s.buckets,s.overall_score,s.coverage,s.status,s.rank_in_group,s.ranked_in_group,s.explanation
           FROM horizon_ranking.ranked_members r JOIN horizon_ranking.member_scores s
             USING (ranking_run_id,authentik_user_pk,project_pk)
           WHERE r.ranking_run_id=%s ORDER BY r.comparison_group,s.rank_in_group NULLS LAST,r.authentik_user_pk""", (run.ranking_run_id,)).fetchall()
    prior_rows = connection.execute("""SELECT l.run_id,l.as_of,d.document
           FROM horizon_api.publication_runs l
           JOIN horizon_api.ranking_member_detail d ON d.ranking_run_id=l.run_id::uuid
           WHERE l.domain='ranking' AND l.season_type=%s AND l.season_year=%s
             AND l.run_id<>%s
           ORDER BY l.published_at ASC,l.run_id ASC""",
        (run.season_type,run.season_year,run.ranking_run_id)).fetchall()
    histories: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for prior_id, prior_as_of, doc in prior_rows:
        member = doc.get("member", {})
        key = (member.get("userPk"), member.get("projectPk"))
        if key[0] and key[1]:
            overall = doc.get("overall", {})
            histories[key].append({"rankingRunId": prior_id, "asOf": prior_as_of.isoformat(),
                                   "status": overall.get("status"), "overallScore": overall.get("score"),
                                   "rankInGroup": overall.get("rankInGroup")})
    metrics = connection.execute("""SELECT authentik_user_pk,project_pk,metric_key,raw_value,percentile,
               group_size,missing_reason,evidence FROM horizon_ranking.metric_values
           WHERE ranking_run_id=%s""", (run.ranking_run_id,)).fetchall()
    metrics_by_member = defaultdict(dict)
    for row in metrics:
        user, project, key, raw, percentile, group_size, reason, evidence = row
        metrics_by_member[(user,project)][key] = (raw, percentile, group_size, reason, dict(evidence or {}))
    docs, leaders = [], []
    for row in member_rows:
        (user,project,role,name,title,project_name,group,tenure,file_type_evidence,buckets,overall,coverage,status,rank,ranked_count,explanation) = row
        file_type_evidence = validate_file_type_evidence(file_type_evidence)
        spec = rubric.roles[role]
        expected_bucket_keys = {bucket.key for bucket in spec.buckets}
        expected_input = explanation_inputs.get((user, project))
        if expected_input is None or not is_valid_stored(
            explanation,
            bucket_keys=expected_bucket_keys,
            input_sha256=expected_input["input_sha256"],
        ):
            raise ValueError("T4.6 explanation is missing or fails its private validation contract.")
        group_label = f"Engineers on {project_name}" if role == "engineer" else "All tech leads"
        explanation_model, notes = public_explanation(explanation)
        bucket_documents = []
        for bucket in spec.buckets:
            score_data = (buckets or {}).get(bucket.key, {"score": None, "metricCoverage": 0})
            metric_documents = []
            for metric in bucket.metrics:
                metric_data = metrics_by_member[(user,project)].get(metric.key)
                if metric_data is None:
                    raise ValueError("Published member is missing a role-applicable metric row.")
                raw, percentile, group_size, reason, evidence = metric_data
                metric_documents.append({"key":metric.key,"label":metric.label,"unit":metric.unit,
                    "direction":metric.direction,"share":metric.share/100.0,"rawValue":raw,
                    "percentile":percentile,"groupSize":group_size,"missingReason":reason,
                    "evidence":public_metric_evidence(metric.key,evidence)})
            bucket_documents.append({"key":bucket.key,"label":bucket.label,"weight":bucket.weight/100.0,
                "score":score_data.get("score"),"metricCoverage":score_data.get("metricCoverage",0),
                "note":notes.get(bucket.key),"metrics":metric_documents})
        history = histories[(user,project)]
        history.append({"rankingRunId":run.ranking_run_id,"asOf":run.as_of.isoformat(),"status":status,
                        "overallScore":overall,"rankInGroup":rank})
        document = RankingDocument.model_validate({"rankingRunId":run.ranking_run_id,"asOf":run.as_of.isoformat(),
            "rubricVersion":run.rubric_version,
            "member":{"userPk":user,"name":name,"role":role,"roleTitle":title,"projectPk":project,"projectName":project_name},
            "overall":{"status":status,"score":overall,"coverage":coverage,"rankInGroup":rank,
                "rankedInGroup":ranked_count,"comparisonGroup":group,"comparisonGroupLabel":group_label},
            "buckets":bucket_documents,"explanation":explanation_model,"history":history}).model_dump(mode="json",by_alias=True)
        docs.append((run.ranking_run_id,user,project,Jsonb(document)))
        bucket_scores = {key:(value or {}).get("score") for key,value in (buckets or {}).items()}
        leaders.append((run.ranking_run_id,run.season_type,run.season_year,run.as_of,user,project,name,
            project_name,role,group,group_label,status,overall,coverage,rank,ranked_count,tenure,Jsonb(bucket_scores),Jsonb(file_type_evidence)))
    return leaders, docs


@asset(
    key=AssetKey(["horizon_api", "publish_ranking"]),
    ins={
        "member_scores": AssetIn(key=AssetKey(["horizon_ranking", "member_scores"])),
        "member_explanations": AssetIn(key=AssetKey(["horizon_ranking", "member_explanations"])),
    },
    group_name="24_ranking_publish", kinds={"python", "postgres"},
    owners=["team:MichaelHiddenMB"], tags={"spec":"T4.5"},
    description="T4.5: Validates and publishes ranking read models, immutable run history and current pointer atomically.",
    metadata={"table":"horizon_api.ranking_leaderboard,horizon_api.ranking_member_detail,horizon_api.publication_runs",
              "track_owner":"team:MichaelHiddenMB","feature":"T4.5"},
)
def publish_ranking(
    context: AssetExecutionContext,
    member_scores: int,
    member_explanations: int,
    postgres: PostgresResource,
) -> int:
    if member_scores != member_explanations:
        raise Failure(description="T4.6 explanation count does not match the scored-member count.")
    run_id = None
    try:
        with postgres.connect() as connection:
            run = store.read_ranking_run(connection, context.run.run_id, for_update=True)
            if run is None:
                raise ValueError("No T4.1 ranking run exists for this Dagster run.")
            run_id = run.ranking_run_id
            definition = connection.execute("SELECT definition FROM horizon_ranking.rubric_versions WHERE rubric_version=%s", (run.rubric_version,)).fetchone()
            if definition is None:
                raise ValueError("Persisted rubric version is missing.")
            rubric = Rubric.model_validate(definition[0])
            connection.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                (f"horizon_api.ranking:{run.season_type}:{run.season_year}",))
            pointer = connection.execute("""SELECT run_id FROM horizon_api.publications
                WHERE domain='ranking' AND season_type=%s AND season_year=%s FOR UPDATE""",
                (run.season_type,run.season_year)).fetchone()
            current_pointer = pointer[0] if pointer else None
            if run.status == "published":
                ledger = connection.execute("""SELECT season_type,season_year,as_of,published_at FROM horizon_api.publication_runs
                    WHERE domain='ranking' AND run_id=%s""", (run_id,)).fetchone()
                doc_rows = connection.execute("SELECT document FROM horizon_api.ranking_member_detail WHERE ranking_run_id=%s", (run_id,)).fetchall()
                count = len(doc_rows)
                leader_count = connection.execute("SELECT count(*) FROM horizon_api.ranking_leaderboard WHERE ranking_run_id=%s", (run_id,)).fetchone()[0]
                expected_count = connection.execute("SELECT count(*) FROM horizon_ranking.member_scores WHERE ranking_run_id=%s", (run_id,)).fetchone()[0]
                try:
                    for (document,) in doc_rows:
                        RankingDocument.model_validate(document)
                except Exception as validation_error:
                    raise ValueError("Existing published documents fail the shared read-model contract.") from validation_error
                matches, leader_count, count = _published_read_models_match(connection, run_id)
                if ledger is None or ledger[:3] != (run.season_type,run.season_year,run.as_of) or not matches or expected_count != count:
                    raise ValueError("Published run ledger or documents do not match the immutable run.")
                if not _pointer_preserves_published_run(connection,run_id,current_pointer):
                    raise ValueError("Published run has no current or newer publication pointer.")
                context.add_output_metadata({"ranking_run_id":MetadataValue.text(run_id),
                    "published_rows":MetadataValue.int(count),"published_at":MetadataValue.text(ledger[3].isoformat()),
                    "retry":MetadataValue.text("verified read-only retry"),"current_pointer":MetadataValue.text(current_pointer or "none")})
                return count
            if run.status != "scored" or run.is_final:
                raise ValueError("Only a scored, non-final new ranking run may be published.")
            if current_pointer == run_id:
                raise ValueError("A scored run cannot already be the publication pointer.")
            _verify_scored_terminal(connection, run_id, rubric)
            leaders, docs = _document_rows(connection,run,rubric)
            with connection.cursor() as cursor:
                for offset in range(0,len(leaders),500):
                    cursor.executemany("""INSERT INTO horizon_api.ranking_leaderboard
                      (ranking_run_id,season_type,season_year,as_of,authentik_user_pk,project_pk,display_name,project_name,
                       role,comparison_group,comparison_group_label,status,overall_score,coverage,rank_in_group,ranked_in_group,
                       tenure_semesters,bucket_scores,file_type_evidence) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                       leaders[offset:offset+500])
                for offset in range(0,len(docs),500):
                    cursor.executemany("""INSERT INTO horizon_api.ranking_member_detail
                      (ranking_run_id,authentik_user_pk,project_pk,document) VALUES (%s,%s,%s,%s)""",docs[offset:offset+500])
            inserted = connection.execute("SELECT count(*) FROM horizon_api.ranking_leaderboard WHERE ranking_run_id=%s", (run_id,)).fetchone()[0]
            details = connection.execute("SELECT count(*) FROM horizon_api.ranking_member_detail WHERE ranking_run_id=%s", (run_id,)).fetchone()[0]
            expected_members = connection.execute("SELECT count(*) FROM horizon_ranking.member_scores WHERE ranking_run_id=%s", (run_id,)).fetchone()[0]
            matches, exact_leaders, exact_details = _published_read_models_match(connection, run_id)
            if not matches or exact_leaders != expected_members or exact_details != member_scores:
                raise ValueError("Published read-model rows failed member identity and document integrity checks.")
            connection.execute("""INSERT INTO horizon_api.publication_runs
                (domain,run_id,season_type,season_year,as_of,published_at)
                VALUES ('ranking',%s,%s,%s,%s,now())""",(run_id,run.season_type,run.season_year,run.as_of))
            connection.execute("""INSERT INTO horizon_api.publications
                (domain,season_type,season_year,run_id,as_of,published_at,previous_run_id)
                VALUES ('ranking',%s,%s,%s,%s,now(),%s)
                ON CONFLICT (domain,season_type,season_year) DO UPDATE SET
                  run_id=EXCLUDED.run_id,as_of=EXCLUDED.as_of,published_at=EXCLUDED.published_at,
                  previous_run_id=EXCLUDED.previous_run_id""",
                (run.season_type,run.season_year,run_id,run.as_of,current_pointer))
            updated = connection.execute("UPDATE horizon_ranking.ranking_runs SET status='published',published_at=now() WHERE ranking_run_id=%s AND status='scored' AND NOT is_final",(run_id,))
            if updated.rowcount != 1:
                raise ValueError("The ranking run status changed before publication completed.")
            published_at=connection.execute("SELECT published_at FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=%s",(run_id,)).fetchone()[0]
            context.add_output_metadata({"ranking_run_id":MetadataValue.text(run_id),"leaderboard_rows":MetadataValue.int(inserted),
                "detail_rows":MetadataValue.int(details),"published_at":MetadataValue.text(published_at.isoformat()),
                "previous_run_id":MetadataValue.text(current_pointer or "none"),"documents_validated":MetadataValue.bool(True)})
            return details
    except Exception as error:
        # The publication transaction has rolled back before this separate,
        # sanitized terminal transition. Never mutate an already published run.
        if run_id is not None:
            try:
                with postgres.connect() as connection:
                    connection.execute("""UPDATE horizon_ranking.ranking_runs
                        SET status='failed',failure_reason=%s WHERE ranking_run_id=%s AND status='scored' AND NOT is_final""",
                        ("T4.5 publication failed; inspect the Dagster event log.",run_id))
            except Exception:
                pass
        refusal = "Only a scored, non-final new ranking run may be published."
        description = refusal if str(error) == refusal else "T4.5 publication failed; inspect the Dagster event log."
        raise Failure(description=description) from error


@asset_check(asset=publish_ranking, name="ranking_publication_integrity", description="Checks the current publication and immutable read-model ledger.")
def ranking_publication_integrity(context: AssetCheckExecutionContext, postgres: PostgresResource) -> AssetCheckResult:
    with postgres.connect() as connection:
        run = store.read_ranking_run(connection, context.run.run_id)
        if run is None:
            return AssetCheckResult(passed=False,description="Ranking run is missing.")
        pointer = connection.execute("SELECT run_id FROM horizon_api.publications WHERE domain='ranking' AND season_type=%s AND season_year=%s",(run.season_type,run.season_year)).fetchone()
        ledger = connection.execute("SELECT 1 FROM horizon_api.publication_runs WHERE domain='ranking' AND run_id=%s",(run.ranking_run_id,)).fetchone()
        matches, leaderboard, details = _published_read_models_match(connection,run.ranking_run_id)
        is_current_or_newer = _pointer_preserves_published_run(connection,run.ranking_run_id,pointer[0] if pointer else None)
        passed = run.status == "published" and is_current_or_newer and ledger is not None and matches
    return AssetCheckResult(passed=passed,description="Publication pointer, ledger and read models agree." if passed else "Publication integrity checks failed.",metadata={"leaderboard_rows":MetadataValue.int(leaderboard),"detail_rows":MetadataValue.int(details),"published_ranked_rows":MetadataValue.int(leaderboard),"published_member_rows":MetadataValue.int(details)})
