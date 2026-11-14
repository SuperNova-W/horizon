-- Synthetic endpoint contract fixture. Apply only to the reserved disposable local DB.
DROP SCHEMA IF EXISTS horizon_api CASCADE;
DROP SCHEMA IF EXISTS horizon_ranking CASCADE;
DROP SCHEMA IF EXISTS horizon_projects CASCADE;
DROP SCHEMA IF EXISTS horizon_gt_features CASCADE;
DO $$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='anon') THEN CREATE ROLE anon NOLOGIN; END IF;
END $$;
CREATE SCHEMA horizon_api;
CREATE SCHEMA horizon_ranking;
CREATE SCHEMA horizon_projects;
CREATE SCHEMA horizon_gt_features;
CREATE TABLE horizon_api.publications (
 domain text NOT NULL, season_type text NOT NULL, season_year integer NOT NULL,
 run_id text NOT NULL, as_of timestamptz NOT NULL, published_at timestamptz NOT NULL,
 previous_run_id text, PRIMARY KEY(domain,season_type,season_year));
CREATE TABLE horizon_api.publication_runs (
 domain text NOT NULL, run_id text NOT NULL, season_type text NOT NULL,
 season_year integer NOT NULL, as_of timestamptz NOT NULL, published_at timestamptz NOT NULL,
 PRIMARY KEY(domain,run_id));
CREATE INDEX ON horizon_api.publication_runs(domain,season_type,season_year,published_at DESC);
CREATE TABLE horizon_api.ranking_leaderboard (
 ranking_run_id uuid NOT NULL, season_type text NOT NULL, season_year integer NOT NULL,
 as_of timestamptz NOT NULL, authentik_user_pk text NOT NULL, project_pk text NOT NULL,
 display_name text NOT NULL, project_name text NOT NULL, role text NOT NULL,
 comparison_group text NOT NULL, comparison_group_label text, status text NOT NULL,
 overall_score double precision, coverage double precision NOT NULL, rank_in_group integer,
 ranked_in_group integer NOT NULL, tenure_semesters integer NOT NULL, bucket_scores jsonb NOT NULL,
 PRIMARY KEY(ranking_run_id,authentik_user_pk,project_pk));
CREATE INDEX ON horizon_api.ranking_leaderboard(ranking_run_id,role,comparison_group,status,rank_in_group);
CREATE TABLE horizon_api.ranking_member_detail (
 ranking_run_id uuid NOT NULL, authentik_user_pk text NOT NULL, project_pk text NOT NULL,
 document jsonb NOT NULL, PRIMARY KEY(ranking_run_id,authentik_user_pk,project_pk));
CREATE TABLE horizon_api.project_summaries (
 run_id text NOT NULL, season_type text NOT NULL, season_year integer NOT NULL,
 as_of timestamptz NOT NULL, project_pk text NOT NULL, friendly_name text NOT NULL,
 window_start date NOT NULL, window_end date NOT NULL, has_sow boolean NOT NULL,
 tasks_total integer NOT NULL, tasks_due integer NOT NULL, tasks_done integer NOT NULL,
 tasks_partial integer NOT NULL, tasks_overdue integer NOT NULL, percent_complete double precision NOT NULL,
 risk_counts jsonb NOT NULL, member_pks text[] NOT NULL, leadership_pks text[] NOT NULL,
 PRIMARY KEY(run_id,project_pk));
CREATE TABLE horizon_api.project_detail (
 run_id text NOT NULL, project_pk text NOT NULL, document jsonb NOT NULL,
 PRIMARY KEY(run_id,project_pk));
CREATE TABLE horizon_api.project_sow_timeline (
 run_id text NOT NULL, project_pk text NOT NULL, document jsonb NOT NULL,
 PRIMARY KEY(run_id,project_pk));
CREATE TABLE horizon_ranking.private_rows (secret text);
CREATE TABLE horizon_projects.private_rows (secret text);
CREATE TABLE horizon_gt_features.private_rows (secret text);

INSERT INTO horizon_api.publication_runs VALUES
 ('ranking','00000000-0000-0000-0000-000000000001','FALL',2026, now()-interval '12 days',now()-interval '10 days'),
 ('ranking','00000000-0000-0000-0000-000000000002','FALL',2026, now()-interval '8 days',now()-interval '1 day');
INSERT INTO horizon_api.publications VALUES
 ('ranking','FALL',2026,'00000000-0000-0000-0000-000000000002',now()-interval '8 days',now()-interval '1 day','00000000-0000-0000-0000-000000000001'),
 ('ranking_final','FALL',2026,'00000000-0000-0000-0000-000000000001',now()-interval '12 days',now()-interval '10 days',NULL),
 ('projects','SPRING',2027,'project-only-new-season',now(),now(),NULL);
INSERT INTO horizon_api.ranking_leaderboard VALUES
 ('00000000-0000-0000-0000-000000000002','FALL',2026,now()-interval '8 days','person-001','project-a','Zara','Alpha','engineer','project:project-a:engineer','Alpha engineers','ranked',91,0.9,1,2,2,'{"delivery":90}'),
 ('00000000-0000-0000-0000-000000000002','FALL',2026,now()-interval '8 days','person-002','project-a','Noah','Alpha','engineer','project:project-a:engineer','Alpha engineers','ranked',82,0.8,2,2,1,'{"delivery":80}'),
 ('00000000-0000-0000-0000-000000000002','FALL',2026,now()-interval '8 days','person-001','project-b','Zara','Beta','tech_lead','club:tech_lead','Tech leads','group_too_small',NULL,0.4,NULL,1,3,'{}'),
 ('00000000-0000-0000-0000-000000000002','FALL',2026,now()-interval '8 days','person-003','project-b','Uma','Beta','tech_lead','club:tech_lead','Tech leads','insufficient_data',NULL,0.2,NULL,1,1,'{}'),
 ('00000000-0000-0000-0000-000000000001','FALL',2026,now()-interval '12 days','person-001','project-a','Zara','Alpha','engineer','project:project-a:engineer','Alpha engineers','ranked',77,0.8,1,2,2,'{}'),
 ('00000000-0000-0000-0000-000000000003','FALL',2026,now(),'person-unpublished','project-secret','Unpublished','Hidden','engineer','project:hidden','Private','ranked',100,1,1,1,1,'{}');
INSERT INTO horizon_api.ranking_member_detail VALUES
 ('00000000-0000-0000-0000-000000000002','person-001','project-a','{"rankingRunId":"00000000-0000-0000-0000-000000000002","asOf":"2026-11-06T00:00:00Z","rubricVersion":"v1","member":{"userPk":"person-001","name":"Zara","role":"engineer","roleTitle":null,"projectPk":"project-a","projectName":"Alpha"},"overall":{"status":"ranked","score":91,"coverage":0.9,"rankInGroup":1,"rankedInGroup":2,"comparisonGroup":"project:project-a:engineer","comparisonGroupLabel":"Alpha engineers"},"buckets":[],"explanation":null,"history":[]}'),
 ('00000000-0000-0000-0000-000000000002','person-001','project-b','{"rankingRunId":"00000000-0000-0000-0000-000000000002","asOf":"2026-11-06T00:00:00Z","rubricVersion":"v1","member":{"userPk":"person-001","name":"Zara","role":"tech_lead","roleTitle":"Lead","projectPk":"project-b","projectName":"Beta"},"overall":{"status":"group_too_small","score":null,"coverage":0.4,"rankInGroup":null,"rankedInGroup":1,"comparisonGroup":"club:tech_lead","comparisonGroupLabel":"Tech leads"},"buckets":[],"explanation":null,"history":[]}');
INSERT INTO horizon_ranking.private_rows VALUES ('private-ranking-attribution');
INSERT INTO horizon_projects.private_rows VALUES ('private-project-material');
INSERT INTO horizon_gt_features.private_rows VALUES ('private-source-contact');
INSERT INTO horizon_api.project_summaries VALUES
 ('project-synthetic','FALL',2026,now(),'project-synthetic','Synthetic project',
  '2026-08-31','2026-12-11',false,0,0,0,0,0,0,'{}',ARRAY[]::text[],ARRAY[]::text[]);
INSERT INTO horizon_api.project_detail VALUES ('project-synthetic','project-synthetic','{}');
INSERT INTO horizon_api.project_sow_timeline VALUES ('project-synthetic','project-synthetic','{}');
GRANT USAGE ON SCHEMA horizon_api TO anon;
GRANT SELECT ON ALL TABLES IN SCHEMA horizon_api TO anon;
REVOKE ALL ON SCHEMA horizon_ranking,horizon_projects,horizon_gt_features FROM anon;
REVOKE ALL ON ALL TABLES IN SCHEMA horizon_ranking,horizon_projects,horizon_gt_features FROM anon;
