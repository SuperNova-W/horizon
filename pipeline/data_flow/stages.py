"""Plain names for the phases, stages and steps of the pipeline, as the data flow page shows them.

A stage is a Dagster asset group (``graph_layout.py``) and a step is an asset. A new group needs an entry in
``STAGES`` and a new asset needs one in ``STEPS``; ``tests/test_data_flow.py`` fails until both exist.
"""

# The value of the run tag `horizon/phase`: (title, how often it runs)
PHASES = {
    "sources": ("Collect", "Once a run"),
    "repository": ("Read repositories", "Once for each repository"),
    "projects": ("Judge projects", "Once a run"),
    "ranking": ("Rank members", "Once a run"),
}

# Dagster group: (phase, title, what it does, step and number to show on the card, label of that number)
STAGES = {
    "00_prepare_database": ("sources", "Prepare database", "Adds any missing tables and permissions.", None, None, ""),
    "01_collect_club_data": ("sources", "Collect club data",
        "Gets projects, members, repositories, pull requests, SOW files and surveys.",
        "peopleportal_projects", "projects", "projects"),
    "02_read_repository": ("repository", "Read code",
        "Clones a repository and reads who last changed each line.", "blame_records", "records", "lines read"),
    "03_link_authors": ("repository", "Match authors",
        "Links every line and commit to a club member, or marks it as unknown.",
        "git_commit_history", "parsed_records", "commits"),
    "04_code_ownership": ("repository", "Code ownership",
        "Counts the lines each member owns, without generated files.", "eligible_file_ownership", "eligible_lines", "lines"),
    "05_reviews_and_commits": ("repository", "Reviews and commits",
        "Counts reviews and lists the commits behind each pull request.",
        "member_pr_review_counts", "submitted_reviews_observed", "reviews"),
    "06_finish_repository": ("repository", "Finish repository",
        "Marks the repository complete, so later stages may use it.", None, None, ""),
    "07_check_sow": ("projects", "Check the SOW",
        "Splits each SOW into tasks and looks for the work that proves them.", "sow_tasks", "tasks", "SOW tasks"),
    "08_project_health": ("projects", "Project health",
        "Measures pace, reviews and ownership, flags risks and scores health.",
        "project_health", "projects", "projects"),
    "09_publish_projects": ("projects", "Publish projects", "Puts the finished project pages live in one step.",
        "publish_projects", "projects", "projects live"),
    "10_rank_members": ("ranking", "Rank members",
        "Scores engineers and tech leads with the rubric and explains each score.",
        "ranked_members", "persisted_rows", "members"),
    "11_publish_ranking": ("ranking", "Publish rankings", "Puts the new rankings live in one step.",
        "publish_ranking", "leaderboard_rows", "members live"),
}

# Links between stages that run automation makes instead of an asset dependency (pipeline/automation.py).
HANDOFFS = [("01_collect_club_data", "02_read_repository")]

# Where data comes in and goes out: (name, what, steps that read or write it)
SOURCES = [
    ("People Portal", "Projects, SOW files, surveys", ["peopleportal_projects", "sow_documents", "survey_responses"]),
    ("Gitea", "Code, commits, reviews", ["project_repositories", "gitea_pull_requests", "gitea_repository",
        "gitea_pull_request_reviews", "gitea_pull_request_commits", "gitea_pushed_commits"]),
    ("Authentik", "Members and roles", ["authentik_users"]),
]
OUTPUTS = [
    ("Project pages", "Health, SOW progress, findings", ["publish_projects"]),
    ("Rankings", "Engineers and tech leads", ["publish_ranking"]),
]

# Asset: (name, what it does)
STEPS = {
    "feature_store_schema": ("Create tables", "Adds missing tables, columns and read permissions. It never removes any."),
    "peopleportal_projects": ("Get projects", "Gets this semester's projects, members and roles."),
    "project_repositories": ("Find repositories", "Lists every repository that belongs to a project."),
    "gitea_pull_requests": ("Get pull requests", "Gets every pull request, review and review request."),
    "persist_project_sources": ("Save club data", "Saves projects, members, repositories and pull requests together, or not at all."),
    "sow_documents": ("Get SOW files", "Downloads each project's SOW and checks its size, type and fingerprint."),
    "survey_responses": ("Get surveys", "Gets the semester's survey answers."),
    "persist_survey_responses": ("Save surveys", "Checks the answers and saves them."),
    "gitea_repository": ("Find the repository", "Gets the clone address and the default branch."),
    "authentik_users": ("Load member list", "Loads the member list this run uses to recognise authors."),
    "blame_capture": ("Clone and blame", "Clones the repository and asks Git who last changed each line."),
    "blame_records": ("Read line authors", "Turns Git's answer into one record for each line."),
    "gitea_pull_request_reviews": ("Get reviews", "Gets the reviews left on this repository's pull requests."),
    "gitea_pull_request_commits": ("Get PR commits", "Gets the commits inside each pull request, so a squash merge keeps its authors."),
    "gitea_pushed_commits": ("Get pushers", "Finds who pushed each commit, so work done with a personal email counts."),
    "pipeline_run_started": ("Open the record", "Opens an unfinished record for this repository."),
    "identity_clusters": ("Match identities", "Matches each Git name and email to one member, or keeps it as unknown."),
    "git_commit_history": ("Read commits", "Reads the commits on the default branch and who wrote them."),
    "persist_authentik_roster_snapshot": ("Save member list", "Saves the member list this run used."),
    "persist_git_identity_mapping": ("Save matches", "Saves which identity belongs to whom, and the ones nobody matched."),
    "persist_blame_records": ("Save line authors", "Saves the author of each line."),
    "persist_blame_commit_summary": ("Save line summary", "Saves small totals for each file and commit."),
    "persist_git_commit_history": ("Save commits", "Saves the commits and their co-authors."),
    "file_ownership": ("Lines by file", "Counts each author's lines in each file."),
    "member_repository_ownership": ("Lines by repository", "Adds those counts up for the repository."),
    "member_ownership": ("Lines by member", "Combines them for each member."),
    "eligible_file_ownership": ("Countable lines", "Counts again without generated, vendored and other files that are not real work."),
    "engineering_contribution": ("Code contribution", "Works out each member's share of the countable code."),
    "persist_file_ownership": ("Save file lines", "Saves the lines by file."),
    "persist_member_repository_ownership": ("Save repository lines", "Saves the lines by repository."),
    "persist_member_ownership": ("Save member lines", "Saves the lines by member."),
    "persist_eligible_file_ownership": ("Save countable lines", "Saves the countable lines."),
    "persist_engineering_contribution": ("Save contribution", "Saves each member's share."),
    "member_pr_review_counts": ("Count reviews", "Counts the reviews each member gave."),
    "pr_linked_commit_messages": ("Link commits to PRs", "Lists each pull request's commits. The SOW check reads them as proof."),
    "persist_member_pr_review_counts": ("Save review counts", "Saves the review counts."),
    "persist_pr_linked_commit_messages": ("Save PR commits", "Saves the commits of each pull request."),
    "pipeline_run_completed": ("Mark complete", "Marks the repository complete once everything above is saved."),
    "prune_blame_lines": ("Clear old lines", "Deletes old line records. The nightly run leaves it out."),
    "project_run": ("Start project run", "Fixes which data this run uses, so nothing changes halfway."),
    "sow_tasks": ("Split SOW into tasks", "The model lists the tasks in each SOW. An unchanged SOW keeps its list."),
    "sow_task_matches": ("Look for proof", "The model compares each task with merged work and quotes its proof."),
    "sow_task_status": ("Decide task status", "Fixed rules turn the proof into done, partly done or not done."),
    "project_flow_metrics": ("Measure pace", "How often and how fast pull requests are merged."),
    "project_review_metrics": ("Measure reviews", "How much of the work is reviewed, and how quickly."),
    "project_ownership_metrics": ("Measure ownership", "How the code and the work are spread over the team."),
    "project_risk_flags": ("Flag risks", "Compares the numbers with the limits and raises risks."),
    "sow_findings": ("Write findings", "The model writes up to five findings, each with its source."),
    "project_health": ("Score health", "Fixed rules turn the SOW, risks and pace into one score."),
    "project_weekly_changes": ("Compare with last week", "Lists what changed since the last published run."),
    "publish_projects": ("Publish projects", "Checks the results and puts them all live together."),
    "ranking_run": ("Start ranking run", "Fixes the rubric version and the data this ranking uses."),
    "ranked_members": ("List who is ranked", "Tech leads in one group, engineers by project."),
    "code_and_tenure_metrics": ("Measure code", "Code ownership, consistency and time in the club."),
    "delivery_metrics": ("Measure SOW work", "How much of the SOW each member delivered."),
    "review_and_rating_metrics": ("Measure teamwork", "Reviews, collaboration and survey ratings."),
    "member_scores": ("Score members", "Combines the measures with the weights in the rubric."),
    "member_explanations": ("Explain scores", "The model puts each member's numbers into words."),
    "publish_ranking": ("Publish rankings", "Checks the scores and puts the rankings live."),
}
