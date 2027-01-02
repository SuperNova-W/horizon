# How Horizon decides whether a SOW task is done

Code: `pipeline/projects/assets.py` (`sow_task_matches`), `retrieval.py`, `proof.py`. The model never sets a
status. It points at evidence, and code derives the status from merged work.

1. **First pass.** Every new pull request and direct commit is matched to the project's tasks.
2. **Retrieval.** For each task, Horizon looks up three things:
   - **Evidence:** the pull requests and commits closest to the task, searched by keywords and by meaning.
     Anything the first pass linked is always included.
   - **Background:** the parts of the project's own README and docs that explain its vocabulary.
   - **Examples:** corrections people made to similar tasks, in any project or semester.
3. **Proof.** A second call must quote what proves each task, and code checks the quote is in the evidence.
   Background and examples are never evidence.
4. **Status.** A proven link to merged work makes a task done.

Judgments are stored by content. A README edit or a new example shapes later judgments and does not change
stored ones.

## A new project

Nothing to set up. The nightly pool stage reads the repository's documents, and the signals stage embeds
new text. A note in `pipeline/projects/prompts/projects/<season>-<year>/<project>.md` is optional; use it
for vocabulary the repository does not explain. Never put pull request numbers or answers in one.

## Teaching it

On the homelab, in `~/apps/horizon`:

```bash
fix() { docker compose --profile jobs run --rm pipeline scripts.corrections "$@"; }
fix list                                  # tasks Horizon could not confirm
fix set "Agroecology Lab" task-10 not_done --by yash --reason "Automated tests are not user testing."
fix set "Booz Allen Hamilton" task-4 done --outside --by yash --reason "The paper was sent as a PDF."
fix finish "Agroecology Lab" --by yash --reason "Delivered and accepted by the sponsor."
fix score                                 # how often Horizon agreed with people
fix rejudge "MITRE"                       # ask again about unconfirmed tasks with today's examples
```

- The reason is shown to the model for similar tasks, so say what counts as proof for that kind of task.
- Use `--outside` when the repository cannot show the work. The task is done, but it is not an example.
- `finish` closes a delivered project in one step: every unconfirmed task becomes done, as with `--outside`.
- Answer tasks Horizon got right as well. Otherwise the score only shows mistakes.
- After any prompt or model change, compare `score` before and after.

## Settings

`HORIZON_GEMINI_EMBEDDING_MODEL` (default `gemini-embedding-2`). Empty, or with a spent quota or another
provider, keywords rank alone and the run continues. Vectors are plain Postgres arrays in
`horizon_projects.text_embeddings`; no extension is needed.
