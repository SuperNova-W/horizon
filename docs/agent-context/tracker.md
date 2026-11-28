# The tracker: "Horizon PR Ladder" Google Sheet

The team tracks every Horizon feature in one Google Sheet. It is shared with the team; ask Yash
for access if you can't open it.

- Sheet: https://docs.google.com/spreadsheets/d/1Ac48T7JB0qb-KKGiAwlN35q_rAun5TyKYH2nc6RODHs/edit
- Weekly progress slides (one informal slide per person per meeting):
  https://docs.google.com/presentation/d/17BB3PjoSMkQhnOr-c8R6c_n8M-Dbtk62K-C0nmUr8-k/edit

## Snapshot (read from the sheet on 2026-11-14)

"Done" is the sheet's checkbox, which people tick themselves; it can run ahead of what is merged
(see `status.md` for merge state). Start and deadline are 2026 dates.

| ID | Feature | Owner | Done | Start | Deadline |
|---|---|---|---|---|---|
| T1.1 | Project roster and Gitea pull request source tables | Yash | no (built, not pushed) | Mon Nov 9 | Fri Nov 13 |
| T1.2 | People Portal roster and Git identity | Yash | yes | | |
| T1.3 | Case-insensitive identity matching and manual aliases | Yash | no | Fri Nov 20 | Mon Nov 23 |
| T2.1 | Gitea repository and blame capture | Yash | yes | | |
| T2.2 | Ownership and engineering contribution metrics | Yash | yes | | |
| T2.3 | Gitea pull request review counts | Yash | yes | | |
| T2.4 | PR-linked commit messages for SOW evidence | Yash | yes | | |
| T2.5 | Blame commit summary and line-level retention | Yash | no | Mon Nov 16 | Fri Nov 20 |
| T2.6 | Commit history and co-authors per repository | Yash | no | Mon Nov 16 | Fri Nov 20 |
| T3.1 | Role mapping and the Horizon service API in People Portal | Mohammed | no | Fri Nov 6 | Mon Nov 9 |
| T3.2 | Monthly peer-rating survey: data model and assignments | Mohammed | no | Fri Nov 6 | Mon Nov 9 |
| T3.3 | Survey form and submission in People Portal | Mohammed | no | Mon Nov 9 | Fri Nov 13 |
| T3.4 | Survey export to Horizon and Supabase ingestion | Mohammed | no | Mon Nov 9 | Fri Nov 13 |
| T4.1 | Ranking schema, rubric v1 and ranking runs | Michael | no (PR #135 closed, re-open pending) | Fri Nov 6 | Mon Nov 9 |
| T4.2 | Code, consistency and tenure metrics | Michael | no | Mon Nov 9 | Fri Nov 13 |
| T4.3 | Review, collaboration and survey rating metrics | Michael | no | Mon Nov 9 | Fri Nov 13 |
| T4.4 | Delivery against the SOW metrics | Michael | no | Fri Nov 13 | Mon Nov 16 |
| T4.5 | Scoring, read models and publishing the ranking | Michael + Farhan (scoring math) | no | Mon Nov 9 | Mon Nov 16 |
| T4.6 | Claude explanations, finalization and calibration | Michael | no | Fri Nov 13 | Mon Nov 16 |
| T5.1 | Project health rubric (blocked on a decision) | Arshia | yes (proposal in PR #124) | Fri Nov 6 | Mon Nov 9 |
| T5.2 | SOW upload and Horizon SOW API in People Portal | Arshia | yes (PR #134, approved, not merged) | Fri Nov 6 | Mon Nov 9 |
| T5.3 | SOW ingestion and Claude task breakdown | Vishal | no (PR #141 open) | Fri Nov 6 | Fri Nov 13 |
| T5.4 | Match pull requests to SOW tasks, task status and owners | Vishal | no | Mon Nov 9 | Fri Nov 13 |
| T5.5 | Engineering flow metrics per project | Ben (with Arshia) | no | Mon Nov 9 | Fri Nov 13 |
| T5.6 | Review quality metrics per project | Arshia / Vishal (not split yet) | no | Mon Nov 9 | Fri Nov 13 |
| T5.7 | Ownership and capacity metrics per project | Arshia / Vishal (not split yet) | no | Mon Nov 9 | Fri Nov 13 |
| T5.8 | Risk flags, project read models and publishing | Arshia / Vishal (not split yet) | no | Fri Nov 13 | Mon Nov 16 |
| T5.9 | Claude weekly SOW findings per project | Arshia / Vishal (not split yet) | no | Fri Nov 13 | Mon Nov 16 |
| T6.1 | Horizon web app shell | Taran | yes | Mon Nov 9 | Fri Nov 13 |
| T6.2 | Horizon REST API: foundations and ranking endpoints | Taran | yes (partly; see `status.md`) | Mon Nov 9 | Fri Nov 13 |
| T6.3 | Horizon REST API: project and SOW timeline endpoints | Taran | no | Mon Nov 9 | Fri Nov 13 |
| T6.4 | Rankings page | Taran | no | Mon Nov 9 | Fri Nov 13 |
| T6.5 | Member ranking detail page | Taran | no | Fri Nov 13 | Mon Nov 16 |
| T6.6 | Project page with the vertical SOW timeline | Taran | no | Fri Nov 13 | Mon Nov 16 |
| T6.7 | Corrections: SOW task overrides and calibration notes | Taran | no | Mon Nov 16 | Fri Nov 20 |
| T6.8 | Event shortlist builder | Taran | no | Mon Nov 16 | Fri Nov 20 |
| T6.9 | Tech lead suggestions for a new project (prototype) | Taran | no | Fri Nov 20 | Mon Nov 23 |
| T7.1 | Access control for Horizon data | Yash | no (built, not pushed) | Mon Nov 9 | Fri Nov 13 |
| T7.2 | Run monitoring, retries and safe backfills | Yash | no | Fri Nov 13 | Mon Nov 16 |
| T7.3 | Weekly pipeline schedule and deployable container | Yash | no | Fri Nov 20 | Mon Nov 23 |
| T7.D | Claude Skills use case (discovery) | Yash | no | Fri Nov 13 | Mon Nov 16 |

Overview tab totals on 2026-11-14: 41 features, 9 checked done (22%).

Dependencies recorded on the Overview tab:
- Track 1: T1.1 needs the People Portal projects endpoint from T3.1 (build against its JSON
  contract until it merges; the T1.1 branch does this).
- Track 3: T3.1 is needed by T1.1, T3.2 and T5.2.
- Track 4: needs T1.1 source tables, T3.4 survey answers and T5.4 task status (use fixtures
  until they land).
- Track 5: needs T1.1 PR tables and T3.1 service auth. T5.1 waits on Yash's rubric decision.
- Track 6: needs T7.1 access rules and the Track 4/5 tables (use fixtures until then).
- Track 7: Authentik admin access for T7.1; T7.3 schedules everything else.

## Sheet layout

Tabs (sheetId in brackets): Overview (704100013), Track 1 - Data and identity (1287069095),
Track 2 - Gitea ingestion (492409283), Track 3 - People Portal survey (117992232), Track 4 -
Member ranking (1941387675), Track 5 - Project health (1598778103), Track 6 - APIs and experience
(67721509), Track 7 - Access and operations (1971001916), and a hidden Archive - 2026-10-26
(1619444833).

- Track tabs: row 1 is the title, row 2 the headers, features start on row 3 in ID order.
  Columns: A ID, B Track, C Feature, D Scope (the full spec as formatted text), E Done
  (checkbox), F Start date, G Projected deadline. Owner, acceptance-criteria, dependency and
  source columns were removed on purpose.
- Dates are date serials formatted `ddd, mmm d`. Serial = days since 1899-12-30, so Nov 9 2026 =
  46335.
- Overview columns C to H are formulas (COUNTIFS over each track tab; MIN of start dates).
  Column B is owner text. Don't overwrite the formulas.

## Schedule rules

- Team meetings every Monday and Friday through Dec 4: Nov 9, 13, 16, 20, 23, 27, 30, Dec 4.
- Target: 2 features per person between meetings. Yash wants tight deadlines.

## Keeping the Scope column and `features/README.md` in sync

`horizon/features/README.md` is the source of truth. Each non-done Scope cell in the sheet is:

```
# <ID>: <name>

<spec body>

<shared "Project context and working rules" block>
```

Done features have no shared block. To change specs:

1. Split the README into per-track source files (`readme_to_sources.py` below). Each feature is
   an `@@@ ID | name` block; a name ending in "(done)" marks a done feature.
2. Edit the source files.
3. `build.py` writes `out/specs.json`; `fmt.py` turns each cell into plain text plus Sheets
   `textFormatRuns` (title bold 13pt, section headings bold 11pt, code Roboto Mono 9pt).
4. Write changed cells with a Sheets `updateCells` request on column D (index 3), fields
   `userEnteredValue,textFormatRuns`. To keep payloads small, replace the shared block's body
   with the placeholder `[[CTX]]` and add a `findReplace` (find `[[CTX]]`, replacement = the
   block, `allSheets: true`, `matchCase: true`) in the same batch; findReplace keeps formatting.
5. Verify every cell with a checksum. Put this in a scratch cell (Overview!K3), read it, clear it:
   `=TEXTJOIN(";",TRUE,BYROW('<tab>'!A3:D12,LAMBDA(r,IF(INDEX(r,1,1)="","",INDEX(r,1,1)&"="&LEN(INDEX(r,1,4))&"|"&SUMPRODUCT(UNICODE(MID(INDEX(r,1,4),SEQUENCE(LEN(INDEX(r,1,4))),1))*MOD(SEQUENCE(LEN(INDEX(r,1,4))),97))))))`
   and compare with Python `f"{len(t)}|{sum(ord(c)*((i+1)%97) for i,c in enumerate(t))}"`.
6. Regenerate the README with `readme.py` and check that every `#anchor` link resolves.

The Sheets API sometimes answers "service unavailable"; retrying `updateCells` is safe.

### Scripts

`readme_to_sources.py README.md specs/`:

```python
import re, sys, pathlib
readme = pathlib.Path(sys.argv[1]).read_text(); out = pathlib.Path(sys.argv[2]); out.mkdir(parents=True, exist_ok=True)
i = readme.index('## Project context and working rules'); j = readme.index('\n## Track 1')
(out/'preamble.md').write_text(readme[i:j].strip().replace('## Project context and working rules', '## Context (read first)') + "\n")
files = {'1':'track1_2.md','2':'track1_2.md','3':'track3.md','4':'track4.md','5':'track5.md','6':'track6_7.md','7':'track6_7.md'}
chunks = {}
for m in re.finditer(r'(?ms)^### (T(\d)\.[\w]+): (.+?)\n\n(.*?)(?=^### T\d|^## Track |\Z)', readme):
    fid, track, name, body = m.group(1), m.group(2), m.group(3), m.group(4).strip()
    body = re.sub(r'(?m)^#### ', '## ', body)
    chunks.setdefault(files[track], []).append(f"@@@ {fid} | {name}\n{body}\n")
for f, parts in chunks.items(): (out/f).write_text("\n".join(parts))
```

`build.py` (run next to the `specs/` folder):

```python
import json, pathlib
d = pathlib.Path('specs')
pre = (d/'preamble.md').read_text().strip().replace('## Context (read first)', '## Project context and working rules')
specs = {}
for f in ['track1_2.md','track3.md','track4.md','track5.md','track6_7.md']:
    for block in (d/f).read_text().split('@@@ ')[1:]:
        head, body = block.split('\n',1)
        fid, name = [x.strip() for x in head.split('|',1)]
        body = body.strip(); done = '(done)' in name
        cell = f"# {fid}: {name}\n\n{body}" + ("" if done else "\n\n" + pre)
        specs[fid] = {"name": name, "cell": cell, "done": done}
(d/'out').mkdir(exist_ok=True); json.dump(specs, open(d/'out/specs.json','w'), indent=1)
```

`fmt.py` (markdown cell to plain text plus `textFormatRuns`; omit `startIndex` when it is 0):

```python
import json
s = json.load(open('specs/out/specs.json'))
def structured(md):
    lines = md.split('\n'); out = []; kinds = []; incode = False
    for i, ln in enumerate(lines):
        if ln.startswith('`' * 3): incode = not incode; continue
        k = 'code' if incode else 'text'
        if not incode:
            if i == 0 and ln.startswith('# '): ln = ln[2:]; k = 'title'
            elif ln.startswith('## '): ln = ln[3:]; k = 'head'
            ln = ln.replace('`','').replace('**','')
            if ln.startswith('- '): ln = '• ' + ln[2:]
            elif ln.startswith('  - '): ln = '    ◦ ' + ln[4:]
            elif ln.startswith('   - '): ln = '      ◦ ' + ln[5:]
        else:
            ln = ln.replace('`','').replace('**','')
        out.append(ln); kinds.append(k)
    text = '\n'.join(out); runs = []; pos = 0
    for ln, k in zip(out, kinds):
        if not runs or runs[-1][1] != k: runs.append((pos, k))
        pos += len(ln) + 1
    return text, runs
FMT = {'title': {"bold": True, "fontSize": 13}, 'head': {"bold": True, "fontSize": 11},
       'code': {"fontFamily": "Roboto Mono", "fontSize": 9}, 'text': {}}
res = {}
for k, v in s.items():
    t, runs = structured(v['cell'])
    res[k] = {"text": t, "runs": [{"startIndex": p, "format": FMT[kd]} for p, kd in runs]}
json.dump(res, open('specs/out/formatted.json','w'))
```

`readme.py <old README> <specs dir> <new README>`:

```python
import re, sys, pathlib
src, specs_dir, out = sys.argv[1], pathlib.Path(sys.argv[2]), sys.argv[3]
readme = pathlib.Path(src).read_text()
pre = (specs_dir/'preamble.md').read_text().strip().replace('## Context (read first)', '## Project context and working rules')
blocks, order = {}, []
for f in ['track1_2.md','track3.md','track4.md','track5.md','track6_7.md']:
    for b in (specs_dir/f).read_text().split('@@@ ')[1:]:
        head, body = b.split('\n',1); fid, name = [x.strip() for x in head.split('|',1)]
        blocks[fid] = (name, body.strip()); order.append(fid)
intro = readme[:readme.index('## Project context and working rules')].rstrip() + "\n\n" + pre + "\n"
tracks = re.findall(r'\n(## Track (\d) [^\n]*)\n\n(Owner: [^\n]*)\n', readme)
anchor = lambda s: re.sub(r'[^\w\- ]', '', s.lower()).replace(' ', '-')
parts = [intro]
for title, n, owner in tracks:
    ids = [k for k in order if k.startswith(f'T{n}.')]
    title = re.sub(r' \(done\)$', '', title) + (' (done)' if all('(done)' in blocks[k][0] for k in ids) else '')
    toc = "\n".join(f"- [{k}](#{anchor(k+': '+blocks[k][0])}) {blocks[k][0]}" for k in ids)
    sec = [f"{title}\n\n{owner}\n\n{toc}\n"] + [f"### {k}: {blocks[k][0]}\n\n" + re.sub(r'(?m)^## ', '#### ', blocks[k][1]) + "\n" for k in ids]
    parts.append("\n".join(sec))
pathlib.Path(out).write_text("\n".join(parts))
```
