---
name: memgraph
description: >-
  Portable repo-local memory graph for Claude, Codex, macOS/Linux, and Windows
  — bootstrap, read, and write .agent/memory.db (SQLite + sqlite-vec + FTS5)
  with hybrid semantic+keyword recall. Use whenever a repo has .agent/memory.db
  or to stand memory up in a new repo. Load session-context and directives on
  start; recall before non-trivial work; write owner rules/orders/holds/
  approvals, decisions, lessons, gotchas, WF/run/tranche transitions, and
  reviews through the wrapper. Never hand-craft INSERTs into
  objects/index_docs/memory_vec/embedding_meta.
---

# memgraph

## Purpose

Repo-local long-term memory lives in `<repo>/.agent/memory.db` (schema v4 / governance v6):

- `objects` — polymorphic PK (`policy`, `decision`, `claim`, `run`, `tranche`, `workflow_task`, `orchestration_event`, `review_gate`, `event`, `task`, `chunk`, `view`, `entity`).
- Core tables: `policies`, `runs`, `tranches`, `workflow_tasks`, `workflow_dependencies`, `tasks`, `entities`, `claims`, `decisions`, `events`, `relations`, `review_gates`, `orchestration_events`, `generated_views`, `chunks`, `sources`.
- Governance tables: `record_provenance` (authorship), `task_meta`, `holds` (stops), `approvals` (one-off owner approvals), `sessions`, `projects`.
- Search surface: `index_docs` (`title`, `summary`, `body`, `tags`, `aliases`, `embedding_text`, `embedding_text_hash`), `memory_fts` (FTS5), `memory_vec` (`sqlite-vec` `0.1.6`, `FLOAT[512]`, `rowid = object_id`), `embedding_meta`.

Embeddings: OpenAI `text-embedding-3-small` at 512 dims (pinned in `meta`).

## Four independent processes

1. **Infrastructure bootstrap** — `bootstrap.py` creates only empty `.agent/memory.db`; startup integration follows `install/README.md`. Empty memory is healthy. Adding `AGENTS.md` is a document event: run process 3 right after.
2. **Typed memory writes** — record real rules, orders, holds, approvals, decisions, claims, lessons, entities, and events as they occur; never write smoke/test records.
3. **Document index lifecycle** — per create/update/move/delete of a managed doc: commit the doc, run `ingest-docs`, run `verify-doc-index`, commit `.agent/memory.db`, push both commits. Requires Git and a clean managed corpus.
4. **Existing-repository backfill** — one-time adoption: inventory docs, run `ingest-docs`, prove coverage via `verify-doc-index`, spot-check recall, rerun `ingest-docs` (no-op). Then live by process 3.

## Entrypoint

Always invoke via the wrapper at `<repo>/memgraph/`:

    memgraph/memgraph <command> [args]                                                      # macOS / Linux
    powershell.exe -NoProfile -ExecutionPolicy Bypass -File memgraph/memgraph.ps1 <command> # Windows PowerShell
    pwsh -NoProfile -ExecutionPolicy Bypass -File memgraph/memgraph.ps1 <command>           # Windows PowerShell 7+

Wrappers activate the venv, resolve `<repo>/.agent/memory.db`, set `sqlite-vec`, load `OPENAI_API_KEY` from `.env`, and configure UTF-8. Never invoke `scripts/memgraph.py` or `scripts/embed.py` directly.

## Bootstrap and migration

New repo without `.agent/memory.db`:

    memgraph/venv/bin/python memgraph/scripts/bootstrap.py --target <repo>

Existing DB with an older schema (explicit, idempotent; read-only commands never auto-migrate; `--backup` takes a location outside any repo and never overwrites):

    memgraph/memgraph migrate --dry-run
    memgraph/memgraph migrate [--backup /path/outside/repo/backups/]

A non-empty old-style approvals table is kept as `approvals_legacy`. If `migrate` reports `orders_missing_from_search: N`, run `memgraph/memgraph reindex-orders`. `bootstrap.py --force` only after a backup. A repo without `docs/` is valid (`verify-doc-index` returns `ok: true`, `corpus_empty: true`).

## Hard constraints

- Never insert into `objects`, `index_docs`, `memory_vec`, or `embedding_meta` outside the wrappers; four-table sync is transactional.
- Never use another embedding model or dimensionality (`text-embedding-3-small`, `512` dims).
- Never write a row where `embedding_text_hash != sha256(embedding_text)`.
- Never write raw SQL into `migration_log`, `extraction_cache`, `chunks`, or `sources`.
- Never invent timestamps from model memory; use `time.time()` (default) or shell `date -u +%s`.
- Never open a new WF while the current tranche has unresolved findings (`No Forward Progress With Open Tails`), and never skip `workflow_tasks.sequence_no`.
- Commit `.agent/memory.db` only when tracked by the repo; never commit `.env`, `memgraph/venv/`, `memgraph/vendor/`, or `.agent/` scratch files.

## Environment

- `MEMGRAPH_DB` resolves from git root, `CLAUDE_PROJECT_DIR`, `CODEX_PROJECT_DIR`, or parent of `memgraph/`. Paths outside `<repo>/.agent/memory.db` are rejected.
- `SQLITE_VEC_PATH` defaults to `memgraph/vendor/vec0.<dylib|so|dll>`.
- `OPENAI_API_KEY` loads from `<repo>/.env` if unset (only that key is read; `.env` is never sourced).

Only `recall` and writes that embed text need `OPENAI_API_KEY`. No API call: `session-context`, `directives`, `show`, `next-wf`, `next-run`, `policy`, `entity`, `timeline`, `current-tranches`, `migrate`, `write-relation`, `retract-relation`, `set-hold`, `check-hold`, `list-holds`, `lift-hold`, `create-approval`, `use-approval`, `cancel-approval`, `list-approvals`, `session-upsert`, `session-list`, `project-upsert`, `project-list`, `recall --archived`, `order-status` listing; `open-order`, `order-status`, `write-policy`, `close-order`, `reindex-orders` with `--no-embed`.

## When to READ (triggers)

### Memory access

- `memgraph/memgraph session-context` — SQL digest of at most 9,000 UTF-8 bytes; empty sections are omitted. In order: active holds, standing directives (+ `memgraph/memgraph directives --page 1`), open orders (`inbox`, `open`, `in_progress`, `blocked`), last manager snapshot, open approvals, active projects, live sessions, last 10 lessons and gotchas (with triggers), decisions, risks of 14 days, unfinished work, next steps, next WF, maintenance. Supports `--format json` and `--only <block>,<block>`.
- `memgraph/memgraph directives --page N [--byte-limit B]` — full text of live `policies` and `claim(rule)` in pages under a strict UTF-8 byte ceiling (default `64000`). Returns `snapshot` and `end of directives`; if `snapshot` changes, restart from `--page 1`.
- `memgraph/memgraph recall "<query>"` — hybrid FTS5 + vector RRF. Full text for `policy` and `claim(rule)`; up to `1,500` chars for others (`300` for chunks). If `truncated` or `summary_only` is set, run `memgraph/memgraph show <id>` before relying on it. Closed orders (`done`, `cancelled`) stay searchable and show their status.
- `memgraph/memgraph show <id>` — full object text, relations, and provenance (also `hold:<id>`, `approval:<id>`). Never truncated.

### Project startup and source conflicts

At startup, resume, and after compaction:
1. Check `AGENTS.md` completeness through `Конец AGENTS.md (шаблон 2026-12-29).` (or legacy `<!-- END OF AGENTS.md -->`); read missing lines from disk.
2. Read the startup digest through `=== end of slice ===`; if absent/incomplete, run `memgraph/memgraph session-context` once (do not print JSON at startup). Check holds, open orders, approvals, projects, and sessions first (and after any DB restore or Git rollback).
3. Read all directives via `memgraph/memgraph directives --page 1` through `end of directives` in one snapshot.
4. Run targeted `recall` per sub-problem and `show <id>` for truncated hits.

If `session-context` and legacy `memory-bank/*.md` (read-only archive) disagree, DB wins; report it and update the DB.

Read triggers:
1. **Session start** — startup sequence above.
2. **Non-trivial task** — `memgraph/memgraph recall "<query>"` (skip only for pure typos/formatting or self-contained questions).
3. **Unclear behavior / bug** — `memgraph/memgraph recall "<symptom>" --type claim,event,decision`.
4. **Before opening a WF / run** — `memgraph/memgraph next-wf` / `next-run` (offline SQL).
5. **Policy / entity / timeline lookup** — `policy <fragment>`, `entity <name>`, `timeline --run <id>|--wf <id>`.

## Memory categories & owner authority

The model decides what a message means and picks the category's own command. Never store operational orders, holds, one-off approvals, or agent choices as `policies` or `claim --type rule`:

| Category | Storage | Commands | Lifecycle |
|---|---|---|---|
| Standing owner rule | `policies`, `claim(rule)` | `write-policy --actor owner`, `write-claim --type rule --actor owner` | In `directives` until replaced by newer `owner` directive |
| Operational order | `tasks` + `task_meta` | `open-order`, `order-status`, `close-order`, `reindex-orders` | `inbox`/`open`/`in_progress`/`blocked`, then `done`/`cancelled`; all stay in `recall` |
| Temporary hold | `holds` | `set-hold`, `check-hold`, `list-holds`, `lift-hold` | First in `session-context`; `check-hold` exits `10` |
| One-off approval | `approvals` | `create-approval`, `use-approval`, `cancel-approval`, `list-approvals` | `open` -> `used` or `cancelled` |
| Live tracking | `sessions`, `projects` | `session-upsert`, `session-list`, `project-upsert`, `project-list` | Shown in `session-context` |
| Agent decision | `decisions` | `write-decision [--actor agent\|megaorchestrator] [--order-id OID] [--durable]` | Separate from owner rules; non-`durable` linked decisions archive on `close-order` |
| Knowledge & work | `claims`, `events`, `entities`, `workflow_tasks`, `runs`, `tranches`, `chunks` | `write-claim`, `write-entity`, `open-wf`, `wf-status`, `open-run`, `close-run`, `write-review`, `ingest-docs` | Recall & `prune` (`lesson` never ages out) |

**Owner authority:** `owner` is never assigned automatically. Every write or change with `--actor owner` requires `--verbatim` (literal quote) and `--source-session` (else exit `2`), except `create-approval`: it takes the owner's literal answer through `--answer` (with `--action`, `--question` and `--source-session`) and has no `--verbatim` flag; for `write-policy` and `write-claim --type rule` the quote must be contained in the record text (whitespace collapsed). Without `--actor owner` an agent cannot supersede or invalidate an owner record, lift an owner hold, cancel or resume a cancelled owner order, or create an approval (exit `3`). Code does not check authenticity: in doubt, a reviewer compares the quote with the session log. Relations check but do not store the quote: before `write-relation`/`retract-relation --actor owner`, record the words as an owner rule or policy and link from it.

## When to WRITE (triggers)

Write outcomes as they happen; skip routine reads and unchanged rechecks. `OWNER` below means `--actor owner --verbatim "…" --source-session … [--source-ref …]`.

1. **Standing owner rule** (explicit owner directive only):
   `write-policy OWNER --name "…" --scope orchestration --source-file owner:YYYY-MM-DD --text "…" --permanence-reason "…" [--effective-from EPOCH] [--retires OLD_OID --retirement-reason "…"]` or `write-claim --type rule OWNER --statement "…" --permanence-reason "…"`.
2. **Operational order**:
   - `open-order --title "…" --verbatim "…" [--status inbox|open] [--actor owner|megaorchestrator|agent] [--source-session …] [--source-ref …] [--items-total N] [--priority …] [--executor …] [--expected-outcome "…"] [--due-at …] [--no-embed]`
   - `order-status [--id ID] [--all]` lists; with `--id`, updates `[--status inbox|open|in_progress|blocked] [--summary "…"] [--priority …] [--executor …] [--items-total N] [--items-done N] [--items-obsolete N --obsolete-reason "…"] [--items-cancelled N --cancelled-reason "…"] [--outcome "…"] [--no-embed]`. `--status` reopens a closed order; `--items-total` never shrinks; cancelling items of an owner order needs `OWNER`.
   - `close-order --id ID --status done|cancelled --outcome "…" [--items-done N] [… item flags as above] [--no-embed]` — `done` needs all counted items accounted for; cancelling an owner order needs `OWNER`; an already closed order exits `3`; linked non-`durable` decisions are archived.
   - `reindex-orders [--dry-run] [--no-embed]` — restores search rows of orders missing from the index.
3. **Temporary hold / stop**:
   - `set-hold [--project <slug>] [--operations a,b] --reason "…" --verbatim "…" [--actor owner|megaorchestrator] [--source-session …] [--source-ref …] [--valid-until EPOCH]` — operations are any `[a-z0-9_]+` tokens, default `all`; project defaults to the repo folder name. Works before `migrate`.
   - `check-hold [--project <slug>] [--operation <op>] [--all-projects] [--no-exit-code]` — exit `10` on a live hold (with `<op>`: holds for `<op>` or `all`), or without a `holds` table; else `0`.
   - `list-holds [--all] [--project <slug>]`
   - `lift-hold --id N --reason "…" --verbatim "…" --actor owner|megaorchestrator [--source-session …] [--source-ref …]` — lifts the whole hold; to narrow it, lift and set a new one. Owner and `explicit_owner_release` (the default) holds need `OWNER`.
4. **One-off approval** (single use; `action` is also the operation checked against holds):
   - `create-approval --actor owner --action <a> --question "…" --answer "…" --source-session … [--project <slug>] [--params '{…}'] [--source-ref …] [--max-amount N --currency C] [--valid-until EPOCH]`
   - `use-approval --id N --by <who> [--project <slug>] [--action <a>] [--params '{…}'] [--amount N] [--note "…"]` — call BEFORE the action; one atomic `open -> used`, exit `3` on holds, expiry, parameters (must equal the stored JSON), or amount over `--max-amount` (then `--amount` is required).
   - `cancel-approval --id N --reason "…"` (only `open`) / `list-approvals [--all] [--project <slug>]`.
5. **Live sessions & projects**:
   - `session-upsert --session-id <id> [--project <slug>] [--env …] [--role "…"] [--window-name "…"] [--status active|idle|closed] [--summary "…"]` / `session-list [--project <slug>] [--status …] [--all]`
   - `project-upsert --slug <slug> [--path <dir>] [--status active|paused|archived] [--summary "…"]` / `project-list [--status …] [--all]`
6. **Agent decision**: `write-decision --title "…" --summary "…" --decision "…" --rationale "…" --consequences "…" [--actor agent|megaorchestrator] [--order-id OID] [--durable] [--valid-from EPOCH] [--evidence-chunk OID] [--relates-to OID …]` (`--actor owner` exits `3`).
7. **Claims, gotchas & lessons**: `--type` is `fact`, `requirement`, `constraint`, `assumption`, `rule`, `observation`, `gotcha`, `risk`, `status`, or `lesson`.
   - Lesson or trap: `write-claim --type lesson|gotcha --trigger "<when to recall>" --statement "…" [--entity <canonical>]` — the trigger is searchable. On an unmigrated DB, `--trigger` and `lesson` fail with a hint to run `migrate`.
   - Fact: `write-claim --type fact --statement "…" [--valid-until EPOCH] [--scope step_log]`.
8. **Entity**: `write-entity --type <t> --name <canonical> --display "…" --aliases '[...]' --summary "…"` / `alias-entity --canonical <name> --add '[...]'`.
9. **Manager snapshot**: `snapshot --reason … --owner-tasks … --sessions … --owner-decisions … --promises … --failed … --loose-ends … --start-here …` (all seven; «нет» if none), one `status` claim; when — the hub's `MANAGER-CORE.md`.
10. **WF, run & tranche**: `open-wf`, `wf-status --wf WF-N --status <st> --sha <sha>`, `open-run`, `close-run`, `open-tranche`, `update-tranche`, `close-tranche`, `current-tranches`. Row status is authoritative; transitions sync `index_docs`.
11. **Review gate**: `write-review --wf WF-N --type <review_type> --verdict pass|fail|findings --findings N --summary "…"`.
12. **Relations**: `write-relation --source <id> --relation <rel> --target <id>` (`supersedes`, `implements`, `contradicts`, `depends_on`, `evidence_for`, `solves`, `caused_by`, `blocks`, `parent_of`, `about`, `mentions`, `relates_to`, `documents`, `changes`, `invalidates`) and `retract-relation`; owner-record replacement needs `OWNER --reason "…"`.

`--dry-run`: `migrate`, `open-order`, `reindex-orders`, `set-hold`, `lift-hold`, `create-approval`, `write-policy`, `write-decision`, `write-claim`, `snapshot`, `write-entity`, `open-run`, `open-wf`, `open-tranche`, `update-tranche`, `close-tranche`, `refresh-views`, `ingest-docs`.

## Document ingestion (`ingest-docs`)

`memgraph/memgraph ingest-docs [--paths ...] [--external-root <git-root>] [--dry-run] [--no-prune]` indexes Markdown into `sources` + `chunks` + `index_docs` + `memory_fts` + `memory_vec`:

- **Scope & roles**: `docs/**/*.md`, `AGENTS.md` and a hub's `ai-manager/skills/manager/MANAGER-CORE.md` (`runtime_prompt`), `.agent/tasks/**/spec.md` (`task_spec`); `docs/evidence/**` (`evidence`), `docs/knowledge/**` (`thematic_doc`, weight `1.0`), other `docs/**` (`strategic_doc`). `CLAUDE.md` and `memgraph/**` are excluded.
- **Commit boundary**: production runs and `verify-doc-index` require Git and clean HEAD (`dirty_managed_paths` fails). Ignored files (`ignored_managed_paths`) and symlinks (`symlinked_managed_paths`, never resolved) are excluded.
- **Incremental & tombstones**: ATX-heading chunking reuses unchanged chunks without re-embedding; stale evidence-referenced chunks remain de-indexed tombstones (`extraction_status='ignored'`, `retained_evidence_*`). Chunks are pointers, not auto-claims.
- **External archive**: `--external-root <git-root>` imports clean tracked `*.md` as `external_memory_archive` with `0.75` RRF weight (`raw_score` preserved).
- **Verify**: run `verify-doc-index` after `ingest-docs`, then commit `.agent/memory.db` and push. Empty corpus passes (`ok: true`, `corpus_empty: true`).

## Hybrid recall semantics

- **Vector + FTS5 RRF**: `5 × --k` candidates per leg (default `--k 20`); `raw_score = Σ 1/(60 + rank_i)`; `external_memory_archive` chunks scale by `0.75`, project/typed records keep `1.0`.
- **Visibility**: hides records targeted by active `supersedes`/`invalidates`, statuses `superseded`/`invalidated`/`rejected`/`retired`/`archived`, and expired `valid_until`. `done` and `cancelled` orders stay visible. `--include-invalidated` audits hidden records; `--archived` runs a keyword search over pruned rows.

## Keeping memory current (`prune`)

**By age**: `claim(status)` (30d), `claim(observation --scope step_log)` (30d), `claim(fact --scope step_log)` (90d), `orchestration_event` / `review_gate` of closed work (30d), unchanged `.agent/tasks/**/spec.md` with all tasks closed (30d).
**Never aged out**: `policies`, `claim(rule)`, `claim(lesson)`, `gotcha`, `risk`, `requirement`, `constraint`, `assumption`, `decisions`, records with active relations, legacy provenance-less claims, owner mentions, unfinished work.

1. `memgraph/memgraph prune` — count due items; `prune --list FILE` — write full lines to a new file outside any repo.
2. Read every line; prefix `keep ` to retain; delete unread lines; `prune --apply FILE` removes remaining lines from active search and compacts DB (`--restore <id>` restores claims/events/reviews; `--keep-knowledge off` includes all aged facts/observations).
3. `prune --pairs [N]` surfaces close live pairs of decisions/rules/policies (`supersedes` via `write-relation`, invalidate void ones, escalate owner pairs). Trigger when `session-context` prints `Maintenance:` (200+ due, DB > 50 MiB, mandatory > 80 MiB).

## Cost model

Embedding calls cost ~$0.02/1M tokens, other commands $0 (`references/cost.md`).

## Failure modes and recovery

- **Missing `OPENAI_API_KEY`**: API commands fail fast; pure-SQL commands keep working.
- **Missing `sqlite-vec`**: `recall` falls back to FTS5 with stderr warning; embedding writes abort cleanly.
- **DB locked**: retries with exponential backoff up to 3s, then fails.
- **Exit `2`** bad or missing argument. **Exit `3`** (authority or state) / **Exit `10`** (hold): do not bypass; report or resolve via owner.
- **Duplicate unique keys**: `policies`, `entities`, `runs`, `workflow_tasks`, `generated_views` return existing `object_id` safely.

## Output contract & see also

Commands print one JSON object (`{ "ok": … }`; errors add `error`, `where`), `session-context` and `directives` print text; progress goes to stderr. See `queries/*.md`, `references/schema.md`, `references/triggers.md`, `references/object_types.md`, `references/cost.md`, and `install/README.md`.
