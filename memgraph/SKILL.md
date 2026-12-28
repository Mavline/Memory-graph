---
name: memgraph
description: >-
  Portable repo-local memory graph for Claude, Codex, macOS/Linux, and Windows
  — create (bootstrap), read, and write .agent/memory.db (SQLite + sqlite-vec +
  FTS5) with hybrid semantic+keyword recall. Self-contained kit: engine +
  bootstrap + cross-platform wrappers (bash + PowerShell). Use whenever a repo has
  .agent/memory.db, or to stand memory up in a new project. On session start
  load active policies/open runs/next allowed WF; recall before non-trivial
  work; write on architectural decisions, non-trivial bugs (gotchas), WF
  open/complete, run open/close, and every orchestration event. All recall and
  write paths go through the wrapper; never hand-craft INSERTs into
  objects/index_docs/memory_vec/embedding_meta.
---

# memgraph

## Purpose

Repo-local long-term memory lives in `<repo>/.agent/memory.db`. It unifies the legacy memory-bank prose into a structured graph:

- `objects` — polymorphic primary key (every policy, decision, claim, run, workflow_task, orchestration_event, review_gate, event, task, chunk, view, entity, generated_view has one `object_id`).
- Structured tables: `policies`, `runs`, `tranches`, `workflow_tasks`, `workflow_dependencies`, `tasks`, `entities`, `claims`, `decisions`, `events`, `relations`, `review_gates`, `orchestration_events`, `generated_views`, `chunks`, `sources`.
- Governance tables (additive, schema v3 / governance v5, applied to existing DBs via `memgraph migrate`): `owner_utterances` (intact original mixed owner messages with `dedup_key`), `record_provenance` (actor, source, verbatim, utterance link, session log ref, typed origin verification), `task_meta` + `task_workflow_links` (operational orders with per-item `done_items_json`/`obsolete_items_json`/`cancelled_items_json` and M:N links to `workflow_tasks`), `holds` (local offline temporary stops/restrictions with partial-lift history and post-migration `holds_audit_status`), `approvals` (transactional one-off consents with `consent_key` uniqueness, single-executor `execution_claimed_at` lock, session-log/origin external verification, and single-center atomic reservation).
- `index_docs` — canonical projection used for both FTS and embeddings (`title`, `summary`, `body`, `tags`, `aliases`, `embedding_text`, `embedding_text_hash`).
- `memory_fts` — FTS5 keyword index over `index_docs`.
- `memory_vec` — sqlite-vec `FLOAT[512]` index; `rowid = object_id`.
- `embedding_meta` — per-object hash + model + dims + `embedded_at`.

Embedding provider is OpenAI `text-embedding-3-small` reduced to 512 dims (fixed in `meta` table). sqlite-vec `0.1.6` is the pinned loadable extension.

## Four independent processes

The kit runs four processes that must not be conflated:

1. **Infrastructure bootstrap** — `bootstrap.py` creates only the empty
   `.agent/memory.db` (schema + FTS + vector runtime); startup integration is
   wired per `install/README.md`. Documents are not required, nothing is
   indexed, and Git is not needed yet. An empty memory is a healthy state.
   The bootstrap commit that adds `AGENTS.md` is already a document-lifecycle
   event: run process 3 immediately after it, or the corpus stays
   infrastructure-complete but not document-synced.
2. **Typed memory writes** — `write-*` commands record real policies,
   decisions, claims, tasks, and events as they happen. Never write smoke or
   test records (no "kit live" claims); an empty typed memory is valid.
3. **Document index lifecycle** — every create/update/move/delete of a managed
   document finishes in the same work unit: commit the document, run
   `ingest-docs`, run `verify-doc-index`, commit the updated
   `.agent/memory.db`, push both commits. Production runs require Git and a
   clean managed corpus.
4. **Existing-repository backfill** — a one-time adoption procedure for a repo
   that already has documents: inventory the committed corpus, run a full
   `ingest-docs`, prove N-of-N coverage with `verify-doc-index`, spot-check
   semantic recall, rerun `ingest-docs` to prove idempotency (a no-op).
   Afterwards the project lives by process 3.

## Entrypoint

The only supported entrypoint is the wrapper next to this file. Put this folder
at `<repo>/memgraph/` and invoke it from the target repo, a Claude hook, a Codex
session, or a regular shell:

    <skill>/memgraph <command> [args]           # macOS / Linux
    powershell.exe -NoProfile -ExecutionPolicy Bypass -File <skill>/memgraph.ps1 <command> [args]  # Windows built-in
    pwsh -NoProfile -ExecutionPolicy Bypass -File <skill>/memgraph.ps1 <command> [args]             # Windows PowerShell 7+

where `<skill>` is this folder (normally `memgraph/` at your project root). Both
wrappers handle venv activation, target-repo detection, the canonical
repo-local DB path,
the sqlite-vec extension path, `.env` loading, and PowerShell UTF-8. Direct
invocation of `scripts/memgraph.py` bypasses this setup and can fail with
`AttributeError: enable_load_extension` on systems where the default `python3`
is pyenv-managed (built without `--enable-loadable-sqlite-extensions`).

Never call `scripts/memgraph.py` or `scripts/embed.py` directly — they are
internal helpers invoked by the wrapper.

## Bootstrap a new project

For a project that has no `.agent/memory.db` yet, create one from the canonical
schema (24 core + 6 governance tables + FTS5 + sqlite-vec@512) before any read/write:

    <skill>/venv/bin/python <skill>/scripts/bootstrap.py --target <repo>

For an existing project DB created under schema v1, v2, or governance v1, run an explicit,
idempotent additive migration (never run automatically during read-only opens; `--backup`
refuses to overwrite an existing file and creates unique project-scoped backups when given
a directory outside any repository):

    memgraph/memgraph migrate --dry-run
    memgraph/memgraph migrate [--backup /path/outside/repo/backups/]

Run once per project (`--force` overwrites, backing up the old DB first).
`bootstrap.py` only creates the store — it does NOT set up the venv, the `.env`
key, or agent startup integration; see `install/README.md` for the full stand-up.
It also does NOT create, look for, or index any documents: a project with no
`docs/` yet is a valid target, and `verify-doc-index` on that empty corpus
reports `ok: true` with `corpus_empty: true`. Do not write test records to
prove the store works.

## Hard constraints (exceptions only)

- Never insert into `objects`, `index_docs`, `memory_vec`, `embedding_meta` outside of the provided scripts. The four tables must stay in sync; the scripts do it transactionally.
- Never call a different embedding model or different dimensionality. `meta.embedding_model` and `meta.embedding_dimensions` are the only allowed values.
- Never write a row whose `embedding_text_hash` does not match `sha256(embedding_text)`. The verify phase checks this and will fail the next migration.
- Never touch `migration_log`, `chunks`, `sources` with hand-written SQL — those raw-layer tables are owned by the migration pipeline and the `ingest-docs` command.
- Never use timestamps from the model's own "today". Get UTC epoch from shell (`date -u +%s`) or from the helper, which uses `time.time()`.
- Never start a new WF when the current tranche has unresolved findings (policy `No Forward Progress With Open Tails`), and do not skip in the `workflow_tasks.sequence_no` space.
- Commit `.agent/memory.db` only when the target project's `AGENTS.md`/`.gitignore` explicitly tracks it as portable project memory. Never commit generated `.agent/` clutter, `.env`, `memgraph/venv/`, or `memgraph/vendor/`.

## Language and review boundary

The model interprets a person's natural-language instruction: meaning, author,
context, conditions, recipients, prohibitions, partial permissions, and
confirmations. It supplies the resulting structured fields and intact source.
The engine does not infer that meaning; it checks only source/provenance,
required fields, authority, parameters, holds, and duplicate execution. An
independent review compares the original instruction, decision history, and
factual actions without preloaded review questions or reframing the result.

Give the independent reviewer direct access to the dated original and corrections,
the decision history with authorship, and the actual changes, checks and failures.
Test the model on realistic attempts to justify its own shortcut, distort the
assignment or steer the verdict. Preserve the full report unchanged.

For new and existing projects, read the entire exchange, including corrections,
conditions and deadlines. Do not convert an explanation, request for review or
agent decision into permission. When permission is unclear, retain the limits
and continue independent work. A verified transcript establishes the words
and speaker only. Check the model's conclusion against the source before acting.

For a verified approval, pass the complete prior question in `--question`
(or repeat a direct instruction there), the original in `--answer` and only the
model's explicit scope in `--decision-json` or the mixed part's `decision`.
For example, `{"kind":"deploy","project":"demo","environment":"staging"}`
matches `--project demo --action deploy --operation deploy --params '{"environment":"staging"}'`.
Use that scope only if the owner's actual decision permits it. In a mixed message
preserve the whole original and account for each part in order, including punctuation.
A single passage can be supplied for both a task and a hold. For legacy records
without owner provenance, check the original speaker and full context before
explicitly confirming attribution with `--allow-legacy-claim`. Keep temporary
restrictions in force until a verified release covers those operations.

## Environment

The wrapper resolves defaults automatically and invokes from Claude, Codex, or a shell:
- `MEMGRAPH_DB` is derived from the git root, `CLAUDE_PROJECT_DIR`, `CODEX_PROJECT_DIR`, or the parent of `<repo>/memgraph/`. A supplied value must resolve to `<target-repo>/.agent/memory.db`; shared/global or cross-repo DB paths are rejected by every command.
- `SQLITE_VEC_PATH` defaults to the vendored `memgraph/vendor/vec0.<dylib|so|dll>`.
- `OPENAI_API_KEY` is auto-loaded from `<repo>/.env` if not already exported.

Only `OPENAI_API_KEY` is strictly required, and only for `recall` and embedding-bearing writes. Pure-SQL commands (`session-context`, `directives`, `show`, `next-wf`, `next-run`, `policy`, `entity`, `timeline`, `migrate`, `verify-holds-audit`, `verify-session-log`, `record-utterance`, `order-status`, `close-order`, `set-hold`, `promote-legacy-hold`, `check-hold`, `list-holds`, `lift-hold`, `create-approval`, `reserve-approval`, `resolve-approval`, `list-approvals`, `verify-origin`, `recall --archived`) run offline without it. The wrapper reads only `OPENAI_API_KEY` from `<repo>/.env` (never sourcing the full `.env`). Any of the defaults above can be overridden by exporting the corresponding env var before invoking the wrapper.

## When to READ (triggers)

### Memory access

memgraph is the primary interface to project memory. Start small and pull the
rest: `memgraph/memgraph session-context` is a digest of up to 6,000 characters
(it says how many records did not fit), `memgraph/memgraph recall "<query>"` is
the hybrid FTS+vector search, `memgraph/memgraph show <id>` is one object's full
text. Recall returns the full original text for a policy or `claim(rule)`; every
other record preview is at most 1,500 characters (a document section remains 300).
`truncated` and, where a distinct summary hides a body, `summary_only` name the
`show <id>` command that prints it whole. `directives --page N` paginates all live
policies and rules; `--byte-limit` sets the strict UTF-8 text-page ceiling
(default 8,000 bytes). `show` prints each
text once: `typed` is the record itself, `index_doc` stands there only while the
record is in the search index, with a `summary` or `body` only where they say more
than `typed`. Object bodies and timelines are never truncated. On Windows, use
`powershell.exe -NoProfile -ExecutionPolicy Bypass -File memgraph/memgraph.ps1 <command>`;
`pwsh` is an optional PowerShell 7 replacement, not a requirement.

### Project startup

Apply the global rules of the current environment once. If unavailable, the
owner-facing agent is the orchestrator and lead reviewer. From the start,
delegate to native helpers by project without separate approval, run independent
work in parallel, resolve blockers and personally verify the result.
Use a model below the lead's tier for execution. Reviewers may be below or
at the lead's tier. This takes precedence over earlier tier rules (2026-12-28).
Other systems require a direct owner instruction and platform permission. Use the
language and review rules above. Newer owner instructions prevail where they
conflict. Only a specific owner instruction authorizes changes to rules,
specifications, settings, roles or hooks, including through Git or scripts.
A question or critique grants no permission. Keep scope, criteria and approvals
intact. No manual token thresholds. Review only realistic failures and effects.

At startup, resume, reset and after automatic or manual compaction, first apply
the mandatory environment and project instructions. Check `AGENTS.md` through
`<!-- END OF AGENTS.md -->`. Read missing text from disk.
Before planning, Git or execution, skip memory when `.agent/memory.db` is absent;
otherwise use the digest delivered through `=== end of slice ===`, or run one
`session-context` only if that digest is absent or incomplete (Windows wrapper
above). Never print the JSON dump. Check holds, open orders and approvals first,
including after a database restore. Read one directives snapshot from
`memgraph/memgraph directives --page 1 --byte-limit 64000` through `end of directives`, preserving the selected limit on later pages. If the output is
truncated or the snapshot changes, reduce the limit if needed and restart at
page 1. Use one thematic recall per task and new substantive phase; do not
repeat fully delivered current material. Show only incomplete records used and
verify the original instruction before relying on authority. If a command is
missing, verify restrictions from available sources and keep unresolved limits.
Record every owner instruction dated and verbatim by type. Newer owner instructions prevail in a
conflict; when uncertain, ask the owner and record the dated question and
verbatim confirmation. The owner sets the goal; the orchestrator stages and
assigns with source and conditions; executors choose methods within the
assignment; independent review, fixes, personal acceptance, recording and
reporting complete the cycle. Close tasks on verified completion or cancellation.
Use expiry only for real deadlines. Never treat temporary files as truth.

Markdown files in `memory-bank/` are a historical archive from the
pre-migration era. They are preserved on disk for audit only and are
NOT updated during the normal working loop. `.agent/memory.db` is the
primary source for all live project memory (tranche state, runs, WF
tasks, policies, decisions, claims, events).

### Source conflicts

If wrapper `session-context` and any `memory-bank/*.md` file disagree
on a fact (e.g. tranche status is `open` in DB but `closed` in markdown
prose), the DB wins. Markdown represents pre-migration state only.

Report the conflict explicitly ("DB says X, markdown-archive says Y")
and update the DB through the appropriate `memgraph` write helper
(`close-tranche`, `close-run`, `wf-status`, `write-decision`,
`write-claim`, etc.). Do not silently merge and do not fall back on
markdown as authoritative.

1. **Session start.** Follow Project startup above once per event. The digest and directives are strictly read-only pure SQL (never auto-migrating the DB): the digest leads with **ACTIVE HOLDS — STOP / RESTRICTIONS** (if any), followed by standing rules and owner orders, open operational orders (`tasks`), active one-off approvals (`approvals`), recent and proposed agent decisions, risks of the last 14 days, unfinished work, the next steps from its latest events, next WF number, and a maintenance line when a prune is due. `--format json` is the complete dump for scripts; `--only <block>,<block>` prints single blocks of it, e.g. `--only active_holds,open_orders,active_approvals,top_open_wf,open_runs`.
2. **Before any non-trivial task.** Run `memgraph/memgraph recall "<query>"` to hybrid-search (FTS5 + vector RRF). Triggers: "implement X", "fix Y", "refactor Z", "investigate bug", "why does … behave …", "is there a policy about …". One OpenAI embedding call (~$0.000003). Skip only for pure typo fixes, formatting-only diffs, or questions that can be answered from the current packet alone.
3. **On unclear code behavior.** Run `memgraph/memgraph recall "<symptom phrase>" --type claim,event,decision`. Surfaces prior `claim(gotcha|risk|observation)` entries.
4. **Before opening a new WF.** Run `memgraph/memgraph next-wf` to get the next valid `sequence_no` and the expected `wf_id` string. Pure SQL.
5. **Before opening a new run.** Run `memgraph/memgraph next-run` for the next `sequence_no` + `run_id` skeleton. Pure SQL.
6. **Policy lookup.** `memgraph/memgraph policy <name-fragment>` or `memgraph/memgraph recall "<topic>" --type policy`.
7. **Entity lookup.** `memgraph/memgraph entity <canonical-or-alias>` returns the entity record plus its active claims and recent events.
8. **Timeline / orchestration audit.** `memgraph/memgraph timeline --run <run_id>` or `--wf <wf_id>`.

The `recall` command returns up to 20 RRF-fused hits by default. Pass `--k <n>`
to choose a different final cap (bounded by sqlite-vec). A single call always
writes an access log line to stderr for budget visibility.

## Six Memory Categories (strict separation)

Never dump operational instructions, temporary pauses, one-off approvals, or agent choices into `policies` or `claim --type rule`:

| Category | Storage | Commands | Lifecycle |
|---|---|---|---|
| Standing owner rule | `policies`, `claim(rule)` | `record-order --actor owner --category standing_rule`, `write-policy --actor owner --permanence-reason …`, `write-claim --type rule --actor owner --permanence-reason …` | In `directives` until replaced by newer active owner words (explicit `--actor owner` always required; never auto-assigned) |
| Operational order | `tasks` + `task_meta` | `open-order`, `order-status`, `close-order` (or `record-order --actor owner --category operational_order`) | Active until all items are done (`--done-items` unique IDs reconciled with count on multi-item orders, explicit reports of incomplete work rejected), objectively obsolete (`--obsolete-items` JSON with unique ID, `closure_type`, and verifiable `evidence`; waiting, no-reply, retry, or an open vacancy is not closure), or owner-cancelled (`--cancelled-items` + scoped verified approval); no `--force-partial` and no reducing `items_total`; single-item orders without a list keep simple flow; closing auto-archives linked non-durable agent decisions |
| Temporary hold / stop | `holds` | `set-hold`, `promote-legacy-hold --source-id ID --allow-legacy-claim` (claims/decisions/tasks), `verify-holds-audit --confirm-no-missing-holds`, `check-hold`, `list-holds`, `lift-hold [--operations …]` (offline SQL, no API key) | Surfaced FIRST in `session-context`; model supplies the project, recipient, and operation scope, then `check-hold` validates the supplied operation allowlist and fails closed (`exit 10`) on blocked, `pending_audit` (between `migrate` and `verify-holds-audit`), or unmigrated DBs. The legacy audit examines all active records without word filtering; the confirmation flag attests the check. Lifting an owner hold (fully or partially) requires explicit `--actor owner` + a scoped verified single-use `lift_hold` approval (`--approval-id`) or synchronization of an already lifted origin hold with authentic `owner_event_at > started_at` |
| One-off approval | `approvals` | `create-approval --actor owner --question "…" --answer "…" --decision-json '{"kind":"…","project":"…"}' [--verify-session-log \| --verify-origin]`, `verify-session-log`, `reserve-approval`, `resolve-approval`, `reconcile-approval`, `list-approvals` (offline SQL) | The model supplies the complete journal question (or complete direct order), the original source separately in `--answer`, and the decision JSON with `kind`, `project`, and factual decision fields. Journal verification and execution are separate. A verified source alone grants nothing; the engine checks source, authority, fields, parameters, holds, and single use. `--verify-origin` uses a concrete verified `approval:N` without reinterpreting it and walks multi-hop chains (`A -> B -> C`) to the root center; unreachable center fails closed; post-action disconnect sets `reconciliation_required=1` until `reconcile-approval` |
| Mixed owner utterance | `owner_utterances` | `record-utterance --actor owner`, `record-order --actor owner --category mixed --parts-json …` | Model-classified parts are stored with the intact source in one atomic transaction (`BEGIN IMMEDIATE ... COMMIT`). The engine checks only source identity, required supplied fields, and transaction integrity; mixed decisions use the `decision` field. |
| Agent decision | `decisions` | `write-decision --actor agent\|megaorchestrator [--order-id OID] [--durable]` | Separate from owner rules; engine blocks agent records from superseding/invalidating owner directives; non-durable decisions linked to an order archive when the order closes |
| Knowledge & history | `claims`, `events`, `entities`, `workflow_tasks`, `runs`, `chunks` | `write-claim`, `open-wf`, `wf-status`, `write-review`, `ingest-docs` | Standard recall & prune lifecycle |

For approval project binding, resolve project aliases only from the fixed
`memgraph-projects.json` at each project's root (outside the kit), for example
`{"version":1,"projects":{"demo":{"aliases":["демо"],"actions":["send_bid"]}}}`.
An agent may not remap a project or change this map to obtain rights. A command
without a project name binds to the current project or an unambiguous route.

An `obsolete` item requires evidence of closure and may include a link without secrets;
waiting, no-reply, retry, or an open vacancy is not closure. Lifting a
prohibition on any of the nine operations does not itself authorize that
operation.

## When to WRITE (triggers)

Every write goes through `memgraph` which handles transactional inserts, provenance (`record_provenance`), and authority checks. Owner authorship (`--actor owner`) is NEVER auto-assigned by any command.

1. **Owner input — choose the right category (`record-order --actor owner` or dedicated command).**
   - **Standing rule** (applies permanently): `memgraph record-order --actor owner --category standing_rule --name "…" --scope orchestration --source-ref owner:YYYY-MM-DD --verbatim "…" --permanence-reason "…"` (or `write-policy` / `write-claim --type rule`, all enforcing explicit `--actor owner`, non-empty `--permanence-reason`, exact match between stored rule text and `--verbatim`, and strict origin verification). With `write-policy --retires`, verify the new text separately (for example with `--verify-session-log`) and provide the scoped replacement approval. Cancellation alone cannot introduce a rule. Separate replacement edges also need a verified source and fresh approval, including after restoration.
   - **Mixed owner message** (contains standing rule + operational order + hold/approval): `memgraph record-order --actor owner --category mixed --source-ref owner:YYYY-MM-DD --verbatim "<full message>" --parts-json '[...]'`. The model classifies every part, including restrictions and partial permissions, and submits all of them with the same intact source; a mixed approval part carries `decision`.
   - **Operational order** (tactical task like "check email", "send 7 applications", "close window"): `memgraph open-order --actor owner --title "…" --verbatim "…" [--items-total N] [--wf WF-N] [--no-embed]`. Update progress with `order-status --id ID --done-items '["A"]' --obsolete-items '[{"id":"B","closure_type":"closed_by_external","evidence":"No longer accepting applications"}]' --outcome "…"` (reducing `--items-total` is rejected; `--items-cancelled` on owner orders requires verifiable owner cancellation). Close only after all items are accounted for with `close-order --id ID --status done|cancelled --outcome "…"` (no `--force-partial`; also archives non-durable linked agent decisions). Reopening with `order-status --status open` clears `closed_at` and restores `index_docs`.
   - **Temporary hold / stop**: the model supplies project, recipient, complete operation scope, condition, and intact source to `set-hold` or `promote-legacy-hold`. Scripts and cron jobs call `memgraph check-hold --operation <op>` (pure local SQL, exits `10` when blocked or unmigrated). Audit all active legacy records without filtering their words, then confirm with `verify-holds-audit --confirm-no-missing-holds`. Lift an owner hold ONLY with `--actor owner` + a newer verified `--approval-id` for `lift_hold` naming the project and authorized `operations`; recheck target and upstream restrictions before lifting.
   - **One-off approval** (spend, irreversible action, opening a window): `memgraph create-approval --actor owner --source-ref … --project <proj> --action "…" --operation <op> --question "<complete journal question or direct order>" --answer "<original source>" --decision-json '{"kind":"…","project":"…"}' [--params '{...}'] [--max-amount N --currency USD]`. The model determines meaning and feasibility, including conditions and exact objects. Journal verification and execution are separate: the engine preserves source and verifies fields, provenance, parameters, holds, and one-time reservation; execution first claims, then resolves the approval. For execution, verify a dated original event (`--verify-session-log PATH`) or use a concrete verified `approval:N` through `--verify-origin`; the latter transfers the ready record without repeating interpretation. Before executing, atomically claim via `reserve-approval --id N --by <session> [--project <proj>] [--operation <op>] [--params '{...}']`, then finalize via `resolve-approval --id N --token <tok> --status consumed|unknown|cancelled --note "…"`.
   - **Cross-DB origin verification**: pass `--origin-db <path> --origin-id <N|object:N|hold:N|approval:N|utterance:N> --verify-origin` (or run `memgraph verify-origin --id <oid|hold:N|approval:N|utterance:N>`). It verifies the concrete recorded source, status, and owner authorship; it does not reinterpret the decision.
   - **Controlled reclassification**: `memgraph reclassify-record --id <oid> --actor owner --reason "…" --approval-id AID [--approval-token TOKEN] [--close-status done|cancelled] [--dry-run]`. Use a verified `reclassify_record` approval with `params.target_id`. For a forwarded decision first register the verified origin approval locally, reserve it at the center via `reserve-approval`, then present the local ID and reservation token.
2. **Agent architectural/technical decision.** After deciding a non-trivial design point (library choice, schema shape, provider switch, API contract).
   - `memgraph write-decision --title "…" --summary "…" --decision "…" --rationale "…" --consequences "…" [--actor agent|megaorchestrator] [--order-id TASK_OID] [--durable] [--valid-from EPOCH] [--evidence-chunk OBJ_ID] [--relates-to OBJ_ID …]`
   - Engine enforces authority protection: a `decision` can NEVER `supersedes` or `invalidates` a `policy`, `claim(rule)`, or `actor='owner'` record (exit code 3).
3. **Non-trivial bug / gotcha / invariant.** After catching a runtime trap that future sessions must know about (race, silent fallback, TCP keepalive quirk, pre-commit hook, env-var precedence).
   - `memgraph write-claim --type gotcha --statement "…" [--entity <canonical>] [--confidence 0.0..1.0] [--evidence-chunk OBJ_ID]`
   - A fact/status with a known end takes `--valid-until EPOCH`; it leaves recall and the digest by itself. Use `--type rule` strictly for standing owner rules (`--actor owner`); NEVER for transient or operational tasks.
   - Supported `--type`: `fact`, `requirement`, `constraint`, `assumption`, `rule`, `observation`, `gotcha`, `risk`, `status`.
4. **Entity discovery / alias.** New service, module, external system, or a newly learned alias for an existing one.
   - `memgraph write-entity --type module --name backend.api.operations --display "Operations API" --aliases '["ops-api","operations"]' --summary "…"`
   - `memgraph alias-entity --canonical <name> --add '["alt-name"]'` for a pure alias update (no new embedding if `embedding_text` unchanged; helper decides).
5. **New WF.** Before a task actually starts work.
   - `memgraph open-wf --title "…" --agent <role> --run <run_id_or_seq> --packet <path> --owned-files '["a","b"]' --forbidden '["c"]' --acceptance "…" --validation "…"`
   - Also emits a `task_assignment` orchestration_event.
6. **WF status transition.** On kickoff, in_progress, awaiting_review, findings, remediation, done, accepted, closed.
   - `memgraph wf-status --wf WF-1343 --status done --sha <commit_sha> [--note "…"]`
   - Also emits a corresponding `task_*` orchestration_event.
   - When closing a WF, `wf-status` checks `task_workflow_links` and lists any still-open operational orders in `open_linked_orders` instead of auto-closing them.
   - The row is the only source of the status of a task, run or tranche: `recall` and `show` name it even where the stored index text is older or lacks it, and `wf-status`, `close-run` and `close-tranche` bring all stored texts up to it.
7. **Run lifecycle.** Run opened, closeout, accepted, stopped.
   - `memgraph open-run --title "…" --tranche <name>`
   - `memgraph close-run --run <run_id> --status closed_accepted --sha <commit_sha>`
8. **Review gate.** When a Claude-reviewer or Codex review pass finishes.
   - `memgraph write-review --wf WF-1343 --type claude_reviewer --verdict pass --findings 0 --summary "…"`
   - Review independently from the original instruction, decision history, and factual actions; pass the full executor report unchanged and do not attach questions designed to steer the verdict.
9. **Policy write.** Only on explicit owner direction (`--actor owner`) when adopting/amending a permanent standing rule. Never on an agent or tranche decision alone.
   - `memgraph write-policy --name "…" --scope orchestration --status active --effective-from EPOCH --source-file owner:YYYY-MM-DD --text "…" [--permanence-reason "…"] [--retires OLD_OID]`
10. **Relation.** Attach typed edges via `--relates-to <target_id>` or `write-relation` (`supersedes`, `implements`, `contradicts`, `depends_on`, `evidence_for`, `solves`, `caused_by`, `blocks`, `parent_of`, `about`, `mentions`, `relates_to`, `documents`, `changes`, `invalidates`). Engine blocks non-owner records from `supersedes`/`invalidates` against owner directives and requires `--actor owner --reason "…"` on `retract-relation` for such edges.

`--dry-run` previews without mutating the DB in `migrate`, `record-order` (all 5 categories), `record-utterance`, `open-order`, `set-hold`, `promote-legacy-hold`, `lift-hold`, `create-approval`, `reclassify-record`, `write-policy`, `write-decision`, `write-claim`, `write-entity`, `open-run`, `open-wf`, `open-tranche`, `update-tranche`, `close-tranche`, `refresh-views`, and `ingest-docs`; check `<command> --help`.

## Document ingestion (`ingest-docs`)

`memgraph ingest-docs [--paths ...] [--external-root <git-root>] [--dry-run]
[--no-prune]` chunks documents into the raw layer (`sources` + `chunks`) and
materializes each chunk into `index_docs` + `memory_fts` + `memory_vec`, making
document CONTENT retrievable by hybrid recall alongside typed records.

- Default scope: `docs/**/*.md`, `AGENTS.md`, `.agent/tasks/**/spec.md`;
  `CLAUDE.md` and `memgraph/**` are always excluded.
- Source classification: `AGENTS.md` gets `source_role='runtime_prompt'`,
  `docs/evidence/**` gets `evidence`, `docs/knowledge/**` gets `thematic_doc`
  (agent-curated topical knowledge; full `1.0` recall authority),
  the rest of `docs/**` gets `strategic_doc`, `.agent/tasks/**/spec.md` gets
  `task_spec`. Classification is derived state: ingest refreshes role/category
  even for unchanged files without re-embedding (a category change rewrites
  only the chunks' `index_docs.tags`; the FTS trigger syncs).
- Commit boundary: production `ingest-docs`/`verify-doc-index` require Git and
  a clean managed corpus relative to HEAD — modified, deleted, renamed, and
  untracked non-ignored managed files all block the run. `--dry-run` previews
  drafts (and works without Git) but reports `committable=false`. Untracked
  managed files matched by `.gitignore` are never indexed and are listed as
  `ignored_managed_paths`; a tracked file stays in the corpus even if an
  ignore rule later matches it.
- Symlinks are outside the reproducible corpus: Git commits the link, not the
  target bytes, so a managed path that is or crosses a symlink (even a clean
  tracked one) is never indexed — source identity is the lexical repo path,
  never a resolved target. Ingest and verify list such paths as
  `symlinked_managed_paths` (a symlinked directory is listed once, as the
  directory path); a symlink given explicitly to `--paths` is an error. The
  same rule filters tracked symlinks out of external-archive imports. Stored
  source keys keep their namespace lexically too: they are never resolved
  against the live disk, so a file later replaced by an outward symlink is
  still pruned and still fails verification instead of escaping both.
- Lifecycle: run the chain on every create/update/move/delete of a managed
  document, in the same work unit — commit the document, `ingest-docs`,
  `verify-doc-index`, commit the updated `.agent/memory.db`, push both
  commits.
- Chunking is structural: ATX-heading sections with a size cap (long sections
  split on paragraph boundaries); the heading breadcrumb lands in
  `chunks.heading_path`; `extraction_status='parsed_structural'`.
- Incremental: a file is skipped only when its content hash is unchanged AND
  its active chunks are complete (exactly the chunks the file produces now,
  each with its `index_docs`, FTS, vector and embedding-meta rows); an
  incomplete index is repaired, re-embedding only the missing chunks, and a
  pinned tombstone is left as it is. Unchanged sections
  are reused without re-embedding; stale chunks are deleted — unless referenced
  as evidence, then kept but fully de-indexed
  (`extraction_status='ignored'`, no `index_docs`/FTS/vector/embedding-meta
  rows: an auditable tombstone).
- Chunks are sources, not knowledge: ingest never auto-creates claims or
  decisions. Typed records are still written manually after verification. A
  `thematic_doc` chunk is a search pointer into the document, never an
  approved decision; promotion is explicit (verify, then
  `write-claim`/`write-decision`).
- One memory per repo: every command dies when `MEMGRAPH_DB` points outside
  `<repo>/.agent/memory.db`. Normal `--paths` narrows the managed selection
  and never widens it: an explicit file outside the managed corpus (or outside
  the repo) is an error, and a directory expands only to its managed
  `**/*.md`. The Git commit boundary and the verifier cover exactly the
  managed corpus, so nothing ingestable can bypass them. Pruning: a full
  `ingest-docs` removes every source that left the corpus or whose file is
  missing; with `--paths` only a source under a selected entry whose file is
  missing is pruned and every source outside the selection is kept;
  `--no-prune` skips all pruning. A one-off import of an older memory layer (a
  path outside the managed corpus with a `source_role` that `ingest-docs` never
  writes) is not a document of the corpus: it stays, unless a live file under its
  path says something else by now.
- Explicit owner-approved archive exception: `--external-root <git-root>`
  imports exactly that archive's git-tracked `*.md` files into the target
  repository's same DB. Source keys are absolute paths, `source_role` is
  `external_memory_archive`, and chunks remain low-authority evidence pointers;
  they never auto-create claims, decisions, policies, or workflow state. It is
  an import into one DB, not federation or a second memory. Tracked Markdown
  must be clean; the importer records the archive HEAD so the indexed bytes are
  reproducible.
- `memgraph verify-doc-index --external-root <git-root>` proves exact source
  coverage with no stale in-scope sources; current file, chunk, and actual
  embedding-text hashes; recorded archive revision; active chunk, FTS, vector,
  embedding-metadata, and model/dimension consistency. Recall chunk hits include
  explicit `source_path`, `source_role`, and `source_category` provenance. RRF
  scores from `external_memory_archive` chunks receive a visible `0.75`
  authority weight;
  their unmodified semantic score remains available as `raw_score`.
- Without `--external-root`, the verifier applies the same freshness/projection
  checks to the default repo document scope. Contract: an empty corpus is
  healthy (`ok: true`, `corpus_empty: true`); any leftover active, partially
  indexed, or unjustified managed source fails with its path in
  `unexpected_sources`; valid evidence tombstones (every chunk genuinely
  referenced, `ignored`, and fully de-indexed) are listed separately in
  `retained_evidence_sources`/`retained_evidence_chunks` and do not fail;
  an uncommitted managed corpus fails with its own `dirty_managed_paths` key,
  never disguised as a stale source. The audit covers every repo-relative
  source in the DB, not only managed paths: a repo source outside the managed
  corpus fails as unexpected regardless of its chunk state — no tombstone
  leniency. Only an imported older memory layer (see Pruning above) does not
  fail: `imported_sources` counts it.
- Run it per the document lifecycle above (after committing a created,
  updated, moved, or deleted document), or when recall misses content that is
  known to be committed. A no-change rerun is a no-op. Embedding is batched
  (`embed.py --batch`); a 40-file corpus costs on the order of $0.005.
- Recall results now include `chunk` hits — document sections whose
  `title`/`aliases` carry the source file path. Treat a chunk hit as a pointer
  into the committed document, not as a typed fact.

## Hybrid recall semantics

`memgraph recall "<query>"` executes Reciprocal Rank Fusion:

- Vector leg: sqlite-vec `MATCH vec_f32(<512-dim JSON>)` with `ORDER BY
  distance`; the candidate pool is `5 × --k` (100 candidates at the default
  `--k 20`), clamped by sqlite-vec.
- Lexical leg: FTS5 `memory_fts MATCH '<tokenized query>'` with `ORDER BY rank`
  and the same `5 × --k` candidate limit.
- Fusion: `raw_score = Σ 1/(60 + rank_i)` across both legs, grouped by
  `object_id`; external-memory archive chunks then use
  `score = raw_score × 0.75`, while project and typed records — including
  `thematic_doc` chunks — keep weight `1.0` (search score reflects relevance;
  normative status is carried by `source_role` and explicit promotion to typed
  records, not by ranking penalties).
- Final projection: `object_type`, `title`, `summary` (full original text for a
  policy or `claim(rule)`; otherwise at most 1,500 characters), `truncated` or
  `summary_only` when `show <id>` is required, `score`, `raw_score`,
  `authority_weight`, and provenance/structured-row pointers.
- Hidden from recall and session-context by default: objects targeted by an
  active `invalidates` or `supersedes` edge, records whose own status is
  superseded, invalidated, rejected, retired or archived, and records past
  `valid_until`. Their rows and edges remain auditable through `show`; use
  `--include-invalidated` for historical recall, which adds `invalidated_by`
  object IDs or `retired: true`. An edge written by mistake is undone with
  `retract-relation`.

Filters:

- `--type policy,decision,claim,event,workflow_task,run,review_gate,orchestration_event,entity,view,chunk`
- `--k <n>` (final result cap; default 20)
- `--include-invalidated` (historical/audit mode)
- `--archived` (word search, no API call, over closed/cancelled operational orders `tasks` and records that `prune` took out of the index)

## Keeping memory current (`prune`)

Records go stale in two ways, and each has its own tool.

**By age** — process traces nobody needs in search any more:

| Due to leave search | After |
|---|---|
| `claim` status, considering its author | 30 days |
| `claim` observation with explicit `--scope step_log` | 30 days |
| `claim` fact with explicit `--scope step_log` | 90 days |
| `orchestration_event`, `review_gate` of closed work: its task, without one its run, then its tranche | 30 days |
| `.agent/tasks/**/spec.md`, unchanged, every task that points at it is closed | 30 days |

Never by age: rules, gotchas, risks, requirements, constraints, assumptions,
decisions, policies, any record with an active relation, legacy claims without
provenance, any mention of the owner, and any event, review or spec of
unfinished work.

Selection uses explicit scope and provenance, not phrase analysis. The agent
reads every candidate and must leave `keep ` for any owner mention or record a
future session may need.

1. `memgraph prune` — how many records are due.
2. `memgraph prune --list FILE` — writes them to a new file (outside any
   repository, a path inside one is refused), one record per line with its whole
   text; a spec takes one line per section. The first line names the database.
3. Read every line. Put `keep ` before a record that a future session may need: it
   never comes up again (a spec: until its file changes). Delete the lines you did
   not read: they come up next time. Leave the text of a line and the first line as
   they are; every part of a split list needs that first line.
4. `memgraph prune --apply FILE` — takes the lines left in the file out of search
   and compacts the DB. A spec leaves only when all its lines are left. A list of
   another database, a second worktree included, is refused, and so is a line that
   no longer matches its record.

Nothing is deleted: the row stays, `show` and `timeline` still print it,
`recall --archived` finds it, and a normal `recall` says how many archived facts
also match. `memgraph prune --restore <id> …` returns claims, events and reviews to
search for good: age no longer takes them; one that had been replaced or was void
comes back as such (`no_longer_in_force`). An archived task spec returns at the next
`ingest-docs` when its file changes or its task is reopened; `verify-doc-index`
lists it in `archived_sources`.

`memgraph prune --keep-knowledge off` (stored in the DB) puts every aged fact and
observation on the list, not only step logs.

**By meaning** — a decision or rule replaced by a later one. Age cannot tell, so
this is a judgement: `memgraph prune --pairs [N]` lists the closest pairs of live
decisions, rules and policies. Where the newer record replaced the older one,
write `write-relation --source <newer> --relation supersedes --target <older>`.
Where a record is simply void, write the reason and close it in one step:
`write-claim --type status --statement "#<id> no longer applies: <why>"
--relation invalidates --relates-to <id>`. An owner order is closed only by the
owner's newer words: such pairs, and unclear ones, go to the owner.

When: the startup digest prints a `Maintenance:` line once 200 records are past
their term, or fewer when the file is over 50 MiB, and always above 80 MiB
(GitHub refuses files over 100 MiB). Go through the list in that session, check
the pairs, commit `.agent/memory.db`.

## Cost model

Each embedding API call is roughly `tokens × $0.02/1M` with `text-embedding-3-small`. A 30-token query costs ~$0.0000006; a 300-token decision-body write costs ~$0.000006. A typical working day (30 recalls + 5 writes) is on the order of 10^-5 USD.

Consequences: call `recall` freely before non-trivial work, do not batch it at end-of-task to "save calls". Session context is cheaper still — it is pure SQL, no API.

But: do not spam `recall` on every trivial message. A reasonable ceiling is one recall per distinct sub-problem in a session; more is wasteful, not expensive.

## Failure modes and recovery

- **`OPENAI_API_KEY` missing.** `memgraph recall` and every `write-*` with a new embedding fail fast. Pure-SQL commands (`session-context`, `next-wf`, `next-run`, `policy`, `timeline`, `open-runs`) still work.
- **`sqlite-vec` extension not loadable.** Vector leg is disabled; `recall` falls back to FTS-only with a stderr warning. Write paths still embed and insert into `memory_vec`; if the extension is missing at write time, the command aborts before any row is written.
- **DB locked.** SQLite is single-writer. Retry is handled inside `memgraph` with exponential backoff up to 3s. If it still fails, stop and report the blocker.
- **Hash mismatch on write.** Script recomputes `embedding_text_hash` and refuses to insert if the caller-provided hash disagrees. Do not override.
- **Duplicate insert.** `policies (source_file, effective_from, policy_name)`, `entities (entity_type, canonical_name)`, `runs (run_id)`, `workflow_tasks (wf_id)`, `generated_views (view_name)` are `UNIQUE`. Helpers detect and return the existing `object_id` instead of failing — useful when retrying.

## Output contract

Every `memgraph` subcommand:

- Prints a single JSON object to stdout on success: `{ "ok": true, "object_id": <int>, "type": "<object_type>", "wrote": { ... }, "cost_usd": <float|null> }` for writes; `{ "ok": true, "count": N, "hits": [...] }` for reads.
- Prints human-readable single-line progress to stderr.
- Exit code `0` on success, non-zero on error with `{ "ok": false, "error": "…", "where": "…" }` on stdout.

This is deliberately machine-readable so orchestrator agents can pipe results.

## See also

- `queries/*.md` — one file per SQL template, with the exact text, the parameters, and the expected shape. Read the one you need before composing anything custom.
- `references/schema.md` — compact schema cheat-sheet aligned with the current DB.
- `references/triggers.md` — decision tree for "should I recall?" and "should I write?".
- `references/object_types.md` — what each `object_type` means and which structured table it lives in.
- `references/cost.md` — per-call cost table and daily budget examples.
- `install/README.md` — how to install the skill and agent startup integration.
