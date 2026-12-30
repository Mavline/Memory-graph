# memgraph portable memory skill

Read/write interface to the repo-local memory graph stored in `.agent/memory.db` (SQLite + `sqlite-vec` `FLOAT[512]` + FTS5, schema v4 / governance v6).

## Layout

```
SKILL.md                        — primary skill prompt.
README.md                       — this overview.
scripts/
  memgraph.py                   — internal engine invoked by wrappers.
  embed.py                      — stdin text -> 512-dim JSON vector (OpenAI).
  bootstrap.py                  — initializes an empty .agent/memory.db.
  recall_hybrid.sql             — RRF over FTS5 + sqlite-vec.
  next_wf_id.sql                — next WF-<N> sequence.
  next_run_id.sql               — next run-<NNN>_<date> sequence.
  active_policies.sql           — active/locked policies.
  active_decisions.sql          — active architecture decisions.
  known_gotchas.sql             — gotcha/risk/observation/constraint claims.
  open_runs.sql                 — open runs with their unfinished WFs.
  entity_by_name.sql            — entity lookup by canonical_name or alias.
  wf_timeline.sql               — orchestration_events scoped by run/wf.
queries/
  session_context.md            — session-context blocks and refresh rules.
  recall_hybrid.md              — RRF parameters, cost, type filter.
  next_wf_id.md                 — invariants around WF numbering.
  insert_decision.md            — write-decision transactional contract.
  insert_claim.md               — write-claim contract and claim_type guide.
  insert_workflow_task.md       — open-wf contract.
  update_workflow_status.md     — wf-status contract + status->event mapping.
  insert_review_gate.md         — write-review contract.
  insert_run.md                 — open-run / close-run.
  insert_policy.md              — write-policy with --retires.
  insert_entity.md              — write-entity / alias-entity.
  insert_relation.md            — write-relation (typed edges).
references/
  schema.md                     — schema v4 / governance v6 cheat-sheet.
  object_types.md               — object_type and governance table guide.
  triggers.md                   — decision tree: recall? write?
  cost.md                       — per-op cost + daily budget example.
install/
  README.md                     — install + agent startup integration setup.
  settings.snippet.json         — startup hook snippet for macOS/Linux.
  settings.snippet.windows.json — startup hook snippet for Windows.
```

## Quick entry points

- Stand up an empty store in a new project: `memgraph/venv/bin/python memgraph/scripts/bootstrap.py --target <repo>` (schema + FTS5 + sqlite-vec; no documents or test records).
- Upgrade an existing DB: `memgraph/memgraph migrate --dry-run`, then `memgraph/memgraph migrate [--backup DIR]` (explicit and idempotent; read-only commands never auto-migrate), and `reindex-orders` if it reports orders missing from search.
- Session start: `memgraph/memgraph session-context` (macOS/Linux) or `powershell.exe -NoProfile -ExecutionPolicy Bypass -File memgraph/memgraph.ps1 session-context` (Windows) — shows active `holds` first, then directives, open orders, open approvals, active projects, live sessions, lessons, decisions, risks, and unfinished work — followed by `memgraph/memgraph directives --page 1` through `end of directives`.
- Owner directives & governance:
  - Standing rules: `write-policy --actor owner` or `write-claim --type rule --actor owner`.
  - Operational orders: `open-order`, `order-status`, `close-order --status done|cancelled` (closed orders stay in `recall`), `reindex-orders`.
  - Temporary holds: `set-hold`, `check-hold` (exits `10` when blocked), `list-holds`, `lift-hold`.
  - One-off approvals: `create-approval`, `use-approval` (atomic `open -> used`), `cancel-approval`, `list-approvals`.
  - Live tracking: `session-upsert`, `session-list`, `project-upsert`, `project-list`.
- Before any non-trivial task: `memgraph/memgraph recall "<query>"` (use `show <id>` when `truncated` or `summary_only`; `recall --archived` searches pruned records without an API call).
- Durable agent knowledge: `write-decision`, `write-claim` (including `--type lesson --trigger "..." --statement "..."`, which never ages out), `write-entity`, `alias-entity`, `write-relation` (engine blocks non-owner records from superseding/invalidating `owner` records).
- Document index lifecycle (after committing doc changes): `memgraph/memgraph ingest-docs`, `memgraph/memgraph verify-doc-index`, then commit `.agent/memory.db`.
- Maintenance: `memgraph/memgraph prune --list FILE`, review every line (`keep `), `prune --apply FILE`, `prune --pairs` (`prune --restore <id>` restores archived claims/events/reviews).
- Orchestration loop: `next-wf`, `open-wf`, `wf-status`, `write-review`, `next-run`, `open-run`, `close-run`, `open-tranche`, `update-tranche`, `close-tranche`, `current-tranches`.

## Hard invariants

- Four-table atomicity: every indexed write updates `objects + <structured table> + index_docs + memory_vec + embedding_meta` transactionally.
- Embedding model is pinned to `text-embedding-3-small` with `dimensions=512` (matches `meta.embedding_model` and `meta.embedding_dimensions`).
- `memory_vec.rowid = objects.id`. Never insert into `memory_vec` without a matching `objects` row.
- `index_docs.embedding_text_hash = sha256(embedding_text)`.
- Raw/migration tables (`chunks`, `sources`, `migration_log`, `extraction_cache`) are owned by `ingest-docs` and `migrate`; manual SQL writes are forbidden.

## See also

Start with `SKILL.md`, inspect `queries/*.md` for command templates, and use `references/schema.md` for table/column details.
