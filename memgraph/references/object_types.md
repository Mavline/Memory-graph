# object_type and governance reference

Every row in a core structured table has a matching `objects` row whose `object_type` is one of the values below (used by `index_docs` and `recall --type`). Governance tables (`holds`, `approvals`, `sessions`, `projects`, `record_provenance`, `task_meta`) extend `.agent/memory.db` under schema v4 / governance v6.

## policy

`policies`. Binding standing owner rules for the repository (`--actor owner` enforced). Appears in `directives` until replaced by a newer owner directive. Never use for transient operational tasks, temporary holds, or agent choices.

## decision

`decisions`. Agent or orchestrator architectural/design decisions (`--actor agent|megaorchestrator`) with rationale and consequences. Cannot supersede or invalidate owner directives (`policies` or `claim(rule)`). Non-`durable` decisions linked via `--order-id` archive when that order closes.

## claim

`claims`. Narrower typed facts: `fact`, `requirement`, `constraint`, `assumption`, `rule` (`--actor owner` only), `observation`, `gotcha`, `risk`, `status`, and `lesson`. `trigger_when` (`--trigger`) says when to recall a claim and is searchable; `lesson` claims never age out during `prune`.

## task

`tasks` (+ `task_meta`). Operational orders and non-WF work items (`inbox`, `open`, `in_progress`, `blocked`, `done`, `cancelled`, `archived`). Never pollutes `directives`. Managed via `open-order`, `order-status`, `close-order`, and `reindex-orders`. Closed orders (`done`, `cancelled`) stay in `recall` with their status and outcome.

## holds & approvals (governance tables outside `objects`)

- `holds` — temporary stops (`set-hold`, `check-hold`, `list-holds`, `lift-hold`; `show hold:<id>`). Operations are free `[a-z0-9_]+` tokens, default `all`; a hold is lifted whole. Shown first in `session-context`; `check-hold` exits `10` when blocked. Lifting an `owner` hold requires `--actor owner`.
- `approvals` — one-off owner approvals (`create-approval`, `use-approval`, `cancel-approval`, `list-approvals`; `show approval:<id>`). `open` becomes `used` or `cancelled`; `use-approval` checks holds, expiry, parameters, and amount atomically.

## sessions & projects (governance tables outside `objects`)

- `sessions` — live session registry (`session-upsert`, `session-list`): `session_id`, `project`, `env` (free text), `role`, `window_name`, `status` (`active|idle|closed`), `summary`.
- `projects` — project registry (`project-upsert`, `project-list`): `slug`, `path`, `status` (`active|paused|archived`), `summary`. Both appear in `session-context`.

## event

`events`. Temporal facts (`change`, `incident`, `migration`, `release`, `discovery`, `bug`, `fix`, `meeting`, `note`, `decision_event`, `task_event`) complementary to `claim(gotcha)`.

## entity

`entities`. Canonical nouns (`project`, `system`, `module`, `service`, `component`, `process`, `integration`, `database`, `tool`, `concept`, `workflow`, `external_system`, `person_role`, `unknown`) with aliases.

## tranche

`tranches`. Named work envelopes. A run belongs to at most one tranche; tranche `status` gates forward progress.

## run

`runs`. Execution container `run-<NNN>_<YYYY-MM-DD>` holding one or more WFs.

## workflow_task

`workflow_tasks`. `WF-<N>`, the atomic packet-scoped task to which orchestration events attach.

## orchestration_event

`orchestration_events`. Audit-trail timeline primitive emitted on WF, run, tranche, and review transitions.

## review_gate

`review_gates`. Single review pass on one WF (`pending`, `pass`, `fail`, `findings`, `accepted`, `rejected`), recording `findings_count` and `findings_summary`.

## view

`generated_views`. Pre-rendered prose projections refreshed via `refresh-views` and consumed by `session-context`.

## chunk

`chunks`. Structural Markdown slices created by `ingest-docs` (`parsed_structural`; stale referenced chunks become de-indexed tombstones with `extraction_status='ignored'`). Repo docs keep `1.0` recall weight; owner-approved `--external-root` archives get `external_memory_archive` and `0.75` weight. Never hand-inserted via SQL and never auto-promoted to claims.
