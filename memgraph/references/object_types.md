# object_type reference

Every row in a structured table has a matching `objects` row whose `object_type` is one of the values below. This is the discriminator used by `index_docs` and the type filter for `recall`.

## policy

`policies`. Binding standing owner rules for the repository (`--actor owner` enforced). High-privilege — write ONLY on explicit owner direction for permanent rules; never for transient operational tasks, temporary holds, or agent choices.

## decision

`decisions`. Agent/megaorchestrator architectural or design decisions (`--actor agent|megaorchestrator`) that shape future work. Includes rationale and consequences for auditability. Cannot supersede or invalidate owner directives (`policies` or `claim:rule`).

## claim

`claims`. Narrower facts attached to entities: gotchas, risks, observations, facts, requirements, constraints, assumptions, standing owner `rule` (`--actor owner` only), and status.

## task

`tasks` (+ `task_meta` + `task_workflow_links`). Operational orders and non-WF work items (e.g., "check email", "send 7 applications", "close window"). Never pollutes `directives`; supports M:N links to `workflow_tasks` and partial progress counts (`items_total`, `items_done`, `items_obsolete`). Closed/cancelled tasks drop their search projections via `close-order` so they leave `session-context` and ordinary `recall`, remaining auditable via `show` and `recall --archived`.

## holds & approvals (governance tables outside `objects`)

`holds` stores offline temporary restrictions/project stops (`set-hold`, `check-hold`, `lift-hold`, inspect via `show hold:<id>`). `approvals` stores transactional one-off owner consents (`create-approval`, `reserve-approval`, `resolve-approval`, inspect via `show approval:<id>`). Both work offline without OpenAI API calls and appear at the top of `session-context`.

## event

`events`. Temporal facts: change, incident, migration, release, discovery, bug, fix, meeting, note, decision_event, task_event. Bug/fix events are how to record "we hit this trap on X, fixed it with Y" as a timeline item (complementary to a `claim(gotcha)`).

## entity

`entities`. Canonical nouns: project, system, module, service, component, process, integration, database, tool, concept, workflow, external_system, person_role, unknown.

## tranche

`tranches`. Named work envelopes defined in `memory-bank/productContext.md` / `_orchestrator.md`. A run belongs to at most one tranche; a tranche's `status` gates forward progress.

## run

`runs`. Canonical execution container `run-<NNN>_<YYYY-MM-DD>`. One or more WFs per run.

## workflow_task

`workflow_tasks`. `WF-<N>`. The atomic packet-scoped task. All orchestration events attach to one WF.

## orchestration_event

`orchestration_events`. Timeline primitive emitted on every meaningful transition (assignment, kickoff, checkpoint, review_launch, review_result, task_completion, run_open, run_closeout, tranche_boundary_set, etc.). The primary audit trail. Every write helper emits at least one.

## review_gate

`review_gates`. A single review pass on a single WF by a single reviewer. Referenced by `review_type` and `verdict`; the `ACCEPTED with N non-blocking notes` terminology maps to `verdict='findings'` with `findings_count=N` and an explicit "non-blocking" qualifier in `findings_summary`.

## view

`generated_views`. Pre-rendered prose projections (`project_overview`, `current_state`, `open_tasks`, `known_gotchas`, `orchestration_timeline`, `timeline_index`, `entity_index`, `review_gate_status`, `stale_or_conflicting_items`, `open_runs_with_tasks`, `active_policies`, `active_decisions`). Consumed during `session-context` and can be re-queried directly.

## chunk

`chunks`. Raw textual slices of source docs. Sanctioned producers: the one-off migration pipeline (legacy memory-bank prose) and `ingest-docs` for committed repo Markdown or an explicitly owner-approved external git archive (`--external-root`; `extraction_status='parsed_structural'`; stale-but-referenced rows are retired as `'ignored'`). External chunks stay low-authority source pointers and never become claims automatically. Never hand-inserted with SQL. Referenced by `primary_evidence_chunk_id` across claims, decisions, tasks, events.
