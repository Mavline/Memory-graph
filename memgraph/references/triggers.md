# When to recall, when to write

Decision tree for agents using `memgraph` (schema v4 / governance v6). Policies themselves live in `policies` and are loaded via `session-context` and `directives`.

## Decision: should I recall?

```
New session started
   └── Startup integration delivers digest or runs session-context → then directives --page 1 through end of directives.

User message arrives
   ├── trivial (typo fix, formatting, one-line rename, question about the message itself)
   │      → no recall
   ├── involves codebase or previous work
   │      ├── already answered by policy/decision/gotcha/lesson in session-context or directives
   │      │      → answer directly, optional targeted recall to confirm
   │      └── otherwise
   │             → ONE recall for the concrete sub-problem
   └── mentions unfamiliar term, service, module, file, or bug symptom
          → recall "<phrase>" --type claim,event,decision (use show <id> if truncated)

Before opening a new WF
   → next-wf (offline SQL) + recall "<tranche> <topic>" to check for open tails
Before committing or pushing
   → no recall (git hygiene is local)
Unclear code behavior ("why does this fail?", "what should this do?")
   → recall "<symptom>" --type claim,event,decision
Looking up closed orders
   → recall "<query>" (done and cancelled orders show their status)
Looking up pruned history
   → recall "<query>" --archived (keyword search, no API call)
```

Budget heuristic: one `recall` per distinct sub-problem. Widen `--k` or adjust `--type` rather than chaining near-duplicate queries.

## Decision: should I write?

```
Owner states a standing rule / permanent criterion
   → write-policy --actor owner (or write-claim --type rule --actor owner)
Owner gives an operational order ("check email", "send 7 applications", "close window")
   → open-order (inbox|open) → order-status → close-order (done|cancelled; stays in recall)
Owner sets a temporary stop or restriction
   → set-hold (no API call; surfaced FIRST in session-context; check-hold exits 10 in scripts; lift-hold --actor owner to lift)
Owner grants a one-off approval (expense, irreversible action, opening a window)
   → create-approval (open) → use-approval (atomic open -> used BEFORE the action) / cancel-approval
Session starts, changes state, or closes; project added or status changes
   → session-upsert (--status closed to close); project-upsert
Learned a reusable lesson tied to a future trigger situation
   → write-claim --type lesson --trigger "<when to recall>" --statement "<lesson>" (never ages out)
Finished an agent design choice affecting future tasks
   → write-decision [--order-id OID] [--durable] (never supersedes owner directives)
Found a runtime trap future sessions must avoid
   → write-claim --type gotcha [--trigger "<when to recall>"] [--entity <canonical>]
Discovered a new service / module / external system or alias
   → write-entity / alias-entity --canonical <name> --add '["alias"]'
Opened a new WF / transitioned WF status
   → open-wf / wf-status (emits orchestration_event; syncs index_docs)
Opened or closed a run / tranche
   → open-run / close-run; open-tranche / update-tranche / close-tranche
Finished a review pass
   → write-review
Linked two existing objects (supersedes, implements, caused_by, depends_on, ...)
   → write-relation (exit 3 if non-owner attempts to supersede/invalidate owner records)
```

Write cadence: record outcomes as they happen, not in a closing batch. Skip routine reads, passing commands, and unchanged rechecks.

```
session-context prints a Maintenance line
   → prune --list FILE, read every line and mark keep, prune --apply FILE, prune --pairs; commit .agent/memory.db
A new decision replaces an earlier one
   → write-decision --relation supersedes --relates-to <old id> in the same command
```

## Anti-patterns

- Hand-crafting `INSERT` into `index_docs`/`memory_vec`/`embedding_meta` — breaks four-table atomicity.
- Calling a different embedding model or dimensionality — rejected by schema constraints.
- Hand-crafting `INSERT` into `chunks` or `sources` — use `memgraph/memgraph ingest-docs` (and `verify-doc-index`) after committing doc changes; `--external-root <git-root>` requires explicit owner approval.
- Auto-assigning `--actor owner` or attempting to supersede/invalidate/cancel an `owner` record (`policy`, `claim(rule)`, `hold`, `task`) as an agent, or using `--actor owner` without the literal quote and source session — rejected with exit code `3` (`2` for a missing quote or session).
- Recording operational tasks in `policies` or `claim --type rule` — pollutes `directives`; use `open-order` and `close-order`.
- Executing a gated one-off action without checking `check-hold` and spending the approval via `use-approval`.
- Auto-closing an operational order just because a `workflow_task` finished — verify actual completion and run `order-status` / `close-order`.
- Closing a run with `closed_accepted` while any WF `review_gates` have unresolved `fail` or `findings` — violates `No Forward Progress With Open Tails`.
