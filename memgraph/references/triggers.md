# When to recall, when to write

This is the decision tree the agent should follow, not a policy — policies live in `policies` and are loaded via `session-context`.

## Decision: should I recall?

```
New session started
   └── Startup integration runs → session-context loaded → no further recall needed yet.

User message arrives
   ├── trivial (typo fix, formatting, one-line renaming, factual question about the message itself)
   │      → no recall
   ├── request involves the codebase or previous work
   │      ├── matches an existing policy/decision/gotcha keyword I already see in session-context
   │      │      → answer from session-context, optional targeted recall for confirmation
   │      └── otherwise
   │             → ONE recall for the concrete sub-problem
   └── request mentions an unfamiliar term, service, module, file, or bug symptom
          → recall with that phrase as query, optional type filter (claim,event,decision)

Before opening a new WF
   → next-wf (no recall) + recall "<tranche name> <topic>" to verify no open tail
Before committing or pushing
   → no recall (git hygiene is local)
Unclear code behavior ("why does this fail?", "what should this do?")
   → recall "<symptom>" --type claim,event,decision
```

Budget heuristic: one recall per distinct sub-problem. Do not chain recalls to refine a query — widen `--k` or add `--type` filter instead.

## Decision: should I write?

```
Owner states a standing rule / permanent criterion (applies for the life of the project)
   → record-order --category standing_rule (or write-policy / write-claim --type rule --actor owner)
Owner gives an operational order ("check email", "send 7 applications", "close window")
   → open-order (or record-order --category operational_order; tracks partial progress, leaves active search on close-order)
Owner sets a temporary stop or restriction ("stop freelance until Connects decision")
   → set-hold (local offline SQL, no API call; surfaced FIRST in session-context; check-hold in scripts)
Owner grants a one-off approval (expense, irreversible action, opening a window)
   → create-approval (reserve-approval atomically before action; resolve-approval after)
Finished implementing an agent design choice that will affect future tasks
   → write-decision (title + summary + decision + rationale + consequences; NEVER supersedes owner directives)
Found a runtime trap that a future session must know
   → write-claim --type gotcha (attach to entity if one exists)
Uncovered a new service / module / external system
   → write-entity
Encountered a new alias for an existing entity
   → alias-entity --canonical <name> --add '["alias"]'
Opened a new WF
   → open-wf (emits task_assignment event)
Transitioned WF status
   → wf-status (emits appropriate orchestration event; reports open_linked_orders without blind auto-close)
Opened or closed a run
   → open-run / close-run
Finished a review pass
   → write-review
Linked two existing objects (supersedes, implements, caused_by, depends_on, …)
   → write-relation (authority-checked: agent records cannot supersede/invalidate owner directives)
```

Write cadence: write at the moment the fact appears, not in a closing batch. The test for every record: which future session breaks without it? A command that exited 0, a file that was read, a re-check that changed nothing is not a record; the WF status and the commit already carry it.

```
session-context prints a Maintenance line
   → prune --list FILE, read every line and mark `keep`, then prune --apply FILE, then prune --pairs; commit .agent/memory.db
A new decision replaces an earlier one
   → write-decision --relation supersedes --relates-to <old id>, in the same command
```

## Anti-patterns

- Hand-crafting `INSERT` into `index_docs`/`memory_vec`/`embedding_meta` — the four-table invariant will break.
- Calling a different embedding model or different dimensionality — verify phase flags the mismatch.
- Hand-crafting `INSERT` into `chunks` or `sources` — the raw layer is written only by the migration pipeline and by `ingest-docs`; after committing new or revised repo documents, run `memgraph ingest-docs` instead. An external Markdown archive enters only after an explicit owner instruction through `memgraph ingest-docs --external-root <git-root>`, followed by `verify-doc-index`.
- Writing `status='active'` while a superseding row is already active — use `write-policy --retires` or `write-decision` with explicit supersede relation.
- Recording operational tasks ("check email", "close window") as `policy` or `claim --type rule` — they pollute `directives`; use `open-order` and close with `close-order`.
- Attempting to supersede or invalidate an owner directive (`policy` or `claim(rule)`) with an agent `decision` or non-owner `claim` — rejected by the engine (`authority violation`).
- Auto-closing an operational order just because a `workflow_task` finished — verify actual items done/obsolete first via `order-status` / `close-order`.
- Closing a run with `closed_accepted` while `review_gates` for any of its WFs have `verdict IN ('fail', 'findings')` without a follow-up `pass`/`accepted` — violates `No Forward Progress With Open Tails`.
