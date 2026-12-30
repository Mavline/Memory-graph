# insert_claim (write path)

For gotchas, invariants, facts, risks, observations, assumptions, constraints, rules, and status claims.

## When to write which claim_type

- `gotcha` — runtime trap that a future session must know about. Example: "`requests.Session` keeps TCP connection open; call `.close()` explicitly after streaming."
- `risk` — a known-but-unmitigated hazard.
- `observation` — a stable empirical fact about system behavior.
- `fact` — a declarative truth ("SUPABASE Auth issues JWTs with `exp=3600` by default").
- `requirement` — something the spec mandates.
- `constraint` — a non-negotiable limit.
- `assumption` — something currently assumed; may be invalidated later.
- `lesson` — a reusable rule of thumb with the situation that should bring it back (`--trigger`); never ages out.
- `rule` — a **standing owner directive only** (`--actor owner` enforced by the engine; heads every startup digest and `directives`). Never use for operational tasks (`open-order`), temporary stops (`set-hold`), one-off approvals (`create-approval`), or agent-invented rules (`write-decision`).
- `status` — a time-bound status claim ("frontend notifications tranche is green as of run-354").

## Inputs

- `--type` — one of the above.
- `--statement` — the full claim text.
- `--trigger` — when to recall it (stored in `claims.trigger_when`, searchable; any type). On an unmigrated DB `--trigger` and `--type lesson` fail with a hint to run `memgraph/memgraph migrate`.
- `--entity <canonical_name>` — link to an existing entity. Helper verifies and attaches `entity_object_id`. If not found, the claim is still stored (with a stderr warning); prefer creating the entity first via wrapper `write-entity`.
- `--confidence` — float 0.0–1.0 (default 0.8).
- `--status` — `active` (default), `superseded`, `invalidated`, `uncertain`, `archived`.
- `--valid-from`, `--valid-until` — epoch seconds.
- `--evidence-chunk <object_id>` — pointer to a `chunks.object_id`.
- `--relates-to <object_id> [--relation about]` — typed edges (authority-checked: non-owner claims cannot `supersedes` or `invalidates` owner policies/rules).
- `--actor` — default is `agent`; `owner` is never assigned automatically. `--actor owner` requires `--verbatim` (literal quote) and `--source-session`; `--type rule` also requires explicit `--actor owner`, `--permanence-reason`, and a quote contained in `--statement` (whitespace collapsed).
- `--source-session`, `--source-ref`, `--verbatim`, `--scope`, `--permanence-reason`, `--delivered-by` — provenance stored in `record_provenance`.
- `--dry-run` — print without writing.

## Effect

Same 10-step transactional write as decisions, into `objects + claims + index_docs + memory_vec + embedding_meta`. `embedding_text` composition:

```
ClaimType: <type>
Statement: <statement>
Entity: <canonical_name or blank>
Trigger: <trigger_when, when set>
```

## When to emit

- Immediately after you catch a runtime trap. Do not defer to end-of-session; the claim should exist before the bug log rots.
- When the owner explicitly states a standing rule (`--type rule --actor owner`). Never record one-off operational orders as `rule`.
- When you verify an assumption and want to lift it to `fact` or bury it as `invalidated`.
