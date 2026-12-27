# insert_policy / write-policy (write path)

Adds a new policy row, optionally superseding an older one.

## Guardrails

- Only invoke on **explicit owner direction** (`--actor owner` enforced by the engine). Never invoke on an agent decision or tranche decision alone.
- Policies (`policies`) and standing rules (`claim --type rule`) are **both** high-privilege standing owner directives that appear in `directives` on every session start.
- **NEVER** use `write-policy` or `write-claim --type rule` for transient orders, operational tasks, temporary stops, or one-off consents:
  - Operational tasks ("check email", "send 7 applications", "close window") -> `open-order` (or `record-order --category operational_order`).
  - Temporary restrictions / project stops -> `set-hold` (or `record-order --category temporary_hold`).
  - One-off consents (expenses, irreversible actions, opening a window) -> `create-approval` (or `record-order --category one_off_approval`).
- Agent decisions (`write-decision`) and non-owner claims cannot `supersedes` or `invalidates` a policy; only a newer owner policy/rule or a controlled `reclassify-record` may replace one.

## Inputs

- `--name` — `policies.policy_name`, unique per `(source_file, effective_from, policy_name)`.
- `--scope` — `repo`, `orchestration`, `execution`, `review`, `memory`, `git`, or `other`.
- `--status` — `active` (default), `locked`, `retired`, `superseded`.
- `--effective-from` — epoch seconds; defaults to `now`.
- `--source-file` — the repo-relative file where the policy is defined (e.g. `CLAUDE.md`, `AGENTS.md`, `memory-bank/agents/README.md`).
- `--text` — the full policy text.
- `--retires <object_id>` — optional; requires non-empty `--retirement-reason`, active/locked target, and `effective_from >= target.effective_from` (locked targets additionally require verifiable authorization).
- `--retirement-reason` — required when `--retires` is set.
- `--actor` — MUST be passed explicitly as `--actor owner` (never defaulted; omitted or non-owner values are rejected with exit code 3).
- `--permanence-reason` — required non-empty justification why this is a permanent standing rule.
- `--source-session`, `--source-ref`, `--verbatim` (must match `--text` exactly when supplied), `--delivered-by`, `--origin-db`, `--origin-id` (`object:N|hold:N|approval:N|utterance:N`), `--verify-origin`, `--utterance-id`, `--dry-run`.

## Effect

1. `BEGIN IMMEDIATE`.
2. Insert `objects(object_type='policy')` + `policies(...)`.
3. If `--retires`: `UPDATE policies SET status='superseded', retired_at=now, retirement_reason=?` for that policy; the output names it in `retired`.
4. Materialize `index_docs + memory_vec + embedding_meta` with:
   ```
   Policy: <name>
   Scope: <scope>
   Status: <status>
   Text: <full text>
   ```
5. `COMMIT`.

## Post-conditions

- `session_context` on the next session shows the new policy at the top.
- The retired policy still appears in recall (and the `relations` table can carry a `supersedes` edge — add via `write-relation --relation supersedes --source <new> --target <old>`).
