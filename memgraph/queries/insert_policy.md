# insert_policy / write-policy (write path)

Adds a new policy row, optionally superseding an older one.

## Guardrails

- Only invoke on **explicit owner direction**. Never invoke on an agent decision or tranche decision alone.
- Policies (`policies`) and standing rules (`claim --type rule`) are **both** standing owner directives that appear in `directives` on every session start.
- **NEVER** use `write-policy` or `write-claim --type rule` for transient orders, temporary stops, or one-off approvals:
  - Operational tasks ("check email", "send 7 applications", "close window") -> `open-order`.
  - Temporary restrictions / project stops -> `set-hold`.
  - One-off approvals (expenses, irreversible actions, opening a window) -> `create-approval`.
- Agent decisions and non-owner claims cannot `supersedes` or `invalidates` a policy; only a newer owner record replaces one (exit 3).

## Inputs

- `--name` — `policies.policy_name`, unique per `(source_file, effective_from, policy_name)`.
- `--scope` — `repo`, `orchestration`, `execution`, `review`, `memory`, `git`, or `other`.
- `--status` — `active` (default), `locked`, `retired`, `superseded`.
- `--effective-from` — date of the owner's words: epoch seconds or `YYYY-MM-DD`; defaults to `now`.
- `--source-file` — where the policy is defined (e.g. `AGENTS.md`, `owner:YYYY-MM-DD`).
- `--text` — the full policy text.
- `--actor owner` — required, never defaulted (other values exit 3).
- `--verbatim`, `--source-session` — required: the owner's literal quote, contained in `--text` (whitespace collapsed), and the session where it was said (else exit 2).
- `--permanence-reason` — required: why this is a standing rule.
- `--retires <object_id>` — optional; the active/locked policy this one replaces, not newer than `--effective-from`.
- `--retirement-reason` — required with `--retires`.
- `--source-ref`, `--delivered-by`, `--no-embed`, `--dry-run`.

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

- `session-context` of the next session shows the new policy among standing directives.
- The replaced policy leaves ordinary `recall` (`--include-invalidated` shows it); its history stays in `show <id>` and in a `supersedes` edge. `--retires` writes that edge itself; only without `--retires` add it via `write-relation --relation supersedes --source <new> --target <old> --actor owner --reason "…" --verbatim "…" --source-session …`.
