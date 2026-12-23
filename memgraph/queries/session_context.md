# session_context

Startup digest. Always the first memgraph action in a fresh session — either implicitly via agent startup integration or explicitly via `memgraph/memgraph session-context` (macOS/Linux) or `powershell.exe -NoProfile -ExecutionPolicy Bypass -File memgraph/memgraph.ps1 session-context` (Windows). Read-only SQL: no OpenAI call and no write to the DB.

## Why it is small

Claude Code replaces hook output above 10,000 characters with a 2,000-character preview; Codex cuts it near 2,500 tokens. The digest is capped at 6,000 characters (`SLICE_MAX_CHARS`) so every agent receives it whole. Each section has its own budget and prints how many records did not fit and the command that shows them.

## What it projects, in this order

1. Standing rules and owner orders: active/locked `policies` and active `claim` rows of type `rule`, newest first.
2. Recent decisions, then proposed ones.
3. Active risks of the last 14 days.
4. Unfinished work: open tranches, WFs, runs.
5. Next steps, two newest: the `next_action` of the last event of each unfinished task (without a task, of its run or tranche); of finished work only of the very last event in the DB, up to 14 days old.
6. Next WF number; a `Maintenance:` line when a prune is due or the DB file is over 80 MiB.

Replaced, retired and expired records are left out. `--format json` returns the complete dump, including both generated views rendered on the fly; `--only <block>,<block>` prints only the named blocks of it.

## When to re-run

- Once per new session (auto), and after compaction.
- After another session wrote to the same DB.
