# session_context

Startup digest. Always the first memgraph action in a fresh session — either implicitly via agent startup integration or explicitly via `memgraph/memgraph session-context` (macOS/Linux) or `powershell.exe -NoProfile -ExecutionPolicy Bypass -File memgraph/memgraph.ps1 session-context` (Windows). Read-only SQL: no OpenAI call and no write to the DB.

## Why it is small

Codex cuts the middle out of hook output above about 10,000 bytes (its 2,500-token limit counts bytes/4), Gemini (Antigravity) cuts command output from about 10.3 KB, and Claude Code replaces hook output above 10,000 characters with a preview. The digest is capped at 9,000 UTF-8 bytes (`SLICE_MAX_BYTES`) so it arrives whole in all three. Each section has its own byte budget and prints how many records did not fit and the command that shows them; empty sections are omitted.

## What it projects, in this order

In an ai-manager hub, a header line reminds the lead to read `ai-manager/skills/manager/MANAGER-CORE.md` in full; it appears only when that file contains the line «Конец MANAGER-CORE.md.» (the bare ai-manager template does not).

1. **Active holds** — always first.
2. **Standing rules and owner orders**: active/locked `policies` and active `claim(rule)`, newest first, titles only, with a pointer to `memgraph/memgraph directives --page 1` for the full text.
3. **Open operational orders**: `inbox`, `open`, `in_progress`, `blocked` (with `items_done`/`items_total`).
4. **Last manager snapshot** (only when one exists): the newest `memgraph/memgraph snapshot` record with its reason and point 7 «С чего начать», plus a reminder of when to write a new one.
5. **Open one-off approvals**.
6. **Active projects**.
7. **Live sessions** (`active`, `idle`).
8. **Last 10 lessons and gotchas**, with triggers.
9. **Decisions**: recent, then proposed (agent/megaorchestrator).
10. **Risks** of the last 14 days.
11. **Unfinished work**: open tranches, WFs, runs.
12. **Next steps** recorded on unfinished work.
13. **Next WF number**; a `Maintenance:` line when a prune is due or the DB file is large.

Replaced, retired, closed, and expired records are left out. `--format json` returns the complete dump (including `active_projects`, `active_sessions`, `lessons`, `last_snapshot`; `[]` when a table is absent, `last_snapshot` is `null` when there is no snapshot); `--only <block>,<block>` prints only the named blocks. The command never modifies or migrates the database.

## When to re-run

- Once per new session (auto), and after compaction.
- After another session wrote to the same DB.
