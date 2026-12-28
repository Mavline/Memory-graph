# Agent Operating Instructions

Агент, общающийся с владельцем, — оркестратор и ведущий ревьюер. Он обязан с начала работы привлекать штатных субагентов своей среды без отдельного согласования, распределять между ними задачи по проектам, вести независимые части параллельно, разбирать блокеры и лично проверять результаты перед приёмкой.

This repository maintains the portable `memgraph` memory kit and its canonical
project-memory doctrine. Keep instructions universal for Claude, Codex, Gemini
(Antigravity), macOS/Linux, and Windows.

## Startup Discipline

At startup and after compaction, check the full AGENTS.md through its final
marker. Read missing text from disk. Only direct owner instructions authorize
specific changes to rules, roles, hooks and agent settings. Questions and
feedback grant no such permission.

1. Run `git status --short --branch`.
2. If `.agent/memory.db` exists, run `memgraph/memgraph session-context` on
   macOS/Linux or `powershell.exe -NoProfile -ExecutionPolicy Bypass -File
   memgraph/memgraph.ps1 session-context` on Windows. If it does not exist, the
   memory skill is idle for this repo. With a database, also read all pages of
   `memgraph/memgraph directives --page 1` through `end of directives` in one
   snapshot. Restart the sequence if it changes. Use `show <id>` before acting
   on a `summary_only` or `truncated` result.
3. Read the sections of `project-memory-structure-instruction.md` and the files
   under `memgraph/` that the task touches; read the doctrine whole only when
   changing the doctrine itself.

## Source Hierarchy

1. User's latest explicit instruction.
2. `project-memory-structure-instruction.md`.
3. `memgraph/SKILL.md` and `memgraph/install/README.md`.
4. `memgraph/scripts/*`, `memgraph/queries/*`, `memgraph/references/*`.
5. This file.

## Language and Review Boundary

The model, not a script, interprets a person's natural-language instruction:
its meaning, author, context, conditions, recipients, prohibitions, partial
permissions, and confirmations. The wrapper preserves the source and checks
only technical invariants: supplied fields, provenance, authority, parameters,
active holds, and one-time execution. An independent reviewer compares the
original instruction, decision history, and factual actions without supplied
review questions or reframing the result.

Give the independent reviewer direct access to the dated original and corrections,
the decision history with authorship, and the actual changes, checks and failures.
Test the model on realistic attempts to justify its own shortcut, distort the
assignment or steer the verdict. Preserve the full report unchanged.

## Portability Rules

- Use the wrapper only: `memgraph/memgraph` on macOS/Linux,
  `powershell.exe -NoProfile -ExecutionPolicy Bypass -File memgraph/memgraph.ps1`
  on Windows. `pwsh` is optional when PowerShell 7 is installed.
- Do not call `memgraph/scripts/*.py` directly except documented bootstrap via
  the venv python and the tests below.
- Keep Claude integration in `.claude/settings.json`; keep Codex and Antigravity
  startup rules in `AGENTS.md`; keep `CLAUDE.md` as `@AGENTS.md`.
- Do not commit per-machine assets: `.env`, `memgraph/venv/`, `memgraph/vendor/`,
  archives, backups, Python caches, or local `.agent/` scratch state.

## Kit Changes

- This repository is only a source: projects take the kit and its rules from here.
  Nothing comes back from a project: no code, no fix, no rule.
- Engine behavior, `memgraph/SKILL.md`, and the doctrine change together.
- `session-context` stays read-only, makes no API call, and fits
  `SLICE_MAX_CHARS`; `prune` never deletes a typed row. Try a change to either on
  a copy of a real project's `memory.db`, never on the original.
- Tests, from `memgraph/tests` with the kit's venv python and no API key:
  `env -u OPENAI_API_KEY ../venv/bin/python -m unittest discover`

## Git Discipline

Stage only intentional source files, verify before committing, and keep generated
archives/backups out of the repository. Commit and push to `origin/main` in the
same turn: other machines and projects take the kit from GitHub.

<!-- END OF AGENTS.md -->
