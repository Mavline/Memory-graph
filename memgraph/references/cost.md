# Cost model

## Per-operation

| Operation                                         | OpenAI API call? | Approx. cost        |
|---------------------------------------------------|------------------|---------------------|
| `session-context`, `directives`, `show`           | no               | 0                   |
| `next-wf`, `next-run`                             | no               | 0                   |
| `policy <fragment>`, `entity <name>`              | no               | 0                   |
| `timeline --run/--wf`                             | no               | 0                   |
| holds, approvals, sessions, projects commands     | no               | 0                   |
| `recall "<query>"`                                | 1 embed call     | ~$4e-7 per 20-token query |
| `recall --archived`                               | no               | 0                   |
| `write-decision` / `write-claim` / `write-policy` | 1 embed call     | ~$6e-6 per 300-token body |
| `open-order`, `close-order` (without `--no-embed`)| 1 embed call     | ~$2e-6              |
| `order-status` update (without `--no-embed`)      | 1 embed call     | ~$2e-6              |
| `reindex-orders` (without `--no-embed`)           | 1 batch call     | by total text length |
| `write-entity` (new)                              | 1 embed call     | ~$1e-6              |
| `write-entity` (existing — idempotent)            | no               | 0                   |
| `alias-entity` (adds new aliases)                 | 1 embed call     | ~$1e-6              |
| `alias-entity` (no change)                        | no               | 0                   |
| `open-wf`                                         | 2 embed calls    | ~$3e-6 (WF + event) |
| `wf-status`                                       | 1 embed call     | ~$1e-6              |
| `open-run` / `close-run`                          | 2 / 1 embed calls| ~$2e-6              |
| `write-review`                                    | 1 embed call     | ~$1e-6              |
| `write-relation`                                  | no               | 0                   |

`text-embedding-3-small` list price: **$0.02 / 1M tokens**. Numbers above assume typical English text; longer bodies scale linearly.

## Daily budget example

30 recalls + 5 writes + 10 WF status updates + 3 review gates + 2 run lifecycle events per day:

- Embed calls: 30 + 5 + 10 + 3 + 2 ≈ 50
- Avg tokens per call: 60
- Total tokens: 3000
- Cost: `3000 × $0.02/1M = $6e-5` (six hundredths of a cent).

Over a month of daily work: ~$0.002. Embedding calls are not a budget concern in normal use.

## Ceilings that DO matter

- **Startup digest.** `session-context` never prints more than 9,000 UTF-8 bytes. `--format json` is a complete dump for scripts and can exceed 100k tokens: in a session print only the blocks you need (`session-context --only top_open_wf,open_runs`).
- **Provider cache is not memory.** It discounts a repeated prompt prefix for minutes to hours and carries nothing between sessions; cached tokens still fill the context window. What keeps it warm: a small steady prefix (`AGENTS.md`, the digest) and recall results appended at the end. Do not edit `AGENTS.md` to pass state, and after a long pause start a fresh session from the digest instead of resuming a huge one.
- **Recall `--k` above 20.** Fusion is cheap but the result text will eat context. The default 20 is almost always enough; use 5-10 for a narrow question.
- **Hot loops.** Do not embed the same query twice in a row. If you need to refine, use filters (`--type`, `--k`) on a single result set.
