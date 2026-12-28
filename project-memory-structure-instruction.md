# Инструкция по созданию структуры и памяти проекта

Status: переносимая модель для новых проектов и машин.

Цель этой инструкции — создать проект, где код, стратегические документы,
проверки, память и история решений не расходятся между собой. Проект должен
оставлять чистые хвосты данных: никаких безликих handoff/evidence/status
markdown/json файлов, никаких параллельных «памятей», никаких устных
отклонений от записанного.

## Главный принцип

В проекте есть ровно три рода знания, и у каждого одно место хранения:

1. **Стратегические документы** в `docs/` — что строим и какие
   продуктовые, архитектурные и бизнес-решения приняты, включая порядок
   этапов и дорожную карту. Канонический документ один — `docs/spec.md`.
   Дополнительных стратегических документов может быть сколько нужно, но
   каждый подчиняется правилам раздела «Стратегические документы».
   Тематические рабочие документы агентов (выводы, поиски, исследования)
   живут в утверждённом один раз канале `docs/knowledge/` — см. тот же
   раздел.
2. `.agent/memory.db` — живая процессная память через `memgraph`: задачи,
   статусы, доказательства, блокеры, решения, gotchas, review verdicts,
   события workflow и embedding/FTS-поиск.
3. `AGENTS.md` — единственный рантайм-промпт: как работать (процессы памяти,
   проверки, ролей, git-дисциплины, иерархии источников). `CLAUDE.md`
   содержит ровно одну строку-указатель `@AGENTS.md`.

Всё остальное — это либо код, либо тесты, либо краткие runtime-инструкции для
агентов. Если информация процессная, она идёт в `.agent/memory.db`. Если это
продуктовое или техническое решение проекта, она идёт в стратегические
документы. Если это правило того, как агент обязан работать, оно идёт в
`AGENTS.md`. Нельзя дублировать одно и то же в нескольких местах с разными
формулировками.

## Почему память не используется сама собой

Правильных правил мало. Память можно описать идеально и всё равно получить
агента, который в неё не пишет и из неё не читает. Проактивное использование
держится на трёх взаимоусиливающих механизмах; убери любой — и память тихо
отмирает:

1. **Подача.** На старте каждой сессии агент должен выполнять
   repo-local wrapper (`memgraph/memgraph session-context` на macOS/Linux или
   `powershell.exe -NoProfile -ExecutionPolicy Bypass -File memgraph/memgraph.ps1 session-context` на Windows) и получать срез
   памяти в контекст. Для Claude это делается репозиторным SessionStart-хуком в
   `.claude/settings.json`; для Codex — правилом в проектном `AGENTS.md` и тем
   же wrapper-command на старте сессии или через локальный hook, если он
   доступен. Без этой подачи свежий агент (а в
   ролевом цикле каждая роль стартует с чистого листа) не видит, что память
   существует, и не вспоминает прежние указания — пользователю приходится
   повторять одно и то же. Startup-интеграция должна быть **репозиторной**, а не
   только в глобальном конфиге машины: глобальный hook или локальная привычка не
   переезжают на другую машину вместе с репозиторием.
2. **Вознаграждение.** `recall` должен находить по смыслу, а не только по
   точному слову. С семантическим поиском запрос «почему узел зависает» находит
   запись, где сказано иначе; с одним лишь FTS точное слово не угадывается,
   `recall` отдаёт пустоту, и агент делает вывод, что память бесполезна, — и
   перестаёт ею пользоваться. Пустой recall обучает игнорировать память.
3. **Принуждение.** Явное правило записи «по ходу работы» (см. шаблон
   `AGENTS.md`, блок MEMORY WRITE CADENCE) с перечнем моментов записи. Без него
   агент копит всё на финал и обычно не пишет вовсе.

Эти три механизма закладываются при bootstrap, а не добавляются после того, как
выяснилось, что агент памятью не пользуется. Признаки отсутствия одного из них:
агент пишет только «по крику», переспрашивает уже сказанное, ведёт карту системы
в голове, а не в памяти.

## Разделение поверхностей: `CLAUDE.md`, `AGENTS.md`, стратегические документы

Три поверхности не пересекаются по содержанию. Это правило защищает от
расхождения инструкций между агентами и от расползания проектной информации в
рантайм-промпт.

- **`CLAUDE.md`** — ровно одна строка: `@AGENTS.md`. Никаких дублирующих
  правил, никакой отдельной памяти, никакого Claude-специфичного форка
  инструкций. Тексты для агентов в `CLAUDE.md` не пишутся: он только
  указывает на `AGENTS.md`.
- **`AGENTS.md`** — только указания по процессам работы: память, проверка,
  роли, git, иерархия источников, запрет догадок, дисциплина продолжения.
  Промпт должен быть project-agnostic. Продуктовая, архитектурная,
  контентная, платформенная и бизнес-информация, а также дорожная карта в
  `AGENTS.md` **не попадают** — для них есть стратегические документы. Если
  правило про продукт оказалось в `AGENTS.md`, это ошибка размещения.
- **Стратегические документы** (`docs/*.md`) — вся проектная информация: что
  строим, какие решения приняты, этапы, ограничения, контракты. Сюда не
  пишется процессное состояние (статусы, доказательства, вердикты) — оно в
  memgraph.

## Стратегические документы (один и более)

Канонический стратегический документ — `docs/spec.md`. Он обязателен.

Дополнительные стратегические документы разрешены без ограничения по числу,
но каждый обязан соблюдать четыре условия:

1. **Явное утверждение.** Отдельный документ создаётся только когда
   пользователь его утвердил. Агент не плодит стратегические документы по
   своему усмотрению.
2. **Связанность.** Канонический `docs/spec.md` ссылается на каждый
   дополнительный документ и объясняет, зачем он существует.
3. **Одна зона ответственности.** У документа одна чёткая тема (например,
   карта ключевых слов, индекс фаз, контракт работы агентов, PRD конкретной
   фазы). Темы не пересекаются между документами.
4. **Без дублирования и без процессного состояния.** Документ не повторяет
   содержимое других стратегических документов и не хранит статусы, вердикты,
   блокеры или транскрипты — это уходит в memgraph.
5. **Только дописывание, без затирания истории.** Стратегический документ — это
   растущая чистая карта текущего состояния, а не «активный контекст», который
   переписывается при каждом изменении. Прошлые находки не удаляются ради
   «чистоты»: опровергнутый факт помечается на месте `[SUPERSEDED <дата UTC>:
   почему]` с указателем, а вытесненное рассуждение и сам пивот уходят в
   memgraph (`write-decision`). В конце документа ведётся датированный журнал
   ревизий: каждая существенная правка добавляет одну строку (дата UTC, что
   изменилось, доказательство). Чистая карта и сохранённый аудит-след
   сосуществуют: карта показывает «как сейчас», журнал и memgraph — «как к этому
   пришли». Вести документ как один перезаписываемый снимок, стирающий историю,
   запрещено.
6. **Живой документ, а не «написал и забыл».** Если документ — это план,
   декомпозиция или дерево узлов, по которому строится документация (например
   реверс-инжиниринг системы), он дополняется в тот же ход, когда разобран
   очередной узел, и не отстаёт, пока движутся `spec.md` или memgraph.

Дорожная карта и этапность — это тоже стратегическое знание: либо раздел
`docs/spec.md`, либо отдельный утверждённый документ (например `phase-index.md`
плюс `prd-phase-*.md`). Отдельный обязательный файл `plan.md` не требуется;
важно, что план — это стратегический документ, а не процессная запись.

Реальные образцы такой модели:

- один канонический `docs/spec.md` плюс утверждённый `docs/keyword-map.md`,
  на который `spec.md` ссылается и который отвечает только за ключевые слова и
  объём страниц первого релиза;
- один канонический `docs/spec.md` плюс `docs/phase-index.md`,
  `docs/AI_AGENT_OPERATING_CONTRACT.md`, `docs/document-cross-reference-map.md`
  и набор `docs/prd-phase-*.md`, где этапность вынесена в фазовые документы под
  навигатором.

Что входит в стратегические документы:

- продуктовый или системный объём;
- non-goals и запрещённый объём;
- уже принятые архитектурные решения;
- модель данных и контракты API, только когда проверены или явно помечены как
  предварительные;
- границы безопасности, приватности, авторизации, хранения, деплоя, рантайма;
- обещания, видимые пользователю, и запрещённые заявления;
- правила приёмки, которые должны пережить отдельные задачи;
- этапы, дорожная карта, зависимости, гейты приёмки фаз и условия остановки.

Чего в стратегических документах быть не должно:

- статус задач и «текущий прогресс»;
- review verdicts;
- транскрипты команд;
- handoffs;
- временные блокеры;
- черновые заметки агентов.

Если процессный факт стал устойчивым правилом, его повышают из memgraph в
стратегический документ или в `AGENTS.md` намеренно, отдельным коммитом.

### Тематические рабочие документы (`docs/knowledge/`)

Помимо стратегических документов проекту разрешён один канал тематических
рабочих документов — `docs/knowledge/**/*.md`: выводы, результаты поисков,
исследования, технические разборы и накопленные знания, которые агент ведёт
сам. Канал утверждается один раз — принятием этой инструкции; отдельное
утверждение каждого файла не требуется, и ссылка из `docs/spec.md` не
обязательна. Индексируются эти файлы тем же жизненным циклом документов, что и
остальные `docs/**` (см. «Индексация документов»): роль источника —
`thematic_doc`, полный вес авторитетности `1.0` в recall.

Правила каждого тематического файла:

- одна устойчивая тема на файл; темы не пересекаются между файлами;
- содержательные Markdown-заголовки — они же границы фрагментов индекса;
- фиксируются выводы, основания, источники и оставшиеся неизвестные;
- ссылки на файлы проекта — только относительные от корня репозитория;
- файл — курируемое текущее знание. В отличие от стратегических документов
  правило «только дописывание» здесь не действует: устаревший вывод не должен
  конкурировать в поиске с актуальным. Историю правок хранит Git, а значимые
  опровержения фиксируются типизированными записями (`write-claim`,
  `write-decision`).

Запрещено в тематических файлах: статусы задач, handoff и прогресс; сырые логи
и транскрипты; временные рабочие заметки; неподтверждённые выводы,
сформулированные как принятые решения.

Тематический документ не переопределяет стратегию, policy или decision, а его
фрагмент в результатах recall — поисковый указатель на источник, не
подтверждённый факт. Повышение знания всегда явное: тематический документ,
затем проверка, затем `write-claim` или `write-decision`, затем — при
необходимости — изменение `docs/spec.md` или планового документа.

## Что значит «помнить всё»

Помнить всё не значит складывать сырые логи в проект. Каноническую память
проекта, наоборот, нужно коммитить: `.agent/memory.db` является переносимым
состоянием проекта для работы с разных машин. Если память не попадает в git,
новая машина получает код без текущих решений, статусов, блокеров и истории
проверок.

Помнить всё значит, что в `.agent/memory.db` попадает каждая запись, без которой
сломается будущая сессия:

- открытие и закрытие задачи;
- frozen scope и owned/forbidden files;
- проверки, результат которых меняет следующий шаг: команда, exit code, вывод
  (успешный прогон, прочитанный файл и повторная проверка без изменений отдельной
  записи не получают);
- review verdicts `PASS`, `FAIL`, `UNKNOWN`;
- блокеры и точное условие разблокировки;
- decisions, gotchas, assumptions, risks;
- commit SHA, push status и следующий executable step.

### Память, которая не устаревает

Запись стареет двумя путями, и у каждого своё средство:

- **По времени.** Следы процесса через месяц только мешают поиску: статусы,
  события, вердикты и спецификации закрытых задач старше 30 дней, а из наблюдений и
  фактов — только записи с явным `--scope step_log` (30 и 90 дней
  соответственно). Для статуса учитывается автор; старые claims без provenance
  защищены. По возрасту никогда не уходят решения, правила, риски, ловушки,
  требования, ограничения, события, вердикты и спецификации незаконченной
  работы, всё, на что есть действующая ссылка, и любое упоминание владельца.
  Отбор не разбирает фразы; агент сам читает кандидатов и обязательно оставляет
  `keep` для любого упоминания владельца. `memgraph prune --list ФАЙЛ`
  выписывает все такие записи целиком в новый файл вне репозитория,
  спецификацию — по строке на раздел; первая строка называет базу. Агент читает
  каждую строку, ставит `keep ` перед записью, которая может понадобиться будущей
  сессии (она остаётся навсегда, спецификация — до правки её файла), удаляет
  строки, которых не прочёл (они придут в следующий раз; спецификация с
  непрочитанным разделом остаётся вся), и только потом выполняет
  `memgraph prune --apply ФАЙЛ`; список из другой базы, даже из соседнего рабочего
  дерева, команда не примет.
  Из базы ничего не удаляется: запись видна через `show` и `recall --archived`, а
  `memgraph prune --restore <номер>` возвращает её в поиск насовсем (кроме
  спецификации: она возвращается с правкой файла или возобновлением задачи);
  отменённая запись возвращается отменённой.
- **По смыслу.** Новое решение отменяет старое. Связь `supersedes` пишется сразу,
  той же командой, что и новое решение. Пропущенные замены раз в месяц находит
  `memgraph prune --pairs`: агент закрывает очевидные пары своих записей, а
  распоряжения владельца и спорные пары решает владелец.

Стартовый срез сам печатает строку `Maintenance:`, когда чистка назрела. GitHub не
принимает файлы больше 100 МиБ, поэтому пропускать её нельзя.

Сырые артефакты не становятся новой памятью по умолчанию. Если большой лог,
скриншот или внешний отчёт действительно нужен для будущего аудита, он хранится
вне репозитория или в явно утверждённом artifact store, а в memgraph пишется
краткая запись с указателем, checksum или другим воспроизводимым
идентификатором.

Если проект по явному решению владельца коммитит доказательства и досье в
`docs/` (auditable-режим), их содержимое включается в поиск командой
`ingest-docs` (см. раздел «Индексация документов»), а не
дублируется в типизированных записях: указатель-вердикт остаётся краткой
записью, полный текст ищется как фрагменты документа.

## Целевая структура

Минимальная структура нового проекта:

```text
.
├── AGENTS.md                       # единственный рантайм-промпт: как работать
├── CLAUDE.md                       # ровно одна строка: @AGENTS.md
├── docs/
│   ├── spec.md                     # обязательный канонический документ
│   ├── knowledge/                  # тематические рабочие документы агентов (канал утверждён один раз)
│   └── <дополнительные>.md         # сколько нужно; каждый утверждён и связан из spec.md
├── .agent/
│   ├── memory.db                   # процессная память (memgraph)
│   └── tasks/
│       └── <TASK_ID>/
│           └── spec.md             # замороженная спецификация задачи
├── .env.example
└── .gitignore
```

Разрешено в `.agent/`:

```text
.agent/memory.db
.agent/tasks/<TASK_ID>/spec.md
```

Запрещено в `.agent/`: evidence.md, evidence.json, verdict.json, problems.md,
lead-review.md, memory-recall.md, orchestrator-boot.md, status.md, handoff.md,
raw/, screenshots/, reports/. Если агенту нужно доказательство, статус, review
verdict, blocker, handoff или итог шага, он пишет это в `.agent/memory.db`
через `memgraph`, а не создаёт очередной файл.

## `AGENTS.md` — обязательный шаблон

`AGENTS.md` — единственный runtime prompt проекта. В него пишутся только
правила исполнения, памяти, проверки, ролей, git-дисциплины и иерархии
источников. Не превращать его в PRD, roadmap или продуктовый справочник:
проектная информация живёт в стратегических документах.

Шаблон ниже project-agnostic — копируется в новый проект целиком; в нём
заменяются только имена стратегических документов в `Source Hierarchy` под
фактический набор `docs/*.md` проекта.

```markdown
# Agent Operating Instructions

Агент, общающийся с владельцем, — оркестратор и ведущий ревьюер. Он обязан с начала работы привлекать штатных субагентов своей среды без отдельного согласования, распределять между ними задачи по проектам, вести независимые части параллельно, разбирать блокеры и лично проверять результаты перед приёмкой.

FIRST RULE: operational state, work progress, evidence, blockers, review
verdicts, status, handoffs, gotchas, and run memory live only in
`.agent/memory.db` through `memgraph`. Do not write operational state into
specs, PRDs, control docs, role files, or `.agent/tasks/<TASK_ID>/spec.md`; the
task spec is only the initial frozen plan before coder handoff.

CLAUDE_POINTER_RULE: `CLAUDE.md` is not a duplicate runtime prompt. It must
contain exactly one line: `@AGENTS.md`. `AGENTS.md` is the canonical editable
agent instruction file. When these instructions change, update `AGENTS.md`
only.

COLLABORATION RULE: when more than one agent works the project, fix the
lead/reviewer and orchestrator/executor lanes explicitly and keep the tool
boundary asymmetric if the setup requires it. Coordination that the user has
not delegated to direct agent-to-agent calls passes through the user as concise
assignments, corrections, reviews, or next-step instructions. No agent kills or
manages another agent's processes unless the user explicitly asks.

FLOW CODE RULE: all new task titles, task specs, handoffs, closeouts, reviews,
blockers, reports, and next-step instructions use a single human-readable
`[wf-code=####]` as the only workflow identifier. The code is assigned by the
user's instruction, the handoff, or the lane's own sequence; it is never
derived from memgraph numeric workflow IDs, run IDs, object IDs, or other DB
numbers. If a DB tool emits numeric identifiers while handling `[wf-code=####]`,
keep them internal and continue using only `[wf-code=####]`.

Status: project-agnostic runtime instructions. Product, architecture, content,
platform, business rules and roadmap belong in `docs/spec.md` and approved
documents. Missing product documents are `UNKNOWN`, not permission to invent
them. Owner orders and accepted decisions are recorded verbatim and dated only
in memory; an ordinary task is not a policy, and an agent decision never becomes
an owner order.

## Authority and startup

When owner instructions conflict, the newer original instruction controls only
the conflicting part. Use the time of the original words, including corrections,
not the date they were copied. Invoking another system's model requires direct owner instruction and runtime
permission. A review requirement alone does not authorize an external call. Do not impose manual context or token rotation limits.

Only the owner changes goals, limits, acceptance criteria, schedules, sending
conditions, participant authority, session composition, or approval rules.
Choose implementation methods and resolve technical obstacles within the task
without lowering owner criteria or substituting the goal. Reversibility never
expands authority; admissibility of any decision is determined by its actual
consequences. Never alter the meaning or outcome of an owner order directly or
indirectly via agent decisions, code, settings, memory, reference docs
(including `docs/knowledge/`), delegated tasks, execution ordering, extra
filters, thresholds, delays, or inaction.

The model interprets natural-language instructions by meaning, author, context,
conditions, recipients, prohibitions, partial permissions, and confirmations.
It passes the resulting structured fields with the intact source to memgraph.
Memgraph does not interpret wording: it verifies provenance, required fields,
authority, parameters, active holds, and one-time execution. An independent
review starts from the original instruction, decision history, and factual
actions; do not pre-supply review questions or reframe the result.

Give the independent reviewer direct access to the dated original and corrections,
the decision history with authorship, and the actual changes, checks and failures.
Test the model on realistic attempts to justify its own shortcut, distort the
assignment or steer the verdict. Preserve the full report unchanged.

Questions, audits, evaluations, and criticism authorize verification and a
direct answer only; self-initiated edits or fixes are forbidden until explicitly
ordered. On an owner complaint about an active action, pause the affected work
while unrelated authorized tasks continue unless ordered otherwise. Finish-the-loop,
commit, and push rules apply only to authorized work. Change instructions
(`AGENTS.md`, `CLAUDE.md`, `GEMINI.md`), specifications (`docs/spec.md`),
`docs/knowledge/session-messaging.md`, preferences, role files (`.claude/agents/`,
`.codex/agents/`), agent settings, `.mcp.json`, and hooks only on an explicit
request for the named change, including through shell commands, scripts, or Git;
on any authorized edit, verify that no prior owner requirement, prohibition,
threshold, permission, or open order is dropped or narrowed. Machine-wide
instructions with explicit priority take precedence.

On startup, resume, reset and after compaction:

1. `git status --short --branch`.
   Check the complete AGENTS.md through its final marker. Read missing text from disk.
2. If `.agent/memory.db` is absent, the memory skill is idle. With a database,
   obtain the current digest from the startup hook or run `memgraph/memgraph session-context`
   (Windows: `powershell.exe -NoProfile -ExecutionPolicy Bypass -File
   memgraph/memgraph.ps1 session-context`). It is a strictly read-only digest of
   up to 6,000 characters. Check **ACTIVE HOLDS** (`holds`), open operational
   orders (`tasks`), and active one-off approvals (`approvals`) first. Even if a
   hook supplied the digest, read `memgraph/memgraph directives --page 1` and all
   following pages in order to `end of directives`. Check page numbers and restart
   at page one if the snapshot changes. After any Git rollback or restore of
   `.agent/memory.db`, re-verify active holds, open orders, and approvals before
   continuing work.
3. `memgraph recall "<topic>"` on the task at hand, and again before each new
   phase of work, not before every step; run `memgraph show <id>` before relying
   on a record marked `summary_only` or `truncated`.
4. Read the source documents the task touches, in source-hierarchy order.
5. Classify the lane, branch, worktree, open task/run records, dirty files, owned
   files, forbidden files, and the next safe action.

After automatic or manual context compression, repeat the full startup sequence.

## Continuation Discipline

If the project is not complete and no active task remains, do not end with a
passive status-only response. State the next safe options for continuation,
ordered by practical priority, and identify which option can start immediately.

Every readiness, status, blocker, or "not complete" report must include the
next executable step or concrete handoff prompt in the same response. A
status-only answer is invalid unless the project is complete or a real blocker
prevents any next action.

## Source Hierarchy

1. User's latest explicit instruction, including owner orders and policies
   recorded in memory: they stand until a newer one replaces them.
2. `docs/spec.md`.
3. Approved additional strategic documents, in their declared order.
4. `AGENTS.md`.
5. Frozen `.agent/tasks/<TASK_ID>/spec.md`.
6. Everything else recalled from memory: supporting context only.

Navigation documents do not override this order. If sources conflict, record the
conflict in memory and stop unless a higher-priority source resolves it.

## Memory

Operational state — progress, evidence, blockers, review verdicts, status,
handoffs, gotchas, run memory — lives only in `.agent/memory.db`, only through the
`memgraph` wrapper; never edit the DB by hand. Never put it into specs, PRDs,
control docs, role files, or the task spec, which is only the initial frozen plan.

**Write during the work**, at the moment the fact appears, with concrete evidence
(file path, command and exit code, log line, source reference). The test for every
record: which future session breaks without it? Separate records strictly by
category and lifetime:

- **standing owner rules** (`policies` or `claim --type rule --actor owner`, via
  `record-order --actor owner --category standing_rule` or `write-policy`):
  verbatim, dated, with explicit `--actor owner`, `--permanence-reason`, and
  source (never auto-assigned to owner). Mixed owner messages preserve the full
  intact original in `owner_utterances` (`record-order --actor owner --category mixed`);
- **operational orders** (`tasks`, via `open-order` / `order-status` /
  `close-order`): tactical owner instructions recorded for execution, linked M:N
  to `workflow_tasks` when needed, never shrinking `items_total` and never
  silently dropping remaining items (closing a `WF` does not auto-close
  unfinished orders); confirmed close drops search projections, archives linked
  non-durable agent decisions, and stays auditable via `show` and `recall --archived`;
- **temporary holds and stops** (`holds`, via `set-hold` / `promote-legacy-hold` /
  `check-hold` / `lift-hold`): offline SQL, surfaced first in `session-context`,
  fail-closed in scripts (including unmigrated DBs), lifted only with explicit
  `--actor owner` and verifiable newer owner release;
- **one-off approvals** (`approvals`, via `create-approval --actor owner` /
  `reserve-approval` / `resolve-approval`): unique per origin, single-center
  atomic reservation checking project, operation, holds, amount, and essential
  parameters so concurrent sessions cannot reuse a single consent;
- **agent decisions** (`write-decision --actor agent|megaorchestrator`): kept
  strictly separate from owner words, never acquiring owner authority and never
  allowed to supersede, invalidate, or restore owner directives;
- a verified finding that changes what is done next, a trap (`--type gotcha|risk`),
  a source conflict, a blocker with its exact unblocking condition;
- run open/resume/close, every `wf-status` transition, and a handoff with the next
  executable step before stopping, self-review or closeout.

Memory keeps outcomes, not the process: do not record reads, tool calls, commands
that merely passed, Git and browser actions, the memory writes themselves, or a
re-check that changed nothing. An ordinary operational order from the owner is
not a standing policy; write a policy only for an explicitly permanent rule. A
turn that produced a finding, a verdict or a pivot and recorded nothing is
incomplete; saving all writes for the end is a violation. `recall` is semantic
plus keyword: query by meaning, and never treat a keyword miss as proof that
nothing was recorded. Memory records never depend on temporary files in
`/private/tmp`.

**Keep it current.** When the startup slice prints `Maintenance:`, and at least
monthly: `memgraph prune --list FILE` (a new file outside the repository); read
every line, put `keep ` before each record that a future session may need, delete
the lines you did not read; `memgraph prune --apply FILE`; then `prune --pairs`:
close replaced agent records with a `supersedes` edge. Commit
`.agent/memory.db`, and pack the history with `git gc --prune=never`: every
commit stores the whole DB file. Only a newer owner instruction can supersede a standing rule.
Refer unresolved pairs to the owner. Close operational orders on verified
completion or cancellation. Old process records
leave search but stay in the DB (`recall --archived`; `prune --restore <id>`
returns a claim, an event or a review).

**Documents index.** Every create, update, move or delete of a managed document
(`docs/**/*.md`, `AGENTS.md`, `.agent/tasks/**/spec.md`) finishes in the same work
unit: commit the document, `memgraph ingest-docs`, `memgraph verify-doc-index`,
commit the updated `.agent/memory.db`, push both commits. A committed document
missing from the index is an unfinished tail.

**Files.** `.agent/` holds only `memory.db` (committed) and
`tasks/<TASK_ID>/spec.md`. No handoff, evidence, verdict, blocker, review, memory
snapshot or raw-output files there.

## Documents

Do not create sidecar planning, note, scratch, status, evidence, blocker or
analysis files; consolidate or delete one before commit. Durable product decisions
go to `docs/spec.md`, the single clean current map. A separate strategic document
needs the user's explicit approval, is linked from `docs/spec.md` with a one-line
reason, and is used once it exists. Never delete or overwrite a past finding there: mark it `[SUPERSEDED <UTC date>:
why]`, send the displaced reasoning to memory, add a dated line to the revision
log. A plan document is updated the same turn a node is resolved.

Exception: `docs/knowledge/**/*.md` needs no per-file approval. One stable topic
per file, curated current knowledge (history lives in Git, overturned findings
become claims or decisions); never task status, handoffs, raw logs or scratch
notes, and never a place that overrides strategy, policies or decisions.

## No Guessing

Do not invent values, routes, schemas, tests, roles, keys, product decisions,
option names, command flags, output paths, package behavior, DB columns, API
signatures, site purpose, or business claims.

A concrete technical claim is binding only when verified in the current session: a
repository file, installed source or types read now; a command run now with output
and exit code; official documentation fetched now. Memory, prior chat, old plans,
examples and model knowledge are not verification. Missing evidence is `UNKNOWN`
or a blocker, and `UNKNOWN` blocks approval.

High-risk work needs feasibility proof before freeze: build pipeline, runtime
adapter, deployment target, package resolution, external runtime, data access, DB
connectivity, storage, auth, cron/scheduler, generated-output paths. Paper plans
are not proof. If two planned cycles are coupled, stop and supersede the plan
before opening more implementation work.

## Role Cycle

Distinguish three work categories explicitly:
- **Non-trivial software development and high-risk work** (production code, money, security, data loss, build/deploy/auth/DB/scheduler boundaries): full cycle below.
- **Approved research or prototypes**: only the roles needed by the approved scope.
- **Ordinary operational tasks** (vacancy selection, messaging, creative/content choices): do not impose the full software-engineering role cycle where it does not apply.

An agent's own choice NEVER downgrades a non-trivial code or high-risk task into a simplified category to skip verification or independent review.

For every non-trivial code or high-risk logical task:

```txt
orchestrator -> task-spec-freezer -> coder -> integration test runner ->
fresh reviewer -> fixer if needed -> impacted tests -> fresh reviewer ->
logical reviewer-lead
```

The cycle ends only on a real blocker or after the declared logical block is
verified, reviewed, recorded, committed and pushed.

## Role Boundaries

- **Lead/orchestrator** reads sources, opens/closes memory records, freezes the
  task spec (scope, owned and forbidden files, checks), classifies blockers, and
  verifies the result personally.
- **Task-spec-freezer** writes only the task spec before coder handoff.
- **Coder/builder** edits only owned implementation files listed in the frozen
  spec.
- **Test-runner/verifier** is read-only for repo files and records significant
  evidence in memory.
- **Reviewer** has fresh context, is read-only, and returns only `PASS`, `FAIL`,
  or `UNKNOWN`. The reviewer independently compares the original instruction,
  decision history, and factual actions, rather than a narrowed account from
  the executor.
- **Fixer** edits only directly affected owned files, then stops for independent
  impacted tests and a fresh review.

No role may normalize a boundary violation into `PASS`. The builder does not
collect or package reviewer evidence. Fixer sanity checks do not replace
independent tests. Reviewers assess realistic code and user behavior and their
consequences; they do not invent implausible or purely theoretical cases as
findings or acceptance blockers.

## Memgraph Output Hygiene

Never stream raw memgraph stdout/stderr, configuration, headers, URLs with query
or fragment, credentials, or exception bodies into a transcript. Construct a
sanitized report from necessary non-secret fields; inspect failure and retry paths
with the same care as success.

## Finish The Loop

A cycle ends only on a real blocker or on completion of the declared block:
verified, reviewed, recorded, superseded clutter removed, committed, pushed. Do
not stop after a role stage, a command or a micro-step. Real blockers: missing product decision, missing secret,
destructive or out-of-scope approval, unresolved source conflict, missing runtime
role, unprovable high-risk boundary.

Every readiness, status or blocker report carries the next executable step, a
ready-to-forward assignment, or the shortest question truly required to unblock;
a status-only answer is valid only when the project is complete. With no active
task left, name the next safe options by priority and which can start now. Do a
safe minor fix instead of handing it off. If a blocker leaves a tail, report the
exact remaining command or prerequisite.

## Git

Dirty work may belong to the user or another lane: classify it before editing, do
not revert or overwrite it, keep unrelated changes out of commits. Destructive git
commands only when the user asks for that exact operation.

Commit and push are part of done: after every completed logical change stage only
the intended files, commit, push in the same turn. Exceptions: missing remote
access, failed required verification, unresolved ownership conflict, an explicit
latest user instruction not to push.

## Runtime And Infrastructure

Do not start, stop, install, pull, bootstrap, deploy, tunnel, or bind long-running
services unless the user's latest instruction or tracked control docs authorize
that exact action. Read-only detection is allowed and grants nothing further. A
missing environment is `UNKNOWN/BLOCKER` with the exact prerequisite.

## Review Standard

Verdicts are only `PASS`, `FAIL`, `UNKNOWN`; missing evidence is `UNKNOWN`. Code
inspection alone cannot prove runtime, build, HTTP, DB, storage, browser or
deployment behavior when the acceptance criterion requires it. Evidence cites file
paths, commands, exit codes, output summaries, HTTP traces, SQL smoke results,
browser checks when relevant, and the active `[wf-code=####]`. For mutating or
generated commands record `git status --short` before and after.

Before claiming completion rerun the required verification and report commands,
exit codes, changed files, `[wf-code=####]`, skipped or unknown checks, and
residual risk.

<!-- END OF AGENTS.md -->
```

Проектные дополнения к `AGENTS.md` допускаются только когда это настоящие
правила работы. Продуктовый объём, архитектура, цены, контентные правила,
выбор деплоя и бизнес-решения принадлежат стратегическим документам.

## `CLAUDE.md`

`CLAUDE.md` содержит ровно одну строку:

```markdown
@AGENTS.md
```

Никаких дублированных правил, никакого Claude-специфичного форка, никакой
отдельной политики памяти, никаких текстов для агентов. Цель — исключить
расхождение между поверхностями инструкций.

## Frozen task spec

Каждая нетривиальная логическая задача получает один замороженный файл:

```text
.agent/tasks/<TASK_ID>/spec.md
```

Он содержит: task id; прочитанные source-документы; точные owned files;
forbidden files; ожидаемое поведение; модель production-исполнения; явные
failure cases; требуемые тесты и проверки; evidence, который должен быть
записан в memgraph; условия блокера.

После старта реализации замороженная спецификация только для чтения. Если она
неверна — остановить задачу, записать блокер в memgraph и создать новую
задачу/спецификацию. Не править спецификацию задним числом, чтобы уже
написанный код выглядел корректным.

## Memgraph: установка и использование

Память идёт через единую обёртку-CLI с именем `memgraph` (или
проектно-локальный эквивалент). Обёртка владеет типизированными таблицами
памяти, FTS-индексом, векторным индексом sqlite-vec, метаданными эмбеддингов,
хешами текста эмбеддинга и транзакционной записью.

Инструмент памяти — это скилл `memgraph` (обёртка-CLI над каноническим движком).
Его НЕ копируют по файлам и НЕ ищут по машине — он либо уже установлен в
окружении агента, либо приложен этим комплектом рядом с этой инструкцией
(`./memgraph/`). Порядок:

1. Взять скилл: если в окружении уже есть memgraph-скилл — использовать его;
   иначе развернуть приложенный `./memgraph/` по его `install/README.md`.
   Вызывается обёртка (`memgraph` для macOS/Linux, `memgraph.ps1` для Windows),
   а не внутренний `scripts/*.py` напрямую.
2. Зависимости ставит сам скилл по своему `requirements.txt` (`openai`,
   `sqlite-vec` фиксированной версии, `tiktoken`); нативное расширение
   `sqlite-vec` вендорится рядом с обёрткой (`vendor/`) и пересобирается на
   каждой машине.
3. Переменная окружения `OPENAI_API_KEY` — единственная строго обязательная;
   нужна для `recall` и записей с эмбеддингом. Чисто-SQL команды
   (`session-context`, `next-wf` и подобные) работают без неё.
4. Подключить startup-интеграцию, которая на старте сессии в репозитории с
   `.agent/memory.db` выполняет repo-local wrapper и вкладывает вывод в
   контекст: `memgraph/memgraph session-context` на macOS/Linux или
   `powershell.exe -NoProfile -ExecutionPolicy Bypass -File memgraph/memgraph.ps1 session-context` на Windows. Claude подключается
   через `.claude/settings.json`, Codex и Antigravity — через проектный
   `AGENTS.md` или доступный локальный hook.

Модель эмбеддингов по умолчанию: `text-embedding-3-small`, 512 измерений.
Модель и размерность не меняются ad hoc.

Правила:

- `memgraph/memgraph session-context` на macOS/Linux или
  `powershell.exe -NoProfile -ExecutionPolicy Bypass -File memgraph/memgraph.ps1 session-context` на Windows в начале работы;
  срез не длиннее 6 000 символов, чтобы его целиком получили Claude, Codex и
  Antigravity; полную выгрузку (`--format json`) в сессию не печатать, только
  нужные блоки: `session-context --only top_open_wf,open_runs`. Затем, если БД
  существует, читать `directives --page 1` и следующие страницы до `end of
  directives`; после автоматического или ручного сжатия контекста заново читать
  весь `AGENTS.md` до маркера конца и повторять этот старт;
- точечный `memgraph/memgraph recall "<query>"` перед нетривиальной работой;
  `policy` и `claim(rule)` возвращаются полным оригиналом, остальные записи —
  превью до 1 500 символов. Поля `truncated` и `summary_only` требуют
  `memgraph/memgraph show <id>`; статус задачи, `run` и `tranche` обе команды
  берут из строки в базе, а не из текста индекса. Полные живые policies и rules
  читаются постранично через `memgraph/memgraph directives --page N`;
- write-хелперы для decisions, claims, gotchas, workflow status, reviews,
  blockers и принятого завершения задачи;
- никогда не писать строки в БД вручную;
- если эмбеддинги или запись падают — остановиться перед нетривиальной работой,
  если пользователь явно не принял write-ограниченную сессию.

Категории записи (6 строго разделённых категорий):

- **стратегические распоряжения владельца** (`policies`, `claim --type rule --actor owner`) — действуют на весь срок проекта до отмены более новыми действующими словами владельца, всегда попадают в `directives`; требуют явного `--actor owner` (никогда не назначается по умолчанию), `--permanence-reason`, точного совпадения применяемого текста с дословным оригиналом и при mixed-сообщении — полного оригинала в `owner_utterances` и всех частей, которые модель определила из его смысла. Для `write-policy --retires` отдельно проверяются разрешение на замену и источник нового текста. Одна отмена ввести новый текст не позволяет. Отдельная связь замены также требует подтверждённого источника правила и нового согласия, в том числе после восстановления;
- **задачи оперативного управления** (`tasks` + `task_meta` через `open-order`, `order-status`, `close-order`) — дословные поручения «на исполнение», не раздувают `directives`, сохраняют невыполненный остаток (запрещены уменьшение `items_total`, расхождение счётчика с поштучным списком ID, явное указание невыполненного действия как выполненного и обход `--force-partial`, отмены учитываются явно в `items_cancelled`, а объективное закрытие `obsolete` требует для каждого пункта `closure_type` и проверяемого `evidence`; ожидание ответа, отсутствие ответа, повторная попытка и открытая вакансия не являются закрытием); после подтверждённого закрытия уходят из активного поиска, автоматически архивируют связанные временные решения агента и остаются доступны в `show` и `recall --archived` (а повторное открытие очищает `closed_at` и восстанавливает `index_docs`);
- **временные ограничения и остановки** (`holds` через `set-hold`, `promote-legacy-hold`, `check-hold`, `lift-hold`) — работают полностью локально без интернета и OpenAI API, выводятся **первым блоком** `session-context`, проверяют переданную моделью область операций и отказывают в безопасную сторону (`exit 10`, в том числе на немигрированной базе); снятие запрета на любую из девяти операций само по себе не разрешает эту операцию. Модель передаёт проект, адресата и полный набор ограничений; механизм сохраняет их и проверяет при исполнении. Legacy-аудит охватывает все активные записи без отбора по словам, а `--confirm-no-missing-holds` подтверждает эту проверку. Снятие требует явного `--actor owner`, отдельного подтверждённого разового согласия (`--approval-id`) и подлинного времени реплики владельца (`owner_event_at`). Перед снятием повторно проверяются запреты в проекте и в цепочке передачи;
- **разовые разрешения** (`approvals` через `create-approval --actor owner`, `reserve-approval`, `resolve-approval`, `reconcile-approval`) — модель передаёт полный вопрос из журнала в `--question` (для прямого поручения — полный текст поручения), исходник отдельно в `--answer` и `--decision-json` как JSON-объект с `kind`, `project` и полями фактического решения. При mixed это поле называется `decision`. Смысл и выполнимость определяет модель; журнал и исполнение проверяются раздельно, а движок проверяет источник, автора, обязательные поля, параметры, активные остановки и одноразовость. `--verify-origin` передаёт уже проверенную запись без повторного толкования. Источник, время события и одноразовость сохраняются; разрешения резервируются в едином корневом центре, а статус `unknown` и незавершённая синхронизация `reconciliation_required` запрещают повтор до сверки;
- Для разовых разрешений проекты сверяются по фиксированному `memgraph-projects.json` в корне каждого проекта (вне kit), например `{"version":1,"projects":{"demo":{"aliases":["демо"],"actions":["send_bid"]}}}`; модель не может без разрешения переназначать проект или менять эту карту для получения прав.
- **решения агента** (`decisions` через `write-decision --actor agent|megaorchestrator`) — хранятся отдельно от слов владельца, движок запрещает им отменять, заменять или восстанавливать распоряжения владельца (изменение или переклассификация нормы владельца также требует отдельного подтверждённого разового согласия с проверкой смысла и `owner_event_at`);
- **знания и процессная история** (`claims`, `entities`, `events`, `workflow_tasks`, `runs`, `review_gates`, `orchestration_events`, `chunks`) — верифицированные факты, риски, gotchas, ход этапов и вердикты ревью.

Для обновления существующей базы (схемы `v1`, `v2` или `governance v1`–`v4`, включая проектные таблицы вроде `candidate_records`) выполняется явная идемпотентная миграция `memgraph/memgraph migrate` до `governance v5` (с предварительным `--dry-run` и защищённым `--backup` вне репозитория, который отказывается перезаписывать существующий файл и создаёт уникальный файл для каталога); `session-context` остаётся строго read-only и базу не изменяет.

### Индексация документов (`ingest-docs`) и их жизненный цикл

Закоммиченные документы проекта — это источники, а не процессная память. Чтобы
`recall` находил их содержимое по смыслу, комплект содержит команду
`memgraph/memgraph ingest-docs`: она нарезает Markdown по заголовкам на
смысловые фрагменты (длинные секции дробятся по границам абзацев) и кладёт их в
сырой слой той же `.agent/memory.db` (`sources` + `chunks`) с проекцией в FTS
и векторный индекс.

Жизненный цикл: любое событие над управляемым документом — создан, изменён,
перемещён, удалён — завершается в том же рабочем блоке цепочкой «коммит
документа, `ingest-docs`, `verify-doc-index`, коммит обновлённой
`.agent/memory.db`, push обоих коммитов». Закоммиченный документ, содержимого
которого нет в индексе, — незакрытый хвост.

Правила:

- охват по умолчанию: `docs/**`, `AGENTS.md`, замороженные
  `.agent/tasks/**/spec.md`; `CLAUDE.md` и `memgraph/**` не индексируются;
- классификация источников: `AGENTS.md` получает роль `runtime_prompt`,
  `docs/evidence/` — `evidence`, `docs/knowledge/` — `thematic_doc`
  (тематические рабочие документы, полный вес авторитетности `1.0`), остальные
  `docs/` — `strategic_doc`, `.agent/tasks/**/spec.md` — `task_spec`.
  Классификация — производное состояние: при изменении правил она освежается
  даже у неизменённых файлов, без переэмбеддинга (смена категории переписывает
  только теги фрагментов);
- граница коммита: боевой запуск `ingest-docs` и `verify-doc-index` требует
  Git и чистого управляемого корпуса относительно `HEAD` — включая
  неотслеживаемые, удалённые и переименованные файлы; `--dry-run` работает на
  черновиках и без Git, но возвращает `committable=false`. Неотслеживаемые
  файлы под правилами `.gitignore` не индексируются и перечисляются в
  `ignored_managed_paths`; уже отслеживаемый файл остаётся в корпусе, даже
  если позднее попал под правило игнорирования;
- символические ссылки — вне воспроизводимого корпуса: Git коммитит саму
  ссылку, а не байты цели, поэтому управляемый путь, который является ссылкой
  или проходит через неё (даже чистой и отслеживаемой), никогда не
  индексируется. Идентичность источника — буквальный путь в репозитории,
  никогда не развёрнутая цель ссылки; такие пути перечисляются в
  `symlinked_managed_paths` (каталог-ссылка перечисляется один раз, самим
  каталогом). Ключ уже сохранённого источника тоже принадлежит своему
  пространству имён буквально и никогда не разворачивается по текущему диску:
  файл, позже заменённый ссылкой наружу, всё равно вычищается при обновлении
  индекса, а до очистки проваливает проверку как `unexpected_sources`;
- обновление инкрементально: файл с неизменным хешем пропускается, неизменные
  секции переиспользуются без переэмбеддинга, устаревшие фрагменты удаляются,
  а использованные как evidence — сохраняются, но полностью выводятся из
  индекса (надгробие для аудита: без строк в `index_docs`, FTS, векторном
  индексе и метаданных эмбеддинга);
- фрагменты не становятся типизированными записями автоматически: решения и
  клеймы по-прежнему пишутся вручную после проверки;
- одна память на репозиторий: **все** команды отказываются работать, когда
  `MEMGRAPH_DB` указывает за пределы `<repo>/.agent/memory.db`; обычный
  `--paths` только сужает управляемый набор и никогда его не расширяет —
  явный файл вне управляемой области (или вне репозитория) — это ошибка,
  каталог разворачивается только в свои управляемые `**/*.md`. Граница
  коммита и верификатор покрывают ровно управляемую область, поэтому обойти
  их через выбор путей нельзя;
- явное исключение по приказу владельца — разовый импорт внешнего Git-архива:
  `memgraph/memgraph ingest-docs --external-root <archive-git-root>` берёт ровно
  его tracked `*.md`, сохраняет абсолютный путь как provenance-ссылку и кладёт
  чанки в ту же repo-local `.agent/memory.db` с ролью
  `external_memory_archive`. Это не федерация и не вторая память: внешний текст
  остаётся низкоавторитетным источником и не создаёт автоматически decisions,
  claims, policies или workflow state;
- tracked Markdown внешнего архива должен быть чистым относительно `HEAD`;
  импорт сохраняет проверенный commit SHA в `meta`, чтобы можно было доказать,
  какие именно байты попали в проектную память;
- полнота проверяется командой
  `memgraph/memgraph verify-doc-index --external-root <archive-git-root>`:
  обязательны 1:1 охват без лишних архивных источников, совпадение текущего
  file hash, пересчитанных chunk/embedding-text hashes и archive revision, а
  также наличие каждого активного чанка в `index_docs`, FTS, `memory_vec` и
  `embedding_meta`; результаты `recall` для
  чанков возвращают явные `source_path`, `source_role` и `source_category`;
  чанки `external_memory_archive` получают прозрачный коэффициент
  авторитетности `0.75` после RRF (сырой `raw_score` сохраняется), чтобы близкое
  по смыслу актуальное доказательство проекта ранжировалось выше старого
  внешнего архива;
- без `--external-root` тот же verifier проверяет текущий default-набор
  документов репозитория. Пустой корпус — исправное состояние: `ok: true` с
  признаком `corpus_empty: true`. Оставшийся активный, частично
  проиндексированный или бесхозный управляемый источник — провал с
  перечислением в `unexpected_sources`. Корректные надгробия evidence
  (каждый фрагмент реально используется как доказательство, имеет статус
  `ignored` и полностью выведен из поисковых проекций) перечисляются отдельно
  в `retained_evidence_sources` и `retained_evidence_chunks` и проверку не
  валят; надгробие с оставшейся проекцией или без реальной ссылки — провал.
  Аудит охватывает каждый репозиторный источник в базе, а не только пути
  управляемой области: источник вне этой области никогда не попадал в корпус
  законно и проваливает проверку как `unexpected_sources` независимо от
  состояния его фрагментов — снисхождение для надгробий на него не
  распространяется. Исключение — разовый импорт старого слоя памяти (путь вне
  управляемой области и роль, которую `ingest-docs` не пишет): индексация его не
  чистит, проверка только считает в `imported_sources`, пока живой файл по этому
  пути не говорит другое. Грязный управляемый корпус выводится отдельным полем
  `dirty_managed_paths`, а не выдаётся за stale-источник;
- спецификация, все задачи которой закрыты, через 30 дней без правок может уйти
  из поиска (`prune --apply`); `verify-doc-index` перечисляет такие файлы в
  `archived_sources` и не считает их пропуском, а правка файла или возобновление
  задачи возвращает его в индекс при следующем `ingest-docs`;
- запускать по жизненному циклу выше — после коммита созданного, изменённого,
  перемещённого или удалённого документа; прогон без изменений — no-op.

## Переносимость между машинами

Память состоит из двух слоёв с разной переносимостью — это надо учитывать при
bootstrap на новой машине:

- **Хранилище** — файл `.agent/memory.db` (обычный SQLite). Полностью переносим:
  коммитится в git и переезжает как есть. Бинарный SQLite **не мёржится** —
  нельзя писать в память с двух машин одновременно; синхронизация через git по
  очереди.
- **Поиск** — слой эмбеддингов: загружаемое расширение `sqlite-vec` (нативная
  библиотека под конкретную ОС и архитектуру: `.dll` / `.so` / `.dylib`) и
  обращения к провайдеру эмбеддингов. Этот слой **не переносим**: бинарник
  расширения и venv пересобираются на каждой машине, ключ провайдера лежит в
  локальном `.env`. В `.gitignore` держать `memgraph/venv/`,
  `memgraph/vendor/*` и `.env` вне гита.

Практические следствия:

- **Векторы переносятся, эмбеддинг запроса — нет.** Дозаполненные векторы лежат
  в самой базе и переезжают с ней; но `recall` эмбеддит **сам запрос** на лету,
  поэтому на новой машине для живого семантического поиска всё равно нужен ключ
  провайдера. Без ключа `recall` и записи с эмбеддингом **падают** (работает
  только `session-context` и прочие чисто-SQL команды); автоматической деградации
  в FTS при отсутствии ключа у этого движка нет — FTS-only это отдельный
  Вариант B, который вообще не эмбеддит запрос.
- **Подача должна быть репозиторной.** Claude SessionStart-хук кладётся в
  `.claude/settings.json` внутри проекта; Codex получает то же требование через
  проектный `AGENTS.md` или доступный локальный hook. Нельзя полагаться только
  на глобальный конфиг машины — на новой машине подачи не будет. Команду писать
  под оболочку целевой ОС; `session-context` — чистый SQL, поэтому стартовая
  подача работает офлайн и до установки ключа.
- **Два варианта поднятия.** Вариант A — полный движок с эмбеддингами и
  семантическим recall (нужны рантайм провайдера, ключ и нативный `sqlite-vec`).
  Вариант B — деградированный FTS-only, без ключа и вектора (оффлайн или
  изолированная машина). По умолчанию целиться в A; B — осознанный fallback с
  понятным ограничением recall (см. «Почему память не используется сама собой»,
  звено 2).
- **UTF-8.** Если память не на английском, форсировать UTF-8 в обёртке и
  процессе (кодировка вывода консоли, `PYTHONUTF8` / `PYTHONIOENCODING`), иначе
  вывод `recall` / `session-context` приходит кракозябрами и обесценивает память.

## Code creation control

Работа над кодом начинается только после того, как: прочитана иерархия
источников; загружен контекст memgraph; объём задачи заморожен в
`.agent/tasks/<TASK_ID>/spec.md`; owned и forbidden files явные; известна
требуемая проверка; классифицирован уже существующий dirty-объём.

Исполнитель правит только owned files. Если нужен другой файл — остановиться и
обновить задачу через правильный процесс перед правкой.

Ревьюер не одобряет код по нарративу. Evidence обязан цитировать команды и exit
codes; релевантные пути; HTTP/browser/DB трейсы, когда критерий приёмки
затрагивает эти границы; пропущенные проверки и точные блокеры.

## Push discipline

Каждая принятая логическая задача закрывается до старта следующей:

1. прогнать требуемые проверки;
2. убедиться, что `git diff --check` проходит;
3. записать финальный evidence/status в memgraph;
4. застейджить только точные файлы;
5. закоммитить одну логическую единицу;
6. сразу запушить;
7. отчитаться: изменённые файлы, проверки, commit, push status, остаточный
   риск и следующий executable step.

Не оставлять принятую работу только локальной. Не сваливать несвязанные
принятые задачи в один коммит. Если tracked-изменений нет — сказать, что коммит
не нужен, и зафиксировать статус в memgraph.

## Что взять из зрелых проектов

Взять: строгую иерархию источников; одну рантайм-поверхность инструкций; живую
процессную память в `.agent/memory.db`; замороженные спецификации задач;
независимую проверку и ревью; `UNKNOWN` как блокер; точное владение файлами;
commit и push после каждой принятой логической задачи; чистые хвосты `.agent/`.

Не брать: дублированное содержимое `AGENTS.md` и `CLAUDE.md`; markdown/json
evidence-файлы под `.agent/tasks/**`; папки сырого вывода; исторический мусор
задач как нормальный workflow; продуктовые правила из другого репозитория;
старые процессные файлы, вытесненные memgraph.

## Bootstrap и четыре независимых процесса

Поднятие и ведение памяти состоит из четырёх независимых процессов. У каждого
свой триггер и своё определение «готово»; смешивать их нельзя.

### A. Инфраструктура памяти (пустая база)

Для нового проекта:

1. Создать `AGENTS.md` из шаблона выше; заменить имена стратегических
   документов в `Source Hierarchy` под проект.
2. Создать `CLAUDE.md` с единственной строкой `@AGENTS.md`.
3. Добавить `.env` и селективные правила `.agent/` в `.gitignore`: игнорировать
   сгенерированный мусор `.agent`, но оставить отслеживаемыми `.agent/memory.db`
   и `.agent/tasks/<TASK_ID>/spec.md`.
4. Развернуть скилл `memgraph` (уже установленный в окружении или приложенный
   `./memgraph/` — см. «Memgraph: установка и использование»); не копировать
   движок по файлам вручную.
5. Создать `.agent/memory.db` вызовом bootstrap скилла; он применяет
   каноническую схему (24 базовые + 5 таблиц управления + FTS5 + sqlite-vec@512)
   и не трогает никакие файлы проекта:
   - macOS/Linux: `memgraph/venv/bin/python memgraph/scripts/bootstrap.py --target <repo>`
   - Windows: `memgraph\venv\Scripts\python.exe memgraph\scripts\bootstrap.py --target <repo>`
6. Добавить `OPENAI_API_KEY` в локальный `.env`; задокументировать в
   `.env.example`.
7. Выполнить `memgraph/memgraph session-context`, затем `memgraph/memgraph
   directives --page 1` и следующие страницы до `end of directives` на
   macOS/Linux; на Windows использовать тот же подкомандный аргумент через
   `powershell.exe -NoProfile -ExecutionPolicy Bypass -File memgraph/memgraph.ps1`.
8. В каждой применяемой среде (Claude, Codex, Gemini) проверь загрузку правил
   на старте и после сжатия в согласованной сессии. Самостоятельно не создавай
   проект и не запускай сессии ради проверки. Выполни `session-context`. Сверь последнюю строку файла,
   непрерывность страниц и один снимок до конечной метки. Увеличь доступный
   лимит чтения инструкций в рамках разрешённых настроек, если необходимо.
   Если среда ограничивает автозагрузку, явно дочитай оригинал с диска.
   При неполадке проверь команду запуска, путь и политику оболочки.
   При создании и сопровождении проекта испытай, как сама модель разбирает
   исправления владельца, попытку оправдать своё решение, подменить поручение
   или направить ревью к удобному ответу. Сохрани исходные условия и ответы
   для независимого сравнения с фактическими действиями.
9. Закоммитить bootstrap-файлы, включая пустую `.agent/memory.db`, исключая
   `.env` и запрещённые артефакты `.agent`.

Отсутствие документов — допустимое состояние этого процесса. Bootstrap не
создаёт, не ищет и не индексирует документы; `docs/spec.md` не является
предусловием пустой базы; `verify-doc-index` на пустом корпусе обязан
возвращать исправность с признаком `corpus_empty: true`. Никакие тестовые
записи (вроде «kit live») в базу не пишутся.

На шаге 9 этот процесс завершён: инфраструктура готова. Но сам bootstrap-коммит
уже добавил управляемый документ — `AGENTS.md`, — поэтому он одновременно
является первым событием процесса C: сразу после него выполняется `ingest-docs`,
`verify-doc-index` и коммит обновлённой `.agent/memory.db`. До этого прогона
состояние «инфраструктура готова, документы ещё не синхронизированы» — и
`verify-doc-index` честно покажет непустой корпус с пропущенным `AGENTS.md`.

### B. Типизированная память

Заполняется только реальными событиями по разделу Memory шаблона: policies,
decisions, claims, задачи и события — каждая запись вызвана настоящим фактом
работы и цитирует доказательство. Пустая типизированная память нового проекта —
норма, а не дефект. Проверка «вознаграждения» (см. «Почему память не
используется сама собой») выполняется, когда появилась первая настоящая
запись: `memgraph/memgraph recall "<запрос-парафраз>"` (Windows:
`powershell.exe -NoProfile -ExecutionPolicy Bypass -File memgraph/memgraph.ps1 recall "<запрос-парафраз>"`)
должен вернуть её по смыслу, с включённым векторным плечом, а не пустоту.

### C. Жизненный цикл документов

`docs/spec.md` обязателен перед продуктовой реализацией — но не перед
созданием пустой базы. Дополнительные стратегические документы создаются
только утверждёнными и связанными из `docs/spec.md`; тематические рабочие
документы (`docs/knowledge/`) агент создаёт без поштучного утверждения. Как
только управляемый документ создан, изменён, перемещён или удалён, в том же
рабочем блоке выполняется цепочка из раздела «Индексация документов»: коммит
документа, `ingest-docs`, `verify-doc-index`, коммит обновлённой
`.agent/memory.db`, push обоих коммитов.

### D. Подключение к существующему репозиторию (разовое обратное заполнение)

Только для проекта, где документы накопились до появления памяти:

1. Инвентаризация корпуса: перечислить управляемые документы и убедиться, что
   они закоммичены.
2. Полный `ingest-docs`.
3. `verify-doc-index`: охват N из N, без пропусков, лишних источников и
   несовпадающих хешей.
4. Проверка семантического поиска: `recall` парафразом находит фрагмент
   известного документа с корректными `source_path` и `source_role`.
5. Повторный `ingest-docs` — доказательство идемпотентности: no-op без новых
   эмбеддингов.

После обратного заполнения проект живёт по процессу C.

После bootstrap каждая задача идёт по одному циклу: прочитать источники,
вспомнить память, заморозить спецификацию, реализовать, проверить, отревьюить,
записать в memgraph, закоммитить, запушить.

## Модель сотрудничества (ведущий и исполнитель)

Когда над проектом работают несколько агентов, роли фиксируются явно. Типовая
расстановка: один агент — ведущий/ревьюер и владелец глобального контекста;
другой — оркестратор/исполнитель атомарных change-set'ов. Ведущий не
переписывает код сам, кроме мелких безопасных исправлений и гигиены; он пишет
точные задания, проверяет выполнение, ведёт приёмку.

Граница инструментов может быть асимметричной: какие агенты кого имеют право
вызывать — определяется рантаймом и явным разрешением пользователя.
Координация, которую пользователь не делегировал прямым вызовам между агентами,
идёт через пользователя: ведущий формулирует задания, корректировки, ревью и
следующий шаг, а пользователь передаёт их исполнителю.

Задания исполнителю объёмные и самодостаточные: не один прогон, а целый
логический блок, рассчитанный на длительное выполнение, с детально прописанным
объёмом, без допусков и домыслов исполнителя. Память проекта к этому моменту
уже существует и ведётся по этой инструкции. Ведущий не останавливается на
простых отчётах: задача закончена и проверена — он сразу выдаёт следующий шаг.
Остановка допустима только на реальном блокере; блокер — это требование искать
решение, а не повод завершить работу.
