#!/usr/bin/env python3
"""memgraph skill entrypoint.

Subcommands:
    session-context       Startup digest for a fresh session (pure SQL, read-only).
    directives            Paginated full-text standing policies and rules (pure SQL,
                           read-only, strict UTF-8 byte ceiling per page).
    recall "<query>"      Hybrid FTS + vector recall (1 embedding call), up to
                           1,500 characters of ordinary texts (full verbatim text
                           for owner directives; truncated/summary_only flags point
                           to show <id>); --archived searches what prune took out
                           of the index.
    prune                  Preview / --apply: old process records leave the
                           search index, their rows stay in the database.
    show <object_id>      Full text of one object, each text once: typed row,
                           index entry, evidence chunk, every incoming +
                           outgoing relation.
    next-wf               Next workflow_task.sequence_no + WF-<N>.
    next-run              Next run.sequence_no + run-<N>.
    policy <fragment>     List policies matching name fragment.
    entity <canonical>    Lookup entity by canonical_name or alias.
    timeline --run <id> | --wf <id>
    ingest-docs            Chunk + incrementally sync committed markdown docs
                           into sources/chunks/index_docs/memory_vec.
    verify-doc-index       Prove source/chunk/FTS/vector/embedding coverage.

    write-decision        Insert a decision object.
    write-claim           Insert a claim (gotcha/fact/...).
    write-entity          Insert a new entity (or return existing id).
    alias-entity          Add aliases to an existing entity.
    open-wf               Insert workflow_task + task_assignment event.
    wf-status             Update workflow_task.status and emit event.
    open-run              Insert a new run.
    close-run             Close a run with a verdict + SHA.
    write-review          Insert review_gate.
    write-policy          Insert a standing owner policy (retires older one if given).
    write-relation        Insert a typed edge into relations (authority-checked).
    retract-relation      Retract one typed edge (kept as history; authority-checked).

    migrate               Explicit, idempotent additive migration for governance tables.
    record-order          Unified entry point separating standing rules, operational
                           orders, temporary holds, and one-off approvals.
    open-order            Open an operational order in tasks (never pollutes directives).
    order-status          Inspect or update progress/partial counts of operational orders.
    close-order           Close/cancel an operational order and drop search projections.
    set-hold              Record a local offline temporary hold/stop (no API call).
    check-hold            Fail-closed local check for active holds (exit 10 if blocked).
    list-holds            List active (or all) temporary holds.
    lift-hold             Lift an active hold with owner verbatim release.
    create-approval       Register a one-off owner approval with question and parameters.
    reserve-approval      Atomically reserve an available approval (BEGIN IMMEDIATE).
    resolve-approval      Mark a reserved approval consumed, unknown, or cancelled.
    list-approvals        List active (or all) one-off approvals.
    verify-origin         Verify a forwarded record's verbatim text against origin DB.
    reclassify-record     Controlled reclassification of a misclassified directive into
                           an operational order (refuses standing prohibitions without
                           explicit owner authorization).

All writes are transactional across objects + structured-table + index_docs
+ memory_vec + embedding_meta, and emit JSON on stdout.

Env:
    OPENAI_API_KEY     required for recall and any write that creates a new embedding
    MEMGRAPH_DB        optional compatibility value; must resolve to
                       <target-repo>/.agent/memory.db
    SQLITE_VEC_PATH    optional; autodetected from skill's vendor/ dir if unset
"""
from __future__ import annotations

import argparse
import calendar
import datetime
import hashlib
import io
import json
import math
import os
import re
import secrets
import sqlite3
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set, Tuple

MODEL = "text-embedding-3-small"
DIMENSIONS = 512
RRF_K = 60
DEFAULT_TOP_K = 20
MAX_SQLITE_VEC_K = 4095

PROJECT_OVERVIEW_VIEW_NAME = "project_overview"
CURRENT_STATE_VIEW_NAME = "current_state"
MAX_GENERATED_VIEW_EMBEDDING_CHARS = 4000

# ingest-docs: markdown chunking + batch embedding limits.
MAX_CHUNK_CHARS = 6000
MAX_EMBED_CHARS = 7000
MAX_EMBED_BATCH = 100
INGEST_ATX_RE = re.compile(r'^ {0,3}(#{1,6})(?:[ \t]+(.*?))?[ \t]*$')
INGEST_FENCE_RE = re.compile(r'^ {0,3}(`{3,}|~{3,})')
INGEST_DATE_RE = re.compile(r'\d{4}-\d{2}-\d{2}')

RELATION_TYPES = ["about", "mentions", "evidence_for", "relates_to",
                  "parent_of", "depends_on", "blocks", "solves", "caused_by",
                  "supersedes", "invalidates", "implements", "changes",
                  "documents", "contradicts"]

# Startup slice: Claude Code replaces hook output above 10,000 characters with a
# 2,000-character preview, Codex cuts it near 2,500 tokens. 6,000 fits both.
SLICE_MAX_CHARS = 6000

# prune: days a record stays in search. Types not listed here (rule, gotcha,
# risk, requirement, constraint, assumption, decisions, policies) never age out.
PRUNE_CLAIM_DAYS = {"observation": 30, "status": 30, "fact": 90}
PRUNE_PROCESS_DAYS = 30
ARCHIVED_SPEC_ROLE = "task_spec_archived"
GITHUB_FILE_LIMIT = 100 * 1024 * 1024

GOVERNANCE_SCHEMA_VERSION = "5"
GOVERNANCE_TABLES = (
    "owner_utterances",
    "record_provenance",
    "task_meta",
    "task_workflow_links",
    "holds",
    "approvals",
)
VALID_HOLD_OPERATIONS = (
    "all",
    "search",
    "prepare",
    "send",
    "spend",
    "deploy",
    "publish",
    "window_launch",
    "window_close",
    "autonomous_run",
)
CONCRETE_HOLD_OPERATIONS = tuple(op for op in VALID_HOLD_OPERATIONS if op != "all")
GOVERNANCE_EXTRA_COLUMNS: Dict[str, Sequence[Tuple[str, str]]] = {
    "owner_utterances": (
        ("dedup_key", "TEXT NOT NULL DEFAULT ''"),
        ("session_log_ref", "TEXT NOT NULL DEFAULT ''"),
        ("session_log_event", "TEXT NOT NULL DEFAULT ''"),
        ("owner_event_at", "INTEGER"),
        ("question_hash", "TEXT NOT NULL DEFAULT ''"),
        ("parse_status", "TEXT NOT NULL DEFAULT 'raw'"),
        ("expected_parts_digest", "TEXT NOT NULL DEFAULT ''"),
    ),
    "record_provenance": (
        ("origin_ref", "TEXT NOT NULL DEFAULT ''"),
        ("session_log_ref", "TEXT NOT NULL DEFAULT ''"),
        ("owner_event_at", "INTEGER"),
        ("utterance_id", "INTEGER REFERENCES owner_utterances(id) ON DELETE SET NULL"),
    ),
    "task_meta": (
        ("items_cancelled", "INTEGER NOT NULL DEFAULT 0"),
        ("done_items_json", "TEXT NOT NULL DEFAULT '[]'"),
        ("obsolete_items_json", "TEXT NOT NULL DEFAULT '[]'"),
        ("cancelled_items_json", "TEXT NOT NULL DEFAULT '[]'"),
        ("obsolete_reason", "TEXT NOT NULL DEFAULT ''"),
        ("cancelled_reason", "TEXT NOT NULL DEFAULT ''"),
    ),
    "holds": (
        ("origin_ref", "TEXT NOT NULL DEFAULT ''"),
        ("session_log_ref", "TEXT NOT NULL DEFAULT ''"),
        ("owner_event_at", "INTEGER"),
        ("utterance_id", "INTEGER REFERENCES owner_utterances(id) ON DELETE SET NULL"),
        ("lifted_origin_db", "TEXT NOT NULL DEFAULT ''"),
        ("lifted_origin_ref", "TEXT NOT NULL DEFAULT ''"),
        ("lifted_by_approval_id", "INTEGER"),
        ("partial_lifts_json", "TEXT NOT NULL DEFAULT '[]'"),
    ),
    "approvals": (
        ("operation", "TEXT NOT NULL DEFAULT ''"),
        ("consent_key", "TEXT NOT NULL DEFAULT ''"),
        ("origin_ref", "TEXT NOT NULL DEFAULT ''"),
        ("root_origin_db", "TEXT NOT NULL DEFAULT ''"),
        ("root_origin_ref", "TEXT NOT NULL DEFAULT ''"),
        ("session_log_ref", "TEXT NOT NULL DEFAULT ''"),
        ("session_log_event", "TEXT NOT NULL DEFAULT ''"),
        ("owner_event_at", "INTEGER"),
        ("question_verified", "INTEGER NOT NULL DEFAULT 0"),
        ("matched_source_text", "TEXT NOT NULL DEFAULT ''"),
        ("decision_json", "TEXT NOT NULL DEFAULT ''"),
        ("utterance_id", "INTEGER REFERENCES owner_utterances(id) ON DELETE SET NULL"),
        ("execution_claimed_at", "INTEGER"),
        ("execution_claimed_by", "TEXT NOT NULL DEFAULT ''"),
        ("reconciliation_required", "INTEGER NOT NULL DEFAULT 0"),
        ("reconciliation_note", "TEXT NOT NULL DEFAULT ''"),
    ),
}
GOVERNANCE_EXTRA_INDEXES: Sequence[str] = (
    "CREATE INDEX IF NOT EXISTS idx_utterances_origin ON owner_utterances(origin_db, origin_ref) WHERE origin_db != '' AND origin_ref != ''",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_utterances_dedup ON owner_utterances(dedup_key) WHERE dedup_key != ''",
    "CREATE INDEX IF NOT EXISTS idx_provenance_origin_ref ON record_provenance(origin_db, origin_ref) WHERE origin_db != '' AND origin_ref != ''",
    "CREATE INDEX IF NOT EXISTS idx_provenance_utterance ON record_provenance(utterance_id) WHERE utterance_id IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS idx_holds_origin_ref ON holds(origin_db, origin_ref) WHERE origin_db != '' AND origin_ref != ''",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_approvals_unique_origin ON approvals(origin_db, origin_ref) WHERE origin_db != '' AND origin_ref != ''",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_approvals_unique_source ON approvals(source_object_id) WHERE source_object_id IS NOT NULL",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_approvals_unique_consent_key ON approvals(consent_key) WHERE consent_key != ''",
)
HOLD_BLOCKED_EXIT_CODE = 10
_SENTENCE_SPLIT_RE = re.compile(r"(?<=[.!?])\s+(?=[A-ZА-ЯЁ«\"(])|\n+")
_GUILLEMET_RE = re.compile(r"«([^«»]+)»")
_LEGACY_OWNER_QUOTE_HEADER_RE = re.compile(
    r"(?:владелец|владельц[а-яё]+|павел|павл[а-яё]+|owner).{0,240}(?:дословно|verbatim)",
    re.I | re.S,
)
_AGENT_COMMENTARY_CUT_RE = re.compile(
    r"(?:^|\n|\s)(?:"
    r"применение,\s*решения\s+мегаоркестратора|"
    r"не\s+слова\s+(?:павла|владельца)|"
    r"толкование\s+агента|"
    r"справка\s+агента|"
    r"комментарий\s+агента|"
    r"задача\s+оперативного\s+управления\s*:|"
    r"исполнение\s*:|"
    r"команду\s+на\s+.{0,40}давал\s+мегаоркестратор"
    r")",
    re.I,
)
_SELF_CORRECTION_RE = re.compile(
    r"(?:допустил\s+ошибк|я\s+ошибся|ошибся|поправка\b|имел\s+в\s+виду|исправляю|"
    r"\bне\s+в\s+\d+\b|\bвместо\s+\d+\b|отозвал|отменяю\s+прежн|i\s+made\s+a\s+mistake|correction\s*:)",
    re.I,
)
_STOP_OR_REFUSAL_RE = re.compile(
    r"(?:не\s+возобновля|не\s+снима[йть]|не\s+трога[йть]|не\s+запуска[йть]|"
    r"ничего\s+не\s+дела|остановить\s+полностью|проект\s+стоит|запрещаю|"
    r"почему\s+что-то\s+происходит|do\s+not\s+resume|do\s+not\s+lift|keep\s+stopped)",
    re.I,
)
_PROTEST_CHANGE_RE = re.compile(
    r"(?:зачем\s+ты\s+меняе|не\s+трога[йть]|не\s+меня[йть]|не\s+удаля[йть]|"
    r"не\s+закрыва[йть]|не\s+отменя[йть]|оставь\s+как\s+есть|кто\s+разрешил|"
    r"кто\s+давал\s+такую\s+команду|запрещаю|do\s+not\s+change|don't\s+touch)",
    re.I,
)
_PENDING_DISGUISED_AS_OBSOLETE_RE = re.compile(
    r"(?:ожида\w*|жд[её]м|в\s+ожидании|пока\s+не|в\s+работе|"
    r"не\s+отправлен\w*|не\s+подан\w*|отложен\w*|на\s+паузе|"
    r"нет\s+ответ\w*|без\s+ответ\w*|не\s+ответил\w*|не\s+отвеча\w*|"
    r"повтор\w*\s+(?:завтра|позже|потом|через)|перенес\w*|вернуть\w*\s+позже|"
    r"завтра\b|позже\b|pending|waiting|in\s+progress|deferred|to\s+do|"
    r"no\s+reply|no\s+response|retry\b|tomorrow\b|follow\s*up)",
    re.I,
)
VALID_OBSOLETE_CLOSURE_TYPES = (
    "closed_by_external",
    "already_applied",
    "duplicate",
    "out_of_scope_verified",
    "target_unavailable",
)
# A reference may accompany a status but cannot supply one through its URL.
_CLOSURE_FACTS = {
    "closed_by_external": r"закрыт[ао]?|снят[ао]? с публикации|closed|expired|filled|"
                          r"no longer (?:accepting applications|available)|job (?:has )?ended",
    "already_applied": r"отклик уже отправлен|уже откликнул\w*|already applied",
    "duplicate": r"дубликат|duplicate|dup",
    "out_of_scope_verified": r"вне согласованных критериев|out of scope",
    "target_unavailable": r"объявление удалено|404|removed|not found|no longer available",
}
_OPEN_STATUS_RE = re.compile(
    r"\b(?:не (?:была? |будет )?(?:закрыт\w*|снят\w*|удален\w*|ист[её]к\w*|дубликат)|"
    r"открыт[аоы]?|при[её]м продолжается|рассматривает кандидатов|"
    r"(?:not|isn['’]t|never) (?:yet )?(?:closed|filled|expired|removed|a duplicate)|"
    r"open|still (?:available|accepting)|will (?:be )?closed)\b", re.I,
)
_USER_REQUEST_TAG_RE = re.compile(r"<USER_REQUEST>\s*(.*?)\s*</USER_REQUEST>", re.S)
_INFO_REQUEST_OPENING_RE = re.compile(
    r"^(?:покажи|напомни|расскажи|объясни|скажи|подскажи|проверь\s+статус|"
    r"какой|какая|какие|каков|когда|почему|зачем|где|кто|как|что\s+(?:с|там|происходит)|"
    r"на\s+ч[её]м\s+остановил|show\b|remind\b|tell\s+me\b|explain\b|what\b|when\b|why\b|where\b|who\b|how\b)",
    re.I,
)
_FULL_PROJECT_STOP_RE = re.compile(
    r"(?:^|[«.!?;]\s*)(?:(?:я\s+сказал\s+)?проект\s+[\w.-]+\s+остановить\s+полностью|"
    r"во?\s+(?:проекте\s+)?(?P<recipient_in>[\w.-]+)\s+ничего\s+не\s+дела(?:й|ть)|"
    r"(?:я\s+(?:уже\s+)?сказала?\s+)?(?:проекту\s+)?"
    r"(?P<recipient_to>[\w.-]+)\s+ничего\s+не\s+дела(?:й|ть)|"
    r"ничего\s+не\s+дела(?:й|ть))"
    r"(?=\s*(?:[.!;»]|$|,\s*поиск\s+в\s+том\s+числе))", re.I,
)
_CLAUSE_NEGATION_RE = re.compile(
    r"(?:^\s*(?:нет|неа|не\s+надо|не\s+нужно|нельзя|запрещаю|стоп|no|nope|don['’]?t|do\s+not|never|stop)\b|"
    r"\bне\s+(?:ищи|искать|готовь|готовить|подготов)|\bостанови(?:ть)?\s+(?:поиск|подготовку|отправку)\b|"
    r"\bничего\s+не\b|\bне\s+(?:открыва|откро|закрыва|закро|отправля|отправ|возобновля|возобнов|"
    r"снима|сним|меня|трога|удаля|запуска|запуст|покупа|куп|трат|оплач|депло|публик|выклад|"
    r"отмен|замен|убир|удал|восстан|отзыва|перевод|перевед|переклассифицир|дела|выполня|подава|пода|работ)|"
    r"\b(?:без|кроме)\s+(?:отправк|поиск|подготовк|трат|оплат|покупк|депло|публикац|окн)|"
    r"\b(?:do\s+not|don['’]?t|never|without|except)\b)",
    re.I,
)
_SHORT_AFFIRMATIVE_RE = re.compile(
    r"^(?:да|ок|окей|хорошо|ладно|согласен|согласна|одобряю|подтверждаю|разрешаю|делай|давай|приступай|можно|"
    r"yes|yeah|yep|ok|okay|sure|agreed|approved?|confirmed?|proceed|go\s+ahead)[.!,\s]*$",
    re.I,
)
_OPERATION_STEM_PATTERNS: Dict[str, re.Pattern] = {
    "search": re.compile(r"(?:поиск\w*|искать|ищи\w*|парсинг\w*|\bsearch\b|\bscan\b)", re.I),
    "prepare": re.compile(r"(?:подготов\w*|готовить|готовь\w*|черновик\w*|пакет\w*|\bprepare\b|\bdraft\b)", re.I),
    "send": re.compile(r"(?:отправ\w*|подач\w*|подава\w*|подать|подай\w*|\bsend\b|\bsubmit\b|\bapply\b)", re.I),
    "spend": re.compile(r"(?:трат\w*|оплат\w*|покуп\w*|куп[ия]\w*|коннект\w*|платн\w*|\bconnects\b|\bspend\b|\bpay\b|\bbuy\b)", re.I),
    "deploy": re.compile(r"(?:депло\w*|выклад\w*|релиз\w*|выпуск\w*|\bdeploy\b|\brelease\b)", re.I),
    "publish": re.compile(r"(?:публик\w*|app\s*store|\bpublish\b)", re.I),
    "window_launch": re.compile(r"(?:откр\w*\s+окн|нов\w*\s+окн|window_launch|open\s+.*window)", re.I),
    "window_close": re.compile(r"(?:закр\w*\s+окн|убир\w*\s+окн|window_close|close\s+.*window)", re.I),
    "autonomous_run": re.compile(r"(?:автоном\w*|расписан\w*|автозапуск\w*|\bcron\b|watch\.sh|daily_search|autonomous)", re.I),
}
_LEGACY_HOLD_SCAN_RE = re.compile(
    r"(?:остановить\s+полностью|ничего\s+не\s+делать|проект\s+стоит|"
    r"не\s+возобновлять|остановлен[ао]?\s+полностью|запрещено\s+запускать|hold|stop\s+all)",
    re.I,
)
_MEGAORCH_PREFIX = "мегаоркестратор, не владелец"
GOVERNANCE_DDL = """
CREATE TABLE IF NOT EXISTS owner_utterances (
  id INTEGER PRIMARY KEY,
  actor TEXT NOT NULL DEFAULT 'owner' CHECK (actor IN ('owner')),
  source_session TEXT NOT NULL DEFAULT '',
  source_ref TEXT NOT NULL DEFAULT '',
  full_verbatim TEXT NOT NULL,
  dedup_key TEXT NOT NULL DEFAULT '',
  delivered_by TEXT NOT NULL DEFAULT '',
  origin_db TEXT NOT NULL DEFAULT '',
  origin_ref TEXT NOT NULL DEFAULT '',
  session_log_ref TEXT NOT NULL DEFAULT '',
  session_log_event TEXT NOT NULL DEFAULT '',
  owner_event_at INTEGER,
  question_hash TEXT NOT NULL DEFAULT '',
  parse_status TEXT NOT NULL DEFAULT 'raw' CHECK (
    parse_status IN ('raw', 'parsed_complete')
  ),
  expected_parts_digest TEXT NOT NULL DEFAULT '',
  verification_level TEXT NOT NULL DEFAULT 'declared' CHECK (
    verification_level IN ('verified', 'declared', 'legacy')
  ),
  verified_at INTEGER,
  recorded_at INTEGER NOT NULL,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_utterances_origin ON owner_utterances(origin_db, origin_ref)
  WHERE origin_db != '' AND origin_ref != '';
CREATE UNIQUE INDEX IF NOT EXISTS idx_utterances_dedup ON owner_utterances(dedup_key)
  WHERE dedup_key != '';

CREATE TABLE IF NOT EXISTS record_provenance (
  object_id INTEGER PRIMARY KEY REFERENCES objects(id) ON DELETE CASCADE,
  actor TEXT NOT NULL CHECK (actor IN ('owner', 'megaorchestrator', 'agent', 'system', 'legacy')),
  source_session TEXT NOT NULL DEFAULT '',
  source_ref TEXT NOT NULL DEFAULT '',
  verbatim_text TEXT NOT NULL DEFAULT '',
  scope TEXT NOT NULL DEFAULT '',
  permanence_reason TEXT NOT NULL DEFAULT '',
  delivered_by TEXT NOT NULL DEFAULT '',
  origin_db TEXT NOT NULL DEFAULT '',
  origin_id INTEGER,
  origin_ref TEXT NOT NULL DEFAULT '',
  session_log_ref TEXT NOT NULL DEFAULT '',
  owner_event_at INTEGER,
  utterance_id INTEGER REFERENCES owner_utterances(id) ON DELETE SET NULL,
  verification_level TEXT NOT NULL DEFAULT 'declared' CHECK (
    verification_level IN ('verified', 'declared', 'legacy')
  ),
  verified_at INTEGER,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_provenance_actor ON record_provenance(actor, verification_level);
CREATE INDEX IF NOT EXISTS idx_provenance_origin ON record_provenance(origin_db, origin_id)
  WHERE origin_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_provenance_origin_ref ON record_provenance(origin_db, origin_ref)
  WHERE origin_db != '' AND origin_ref != '';
CREATE INDEX IF NOT EXISTS idx_provenance_utterance ON record_provenance(utterance_id)
  WHERE utterance_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS task_meta (
  task_object_id INTEGER PRIMARY KEY REFERENCES objects(id) ON DELETE CASCADE,
  kind TEXT NOT NULL DEFAULT 'operational_order' CHECK (
    kind IN ('operational_order', 'follow_up', 'maintenance', 'other')
  ),
  executor TEXT NOT NULL DEFAULT '',
  scope TEXT NOT NULL DEFAULT '',
  expected_outcome TEXT NOT NULL DEFAULT '',
  outcome_summary TEXT NOT NULL DEFAULT '',
  items_total INTEGER,
  items_done INTEGER NOT NULL DEFAULT 0,
  items_obsolete INTEGER NOT NULL DEFAULT 0,
  items_cancelled INTEGER NOT NULL DEFAULT 0,
  done_items_json TEXT NOT NULL DEFAULT '[]'
    CHECK (json_valid(done_items_json) AND json_type(done_items_json) = 'array'),
  obsolete_items_json TEXT NOT NULL DEFAULT '[]'
    CHECK (json_valid(obsolete_items_json) AND json_type(obsolete_items_json) = 'array'),
  cancelled_items_json TEXT NOT NULL DEFAULT '[]'
    CHECK (json_valid(cancelled_items_json) AND json_type(cancelled_items_json) = 'array'),
  obsolete_reason TEXT NOT NULL DEFAULT '',
  cancelled_reason TEXT NOT NULL DEFAULT '',
  closed_reason TEXT NOT NULL DEFAULT '',
  closed_by TEXT NOT NULL DEFAULT '',
  updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_task_meta_kind ON task_meta(kind);

CREATE TABLE IF NOT EXISTS task_workflow_links (
  task_object_id INTEGER NOT NULL REFERENCES objects(id) ON DELETE CASCADE,
  workflow_task_id INTEGER NOT NULL REFERENCES workflow_tasks(id) ON DELETE CASCADE,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (task_object_id, workflow_task_id)
);
CREATE INDEX IF NOT EXISTS idx_twl_wf ON task_workflow_links(workflow_task_id);

CREATE TABLE IF NOT EXISTS holds (
  id INTEGER PRIMARY KEY,
  source_object_id INTEGER REFERENCES objects(id) ON DELETE SET NULL,
  project TEXT NOT NULL DEFAULT '',
  operations_json TEXT NOT NULL DEFAULT '["all"]'
    CHECK (json_valid(operations_json) AND json_type(operations_json) = 'array'),
  reason TEXT NOT NULL,
  verbatim_text TEXT NOT NULL,
  release_condition TEXT NOT NULL DEFAULT 'explicit_owner_release',
  valid_until INTEGER,
  status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'lifted', 'expired')),
  actor TEXT NOT NULL DEFAULT 'megaorchestrator' CHECK (actor IN ('owner', 'megaorchestrator')),
  source_ref TEXT NOT NULL DEFAULT '',
  origin_db TEXT NOT NULL DEFAULT '',
  origin_id INTEGER,
  origin_ref TEXT NOT NULL DEFAULT '',
  session_log_ref TEXT NOT NULL DEFAULT '',
  owner_event_at INTEGER,
  utterance_id INTEGER REFERENCES owner_utterances(id) ON DELETE SET NULL,
  verification_level TEXT NOT NULL DEFAULT 'declared' CHECK (
    verification_level IN ('verified', 'declared', 'legacy')
  ),
  verified_at INTEGER,
  started_at INTEGER NOT NULL,
  lifted_at INTEGER,
  lifted_reason TEXT NOT NULL DEFAULT '',
  lifted_verbatim TEXT NOT NULL DEFAULT '',
  lifted_source_ref TEXT NOT NULL DEFAULT '',
  lifted_origin_db TEXT NOT NULL DEFAULT '',
  lifted_origin_ref TEXT NOT NULL DEFAULT '',
  lifted_by_approval_id INTEGER,
  partial_lifts_json TEXT NOT NULL DEFAULT '[]'
    CHECK (json_valid(partial_lifts_json) AND json_type(partial_lifts_json) = 'array'),
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_holds_status ON holds(status, valid_until);
CREATE INDEX IF NOT EXISTS idx_holds_origin_ref ON holds(origin_db, origin_ref)
  WHERE origin_db != '' AND origin_ref != '';

CREATE TABLE IF NOT EXISTS approvals (
  id INTEGER PRIMARY KEY,
  source_object_id INTEGER REFERENCES objects(id) ON DELETE SET NULL,
  project TEXT NOT NULL DEFAULT '',
  action TEXT NOT NULL,
  operation TEXT NOT NULL DEFAULT '',
  params_json TEXT NOT NULL DEFAULT '{}'
    CHECK (json_valid(params_json) AND json_type(params_json) = 'object'),
  question_text TEXT NOT NULL,
  owner_answer_verbatim TEXT NOT NULL,
  consent_key TEXT NOT NULL DEFAULT '',
  source_ref TEXT NOT NULL DEFAULT '',
  origin_db TEXT NOT NULL DEFAULT '',
  origin_id INTEGER,
  origin_ref TEXT NOT NULL DEFAULT '',
  root_origin_db TEXT NOT NULL DEFAULT '',
  root_origin_ref TEXT NOT NULL DEFAULT '',
  session_log_ref TEXT NOT NULL DEFAULT '',
  session_log_event TEXT NOT NULL DEFAULT '',
  owner_event_at INTEGER,
  question_verified INTEGER NOT NULL DEFAULT 0,
  matched_source_text TEXT NOT NULL DEFAULT '',
  decision_json TEXT NOT NULL DEFAULT '',
  utterance_id INTEGER REFERENCES owner_utterances(id) ON DELETE SET NULL,
  verification_level TEXT NOT NULL DEFAULT 'declared' CHECK (
    verification_level IN ('verified', 'declared', 'legacy')
  ),
  verified_at INTEGER,
  max_amount REAL,
  currency TEXT NOT NULL DEFAULT '',
  valid_until INTEGER,
  status TEXT NOT NULL DEFAULT 'available' CHECK (
    status IN ('available', 'reserved', 'consumed', 'unknown', 'cancelled', 'expired')
  ),
  reserved_by TEXT NOT NULL DEFAULT '',
  reserved_at INTEGER,
  reservation_token TEXT NOT NULL DEFAULT '',
  execution_claimed_at INTEGER,
  execution_claimed_by TEXT NOT NULL DEFAULT '',
  resolved_at INTEGER,
  resolution_note TEXT NOT NULL DEFAULT '',
  reconciliation_required INTEGER NOT NULL DEFAULT 0,
  reconciliation_note TEXT NOT NULL DEFAULT '',
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_approvals_status ON approvals(status, valid_until);
CREATE UNIQUE INDEX IF NOT EXISTS idx_approvals_unique_origin
  ON approvals(origin_db, origin_ref)
  WHERE origin_db != '' AND origin_ref != '';
CREATE UNIQUE INDEX IF NOT EXISTS idx_approvals_unique_source
  ON approvals(source_object_id)
  WHERE source_object_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_approvals_unique_consent_key
  ON approvals(consent_key)
  WHERE consent_key != '';
"""

# ---------------------------------------------------------------------------
# Infrastructure


def die(msg: str, where: str = "", code: int = 1) -> None:
    json.dump({"ok": False, "error": msg, "where": where}, sys.stdout)
    sys.stdout.write("\n")
    sys.exit(code)


def log(msg: str) -> None:
    print(f"memgraph: {msg}", file=sys.stderr)


def git_root() -> Path:
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "--show-toplevel"],
            stderr=subprocess.DEVNULL,
        )
        return Path(out.decode().strip())
    except Exception:
        return Path.cwd()


def target_repo_root() -> Path:
    """Return the target repository selected by the wrapper or current git root."""
    wrapped = os.environ.get("MEMGRAPH_REPO_ROOT")
    if wrapped:
        return Path(wrapped).expanduser().resolve()
    return git_root().resolve()


def resolve_db_path() -> Path:
    expected = (target_repo_root() / ".agent" / "memory.db").resolve()
    env = os.environ.get("MEMGRAPH_DB")
    if env:
        actual = Path(env).expanduser().resolve()
        if actual != expected:
            die(
                f"MEMGRAPH_DB must be the target repository memory {expected}; "
                f"resolved to {actual}",
                where="db-path",
                code=2,
            )
    return expected


def _project_settings() -> Dict[str, Dict[str, List[str]]]:
    """Load the target project's trusted project/action map, if it has one."""
    path = target_repo_root() / "memgraph-projects.json"
    if not path.is_file():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        die(f"invalid project settings: {exc}", where="project-config", code=3)
    if not isinstance(raw, dict) or raw.get("version") != 1 or not isinstance(raw.get("projects"), dict):
        die("project settings require version 1 and a projects object", where="project-config", code=3)
    settings: Dict[str, Dict[str, List[str]]] = {}
    for raw_name, raw_project in raw["projects"].items():
        if not isinstance(raw_name, str) or not raw_name.strip() or not isinstance(raw_project, dict):
            die("project settings contain an invalid project", where="project-config", code=3)
        name = raw_name.strip().casefold()
        aliases = raw_project.get("aliases", [])
        actions = raw_project.get("actions", [])
        if name in settings or not isinstance(aliases, list) or not isinstance(actions, list):
            die("project settings contain duplicate or invalid aliases/actions", where="project-config", code=3)
        if any(not isinstance(value, str) or not value.strip() for value in [*aliases, *actions]):
            die("project settings aliases/actions must be non-empty strings", where="project-config", code=3)
        settings[name] = {
            "aliases": [value.strip().casefold() for value in aliases],
            "actions": [value.strip().casefold() for value in actions],
        }
    return settings


def _project_alias_candidates() -> List[Tuple[str, str]]:
    return [
        (alias, canonical)
        for canonical, value in _project_settings().items()
        for alias in (canonical, *value["aliases"])
    ]


def _unique_project_aliases(candidates: Iterable[Tuple[str, str]]) -> Dict[str, str]:
    names: Dict[str, Set[str]] = {}
    for alias, canonical in candidates:
        normalized = alias.strip().casefold()
        if normalized:
            names.setdefault(normalized, set()).add(canonical.strip().casefold())
    return {alias: next(iter(projects)) for alias, projects in names.items() if len(projects) == 1}


def _project_aliases() -> Dict[str, str]:
    """Trusted configuration aliases only; entities never select an action project."""
    return _unique_project_aliases(_project_alias_candidates())


def _action_project(action: str) -> str:
    """Resolve an action only from trusted settings, otherwise keep this repository."""
    action = action.strip().casefold()
    projects = {
        canonical for canonical, value in _project_settings().items()
        if action in value["actions"]
    }
    if len(projects) > 1:
        die(f"action '{action}' belongs to multiple projects", where="project-config", code=3)
    return next(iter(projects), target_repo_root().name.casefold())


def _implicit_action_project(action: str) -> str:
    project = _action_project(action)
    return target_repo_root().name if project == target_repo_root().name.casefold() else project


def _hold_project_aliases() -> Dict[str, str]:
    """Entity aliases identify a reported stop only; they never route an action."""
    candidates = _project_alias_candidates()
    db_path = resolve_db_path()
    if not db_path.is_file():
        return _unique_project_aliases(candidates)
    try:
        conn = sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)
        try:
            rows = conn.execute(
                "SELECT canonical_name, aliases_json FROM entities "
                "WHERE entity_type='project' AND status='active'"
            ).fetchall()
        finally:
            conn.close()
    except sqlite3.Error:
        return _unique_project_aliases(candidates)
    for canonical, aliases_json in rows:
        try:
            aliases = json.loads(aliases_json or "[]")
        except json.JSONDecodeError:
            continue
        if isinstance(canonical, str) and isinstance(aliases, list):
            candidates.extend(
                (alias, canonical) for alias in (canonical, *aliases)
                if isinstance(alias, str)
            )
    return _unique_project_aliases(candidates)


def resolve_vec_path() -> Optional[Path]:
    env = os.environ.get("SQLITE_VEC_PATH")
    if env:
        p = Path(env).expanduser()
        return p if p.exists() else None
    here = Path(__file__).resolve().parent.parent
    for name in ("vec0.dylib", "vec0.so", "vec0.dll"):
        candidate = here / "vendor" / name
        if candidate.exists():
            return candidate
    return None


def connect(db_path: Path, need_vec: bool = False) -> sqlite3.Connection:
    if not db_path.exists():
        die(f"memory.db not found at {db_path}", where="connect", code=2)
    conn = sqlite3.connect(str(db_path), isolation_level=None, timeout=5.0)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 3000")
    if need_vec:
        vec_path = resolve_vec_path()
        if vec_path is None:
            log("warning: SQLITE_VEC_PATH not set and vendor/vec0 not found; vector ops disabled")
        else:
            try:
                conn.enable_load_extension(True)
                conn.load_extension(str(vec_path))
            except sqlite3.OperationalError as e:
                log(f"warning: failed to load sqlite-vec: {e}")
    return conn


def now_utc() -> int:
    return int(time.time())


def parse_effective_from(value: str) -> int:
    """Unix epoch seconds, or an ISO calendar date taken at UTC midnight."""
    if re.fullmatch(r"-?\d+", value):
        return int(value)
    try:
        return calendar.timegm(time.strptime(value, "%Y-%m-%d"))
    except (OverflowError, ValueError):
        raise argparse.ArgumentTypeError("expected epoch seconds or YYYY-MM-DD") from None


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def compose_embedding_text(parts: Sequence[Tuple[str, str]]) -> str:
    """Join (label, value) pairs into the canonical embedding_text.

    Same shape the migration pipeline uses: '<label>: <value>' per line,
    skipping empty values.
    """
    lines: List[str] = []
    for label, value in parts:
        v = (value or "").strip()
        if not v:
            continue
        lines.append(f"{label}: {v}")
    return "\n".join(lines)


def call_embed(text: str) -> List[float]:
    """Call the sibling embed.py script via subprocess so we keep concerns separate."""
    here = Path(__file__).resolve().parent
    embed_script = here / "embed.py"
    if not embed_script.exists():
        die("embed.py not found next to memgraph.py", where="call_embed", code=2)
    proc = subprocess.run(
        [sys.executable, str(embed_script)],
        input=text,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        die(
            f"embed.py failed: {proc.stderr.strip() or proc.stdout.strip()}",
            where="call_embed",
            code=1,
        )
    try:
        vec = json.loads(proc.stdout.strip())
    except json.JSONDecodeError as e:
        die(f"embed.py did not return JSON: {e}", where="call_embed", code=1)
    if not isinstance(vec, list) or len(vec) != DIMENSIONS:
        die(
            f"embed.py returned wrong shape (expected {DIMENSIONS} floats)",
            where="call_embed",
            code=1,
        )
    return vec


def call_embed_batch(texts: List[str]) -> List[List[float]]:
    """Call embed.py --batch in slices of <= MAX_EMBED_BATCH texts; concatenate in order.

    Keeps any single OpenAI call bounded (embed.py itself caps at 2048 items)
    while letting callers pass an arbitrarily long list for one file's worth
    of new chunks.
    """
    if not texts:
        return []
    here = Path(__file__).resolve().parent
    embed_script = here / "embed.py"
    if not embed_script.exists():
        die("embed.py not found next to memgraph.py", where="call_embed_batch", code=2)

    results: List[List[float]] = []
    for i in range(0, len(texts), MAX_EMBED_BATCH):
        slice_texts = texts[i : i + MAX_EMBED_BATCH]
        proc = subprocess.run(
            [sys.executable, str(embed_script), "--batch"],
            input=json.dumps(slice_texts, ensure_ascii=False),
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            die(
                f"embed.py --batch failed: {proc.stderr.strip() or proc.stdout.strip()}",
                where="call_embed_batch",
                code=1,
            )
        try:
            vecs = json.loads(proc.stdout.strip())
        except json.JSONDecodeError as e:
            die(f"embed.py --batch did not return JSON: {e}", where="call_embed_batch", code=1)
        if not isinstance(vecs, list) or len(vecs) != len(slice_texts):
            got = len(vecs) if isinstance(vecs, list) else type(vecs).__name__
            die(
                f"embed.py --batch returned wrong shape (expected {len(slice_texts)} vectors, got {got})",
                where="call_embed_batch",
                code=1,
            )
        for v in vecs:
            if not isinstance(v, list) or len(v) != DIMENSIONS:
                die(
                    f"embed.py --batch returned wrong vector shape (expected {DIMENSIONS} floats)",
                    where="call_embed_batch",
                    code=1,
                )
        results.extend(vecs)
    return results


# ---------------------------------------------------------------------------
# Core insert: objects + index_docs + memory_vec + embedding_meta


def insert_object(conn: sqlite3.Connection, object_type: str, ts: int) -> int:
    cur = conn.execute(
        "INSERT INTO objects(object_type, created_at, updated_at) VALUES (?,?,?)",
        (object_type, ts, ts),
    )
    return int(cur.lastrowid)


def upsert_index_doc(
    conn: sqlite3.Connection,
    object_id: int,
    object_type: str,
    title: str,
    summary: str,
    body: str,
    tags: str,
    aliases: str,
    embedding_text: str,
    ts: int,
) -> str:
    etext_hash = sha256_text(embedding_text)
    conn.execute(
        """
        INSERT INTO index_docs (
            object_id, object_type, title, summary, body, tags, aliases,
            embedding_text, embedding_text_hash, indexed_at
        ) VALUES (?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(object_id) DO UPDATE SET
            object_type = excluded.object_type,
            title = excluded.title,
            summary = excluded.summary,
            body = excluded.body,
            tags = excluded.tags,
            aliases = excluded.aliases,
            embedding_text = excluded.embedding_text,
            embedding_text_hash = excluded.embedding_text_hash,
            indexed_at = excluded.indexed_at
        """,
        (
            object_id,
            object_type,
            title,
            summary,
            body,
            tags,
            aliases,
            embedding_text,
            etext_hash,
            ts,
        ),
    )
    return etext_hash


def write_vector_and_meta(
    conn: sqlite3.Connection,
    object_id: int,
    vec: List[float],
    etext_hash: str,
    ts: int,
) -> None:
    # memory_vec is a vec0 virtual table; rowid must equal object_id.
    # vec0 does not honor INSERT OR REPLACE for existing rowids — explicit
    # DELETE-then-INSERT keeps re-materialization on object updates working.
    conn.execute("DELETE FROM memory_vec WHERE rowid = ?", (object_id,))
    conn.execute(
        "INSERT INTO memory_vec(rowid, embedding) VALUES (?, vec_f32(?))",
        (object_id, json.dumps(vec, separators=(",", ":"))),
    )
    conn.execute(
        """
        INSERT INTO embedding_meta(object_id, embedding_text_hash, model, dimensions, embedded_at)
        VALUES (?,?,?,?,?)
        ON CONFLICT(object_id) DO UPDATE SET
            embedding_text_hash = excluded.embedding_text_hash,
            model = excluded.model,
            dimensions = excluded.dimensions,
            embedded_at = excluded.embedded_at
        """,
        (object_id, etext_hash, MODEL, DIMENSIONS, ts),
    )


def materialize(
    conn: sqlite3.Connection,
    object_id: int,
    object_type: str,
    title: str,
    summary: str,
    body: str,
    tags: str,
    aliases: str,
    embedding_text: str,
    ts: int,
    *,
    skip_embedding: bool = False,
    precomputed_vec: Optional[List[float]] = None,
) -> str:
    """Insert/update index_docs + memory_vec + embedding_meta for an object."""
    etext_hash = upsert_index_doc(
        conn,
        object_id,
        object_type,
        title,
        summary,
        body,
        tags,
        aliases,
        embedding_text,
        ts,
    )
    if skip_embedding:
        return etext_hash
    vec = precomputed_vec if precomputed_vec is not None else call_embed(embedding_text)
    try:
        write_vector_and_meta(conn, object_id, vec, etext_hash, ts)
    except sqlite3.OperationalError as e:
        die(f"failed to write vector (sqlite-vec loaded?): {e}", where="materialize", code=1)
    return etext_hash


# ---------------------------------------------------------------------------
# Governance helpers: provenance, authority checks, holds, orders, approvals


def _has_table(conn: sqlite3.Connection, table_name: str) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
            (table_name,),
        ).fetchone()
        is not None
    )


def _table_columns(conn: sqlite3.Connection, table_name: str) -> Set[str]:
    if not _has_table(conn, table_name):
        return set()
    return {str(r[1]) for r in conn.execute(f"PRAGMA table_info({table_name})").fetchall()}


def _missing_governance_tables(conn: sqlite3.Connection) -> List[str]:
    return [t for t in GOVERNANCE_TABLES if not _has_table(conn, t)]


def _missing_governance_columns(conn: sqlite3.Connection) -> Dict[str, List[Tuple[str, str]]]:
    missing: Dict[str, List[Tuple[str, str]]] = {}
    for table, col_defs in GOVERNANCE_EXTRA_COLUMNS.items():
        if not _has_table(conn, table):
            continue
        existing = _table_columns(conn, table)
        need = [(c, d) for c, d in col_defs if c not in existing]
        if need:
            missing[table] = need
    return missing


def _ensure_governance_tables(conn: sqlite3.Connection, where: str) -> None:
    missing_tables = _missing_governance_tables(conn)
    missing_cols = _missing_governance_columns(conn)
    if missing_tables or missing_cols:
        parts = []
        if missing_tables:
            parts.append(f"tables={','.join(missing_tables)}")
        if missing_cols:
            parts.append(
                "columns="
                + ",".join(f"{t}.{c}" for t, cols in missing_cols.items() for c, _ in cols)
            )
        die(
            f"governance schema incomplete ({'; '.join(parts)}); run `memgraph migrate` first",
            where=where,
            code=2,
        )


def _delete_search_projections(conn: sqlite3.Connection, object_id: int) -> None:
    """Drop index_docs (FTS trigger syncs), memory_vec, and embedding_meta while keeping typed rows."""
    conn.execute("DELETE FROM index_docs WHERE object_id=?", (object_id,))
    conn.execute("DELETE FROM memory_vec WHERE rowid=?", (object_id,))
    conn.execute("DELETE FROM embedding_meta WHERE object_id=?", (object_id,))


def _validate_operations(
    raw: Optional[str],
    *,
    allow_multiple: bool = True,
    allow_empty: bool = False,
    where: str = "operations",
) -> List[str]:
    text = (raw or "").strip()
    if not text:
        if allow_empty:
            return []
        die(
            f"operation is required; valid values: {', '.join(VALID_HOLD_OPERATIONS)}",
            where=where,
            code=2,
        )
    parts = [p.strip().lower() for p in text.split(",") if p.strip()]
    if not parts:
        die(
            f"operation is required; valid values: {', '.join(VALID_HOLD_OPERATIONS)}",
            where=where,
            code=2,
        )
    if not allow_multiple and len(parts) > 1:
        die(f"expected a single operation, got '{raw}'", where=where, code=2)
    invalid = [p for p in parts if p not in VALID_HOLD_OPERATIONS]
    if invalid:
        die(
            f"unknown operation(s): {', '.join(invalid)}; "
            f"allowed values: {', '.join(VALID_HOLD_OPERATIONS)}",
            where=where,
            code=2,
        )
    # preserve order, deduplicate
    seen: Set[str] = set()
    ordered: List[str] = []
    for p in parts:
        if p not in seen:
            seen.add(p)
            ordered.append(p)
    return ordered


def _parse_origin_ref(raw_ref: Any, *, where: str = "origin-ref") -> Tuple[str, int, str]:
    """Parse an integer or typed reference (object:N, hold:N, approval:N, utterance:N)."""
    if raw_ref is None:
        die("origin reference is required", where=where, code=2)
    s = str(raw_ref).strip()
    if not s:
        die("origin reference is empty", where=where, code=2)
    if ":" in s:
        kind_raw, num_raw = s.split(":", 1)
        kind = kind_raw.strip().lower()
        if kind not in ("object", "hold", "approval", "utterance"):
            die(
                f"invalid origin reference kind '{kind_raw}'; expected object:N, hold:N, approval:N, or utterance:N",
                where=where,
                code=2,
            )
    else:
        kind, num_raw = "object", s
    try:
        num_id = int(num_raw.strip())
    except ValueError:
        die(f"invalid numeric id in origin reference '{s}'", where=where, code=2)
    if num_id < 1:
        die(f"origin reference id must be >= 1, got '{s}'", where=where, code=2)
    return kind, num_id, f"{kind}:{num_id}"


def _canonical_origin_db(origin_db: str) -> str:
    raw = (origin_db or "").strip()
    if not raw:
        return ""
    return str(Path(raw).expanduser().resolve())


def _record_provenance(
    conn: sqlite3.Connection,
    object_id: int,
    *,
    actor: str,
    source_session: str = "",
    source_ref: str = "",
    verbatim_text: str = "",
    scope: str = "",
    permanence_reason: str = "",
    delivered_by: str = "",
    origin_db: str = "",
    origin_id: Optional[int] = None,
    origin_ref: str = "",
    session_log_ref: str = "",
    utterance_id: Optional[int] = None,
    verification_level: str = "declared",
    verified_at: Optional[int] = None,
    ts: Optional[int] = None,
) -> None:
    if not _has_table(conn, "record_provenance"):
        return
    stamp = ts if ts is not None else now_utc()
    cols = _table_columns(conn, "record_provenance")
    norm_origin_db = _canonical_origin_db(origin_db)
    norm_origin_ref = origin_ref.strip()
    if not norm_origin_ref and origin_id is not None:
        norm_origin_ref = f"object:{int(origin_id)}"
    if "origin_ref" in cols and "utterance_id" in cols and "session_log_ref" in cols:
        conn.execute(
            """
            INSERT INTO record_provenance(
                object_id, actor, source_session, source_ref, verbatim_text, scope,
                permanence_reason, delivered_by, origin_db, origin_id, origin_ref,
                session_log_ref, utterance_id, verification_level, verified_at, created_at, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(object_id) DO UPDATE SET
                actor = excluded.actor,
                source_session = excluded.source_session,
                source_ref = excluded.source_ref,
                verbatim_text = excluded.verbatim_text,
                scope = excluded.scope,
                permanence_reason = excluded.permanence_reason,
                delivered_by = excluded.delivered_by,
                origin_db = excluded.origin_db,
                origin_id = excluded.origin_id,
                origin_ref = excluded.origin_ref,
                session_log_ref = excluded.session_log_ref,
                utterance_id = excluded.utterance_id,
                verification_level = excluded.verification_level,
                verified_at = excluded.verified_at,
                updated_at = excluded.updated_at
            """,
            (
                object_id,
                actor,
                source_session,
                source_ref,
                verbatim_text,
                scope,
                permanence_reason,
                delivered_by,
                norm_origin_db,
                origin_id,
                norm_origin_ref,
                session_log_ref.strip(),
                utterance_id,
                verification_level,
                verified_at,
                stamp,
                stamp,
            ),
        )
    elif "origin_ref" in cols and "utterance_id" in cols:
        conn.execute(
            """
            INSERT INTO record_provenance(
                object_id, actor, source_session, source_ref, verbatim_text, scope,
                permanence_reason, delivered_by, origin_db, origin_id, origin_ref,
                utterance_id, verification_level, verified_at, created_at, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(object_id) DO UPDATE SET
                actor = excluded.actor,
                source_session = excluded.source_session,
                source_ref = excluded.source_ref,
                verbatim_text = excluded.verbatim_text,
                scope = excluded.scope,
                permanence_reason = excluded.permanence_reason,
                delivered_by = excluded.delivered_by,
                origin_db = excluded.origin_db,
                origin_id = excluded.origin_id,
                origin_ref = excluded.origin_ref,
                utterance_id = excluded.utterance_id,
                verification_level = excluded.verification_level,
                verified_at = excluded.verified_at,
                updated_at = excluded.updated_at
            """,
            (
                object_id,
                actor,
                source_session,
                source_ref,
                verbatim_text,
                scope,
                permanence_reason,
                delivered_by,
                norm_origin_db,
                origin_id,
                norm_origin_ref,
                utterance_id,
                verification_level,
                verified_at,
                stamp,
                stamp,
            ),
        )
    else:
        conn.execute(
            """
            INSERT INTO record_provenance(
                object_id, actor, source_session, source_ref, verbatim_text, scope,
                permanence_reason, delivered_by, origin_db, origin_id,
                verification_level, verified_at, created_at, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(object_id) DO UPDATE SET
                actor = excluded.actor,
                source_session = excluded.source_session,
                source_ref = excluded.source_ref,
                verbatim_text = excluded.verbatim_text,
                scope = excluded.scope,
                permanence_reason = excluded.permanence_reason,
                delivered_by = excluded.delivered_by,
                origin_db = excluded.origin_db,
                origin_id = excluded.origin_id,
                verification_level = excluded.verification_level,
                verified_at = excluded.verified_at,
                updated_at = excluded.updated_at
            """,
            (
                object_id,
                actor,
                source_session,
                source_ref,
                verbatim_text,
                scope,
                permanence_reason,
                delivered_by,
                norm_origin_db,
                origin_id,
                verification_level,
                verified_at,
                stamp,
                stamp,
            ),
        )


def _holds_audit_status(conn: sqlite3.Connection) -> str:
    if not _has_table(conn, "holds"):
        return "unmigrated"
    row = conn.execute(
        "SELECT value FROM meta WHERE key = 'holds_audit_status'"
    ).fetchone()
    if row and str(row[0]).strip():
        return str(row[0]).strip()
    return "verified"


def _normalize_verbatim(text: str) -> str:
    return " ".join(str(text or "").split())


def _strip_terminal_dot(text: str) -> str:
    norm = _normalize_verbatim(text)
    if norm.endswith(".") and not norm.endswith(".."):
        return norm[:-1].strip()
    return norm


def _strip_agent_commentary(source_text: str) -> Tuple[str, bool]:
    """Strip post-quote agent/megaorchestrator commentary blocks (M3: e.g. #546
    'Применение, решения мегаоркестратора того же дня, не слова Павла: ...')
    BEFORE extracting any owner quotes."""
    raw = str(source_text or "")
    m = _AGENT_COMMENTARY_CUT_RE.search(raw)
    if m:
        return raw[: m.start()].strip(), True
    return raw.strip(), False


def _contains_self_correction(text: str) -> bool:
    """True when an owner message revises or retracts an earlier statement in the same record
    (M3: e.g. #339 'в 22 ... Я допустил ошибку. Ранним вечером в 18, не в 22.')."""
    return bool(_SELF_CORRECTION_RE.search(str(text or "")))


def _extract_complete_units(
    source_text: str,
    *,
    allow_sentence_split: bool = False,
    allow_individual_quotes: bool = False,
) -> Set[str]:
    """Extract verifiable owner-only text units (M3).

    - Agent commentary sections after owner quotes (e.g. 'Применение, решения мегаоркестратора,
      не слова Павла', 'Толкование агента', 'Справка агента') are ALWAYS stripped first.
    - When guillemet quotes «...» appear alongside wrapper/metadata text, non-quoted prose
      outside «...» is NEVER accepted as owner verbatim.
    - When the owner text contains an inline self-correction/retraction (e.g. #339 'в 22' ->
      'Я допустил ошибку. Ранним вечером в 18, не в 22.'), isolated sentences or partial quotes
      are NEVER generated: only the complete owner quote block (preserving the correction) matches.
    - Arbitrary mid-sentence substrings are NEVER generated.
    """
    units: Set[str] = set()
    owner_part, had_agent_commentary = _strip_agent_commentary(source_text)
    if not owner_part:
        return units
    has_correction = _contains_self_correction(owner_part)
    quotes = [_normalize_verbatim(m.group(1)) for m in _GUILLEMET_RE.finditer(owner_part) if _normalize_verbatim(m.group(1))]

    def add_whole(raw: str) -> None:
        norm = _normalize_verbatim(raw)
        if not norm:
            return
        units.add(norm)
        units.add(_strip_terminal_dot(norm))

    def add_sentences(raw: str) -> None:
        norm = _normalize_verbatim(raw)
        if not norm:
            return
        add_whole(norm)
        if not allow_sentence_split or has_correction:
            return
        sents = [_normalize_verbatim(x) for x in _SENTENCE_SPLIT_RE.split(norm) if _normalize_verbatim(x)]
        n = len(sents)
        for i in range(n):
            acc = ""
            for j in range(i, n):
                acc = f"{acc} {sents[j]}".strip() if acc else sents[j]
                add_whole(acc)

    if quotes:
        # Always allow the complete owner verbatim block across all quotes in the record.
        joined_plain = " ".join(quotes)
        joined_quoted = " ".join(f"«{q}»" for q in quotes)
        add_whole(joined_plain)
        add_whole(joined_quoted)
        # Allow the full owner section (before agent commentary) if no agent wrapper was stripped.
        if not had_agent_commentary:
            add_whole(owner_part)
        # Only when there is NO inline self-correction, allow individual intact «...» quotes
        # (and sentence spans only when explicitly requested for structured utterance splitting).
        if not has_correction:
            if len(quotes) == 1 or allow_individual_quotes or allow_sentence_split:
                for q in quotes:
                    add_sentences(q)
    else:
        # Plain owner text without guillemet wrapper (e.g. policy verbatim, approval answer, session log).
        if not had_agent_commentary:
            add_sentences(owner_part)
        else:
            add_whole(owner_part)
    return units


def _verbatim_matches_source(
    expected: str,
    source_texts: Sequence[str],
    *,
    allow_sentence_split: bool = False,
    allow_individual_quotes: bool = False,
) -> bool:
    exp_norm = _normalize_verbatim(expected)
    if not exp_norm:
        return False
    exp_nodot = _strip_terminal_dot(exp_norm)
    for src in source_texts:
        if not src:
            continue
        units = _extract_complete_units(
            src,
            allow_sentence_split=allow_sentence_split,
            allow_individual_quotes=allow_individual_quotes,
        )
        if exp_norm in units or exp_nodot in units:
            return True
    return False


def _is_legacy_owner_quoted_claim(statement: str) -> bool:
    """True only for pre-governance records explicitly quoting owner verbatim inside «...»."""
    if not statement:
        return False
    owner_part, _ = _strip_agent_commentary(statement)
    return bool(_LEGACY_OWNER_QUOTE_HEADER_RE.search(owner_part) and _GUILLEMET_RE.search(owner_part))


def _check_intent_text(text: str, *, intent: str, where: str) -> None:
    """Reject questions, info-requests, protests, and repeat-stop texts when used as
    release/change authorization (M2/M4 + WF-17 re-review Defect 1)."""
    norm = _normalize_verbatim(text)
    if not norm:
        die("authorization text cannot be empty", where=where, code=3)
    if norm.endswith("?") or _INFO_REQUEST_OPENING_RE.search(norm):
        die(
            "authorization failed: a question or information request does not authorize changing "
            "a directive or lifting a hold",
            where=where,
            code=3,
        )
    if intent == "lift_hold":
        if _STOP_OR_REFUSAL_RE.search(norm):
            die(
                "authorization failed: text repeats a stop/refusal rather than authorizing resuming/lifting the hold",
                where=where,
                code=3,
            )
    elif intent == "change_directive":
        if _PROTEST_CHANGE_RE.search(norm):
            die(
                "authorization failed: text is a protest or prohibition against modifying the directive, not consent to change it",
                where=where,
                code=3,
            )


def _norm_tty_path(raw: str) -> str:
    s = str(raw or "").strip()
    if not s:
        return ""
    return s if s.startswith("/dev/") else f"/dev/{s}"


def _normalize_approval_params(action: str, params_obj: Dict[str, Any]) -> Dict[str, Any]:
    """Canonicalize essential approval parameters so omitted vs explicit defaults
    and path/case/tty spelling variants normalize identically (WF-17 Defect 3)."""
    if not isinstance(params_obj, dict):
        return {}
    out: Dict[str, Any] = {}
    for k, v in params_obj.items():
        key = str(k).strip()
        if not key:
            continue
        if isinstance(v, str):
            val: Any = v.strip()
        else:
            val = v
        out[key] = val

    act = (action or "").strip().lower()
    if "project" in out and isinstance(out["project"], str):
        out["project"] = out["project"].strip().lower()
    if "project_path" in out and isinstance(out["project_path"], str) and out["project_path"]:
        try:
            out["project_path"] = str(Path(out["project_path"]).expanduser().resolve())
        except Exception:
            pass
    if "tty" in out and isinstance(out["tty"], str) and out["tty"]:
        out["tty"] = _norm_tty_path(out["tty"])
    if "pid" in out and out["pid"] is not None:
        try:
            out["pid"] = int(out["pid"])
        except (TypeError, ValueError):
            pass
    if "target_id" in out and out["target_id"] is not None:
        try:
            out["target_id"] = int(out["target_id"])
        except (TypeError, ValueError):
            pass
    if "hold_id" in out and out["hold_id"] is not None:
        try:
            out["hold_id"] = int(out["hold_id"])
        except (TypeError, ValueError):
            pass

    if act == "window_launch":
        out["window_op"] = str(out.get("window_op") or "open").strip().lower()
        perm = str(out.get("permission_mode") or "default").strip().lower()
        out["permission_mode"] = perm or "default"
        rc = str(out.get("remote_control") or "").strip()
        if rc:
            out["remote_control"] = rc
        else:
            out.pop("remote_control", None)
        if not str(out.get("effort") or "").strip():
            out.pop("effort", None)
        if str(out.get("cli") or "auto").strip().lower() == "auto":
            out.pop("cli", None)
        if "role" in out and isinstance(out["role"], str):
            out["role"] = out["role"].strip().lower()
        if "model" in out and isinstance(out["model"], str):
            out["model"] = out["model"].strip().lower()
    elif act == "window_close":
        out["window_op"] = str(out.get("window_op") or "close").strip().lower()
        if "target_session" in out and isinstance(out["target_session"], str):
            out["target_session"] = out["target_session"].strip()
        if "window_name" in out and isinstance(out["window_name"], str):
            out["window_name"] = out["window_name"].strip()
    elif act in ("lift_hold", "resume_project"):
        raw_ops = out.get("operations")
        if isinstance(raw_ops, str):
            ops_list = [x.strip().lower() for x in raw_ops.split(",") if x.strip()]
            out["operations"] = sorted(set(ops_list))
        elif isinstance(raw_ops, list):
            out["operations"] = sorted(set(str(x).strip().lower() for x in raw_ops if str(x).strip()))

    return {k: out[k] for k in sorted(out)}


def _consent_unit(decision_json: str) -> Dict[str, Any]:
    """Only distinctions established by the owner can split one event into rights."""
    decision = json.loads(decision_json)
    basis = decision["basis"]
    if basis["kind"] == "bid":
        # A single order may occur alone, in a list or in the confirmed question.
        return {"kind": "bid", "order_id": int(decision["params"]["order_id"])}
    if basis["kind"] == "application":
        return {"kind": "application", "recipient": basis["recipient"].casefold()}
    return basis


def _validate_consent_slot(slot: str, decision_json: str, *, where: str) -> None:
    if not slot.strip():
        return
    decision = json.loads(decision_json) if decision_json else {}
    ids = decision.get("basis", {}).get("order_ids", [])
    if len(set(ids)) < 2 or slot.strip() != str(decision["params"]["order_id"]):
        die("consent slot must identify an order in the confirmed list", where=where, code=3)


def _compute_consent_key(
    *,
    root_origin_db: str = "",
    root_origin_ref: str = "",
    origin_db: str,
    origin_ref: str,
    utterance_id: Optional[int],
    session_log_event: str = "",
    session_log_ref: str,
    source_ref: str,
    answer: str,
    decision_json: str,
) -> str:
    if session_log_event:
        event_id = f"event:{session_log_event}"
    elif root_origin_db and root_origin_ref:
        event_id = f"root:{root_origin_db}|{root_origin_ref}"
    elif origin_db and origin_ref:
        event_id = f"origin:{origin_db}|{origin_ref}"
    elif session_log_ref:
        event_id = f"session_log:{session_log_ref}"
    elif utterance_id is not None:
        event_id = f"utterance:{int(utterance_id)}"
    else:
        event_id = f"ref:{source_ref.strip()}"
    if len(_SENTENCE_SPLIT_RE.split(_normalize_verbatim(answer))) > 1:
        die("select one complete decision per approval from the recorded utterance", where="approval", code=3)
    unit = _consent_unit(decision_json) if decision_json else _strip_terminal_dot(_normalize_verbatim(answer)).casefold()
    return sha256_text(json.dumps({"event": event_id, "unit": unit}, sort_keys=True, ensure_ascii=False, separators=(",", ":")))


def _check_prior_consent(conn: sqlite3.Connection, event: str, decision_json: str, *,
                         where: str, exclude_id: int = 0) -> None:
    # Older keys used the wording of an answer. Never reissue a used right after an upgrade.
    if not event or not decision_json:
        return
    unit = _consent_unit(decision_json)
    for aid, previous in conn.execute(
        "SELECT id, decision_json FROM approvals WHERE session_log_event=? AND id!=?", (event, exclude_id)
    ):
        if not previous or _consent_unit(previous) == unit:
            die(f"event already registered as approval:{aid}; verify the original record", where=where, code=3)


def _compute_utterance_dedup_key(source_ref: str, full_verbatim: str) -> str:
    return sha256_text(f"{source_ref.strip()}\0{_normalize_verbatim(full_verbatim)}")


def _parse_iso_timestamp(raw: Any) -> Optional[int]:
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        return int(raw)
    s = str(raw).strip()
    if not s:
        return None
    try:
        if s.isdigit():
            return int(s)
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        dt = datetime.datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.timezone.utc)
        return int(dt.timestamp())
    except Exception:
        return None


def _trusted_session_log_roots() -> List[Path]:
    """Immutable production allowlist of trusted owner session transcript directories.
    Never reads caller-controlled environment variables (WF-17 Defect 5)."""
    if os.name == "posix":
        import pwd
        home = Path(pwd.getpwuid(os.getuid()).pw_dir)
    else:
        home = Path.home()
    return [
        (home / ".claude" / "projects").resolve(),
        (home / ".codex" / "sessions").resolve(),
        (home / ".gemini" / "antigravity-cli" / "brain").resolve(),
    ]


def _path_is_within(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
        return True
    except ValueError:
        return False


def _trusted_transcript(path: Path) -> bool:
    """Recognize runtime-owned transcript layouts, excluding scratch files and child prompts."""
    claude, codex, agy = _trusted_session_log_roots()
    uid = r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}"
    if _path_is_within(path, agy):
        return bool(re.fullmatch(uid + r"/\.system_generated/logs/transcript_full\.jsonl", path.relative_to(agy).as_posix()))
    if _path_is_within(path, claude):
        return bool(re.fullmatch(r"[^/]+/" + uid + r"\.jsonl", path.relative_to(claude).as_posix()))
    if not _path_is_within(path, codex):
        return False
    if not re.fullmatch(r"\d{4}/\d{2}/\d{2}/rollout-[\dT-]+-" + uid + r"\.jsonl", path.relative_to(codex).as_posix()):
        return False
    with path.open(encoding="utf-8") as fh:
        try:
            first = json.loads(fh.readline())
        except (ValueError, UnicodeError):
            return False
    meta = first.get("payload", {})
    return (first.get("type") == "session_meta" and not meta.get("agent_role")
            and not isinstance(meta.get("source"), dict) and path.stem.endswith("-" + str(meta.get("id"))))


def _strip_antigravity_user_request(raw_content: str) -> str:
    """Extract the real owner text inside <USER_REQUEST>...</USER_REQUEST>, stripping
    <ADDITIONAL_METADATA>, <USER_SETTINGS_CHANGE>, and other runtime wrapper tags."""
    s = str(raw_content or "").strip()
    if not s:
        return ""
    m = _USER_REQUEST_TAG_RE.search(s)
    if m:
        return m.group(1).strip()
    # Strip trailing metadata blocks if no USER_REQUEST tag was present
    s = re.sub(r"<ADDITIONAL_METADATA>.*?</ADDITIONAL_METADATA>", "", s, flags=re.S)
    s = re.sub(r"<USER_SETTINGS_CHANGE>.*?</USER_SETTINGS_CHANGE>", "", s, flags=re.S)
    return s.strip()


def _extract_session_log_turns(
    log_path: Path, *, mirror_lines: Optional[Dict[int, int]] = None,
) -> List[Tuple[int, Optional[int], str, str]]:
    """Extract chronological turns (line_no, epoch_ts_or_None, role['owner'|'assistant'], text)
    from real Claude, Codex, or Antigravity JSONL transcripts.
    Ignores system/meta rows and any forwarded 'Мегаоркестратор, не владелец' messages."""
    turns: List[Tuple[int, Optional[int], str, str]] = []
    previous_type = ""
    with log_path.open("r", encoding="utf-8", errors="replace") as fh:
        for line_no, raw_line in enumerate(fh, start=1):
            line = raw_line.strip()
            if not line or not line.startswith("{"):
                continue
            try:
                obj = json.loads(line)
            except Exception:
                continue
            if not isinstance(obj, dict):
                continue
            role = ""
            text = ""
            ts = _parse_iso_timestamp(obj.get("timestamp") or obj.get("created_at"))
            otype = str(obj.get("type") or "")

            # 1. Antigravity transcript_full.jsonl
            if otype == "USER_INPUT" and str(obj.get("source") or "") == "USER_EXPLICIT":
                raw_c = obj.get("content")
                if isinstance(raw_c, str):
                    role = "owner"
                    text = _strip_antigravity_user_request(raw_c)
            elif otype == "PLANNER_RESPONSE":
                parts: List[str] = []
                raw_c = obj.get("content")
                if isinstance(raw_c, str) and raw_c.strip():
                    parts.append(raw_c.strip())
                for tc in obj.get("tool_calls") or []:
                    if isinstance(tc, dict) and tc.get("name") == "ask_question":
                        targs = tc.get("args") or {}
                        for q in targs.get("questions") or []:
                            if isinstance(q, dict) and q.get("question"):
                                parts.append(str(q["question"]).strip())
                if parts:
                    role = "assistant"
                    text = "\n".join(parts)

            # 2. Claude Code session .jsonl
            elif otype == "user" and not obj.get("isMeta") and not obj.get("isSidechain"):
                msg = obj.get("message")
                if isinstance(msg, dict) and msg.get("role") == "user":
                    content = msg.get("content")
                    if isinstance(content, str):
                        text = content
                    elif isinstance(content, list):
                        parts = [
                            str(item.get("text") or "")
                            for item in content
                            if isinstance(item, dict) and item.get("type") == "text"
                        ]
                        text = "\n".join(p for p in parts if p)
                    if text.strip():
                        role = "owner"
            elif otype == "assistant":
                msg = obj.get("message")
                if isinstance(msg, dict):
                    content = msg.get("content")
                    parts = []
                    if isinstance(content, str) and content.strip():
                        parts.append(content.strip())
                    elif isinstance(content, list):
                        for item in content:
                            if not isinstance(item, dict):
                                continue
                            if item.get("type") == "text" and item.get("text"):
                                parts.append(str(item["text"]).strip())
                            elif item.get("type") == "tool_use" and item.get("name") == "AskUserQuestion":
                                inp = item.get("input") or {}
                                for q in inp.get("questions") or []:
                                    if isinstance(q, dict) and q.get("question"):
                                        parts.append(str(q["question"]).strip())
                    if parts:
                        role = "assistant"
                        text = "\n".join(parts)

            # 3. Codex rollout-*.jsonl
            elif otype == "event_msg" and isinstance(obj.get("payload"), dict):
                pl = obj["payload"]
                ptype = pl.get("type")
                if ptype in ("task_started", "task_complete", "turn_aborted"):
                    previous_type = ""
                if ptype == "user_message" and isinstance(pl.get("message"), str):
                    role = "owner"
                    text = pl["message"]
                elif ptype == "agent_message" and isinstance(pl.get("message"), str):
                    role = "assistant"
                    text = pl["message"]
            elif otype == "response_item" and isinstance(obj.get("payload"), dict):
                pl = obj["payload"]
                if pl.get("type") == "message" and pl.get("role") in ("user", "assistant"):
                    content = pl.get("content")
                    if isinstance(content, list):
                        parts = [
                            str(item.get("text") or "")
                            for item in content
                            if isinstance(item, dict) and item.get("type") in ("input_text", "output_text", "text")
                        ]
                        text = "\n".join(p for p in parts if p)
                    elif isinstance(content, str):
                        text = content
                    if text.strip():
                        role = "owner" if pl.get("role") == "user" else "assistant"

            stripped = text.strip()
            if not stripped or not role:
                continue
            low = stripped.casefold()
            if role == "owner":
                if low.startswith(_MEGAORCH_PREFIX):
                    continue
                if low.startswith(("<context_summary>", "<environment_context>", "<instructions>", "# agents.md")):
                    continue
            # Codex can represent one message as both an event and a response item.
            # The event and response are written independently and can have
            # different timestamps. Pair once within a turn, never across a new task.
            if (turns and ts is not None and turns[-1][1] is not None
                    and {previous_type, otype} == {"event_msg", "response_item"}
                    and turns[-1][2:] == (role, stripped)):
                if mirror_lines is not None:
                    mirror_lines[turns[-1][0]] = line_no
                previous_type = ""
                continue
            previous_type = otype
            turns.append((line_no, ts, role, stripped))
    return turns


def _extract_session_log_user_messages(log_path: Path) -> List[Tuple[int, Optional[int], str]]:
    """Extract genuine direct owner messages (line_no, epoch_ts_or_None, text) from a Claude,
    Codex, or Antigravity JSONL transcript."""
    return [(ln, ts, txt) for ln, ts, role, txt in _extract_session_log_turns(log_path) if role == "owner"]


def _verify_session_log(
    session_log_path: str,
    expected_verbatim: str,
    *,
    strict_after_ts: Optional[int] = None,
    require_timestamp: bool = False,
    allow_sentence_split: bool = False,
    where: str = "verify-session-log",
) -> Dict[str, Any]:
    """Verify verbatim owner words directly against a real owner session transcript
    in a trusted session-log directory (Owner Condition #5 + WF-17 Defect 5).

    NEVER substitutes now_utc() for a missing/invalid timestamp!"""
    raw = (session_log_path or "").strip()
    if not raw:
        die("--verify-session-log requires a path to an owner session JSONL transcript", where=where, code=2)
    resolved = Path(raw).expanduser().resolve()
    if not resolved.is_file():
        die(f"session log verification failed: file not found at {resolved}", where=where, code=3)
    if not _trusted_transcript(resolved):
        die("session log verification failed: not a recognized owner session transcript", where=where, code=3)
    exp_norm = _normalize_verbatim(expected_verbatim)
    if not exp_norm:
        die("session log verification failed: expected verbatim text is empty", where=where, code=2)

    mirror_lines: Dict[int, int] = {}
    turns = _extract_session_log_turns(resolved, mirror_lines=mirror_lines)
    matched_any_older = False
    matched_missing_ts = False
    local_center = _session_log_center_db(resolved) == resolve_db_path()
    path_tag = sha256_text(str(resolved))[:16]
    for idx in range(len(turns) - 1, -1, -1):
        line_no, msg_ts, role, msg_text = turns[idx]
        if role != "owner":
            continue
        # A quotation inside a question or a pasted report is not an owner instruction.
        if (_strip_terminal_dot(expected_verbatim) == _strip_terminal_dot(msg_text)
                or (allow_sentence_split and _strip_terminal_dot(expected_verbatim) in {
                    _strip_terminal_dot(s) for s in _SENTENCE_SPLIT_RE.split(msg_text)
                })):
            if strict_after_ts is not None:
                if msg_ts is None:
                    matched_missing_ts = True
                    continue
                if int(msg_ts) <= int(strict_after_ts):
                    matched_any_older = True
                    continue
            if require_timestamp and msg_ts is None:
                matched_missing_ts = True
                continue
            if local_center and line_no in mirror_lines:
                # Before pairing, verification selected the last line. Preserve a
                # previously recorded event so an upgrade cannot reissue its rights.
                alias = f"log:{path_tag}:L{mirror_lines[line_no]}"
                center = connect(resolve_db_path(), need_vec=False)
                try:
                    recorded = set()
                    for table in ("approvals", "owner_utterances"):
                        if "session_log_event" in _table_columns(center, table):
                            recorded.update(r[0] for r in center.execute(
                                f"SELECT DISTINCT session_log_event FROM {table} WHERE session_log_event IN (?, ?)",
                                (f"log:{path_tag}:L{line_no}", alias),
                            ))
                    if len(recorded) > 1:
                        die("both representations already registered, reconcile before use", where=where, code=3)
                    if alias in recorded:
                        line_no = mirror_lines[line_no]
                finally:
                    center.close()
            # Collect immediately preceding assistant turn(s) before this owner message
            prev_assistant_parts: List[str] = []
            for j in range(idx - 1, -1, -1):
                if turns[j][2] == "owner":
                    break
                prev_assistant_parts.append(turns[j][3])
            prev_assistant_parts.reverse()
            prev_assistant_text = "\n".join(prev_assistant_parts).strip()
            return {
                "verified": True,
                "session_log_path": str(resolved),
                "session_log_ref": f"session_log:{resolved.name}:L{line_no}",
                "session_log_event": f"log:{path_tag}:L{line_no}" if local_center else "",
                "line_no": line_no,
                "msg_ts": int(msg_ts) if msg_ts is not None else None,
                "matched_text": msg_text,
                "prev_assistant_text": prev_assistant_text,
            }
    if matched_missing_ts:
        die(
            f"session log verification failed: matching owner message in {resolved.name} lacks an authentic "
            "timestamp (cannot substitute current time for time-sensitive authorization)",
            where=where,
            code=3,
        )
    if matched_any_older and strict_after_ts is not None:
        die(
            f"session log verification failed: matching owner message in {resolved.name} is not strictly "
            f"newer than target timestamp ({strict_after_ts})",
            where=where,
            code=3,
        )
    die(
        f"session log verification failed: no direct owner message matching exact verbatim text found in {resolved.name} "
        "(megaorchestrator, assistant, and tool messages are excluded)",
        where=where,
        code=3,
    )


def _session_log_center_db(path: Path) -> Optional[Path]:
    """Only runtime metadata can name the DB that issues authority for this event."""
    with path.open(encoding="utf-8", errors="replace") as fh:
        for raw in fh:
            try:
                item = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if not isinstance(item, dict):
                continue
            if item.get("type") == "session_meta":
                meta = item.get("payload")
            elif item.get("type") in ("user", "assistant", "USER_INPUT"):
                meta = item
            else:
                continue
            cwd = meta.get("cwd") if isinstance(meta, dict) else None
            if isinstance(cwd, str) and Path(cwd).is_absolute():
                return (Path(cwd) / ".agent" / "memory.db").resolve()
            return None
    return None


def _require_session_log_center(sver: Dict[str, Any], *, where: str) -> None:
    if not sver["session_log_event"]:
        die("no local issuing center for this transcript; use the original center's approval:N",
            where=where, code=3)


def _split_clauses_polarity(text: str) -> Tuple[List[str], List[str]]:
    """Split text into (affirmative_clauses, negated_clauses) for clause-level scope/polarity analysis."""
    norm = _normalize_verbatim(text)
    if not norm:
        return [], []
    raw_parts = re.split(r"(?:[.!?;,\n]+|\s+(?:но|а|однако|but|however)\s+)", norm, flags=re.I)
    aff: List[str] = []
    neg: List[str] = []
    for part in raw_parts:
        c = part.strip()
        if not c:
            continue
        if _CLAUSE_NEGATION_RE.search(c) or _is_full_project_stop(c):
            neg.append(c)
        else:
            aff.append(c)
    return aff, neg


def _extract_mentioned_operations(text: str) -> Set[str]:
    found: Set[str] = set()
    if not text:
        return found
    for op, pat in _OPERATION_STEM_PATTERNS.items():
        if pat.search(text):
            found.add(op)
    return found


def _last_question(text: str) -> str:
    """Keep one complete final question. Conditions in its preamble remain binding."""
    parts = re.split(r"(?<=[.!?])\s+|\n+", text.strip())
    if not parts or not text.strip().endswith("?") or text.count("?") != 1:
        return ""
    context = _normalize_verbatim(" ".join(parts[:-1]))
    if (_STOP_OR_REFUSAL_RE.search(context) or re.search(r"\bне (?:покупай|отправляй|открывай|закрывай|трать)\b", context, re.I)
            or re.search(r"\b(?:если|при условии|после|только при|только когда|не раньше|"
                         r"сначала|сперва|предварительно|дожд\w*|согласуй\w*|до (?:проверки|согласования)|"
                         r"при наличии|кроме|за исключением|unless|only if|after|first)\b", context, re.I)):
        return ""
    return _normalize_verbatim(parts[-1])


def _question_matches_assistant_turn(question: str, prev_assistant_text: str) -> bool:
    return bool(question.strip()) and _normalize_verbatim(question) == _last_question(prev_assistant_text)


def _release_decision(text: str) -> Dict[str, Any]:
    """Bind the named project and every operation, including partial releases."""
    verb, _, body = text.partition(" ")
    if verb not in ("возобнови", "возобновляем", "возобновить", "сними", "снимай", "снять"):
        return {}
    aliases = _project_aliases()
    if verb in ("сними", "снимай", "снять"):
        label, sep, name = body.rpartition(" в ")
        if sep and label.endswith(" стоп") and re.fullmatch(r"[\w.-]+", name):
            project = aliases.get(name)
            if project is None and name == target_repo_root().name.casefold():
                project = name
            if project:
                return {"kind": "release", "project": project, "hold_reason": label, "operations": ["all"]}
            return {}
        if not body.startswith("запрет на "):
            return {}
        body = body[len("запрет на "):]
    body, limited, only = body.partition(", только ")
    body, barred, exclusion = body.partition(", отправку не открывай")
    if exclusion:
        return {}
    body = body.removesuffix(" сейчас")
    # Match the longest known name so that a multi-word alias is one target.
    name = max((a for a in aliases if body == a or body.endswith(" " + a)),
               key=len, default=body.split(" ")[-1])
    scope = body.removesuffix(name).strip()
    scope = re.sub(r"(?:^| )(?:во?|для)(?: проект[ае])?$", "", scope).strip()
    full = scope in ("всю работу", "проект", "всё", "все") or (not scope and name in aliases)
    if limited:
        if not full:
            return {}
        scope, full = only, False
    project = aliases.get(name)
    if project is None and name == target_repo_root().name.casefold():
        project = name
    if not name or project is None:
        return {}
    ops = set()
    if full:
        ops.add("all")
    else:
        for item in re.split(r",\s*| и ", scope.removeprefix("только ")):
            op = _release_operation(item)
            if not op:
                return {}
            ops.add(op)
    if barred and ({"all", "send"} & ops):
        return {}
    return {"kind": "release", "project": project, "operations": sorted(ops)}


def _release_operation(item: str) -> str:
    # Consume the full operation name, never a stem inside a condition.
    if item in VALID_HOLD_OPERATIONS and item != "all":
        return item
    for op, pattern in _OPERATION_STEM_PATTERNS.items():
        if pattern.fullmatch(item):
            return op
    return {"автономный запуск": "autonomous_run", "автономную работу": "autonomous_run",
            "автономные запуски": "autonomous_run", "открытие окон": "window_launch",
            "открытие окна": "window_launch", "закрытие окон": "window_close",
            "закрытие окна": "window_close", "расходы": "spend"}.get(item, "")


def _purchase_terms(body: str) -> Dict[str, Any]:
    quantity, _, price = body.partition(" за ")
    units, _, product = quantity.partition(" ")
    if not units.isdecimal() or not re.fullmatch(r"connects|коннект(?:ы|а|ов)?", product):
        return {}
    value = re.fullmatch(r"([$€£₽₪])?\s*(\d+(?:[.,]\d+)?)\s*([$€£₽₪]|[a-zа-я]+)?", price)
    if not value or bool(value[1]) == bool(value[3]):
        return {}
    money = value[1] or value[3]
    currencies = {"$": "USD", "€": "EUR", "£": "GBP", "₽": "RUB", "₪": "ILS",
                  "доллар": "USD", "доллара": "USD", "долларов": "USD", "евро": "EUR"}
    currency = currencies.get(money, money.upper())
    if currency not in currencies.values() or not int(units):
        return {}
    return {"kind": "purchase", "bundle": int(units), "currency": currency,
            "max_amount": float(value[2].replace(",", "."))}


def _owner_decision(text: str, *, question: bool = False) -> Dict[str, Any]:
    """Decode a complete decision without seeing the caller's proposed action or fields."""
    raw = _normalize_verbatim(text)
    if question:
        if not raw.endswith("?"):
            return {}
        raw = raw[:-1]
    elif "?" in raw:
        return {}
    raw = _strip_terminal_dot(raw).removesuffix("!")
    raw = re.sub(r"^(?:да|хорошо|ладно|ок(?:ей)?|пожалуйста),?\s+", "", raw, flags=re.I)
    raw = raw.removesuffix(", пожалуйста")
    cmd = raw.casefold()
    if cmd.startswith(("возобнов", "сним", "снять ")):
        return _release_decision(cmd)
    verb, _, body = cmd.partition(" ")
    if verb in ("открой", "открыть", "закрой", "закрыть"):
        opening = verb in ("открой", "открыть")
        if not body.removeprefix("одно ").startswith("окно "):
            return {}
        label = body.removeprefix("одно ")[len("окно "):]
        if not opening:
            title = re.sub(r"^.*?окно ", "", raw, count=1, flags=re.I)
            for left, right in (("«", "»"), ('"', '"'), ("“", "”")):
                if title.startswith(left) and title.endswith(right):
                    title = title[1:-1]
                    break
            parts = re.split(r"\s+[-–—]\s+", title)
            if len(parts) != 3 or not all(parts):
                return {}
            return {"kind": "window_close", "project": parts[0].casefold(), "model": parts[1],
                    "window_name": " — ".join(parts), "role": parts[2]}
        d = {"kind": "window_launch", "permission_mode": "default", "remote_control": ""}
        if label.endswith(" без подтверждений"):
            label = label.removesuffix(" без подтверждений")
            d["permission_mode"] = "dangerously-skip-permissions"
        label = re.sub(r" --(cli|effort|remote-control)=", r" --\1 ", label)
        label, cli, program = label.replace(" через ", " --cli ").partition(" --cli ")
        if cli:
            if program not in ("codex", "claude"):
                return {}
            d["cli"] = program
        label, remote, name = label.partition(" --remote-control ")
        if remote:
            if not re.fullmatch(r"[\w.-]+", name):
                return {}
            d["remote_control"] = name
        label, effort, value = label.partition(" --effort ")
        if effort:
            if not re.fullmatch(r"[\w-]+", value):
                return {}
            d["effort"] = value
        if label.endswith(" без удалённого доступа"):
            label = label.removesuffix(" без удалённого доступа")
            if remote:
                return {}
        label, has_role, role = label.partition(" и ролью ")
        label, has_model, model = label.partition(" с моделью ")
        if label.startswith("проверки "):
            if has_role:
                return {}
            label, role, has_role = label[len("проверки "):], "проверяющий", True
        for field, present, value in (("model", has_model, model), ("role", has_role, role),
                                      ("project", True, label.removeprefix("проекта "))):
            if present:
                if not re.fullmatch(r"[\w.-]+", value):
                    return {}
                d[field] = value
        return d

    cancellation = re.fullmatch(
        r"(отмени(?:ть)? |отменяем )?(?:остальн\w+|оставш\w+) (\d+) "
        r"(?:ваканси\w*|отклик\w*|заяв\w*|пункт\w*|заказ\w*) (?:из|в|по) поручени[яию] [#№]?\s*(\d+)"
        r"( отменяем| отмени(?:ть)?)?", cmd)
    if cancellation and bool(cancellation[1]) != bool(cancellation[4]):
        return {"kind": "cancel_order_items", "count": int(cancellation[2]),
                "target_id": int(cancellation[3])}

    # Legacy short commands are accepted only if the entire object and destination parse.
    if cmd.startswith("повторно "):
        verb, _, body = body.partition(" ")
    if verb in ("переведи", "перевести", "замени", "заменить", "восстанови", "восстановить",
                "отмени", "отменить", "убери"):
        target = body.removeprefix("правило ").removeprefix("запись ").removeprefix("поручение ")
        number, _, tail = target.lstrip("#№ ").partition(" ")
        number = number.rstrip(":,")
        if not number.isdecimal():
            return {}
        ref = {"target_id": int(number)}
        if verb in ("переведи", "перевести") and tail in ("в поручения", "в оперативные задачи",
                                                          "в выполненные оперативные задачи"):
            return dict(ref, kind="reclassify", close_status="done" if "выполненные" in tail else "")
        if verb in ("замени", "заменить") and tail in ("", "новым правилом", f"новое правило взамен #{number}"):
            return dict(ref, kind="replace")
        if verb in ("восстанови", "восстановить") and tail in ("", "замена была ошибочной"):
            return dict(ref, kind="restore")
        if verb in ("отмени", "отменить", "убери") and not tail and body.startswith("правило "):
            return dict(ref, kind="invalidate")
        if verb in ("отмени", "отменить") and not tail and body.startswith("поручение "):
            return dict(ref, kind="cancel_order")
        return {}

    if verb in ("отправь", "отправляй", "отправить", "одобряю") or cmd.endswith(" одобряю"):
        target = cmd.removesuffix(" одобряю") if cmd.endswith(" одобряю") else body
        noun, _, value = target.partition(" ")
        if noun in ("заказ", "заказы", "заявку", "заявки"):
            target = value
        elif not target.startswith(("#", "№")):
            recipient = re.sub(r"^отправ(?:ь|ить) (?:отклик (?:в )?)?", "", raw, flags=re.I)
            # Unquoted company words are a single recipient, not instructions or a list.
            if verb in ("отправь", "отправить") and re.fullmatch(
                    r"[A-Za-z][A-Za-z0-9.&-]*(?: [A-Za-z0-9][A-Za-z0-9.&-]*)*", recipient
            ) and not re.search(r"\b(?:and|or|after|if|unless|tomorrow)\b", recipient, re.I):
                return {"kind": "application", "recipient": recipient}
            return {}
        ids = [part.lstrip("#№ ") for part in target.replace(", ", " и ").split(" и ")]
        if all(i.isdecimal() for i in ids):
            return {"kind": "bid", "order_ids": ids}
        return {}
    if verb in ("купи", "покупай", "купить"):
        return _purchase_terms(body)
    deployment = cmd.removeprefix("разрешаю ").removeprefix("подтверждаю ").split()
    if deployment and deployment[0] == "деплой" and deployment[-2:-1] in (["на"], ["в"]):
        prefix = deployment[1:-2]
        if prefix and prefix[-1] == "только":
            prefix.pop()
        if len(prefix) <= 1 and re.fullmatch(r"[\w.-]+", deployment[-1]):
            return {"kind": "deploy", "project": prefix[0] if prefix else "", "environment": deployment[-1]}
    return {}


def _validate_owner_authorization_semantics(
    *, action: str, operation: str, params: Dict[str, Any], project: str,
    question: str, answer: str, full_message: str = "", prev_assistant_text: str = "",
    require_session_context: bool = False, companion_hold_ops: Optional[Sequence[str]] = None,
    max_amount: Optional[float] = None, currency: str = "", valid_until: Optional[int] = None,
    where: str = "authority",
) -> Dict[str, Any]:
    """Bind a proposed operation to a decision derived independently of that proposal."""
    def require(ok: Any, reason: str) -> None:
        if not ok:
            die("authorization failed: " + reason, where=where, code=3)

    verified = _question_matches_assistant_turn(question, prev_assistant_text)
    if not require_session_context:
        return {"question_verified": verified, "decision_json": ""}
    ans = _normalize_verbatim(answer)
    full = _normalize_verbatim(full_message) or ans
    sentences = [_strip_terminal_dot(s) for s in _SENTENCE_SPLIT_RE.split(full)]
    require(_strip_terminal_dot(ans) in sentences or ans == full, "select one intact owner decision")
    short = bool(_SHORT_AFFIRMATIVE_RE.fullmatch(ans))
    qualified = _strip_terminal_dot(ans).casefold().startswith("да, только ")
    if short or qualified:
        require(verified, "confirmation needs the actual preceding question")
    source = question if short or qualified else ans
    basis = _owner_decision(source, question=short or qualified)
    if not basis and verified and not short and not qualified:
        asked = _owner_decision(question, question=True)
        if asked.get("kind") == "release" and ans.casefold().startswith("возобнов"):
            reply = _release_decision(_strip_terminal_dot(ans).casefold() + " в " + asked["project"])
            if reply and reply.get("operations") == asked["operations"]:
                basis = reply
    terms = {"project": project, "action": action, "operation": operation, "params": params,
             "max_amount": max_amount, "currency": currency.strip(), "valid_until": valid_until}
    # Compare the visible proposal to typed terms. Never trust an agent-supplied paraphrase.
    if short and action == "send_message" and operation == "send":
        recipient, target = params.get("recipient"), params.get("target_id")
        require(set(params) == {"recipient", "target_id"} and isinstance(target, int) and target > 0
                and isinstance(recipient, str) and re.fullmatch(r"[\w.@+-]+(?: [\w.@+-]+)*", recipient)
                and re.fullmatch(r"[\w.-]+", project), "missing or ambiguous message target")
        require(_normalize_verbatim(question) ==
                f"Отправить сообщение № {target} получателю {recipient} в проекте {project}?",
                "confirmed terms differ from request")
        basis = {"kind": "confirmed_terms"}
    require(basis, "no complete, unconditional owner decision for this action")
    kind = basis["kind"]
    if qualified:
        limitation = _strip_terminal_dot(ans).casefold()[len("да, только "):]
        if kind == "release":
            narrow = _release_decision("возобнови " + limitation + " в " + basis["project"])
            require(narrow and "all" not in narrow["operations"] and ("all" in basis["operations"]
                    or set(narrow["operations"]) <= set(basis["operations"])), "reply exceeds the question")
            basis = narrow
        elif kind == "bid":
            order = limitation.removeprefix("на один заказ ")
            require(order in basis["order_ids"], "reply names a different order")
            basis["order_ids"] = [order]
        else:
            require(False, "unresolved qualification")
    if len(sentences) > 1:
        # A separate command may be extracted only alongside other complete decisions
        # or a restriction actually recorded for this operation in the same transaction.
        for sentence in sentences:
            if sentence == _strip_terminal_dot(ans) or _owner_decision(sentence):
                continue
            require(operation in (companion_hold_ops or ()) or "all" in (companion_hold_ops or ()),
                    "unresolved context outside the selected decision")

    act, op = action.strip(), operation.strip()
    require(max_amount is None or op == "spend", "spending requires a separate monetary decision")
    if basis.get("project"):
        name = basis["project"]
        if kind != "window_close":
            basis["project"] = _project_aliases().get(name, name)
        require(basis["project"] == project.casefold(), "different project")
    if "project" in params:
        require(params["project"] == project.casefold(), "project differs in parameters")
    if kind == "release":
        require(act in ("lift_hold", "resume_project") and not op, "expected a hold release")
        ops = params.get("operations")
        require(isinstance(ops, list) and ops, "explicit release operations required")
        _validate_operations(",".join(ops), where=where)
        require("all" in basis["operations"] or set(ops) <= set(basis["operations"]), "release exceeds scope")
        require(params.keys() <= {"hold_id", "operations", "project"}, "unexpected release terms")
    elif kind in ("replace", "restore", "invalidate", "reclassify", "cancel_order", "cancel_order_items"):
        actions = {"replace": ("supersede_directive", "retire_policy"),
                   "restore": ("retract_relation", "restore_directive"),
                   "invalidate": ("invalidate_directive", "retire_policy"),
                   "reclassify": ("reclassify_record", "reclassify_directive")}
        require(act in actions.get(kind, (kind,)) and not op, "different record operation")
        require(project.casefold() == target_repo_root().name.casefold(), "record belongs to another project")
        require(params in ({"target_id": basis["target_id"]}, {"target_ids": [basis["target_id"]]}),
                "different record target")
    elif kind in ("window_launch", "window_close"):
        require(act == kind and op in ("", kind), "different window operation")
        require(params.get("window_op") == ("open" if kind == "window_launch" else "close"), "different window action")
        for field in ("model", "role", "effort", "window_name", "permission_mode", "remote_control"):
            if field in basis and not (field == "role" and kind == "window_close" and field not in params):
                actual = params.get(field, "")
                if field == "role" and not actual and not params.get("model"):
                    continue
                require(actual == basis[field], f"window {field} differs from decision")
        if kind == "window_launch":
            for field in ("effort", "cli"):
                require(params.get(field) == basis.get(field), f"window {field} differs from decision")
        if params.get("project_path"):
            require(Path(params["project_path"]).name.casefold() == project.casefold(), "different project directory")
        if kind == "window_close":
            require(params.keys() <= {"project", "project_path", "role", "model", "window_op", "window_name"},
                    "additional unapproved close target")
        else:
            require(params.keys() <= {"project", "project_path", "role", "model", "window_op", "effort",
                                      "permission_mode", "remote_control", "cli"}, "unknown window parameters")
    elif kind == "bid":
        require(op == "send" and act in ("send_bid", "send_proposal"), "different dispatch operation")
        require(project.casefold() == _action_project(act), "different bidding project")
        if not params and len(basis["order_ids"]) == 1:
            params["order_id"] = int(basis["order_ids"][0])
        require(set(params) == {"order_id"} and str(params["order_id"]) in basis["order_ids"],
                "order id or recipient not approved")
    elif kind == "application":
        require(op == "send" and act == "send_job_application" and project.casefold() == _action_project(act),
                "different application operation")
        params.setdefault("recipient", basis["recipient"])
        require(params == {"recipient": basis["recipient"]}, "different recipient")
    elif kind == "deploy":
        require(op == "deploy", "different deployment operation")
        if not basis["project"]:
            # A deployment environment alone verifies the source, never a project selection.
            return {"question_verified": verified, "decision_json": ""}
        require(act == "deploy", "different deployment action")
        if not params:
            params["environment"] = basis["environment"]
        require(params == {"environment": basis["environment"]}, "different deployment target")
    elif kind == "purchase":
        require(op == "spend" and act in ("buy_connects", "buy_upwork_connects"), "different purchase operation")
        require(project.casefold() == _action_project(act), "different purchase project")
        require(params == {"bundle": basis["bundle"]} and currency.strip().upper() == basis["currency"]
                and max_amount and 0 < max_amount <= basis["max_amount"], "different bundle, limit or currency")
    else:
        require(kind == "confirmed_terms", "unsupported action")

    return {"question_verified": verified, "decision_json": json.dumps(
        dict(terms, basis=basis), ensure_ascii=False, sort_keys=True, allow_nan=False)}


def _stored_decision(conn: sqlite3.Connection, aid: int, where: str) -> Dict[str, Any]:
    """Source verification alone (including a pre-v5 approval) never authorizes use."""
    if "decision_json" not in _table_columns(conn, "approvals"):
        die("approval center needs migration and decision verification", where=where, code=3)
    row = conn.execute(
        "SELECT decision_json, project, action, operation, params_json, max_amount, currency, valid_until "
        "FROM approvals WHERE id=?", (aid,),
    ).fetchone()
    if not row or not row[0]:
        die("missing independent owner decision; verify the original event", where=where, code=3)
    decision = json.loads(row[0])
    if not decision.get("basis") or any(decision.get(k) != value for k, value in zip(
        ("project", "action", "operation", "params", "max_amount", "currency", "valid_until"),
        (*row[1:4], json.loads(row[4]), *row[5:]),
    )):
        die("approval no longer matches the confirmed decision", where=where, code=3)
    return decision


def _stored_hold_projects() -> Set[str]:
    db_path = resolve_db_path()
    if not db_path.is_file():
        return set()
    try:
        conn = sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)
        try:
            projects = set()
            for table in ("approvals", "holds"):
                if _has_table(conn, table):
                    projects.update(
                        str(row[0]).strip().casefold()
                        for row in conn.execute(f"SELECT DISTINCT project FROM {table} WHERE project != ''")
                    )
            return projects
        finally:
            conn.close()
    except sqlite3.Error:
        return set()


def _resolve_project_aliases(text: str, aliases: Dict[str, str]) -> str:
    if not aliases:
        return text
    names = "|".join(re.escape(alias) for alias in sorted(aliases, key=len, reverse=True))
    return re.sub(r"(?<!\w)(" + names + r")(?!\w)", lambda match: aliases[match[1]], text)


def _full_stop_projects(text: str) -> Set[str]:
    return {
        name.casefold()
        for match in _FULL_PROJECT_STOP_RE.finditer(text)
        for name in (match.group("recipient_in"), match.group("recipient_to"))
        if name
    }


def _canonical_stop_projects(text: str, aliases: Dict[str, str]) -> Set[str]:
    return {
        canonical for canonical in set(aliases.values())
        if re.search(
            r"(?<!\w)" + re.escape(canonical) + r"(?!\w)\s+стоп(?=\s*(?:[.!;»]|$))", text
        )
    }


def _is_full_project_stop(text: str, aliases: Optional[Dict[str, str]] = None) -> bool:
    aliases = aliases if aliases is not None else _hold_project_aliases()
    text = _resolve_project_aliases(_normalize_verbatim(text).casefold(), aliases)
    return bool(_FULL_PROJECT_STOP_RE.search(text) or _canonical_stop_projects(text, aliases))


def _named_hold_projects(text: str, project: str, *, aliases: Optional[Dict[str, str]] = None) -> Set[str]:
    aliases = aliases if aliases is not None else _hold_project_aliases()
    text = _resolve_project_aliases(_normalize_verbatim(text).casefold(), aliases)
    known = {project.casefold(), *aliases.values(), *_stored_hold_projects()}
    identifier = r"([\w][\w.-]*)\b"
    # A project addressed in a reported stop may occur only in the dative.
    # Do not treat a mention elsewhere in the message as an addressee.
    named = _full_stop_projects(text) | _canonical_stop_projects(text, aliases)
    for name in re.findall(r"\b" + identifier, text):
        if name in known:
            named.add(name)
    # Also match a first mention. A time or delivery channel after a preposition
    # does not name a project ("в 22", "в Telegram").
    quoted = r"[«\"'`]?" + identifier + r"[»\"'`]?"
    references = re.findall(
        r"\b(проект(?:е|а|у)?|project|во?|для|по|останови(?:ть)?|не возобновляй)\s+" + quoted, text)
    references.extend(("", name) for name in re.findall(
        r"(?:^|[.!?]\s+)" + quoted + r"\s+(?:пока\s+)?(?:останови|не\b|ничего\s+не\b)", text))
    references.extend(("", name) for name in re.findall(
        r"\b" + quoted + r"\s+(?:пока\s+)?на пауз[уе]\b", text))
    for prefix, name in references:
        if prefix in ("в", "во", "для", "по", "") and (
            name.isdecimal() or name in ("telegram", "whatsapp", "slack", "gmail", "email", "upwork", "linkedin")
            or (prefix == "по" and name in ("connects", "api"))
        ):
            continue
        if name in known or re.fullmatch(r"[a-z0-9_][a-z0-9_.-]*", name):
            named.add(name)
    return named


def _validate_hold_project(text: str, project: str, *, where: str, full_message: str = "") -> None:
    # A stop can refer back to the project in the preceding instruction.
    # An explicit project in the stop itself takes precedence across projects.
    aliases = _hold_project_aliases()
    named = _named_hold_projects(text, project, aliases=aliases)
    if not named and full_message and full_message != text:
        named = _named_hold_projects(full_message, project, aliases=aliases)
    for name in named:
        if name != project.casefold():
            die("hold project differs from the project named by the owner", where=where, code=3)


def _validate_hold_expiry(text: str, until: Optional[int], *, where: str) -> None:
    if until is None:
        return
    if type(until) is not int or until <= now_utc() or until >= 2**63:
        die("a new hold must be active when recorded", where=where, code=3)
    # An estimated completion time cannot stand in for a balance check
    # or owner decision. Preserve explicit deadlines in the CLI date formats.
    normalized = _normalize_verbatim(text).casefold()
    if re.search(r"\bдо\s+(?:момента\s+)?(?:моего\s+)?(?:проверки|решения|пополнения)\b", normalized):
        die("a conditional hold cannot expire on a timer", where=where, code=3)
    deadline = re.search(r"\b(?:до|until)\s+(\d{4}-\d{2}-\d{2}|\d{9,})\b", normalized)
    if deadline:
        try:
            if parse_effective_from(deadline[1]) == until:
                return
        except argparse.ArgumentTypeError:
            pass
        die("hold deadline differs from the owner's stated deadline", where=where, code=3)
    die("unconfirmed expiration: omit the timer or provide the exact owner deadline", where=where, code=3)


def _validate_hold_origin(origin: Dict[str, Any], project: str, ops: Sequence[str],
                          until: Optional[int], *, where: str) -> None:
    if origin.get("origin_project") and origin["origin_project"].casefold() != project.casefold():
        die("hold project differs from its origin", where=where, code=3)
    if origin.get("origin_type") == "hold" and (
        set(origin["origin_operations"]) != set(ops) or origin["origin_valid_until"] != until
    ):
        die("hold operations or deadline differ from the source hold", where=where, code=3)


def _detect_unextracted_mixed_restriction(
    full_verbatim: str, validated_parts: Sequence[Dict[str, Any]]
) -> List[str]:
    """Detect restriction/prohibition clauses in a mixed owner message that were NOT
    captured in any temporary_hold part, whether or not the input grants permission."""
    holds = [(_normalize_verbatim(p["verbatim"]).casefold(), set(p["_ops"]))
             for p in validated_parts if p["category"] == "temporary_hold"]
    _, neg_clauses = _split_clauses_polarity(full_verbatim)
    uncovered: List[str] = []
    for clause in neg_clauses:
        # A balance/top-up checkpoint does not itself prohibit spending.
        restricted = re.sub(r"\bдо\s+(?:пополнения|проверки(?:\s+остатка)?)\s+connects\b", "", clause, flags=re.I)
        # A project identifier containing "search" is not a search restriction.
        restricted = re.sub(r"\b(?:во?|для|по|проекте)\s+[a-z0-9_]+(?:-[a-z0-9_]+)+\b", "", restricted, flags=re.I)
        # Only strip the object of "не отправляй", preserving "не готовь и не отправляй".
        restricted = re.sub(r"\b(не\s+(?:отправ|подава)\w*)\s+(?:уже\s+)?"
                            r"(?:подготовленн\w*\s+черновик\w*|подготовленн\w*|черновик\w*)\b",
                            r"\1", restricted, flags=re.I)
        ops = {"all"} if _is_full_project_stop(clause) else _extract_mentioned_operations(restricted)
        if not ops and not re.search(r"ничего\s+не|запрещаю|остановить\s+полностью|do\s+not\s+send|don['’]?t\s+send", clause, re.I):
            continue
        if not any(clause.casefold() in text and ("all" in scope or ops <= scope) for text, scope in holds):
            uncovered.append(clause)
    return uncovered


def _parse_tracked_items(
    raw_json: Optional[str],
    *,
    kind: str,
    existing_items: Optional[List[Dict[str, str]]] = None,
    where: str,
) -> List[Dict[str, str]]:
    """Parse and validate structured per-item tracking arrays (M8 + WF-17 Defect 7).
    Each obsolete entry MUST carry a unique 'id', non-pending 'reason', AND objective external
    closure evidence (either valid closure_type + evidence, or verifiable external closure fact)."""
    if raw_json is None:
        return list(existing_items or [])
    try:
        parsed = json.loads(raw_json)
    except Exception as exc:
        die(f"--{kind}-items must be valid JSON array: {exc}", where=where, code=2)
    if not isinstance(parsed, list):
        die(f"--{kind}-items must be a JSON array", where=where, code=2)
    out: List[Dict[str, str]] = []
    seen: Set[str] = set()
    for idx, entry in enumerate(parsed):
        closure_type = ""
        evidence = ""
        if kind == "done" and isinstance(entry, str):
            item_id = entry.strip()
            item_reason = "completed"
        elif isinstance(entry, dict):
            item_id = str(entry.get("id") or "").strip()
            item_reason = str(entry.get("reason") or entry.get("note") or "").strip()
            closure_type = str(entry.get("closure_type") or entry.get("reason_code") or "").strip().lower()
            evidence = str(entry.get("evidence") or entry.get("evidence_ref") or "").strip()
        else:
            die(f"--{kind}-items[{idx}] must be an object with 'id' and 'reason'", where=where, code=2)
        if not item_id:
            die(f"--{kind}-items[{idx}] requires a non-empty 'id'", where=where, code=2)
        low_id = item_id.casefold()
        if low_id in seen:
            die(f"duplicate item id '{item_id}' in --{kind}-items", where=where, code=2)
        seen.add(low_id)
        if kind in ("obsolete", "cancelled"):
            if not item_reason:
                die(f"--{kind}-items[{idx}] ('{item_id}') requires a non-empty 'reason'", where=where, code=2)
        if kind in ("done", "obsolete") and isinstance(entry, dict):
            # Keep explicit workflow state separate from "sent, awaiting a reply".
            status = re.sub(r"[-_\s]+", " ", str(entry.get("status") or "").strip().casefold())
            if status in {"pending", "in progress", "pending approval", "awaiting approval",
                          "awaiting confirmation", "waiting for approval", "blocked", "incomplete",
                          "not sent", "not submitted", "not done", "not completed", "unsent",
                          "failed", "error"} or (kind == "done" and status in {"cancelled", "canceled"}):
                die(f"an incomplete item status cannot count as {kind}", where=where, code=3)
        if kind == "done" and isinstance(entry, dict):
            details = " ".join(str(entry.get(k) or "") for k in ("reason", "note", "evidence", "evidence_ref", "status"))
            if re.search(r"\b(?:не\s+(?:отправлен\w*|подан\w*|выполнен\w*|завершен\w*|завершён\w*)|"
                         r"(?:жду|жд[её]м|ожида\w*)\s+(?:подтверждения|разрешения|согласования)|"
                         r"not\s+(?:sent|submitted|done|completed)|pending\s+approval)\b", details, re.I):
                die("item explicitly marked incomplete cannot count as done", where=where, code=3)
        if kind == "obsolete":
            combined = f"{item_reason} {evidence}".strip()
            if _PENDING_DISGUISED_AS_OBSOLETE_RE.search(combined):
                die(
                    f"invalid obsolete reason for item '{item_id}': '{item_reason}' describes waiting, "
                    "no-reply, or deferred retry rather than an objective external closure (keep open!)",
                    where=where,
                    code=3,
                )
            if closure_type and closure_type not in VALID_OBSOLETE_CLOSURE_TYPES:
                die("invalid closure_type", where=where, code=2)
            def plain_status(value: str) -> str:
                return _normalize_verbatim(re.sub(r"https?://\S+", "", value, flags=re.I)).casefold()
            reason, quote = plain_status(item_reason), plain_status(evidence)
            fact = _CLOSURE_FACTS[closure_type or "closed_by_external"]
            if (_OPEN_STATUS_RE.search(f"{reason} {quote}") or "?" in reason + quote
                    or not re.search(rf"\b(?:{fact})\b", quote or reason)
                    or (not quote and _strip_terminal_dot(reason) in
                        ("вакансия закрыта", "closed", "дубликат", "duplicate", "dup"))):
                die("an objective external status consistent with the closure is required", where=where, code=3)
        item_rec: Dict[str, str] = {"id": item_id, "reason": item_reason}
        if closure_type:
            item_rec["closure_type"] = closure_type
        if evidence:
            item_rec["evidence"] = evidence
        out.append(item_rec)
    return out


def _validate_tracked_item_sets(
    *,
    done_items: List[Dict[str, str]],
    obsolete_items: List[Dict[str, str]],
    cancelled_items: List[Dict[str, str]],
    where: str,
) -> None:
    buckets = [
        ("done", {x["id"].casefold() for x in done_items}),
        ("obsolete", {x["id"].casefold() for x in obsolete_items}),
        ("cancelled", {x["id"].casefold() for x in cancelled_items}),
    ]
    for i in range(len(buckets)):
        for j in range(i + 1, len(buckets)):
            overlap = buckets[i][1] & buckets[j][1]
            if overlap:
                die(
                    f"item id(s) {sorted(overlap)} appear in both {buckets[i][0]} and {buckets[j][0]} lists",
                    where=where,
                    code=2,
                )


def _object_live_and_timestamp(
    conn: sqlite3.Connection, obj_id: int
) -> Tuple[bool, int, int, str, List[str]]:
    """Return (is_live, effective_ts, created_ts, title, authoritative_texts) for an object."""
    row = conn.execute(
        "SELECT object_type, created_at FROM objects WHERE id = ?", (int(obj_id),)
    ).fetchone()
    if not row:
        return (False, 0, 0, "", [])
    otype, created_at = str(row[0]), int(row[1] or 0)
    now = now_utc()
    has_active_invalidation = (
        conn.execute(
            """
            SELECT 1 FROM relations
            WHERE target_object_id = ?
              AND relation IN ('supersedes', 'invalidates')
              AND status = 'active'
            LIMIT 1
            """,
            (int(obj_id),),
        ).fetchone()
        is not None
    )
    prov_verbatim = ""
    if _has_table(conn, "record_provenance"):
        prow = conn.execute(
            "SELECT verbatim_text FROM record_provenance WHERE object_id = ?",
            (int(obj_id),),
        ).fetchone()
        if prow and prow[0]:
            prov_verbatim = str(prow[0])

    if otype == "policy":
        r = conn.execute(
            "SELECT policy_name, policy_text, status, effective_from FROM policies WHERE object_id = ?",
            (int(obj_id),),
        ).fetchone()
        if not r:
            return (False, created_at, created_at, "", [])
        is_live = str(r[2]) in ("active", "locked") and not has_active_invalidation
        texts = [t for t in (prov_verbatim, str(r[1] or "")) if t]
        return (is_live, int(r[3] or created_at), created_at, str(r[0] or ""), texts)
    if otype == "claim":
        r = conn.execute(
            "SELECT claim_type, statement, status, recorded_at, valid_until FROM claims WHERE object_id = ?",
            (int(obj_id),),
        ).fetchone()
        if not r:
            return (False, created_at, created_at, "", [])
        not_expired = r[4] is None or int(r[4]) > now
        is_live = str(r[2]) == "active" and not_expired and not has_active_invalidation
        texts = [t for t in (prov_verbatim, str(r[1] or "")) if t]
        return (is_live, int(r[3] or created_at), created_at, str(r[1] or "")[:100], texts)
    if otype == "decision":
        r = conn.execute(
            "SELECT title, summary, decision_text, status, COALESCE(decided_at, created_at), valid_until "
            "FROM decisions WHERE object_id = ?",
            (int(obj_id),),
        ).fetchone()
        if not r:
            return (False, created_at, created_at, "", [])
        not_expired = r[5] is None or int(r[5]) > now
        is_live = str(r[3]) == "active" and not_expired and not has_active_invalidation
        texts = [str(x or "") for x in (r[0], r[1], r[2]) if x]
        return (is_live, int(r[4] or created_at), created_at, str(r[0] or ""), texts)
    if otype == "task":
        r = conn.execute(
            "SELECT title, summary, status, COALESCE(opened_at, created_at) FROM tasks WHERE object_id = ?",
            (int(obj_id),),
        ).fetchone()
        if not r:
            return (False, created_at, created_at, "", [])
        is_live = str(r[2]) in ("open", "in_progress", "blocked") and not has_active_invalidation
        texts = [t for t in (prov_verbatim, str(r[1] or "")) if t]
        return (is_live, int(r[3] or created_at), created_at, str(r[0] or ""), texts)
    return (not has_active_invalidation, created_at, created_at, "", [prov_verbatim] if prov_verbatim else [])


def _verify_record_in_conn(
    oconn: sqlite3.Connection,
    origin_label: str,
    origin_ref_raw: Any,
    expected_verbatim: str,
    *,
    expected_actor: str = "owner",
    expected_question: str = "",
    allow_legacy_claim: bool = False,
    require_active: bool = True,
    allow_lifted_hold: bool = False,
    min_timestamp: Optional[int] = None,
    strict_after_ts: Optional[int] = None,
    where: str = "verify-origin",
) -> Dict[str, Any]:
    """Strict read-only verification of a typed reference against a SQLite connection."""
    kind, num_id, canonical_ref = _parse_origin_ref(origin_ref_raw, where=where)
    expected_norm = _normalize_verbatim(expected_verbatim)
    if not expected_norm:
        die("origin verification failed: expected verbatim text is empty", where=where, code=3)
    now = now_utc()

    def _check_freshness(origin_ts: int) -> None:
        if strict_after_ts is not None and int(origin_ts) <= int(strict_after_ts):
            die(
                f"origin verification failed: {canonical_ref} (ts={origin_ts}) is not strictly newer "
                f"than target (ts={strict_after_ts})",
                where=where,
                code=3,
            )
        if min_timestamp is not None and int(origin_ts) < int(min_timestamp):
            die(
                f"origin verification failed: {canonical_ref} (ts={origin_ts}) is older than target (ts={min_timestamp})",
                where=where,
                code=3,
            )

    if kind == "hold":
        if not _has_table(oconn, "holds"):
            die(f"origin verification failed: holds table missing in {origin_label}", where=where, code=3)
        hcols = _table_columns(oconn, "holds")
        pl_expr = "partial_lifts_json" if "partial_lifts_json" in hcols else "'[]'"
        aid_expr = "lifted_by_approval_id" if "lifted_by_approval_id" in hcols else "NULL"

        def _release_event(approval_id: Optional[int]) -> int:
            if approval_id and "owner_event_at" in _table_columns(oconn, "approvals"):
                event = oconn.execute(
                    "SELECT owner_event_at FROM approvals WHERE id=? AND status='consumed' "
                    "AND verification_level='verified' AND action IN ('lift_hold','resume_project')",
                    (approval_id,),
                ).fetchone()
                if event and event[0]:
                    _check_freshness(int(event[0]))
                    return int(event[0])
            die("origin lift lacks a verified, consumed owner decision with event time", where=where, code=3)

        row = oconn.execute(
            f"SELECT project, operations_json, reason, verbatim_text, status, actor, valid_until, "
            f"started_at, {aid_expr}, lifted_verbatim, verification_level, {pl_expr} "
            "FROM holds WHERE id = ?",
            (num_id,),
        ).fetchone()
        if not row:
            die(f"origin verification failed: {canonical_ref} not found in {origin_label}", where=where, code=3)
        (
            h_proj, h_ops_json, _h_reason, h_verb, h_status, h_actor, h_until,
            h_started, h_approval_id, h_lifted_verb, h_vlevel, h_pl_json,
        ) = row
        eff_status = "expired" if (str(h_status) == "active" and h_until is not None and int(h_until) <= now) else str(h_status)
        if allow_lifted_hold and eff_status == "lifted":
            if expected_actor == "owner" and str(h_actor) != "owner":
                die(
                    f"origin verification failed: {canonical_ref} in {origin_label} has actor={h_actor}, not owner",
                    where=where,
                    code=3,
                )
            if not _verbatim_matches_source(expected_verbatim, [str(h_lifted_verb or "")]):
                die(
                    f"origin verification failed: claimed lift verbatim does not match lifted_verbatim of "
                    f"{canonical_ref} in {origin_label}",
                    where=where,
                    code=3,
                )
            origin_ts = _release_event(h_approval_id)
            return {
                "verified": True,
                "origin_db": origin_label,
                "origin_id": None,
                "origin_ref": canonical_ref,
                "origin_type": "hold_lifted",
                "release_approval_id": h_approval_id,
                "origin_actor": str(h_actor),
                "origin_status": "lifted",
                "origin_ts": origin_ts,
                "origin_project": str(h_proj or ""),
                "origin_operations": json.loads(h_ops_json or '["all"]'),
                "origin_verification_level": str(h_vlevel or "declared"),
                "origin_texts": [str(h_lifted_verb or "")],
            }
        if allow_lifted_hold and eff_status == "active":
            # Support verified partial lift recorded on origin hold
            try:
                plifts = json.loads(h_pl_json or "[]")
            except Exception:
                plifts = []
            for pl in reversed(plifts):
                if isinstance(pl, dict) and _verbatim_matches_source(expected_verbatim, [str(pl.get("verbatim") or "")]):
                    pl_ts = _release_event(pl.get("approval_id"))
                    return {
                        "verified": True,
                        "origin_db": origin_label,
                        "origin_id": None,
                        "origin_ref": canonical_ref,
                        "origin_type": "hold_partial_lift",
                        "release_approval_id": pl["approval_id"],
                        "origin_actor": str(h_actor),
                        "origin_status": "active",
                        "origin_ts": pl_ts,
                        "origin_project": str(h_proj or ""),
                        "origin_operations": list(pl.get("lifted_operations") or []),
                        "origin_verification_level": str(h_vlevel or "declared"),
                        "origin_texts": [str(pl.get("verbatim") or "")],
                    }
        if require_active and eff_status != "active":
            die(
                f"origin verification failed: {canonical_ref} in {origin_label} is not active (status={eff_status})",
                where=where,
                code=3,
            )
        if expected_actor == "owner" and str(h_actor) != "owner":
            die(
                f"origin verification failed: {canonical_ref} in {origin_label} has actor={h_actor}, not owner",
                where=where,
                code=3,
            )
        if not _verbatim_matches_source(expected_verbatim, [str(h_verb or "")]):
            die(
                f"origin verification failed: claimed verbatim does not match exact/complete owner text of "
                f"{canonical_ref} in {origin_label}",
                where=where,
                code=3,
            )
        origin_ts = int(h_started or 0)
        _check_freshness(origin_ts)
        return {
            "verified": True,
            "origin_db": origin_label,
            "origin_id": None,
            "origin_ref": canonical_ref,
            "origin_type": "hold",
            "origin_actor": str(h_actor),
            "origin_status": eff_status,
            "origin_ts": origin_ts,
            "origin_project": str(h_proj or ""),
            "origin_operations": json.loads(h_ops_json or '["all"]'),
            "origin_valid_until": h_until,
            "origin_verification_level": str(h_vlevel or "declared"),
            "origin_texts": [str(h_verb or "")],
        }

    if kind == "approval":
        if not _has_table(oconn, "approvals"):
            die(f"origin verification failed: approvals table missing in {origin_label}", where=where, code=3)
        cols = _table_columns(oconn, "approvals")
        op_expr = "operation" if "operation" in cols else "''"
        ev_expr = "owner_event_at" if "owner_event_at" in cols else "NULL"
        rdb_expr = "root_origin_db" if "root_origin_db" in cols else "''"
        rref_expr = "root_origin_ref" if "root_origin_ref" in cols else "''"
        odb_expr = "origin_db" if "origin_db" in cols else "''"
        oref_expr = "origin_ref" if "origin_ref" in cols else "''"
        qv_expr = "question_verified" if "question_verified" in cols else "0"
        mst_expr = "matched_source_text" if "matched_source_text" in cols else "''"
        sle_expr = "session_log_event" if "session_log_event" in cols else "''"
        rr_expr = "reconciliation_required" if "reconciliation_required" in cols else "0"
        row = oconn.execute(
            f"SELECT project, action, {op_expr}, params_json, question_text, owner_answer_verbatim, "
            f"max_amount, currency, valid_until, status, created_at, verification_level, "
            f"{ev_expr}, {rdb_expr}, {rref_expr}, {odb_expr}, {oref_expr}, {qv_expr}, {mst_expr}, {sle_expr}, {rr_expr}, consent_key "
            "FROM approvals WHERE id = ?",
            (num_id,),
        ).fetchone()
        if not row:
            die(f"origin verification failed: {canonical_ref} not found in {origin_label}", where=where, code=3)
        (
            a_proj, a_act, a_op, a_params_json, a_q, a_ans,
            a_max, a_cur, a_until, a_status, a_created, a_vlevel,
            a_event_at, a_rdb, a_rref, a_odb, a_oref, a_qv, a_mst, a_sle, a_rec_req, a_key,
        ) = row
        decision = _stored_decision(oconn, num_id, where) if a_vlevel == "verified" else None
        eff_status = (
            "expired"
            if (str(a_status) == "available" and a_until is not None and int(a_until) <= now)
            else str(a_status)
        )
        if int(a_rec_req or 0) != 0:
            die(
                f"origin verification failed: {canonical_ref} in {origin_label} has pending reconciliation; "
                "reconcile both DBs before reuse or forwarding",
                where=where,
                code=3,
            )
        if require_active and eff_status not in ("available", "reserved"):
            die(
                f"origin verification failed: {canonical_ref} in {origin_label} is not available/reserved (status={eff_status})",
                where=where,
                code=3,
            )
        if not _verbatim_matches_source(expected_verbatim, [str(a_ans or "")]):
            die(
                f"origin verification failed: claimed verbatim does not match {canonical_ref} in {origin_label}",
                where=where,
                code=3,
            )
        if expected_question and not _verbatim_matches_source(expected_question, [str(a_q or "")]):
            die(
                f"origin verification failed: claimed question does not match {canonical_ref} in {origin_label}",
                where=where,
                code=3,
            )
        # Authentic event timestamp takes strict precedence over registration created_at (Defect 1)
        if strict_after_ts is not None and a_event_at is None:
            die(
                f"origin verification failed: {canonical_ref} in {origin_label} lacks authentic owner_event_at timestamp",
                where=where,
                code=3,
            )
        origin_ts = int(a_event_at) if a_event_at is not None else int(a_created or 0)
        _check_freshness(origin_ts)
        return {
            "verified": True,
            "origin_db": origin_label,
            "origin_id": None,
            "origin_ref": canonical_ref,
            "origin_type": "approval",
            "origin_decision": decision,
            "origin_consent_key": a_key,
            "origin_actor": "owner",
            "origin_status": eff_status,
            "origin_ts": origin_ts,
            "origin_event_at": int(a_event_at) if a_event_at is not None else None,
            "origin_project": str(a_proj or ""),
            "origin_action": str(a_act or ""),
            "origin_operation": str(a_op or ""),
            "origin_max_amount": a_max,
            "origin_currency": str(a_cur or ""),
            "origin_valid_until": a_until,
            "origin_verification_level": str(a_vlevel or "declared"),
            "origin_params": _normalize_approval_params(str(a_act or ""), json.loads(a_params_json or "{}")),
            "origin_question": str(a_q or ""),
            "origin_answer": str(a_ans or ""),
            "origin_question_verified": bool(a_qv),
            "origin_matched_source_text": str(a_mst or ""),
            "origin_session_log_event": str(a_sle or ""),
            "upstream_origin_db": str(a_odb or ""),
            "upstream_origin_ref": str(a_oref or ""),
            "root_origin_db": str(a_rdb or ""),
            "root_origin_ref": str(a_rref or ""),
            "origin_texts": [str(a_q or ""), str(a_ans or "")],
        }

    if kind == "utterance":
        if not _has_table(oconn, "owner_utterances"):
            die(f"origin verification failed: owner_utterances table missing in {origin_label}", where=where, code=3)
        ucols = _table_columns(oconn, "owner_utterances")
        ev_expr = "owner_event_at" if "owner_event_at" in ucols else "NULL"
        row = oconn.execute(
            f"SELECT actor, full_verbatim, recorded_at, source_ref, verification_level, {ev_expr} "
            "FROM owner_utterances WHERE id = ?",
            (num_id,),
        ).fetchone()
        if not row:
            die(f"origin verification failed: {canonical_ref} not found in {origin_label}", where=where, code=3)
        u_actor, u_verb, u_ts, _u_ref, u_vlevel, u_ev_at = row
        if expected_actor == "owner" and str(u_actor) != "owner":
            die(f"origin verification failed: {canonical_ref} is not owner-authored", where=where, code=3)
        if not _verbatim_matches_source(expected_verbatim, [str(u_verb or "")], allow_sentence_split=True):
            die(
                f"origin verification failed: claimed verbatim does not match exact/complete sentence of "
                f"{canonical_ref} in {origin_label}",
                where=where,
                code=3,
            )
        origin_ts = int(u_ev_at) if u_ev_at is not None else int(u_ts or 0)
        _check_freshness(origin_ts)
        return {
            "verified": True,
            "origin_db": origin_label,
            "origin_id": None,
            "origin_ref": canonical_ref,
            "origin_type": "utterance",
            "origin_actor": str(u_actor),
            "origin_status": "active",
            "origin_ts": origin_ts,
            "origin_event_at": int(u_ev_at) if u_ev_at is not None else None,
            "origin_verification_level": str(u_vlevel or "declared"),
            "origin_texts": [str(u_verb or "")],
        }

    # kind == "object"
    row = oconn.execute(
        "SELECT object_type, created_at FROM objects WHERE id = ?", (num_id,)
    ).fetchone()
    if not row:
        die(
            f"origin verification failed: object #{num_id} does not exist in {origin_label}",
            where=where,
            code=3,
        )
    otype, obj_created_at = str(row[0]), int(row[1] or 0)
    is_live, eff_ts, created_ts, _title, _live_texts = _object_live_and_timestamp(oconn, num_id)
    if require_active and not is_live:
        die(
            f"origin verification failed: object #{num_id} ({otype}) in {origin_label} is not active/live",
            where=where,
            code=3,
        )

    prov_actor: Optional[str] = None
    prov_verbatim = ""
    prov_vlevel = "legacy"
    if _has_table(oconn, "record_provenance"):
        prow = oconn.execute(
            "SELECT actor, verbatim_text, verification_level FROM record_provenance WHERE object_id = ?",
            (num_id,),
        ).fetchone()
        if prow:
            prov_actor = str(prow[0])
            prov_verbatim = str(prow[1] or "")
            prov_vlevel = str(prow[2] or "declared")

    origin_texts: List[str] = []
    inferred_actor = "agent"
    origin_is_legacy_claim = False
    if otype == "policy":
        r = oconn.execute(
            "SELECT policy_text FROM policies WHERE object_id = ?", (num_id,)
        ).fetchone()
        if r and r[0]:
            origin_texts.append(str(r[0]))
        inferred_actor = "owner"
    elif otype == "claim":
        r = oconn.execute(
            "SELECT claim_type, statement FROM claims WHERE object_id = ?", (num_id,)
        ).fetchone()
        if r:
            ctype, stmt = str(r[0]), str(r[1] or "")
            if ctype == "rule":
                inferred_actor = "owner"
                origin_texts.append(stmt)
            elif prov_actor == "owner":
                inferred_actor = "owner"
                origin_texts.append(stmt)
            elif (
                allow_legacy_claim
                and prov_actor is None
                and _is_legacy_owner_quoted_claim(stmt)
            ):
                inferred_actor = "owner"
                origin_is_legacy_claim = True
                origin_texts.append(stmt)
            else:
                inferred_actor = "agent"
                origin_texts.append(stmt)
    elif otype == "task":
        r = oconn.execute(
            "SELECT summary FROM tasks WHERE object_id = ?", (num_id,)
        ).fetchone()
        if r and r[0]:
            origin_texts.append(str(r[0]))
        inferred_actor = prov_actor if prov_actor and prov_actor != "legacy" else "agent"
        if allow_legacy_claim and prov_actor is None and r and _is_legacy_owner_quoted_claim(str(r[0] or "")):
            inferred_actor = "owner"
            origin_is_legacy_claim = True
    elif otype == "decision":
        r = oconn.execute(
            "SELECT decision_text, summary FROM decisions WHERE object_id = ?", (num_id,)
        ).fetchone()
        dec_text = str(r[0] or "") if r else ""
        if allow_legacy_claim and prov_actor is None and _is_legacy_owner_quoted_claim(dec_text):
            inferred_actor = "owner"
            origin_is_legacy_claim = True
            origin_texts.append(dec_text)
        else:
            inferred_actor = "agent"
    else:
        inferred_actor = "agent"

    if prov_verbatim:
        origin_texts.insert(0, prov_verbatim)

    origin_actor = prov_actor if (prov_actor and prov_actor != "legacy") else inferred_actor
    if expected_actor == "owner" and ((otype == "decision" and not origin_is_legacy_claim) or origin_actor != "owner"):
        die(
            f"origin verification failed: origin #{num_id} in {origin_label} is "
            f"{otype} (actor={origin_actor}), not an owner record",
            where=where,
            code=3,
        )

    # M3: strict owner-only verbatim matching; agent commentary & partial self-corrected
    # sentences are NEVER accepted as verified owner words.
    if not _verbatim_matches_source(expected_verbatim, origin_texts, allow_sentence_split=False):
        die(
            f"origin verification failed: claimed verbatim text does not match exact/complete owner quote of "
            f"origin #{num_id} ({otype}) in {origin_label} "
            "(agent commentary and partial self-corrected excerpts are rejected)",
            where=where,
            code=3,
        )
    if expected_question and not _verbatim_matches_source(expected_question, origin_texts, allow_sentence_split=False):
        die(
            f"origin verification failed: claimed question does not match origin #{num_id} ({otype}) in {origin_label}",
            where=where,
            code=3,
        )
    origin_ts = max(eff_ts, created_ts, obj_created_at)
    _check_freshness(origin_ts)

    return {
        "verified": True,
        "origin_db": origin_label,
        "origin_id": num_id,
        "origin_ref": canonical_ref,
        "origin_type": otype,
        "origin_actor": origin_actor,
        "origin_status": "active" if is_live else "inactive",
        "origin_ts": origin_ts,
        "origin_is_legacy_claim": origin_is_legacy_claim,
        "origin_verification_level": prov_vlevel,
        "origin_texts": origin_texts,
    }


def _verify_origin_record(
    origin_db: str,
    origin_ref_raw: Any,
    expected_verbatim: str,
    *,
    expected_actor: str = "owner",
    expected_question: str = "",
    allow_legacy_claim: bool = False,
    require_active: bool = True,
    allow_lifted_hold: bool = False,
    min_timestamp: Optional[int] = None,
    strict_after_ts: Optional[int] = None,
    where: str = "verify-origin",
) -> Dict[str, Any]:
    """Read-only verification of a forwarded record against its claimed origin DB.
    Refuses self-verification against the current local DB (Owner Condition #5)."""
    if not origin_db or origin_ref_raw is None or not str(origin_ref_raw).strip():
        die("--verify-origin requires both --origin-db and --origin-id", where=where, code=2)
    origin_path = Path(origin_db).expanduser().resolve()
    if not origin_path.is_file():
        die(f"origin verification failed: origin DB not found at {origin_path}", where=where, code=3)
    try:
        local_path = resolve_db_path().resolve()
        if _same_file(origin_path, local_path):
            die(
                "origin verification failed: --origin-db cannot be the same database as the local DB "
                "(use --verify-session-log to verify local owner utterances)",
                where=where,
                code=3,
            )
    except SystemExit:
        raise
    except Exception:
        pass

    uri = f"file:{origin_path}?mode=ro"
    try:
        oconn = sqlite3.connect(uri, uri=True, timeout=5.0)
    except sqlite3.Error as exc:
        die(f"origin verification failed: cannot open origin DB read-only: {exc}", where=where, code=3)
    try:
        return _verify_record_in_conn(
            oconn,
            str(origin_path),
            origin_ref_raw,
            expected_verbatim,
            expected_actor=expected_actor,
            expected_question=expected_question,
            allow_legacy_claim=allow_legacy_claim,
            require_active=require_active,
            allow_lifted_hold=allow_lifted_hold,
            min_timestamp=min_timestamp,
            strict_after_ts=strict_after_ts,
            where=where,
        )
    finally:
        oconn.close()


def _verify_origin_approval_chain(
    origin_db: str,
    origin_ref_raw: Any,
    *,
    expected_answer: str,
    expected_question: str,
    where: str = "create-approval",
) -> Tuple[Dict[str, Any], List[Tuple[str, int]], str, str]:
    """Walk a forwarded approval chain (A -> B -> C) read-only up to the root authoritative center.
    Fails CLOSED if any hop or the root center is unavailable, unverified, non-approval,
    cyclic, or inconsistent (WF-17 Defect 2)."""
    first = _verify_origin_record(
        origin_db,
        origin_ref_raw,
        expected_answer,
        expected_actor="owner",
        expected_question=expected_question,
        require_active=True,
        where=where,
    )
    if first["origin_type"] != "approval":
        die(
            f"authority violation: forwarded one-off approval must reference a concrete verified "
            f"'approval:N' in origin DB (got {first['origin_ref']} of type '{first['origin_type']}'; "
            "an utterance proves provenance only and cannot bypass center approval controls)",
            where=where,
            code=3,
        )
    if first.get("origin_verification_level") != "verified":
        die(
            f"authority violation: origin {first['origin_ref']} is not verified "
            f"(verification_level={first.get('origin_verification_level')}); verify it against "
            "the owner session log in origin DB before forwarding",
            where=where,
            code=3,
        )
    _, first_num, first_ref = _parse_origin_ref(first["origin_ref"], where=where)
    hops: List[Tuple[str, int]] = [(first["origin_db"], first_num)]
    visited: Set[Tuple[str, str]] = {(first["origin_db"], first_ref)}
    cur = first
    root_db = first["origin_db"]
    root_ref = first_ref

    for _depth in range(8):
        up_db = _canonical_origin_db(cur.get("upstream_origin_db") or "")
        up_ref = str(cur.get("upstream_origin_ref") or "").strip()
        if not (up_db and up_ref.lower().startswith("approval:")):
            break
        if up_db == cur["origin_db"]:
            break
        if (up_db, up_ref) in visited:
            die(f"origin verification failed: cyclic approval forwarding chain at {up_db} {up_ref}", where=where, code=3)
        visited.add((up_db, up_ref))
        nxt = _verify_origin_record(
            up_db,
            up_ref,
            expected_answer,
            expected_actor="owner",
            expected_question=expected_question,
            require_active=True,
            where=where,
        )
        if nxt["origin_type"] != "approval" or nxt.get("origin_verification_level") != "verified":
            die(
                f"authority violation: upstream center {up_ref} in {up_db} is not a verified approval",
                where=where,
                code=3,
            )
        if nxt["origin_status"] != "available":
            die(
                f"upstream center approval {up_ref} in {up_db} is not available (status={nxt['origin_status']})",
                where=where,
                code=3,
            )
        for fld in ("origin_action", "origin_operation", "origin_project", "origin_params", "origin_max_amount",
                    "origin_currency", "origin_session_log_event", "origin_consent_key"):
            if nxt.get(fld) != first.get(fld):
                die(
                    f"authority violation: forwarded approval chain mismatch on {fld} between {first['origin_db']} and {up_db}",
                    where=where,
                    code=3,
                )
        _, nxt_num, nxt_ref = _parse_origin_ref(nxt["origin_ref"], where=where)
        hops.append((nxt["origin_db"], nxt_num))
        root_db = nxt["origin_db"]
        root_ref = nxt_ref
        cur = nxt
    else:
        die("origin verification failed: approval forwarding chain exceeds maximum depth (8)", where=where, code=3)

    return first, hops, root_db, root_ref


def _verify_utterance_binding(
    conn: sqlite3.Connection,
    utterance_id: int,
    expected_verbatim: str,
    *,
    where: str,
) -> Dict[str, Any]:
    if not _has_table(conn, "owner_utterances"):
        die("owner_utterances table missing; run `memgraph migrate` first", where=where, code=2)
    ucols = _table_columns(conn, "owner_utterances")
    sl_expr = "session_log_ref" if "session_log_ref" in ucols else "''"
    ev_id_expr = "session_log_event" if "session_log_event" in ucols else "''"
    ev_at_expr = "owner_event_at" if "owner_event_at" in ucols else "NULL"
    row = conn.execute(
        f"SELECT actor, full_verbatim, source_ref, recorded_at, verification_level, {sl_expr}, {ev_id_expr}, {ev_at_expr}, question_hash "
        "FROM owner_utterances WHERE id = ?",
        (int(utterance_id),),
    ).fetchone()
    if not row:
        die(f"utterance:{utterance_id} not found", where=where, code=2)
    if str(row[0]) != "owner":
        die(f"utterance:{utterance_id} is not owner-authored", where=where, code=3)
    if not _verbatim_matches_source(expected_verbatim, [str(row[1] or "")], allow_sentence_split=True):
        die(
            f"authority violation: part verbatim does not match an exact complete sentence/quote "
            f"of utterance:{utterance_id}",
            where=where,
            code=3,
        )
    return {
        "utterance_id": int(utterance_id),
        "full_verbatim": str(row[1] or ""),
        "source_ref": str(row[2] or ""),
        "recorded_at": int(row[3] or 0),
        "verification_level": str(row[4] or "declared"),
        "session_log_ref": str(row[5] or ""),
        "session_log_event": str(row[6] or ""),
        "owner_event_at": int(row[7]) if row[7] is not None else None,
        "question_hash": str(row[8] or ""),
    }


def _validate_standing_rule_write(
    *,
    actor: Optional[str],
    stored_text: str,
    verbatim_arg: str,
    permanence_reason: str,
    source_ref: str,
    origin_db: str,
    origin_ref_raw: Any,
    verify_origin: bool,
    verify_session_log: str = "",
    allow_legacy_claim: bool = False,
    utterance_id: Optional[int] = None,
    conn_for_utterance: Optional[sqlite3.Connection] = None,
    where: str,
) -> Dict[str, Any]:
    """Unified mandatory validator for ALL standing-rule creation paths
    (write-policy, write-claim --type rule, record-order --category standing_rule/mixed)."""
    if (actor or "").strip() != "owner":
        die(
            f"authority violation: standing owner directives require explicit --actor owner "
            f"(got {actor!r}; authorship is never assigned to owner automatically)",
            where=where,
            code=3,
        )
    clean_text = (stored_text or "").strip()
    if not clean_text:
        die("standing rule text cannot be empty", where=where, code=2)
    clean_reason = (permanence_reason or "").strip()
    if not clean_reason:
        die(
            "standing rule requires non-empty --permanence-reason explaining why this is a "
            "permanent rule rather than an operational order",
            where=where,
            code=2,
        )
    clean_source_ref = (source_ref or "").strip()
    if not clean_source_ref:
        die("standing rule requires non-empty --source-ref (or --source-file)", where=where, code=2)
    clean_verbatim = (verbatim_arg or "").strip()
    if clean_verbatim and _normalize_verbatim(clean_verbatim) != _normalize_verbatim(clean_text):
        die(
            "authority violation: standing rule text must match --verbatim exactly; "
            "cannot attach verified owner quote to a different rule text",
            where=where,
            code=3,
        )
    effective_verbatim = clean_text

    verification_level = "declared"
    verified_at: Optional[int] = None
    session_log_ref = ""
    if utterance_id is not None and conn_for_utterance is not None:
        uinfo = _verify_utterance_binding(conn_for_utterance, int(utterance_id), effective_verbatim, where=where)
        if uinfo.get("verification_level") == "verified":
            verification_level = "verified"
            verified_at = now_utc()
            session_log_ref = uinfo.get("session_log_ref", "")

    norm_origin_db = _canonical_origin_db(origin_db)
    origin_id_int: Optional[int] = None
    origin_ref_canon = ""
    if origin_ref_raw is not None and str(origin_ref_raw).strip():
        okind, onum, origin_ref_canon = _parse_origin_ref(origin_ref_raw, where=where)
        origin_id_int = onum if okind == "object" else None
    if verify_origin:
        ver = _verify_origin_record(
            origin_db,
            origin_ref_raw,
            effective_verbatim,
            expected_actor="owner",
            allow_legacy_claim=allow_legacy_claim,
            require_active=True,
            where=where,
        )
        # Never upgrade a 'declared' origin record to 'verified' without new owner verification (Defect 2)
        orig_vl = str(ver.get("origin_verification_level") or "declared")
        if orig_vl == "declared":
            verification_level = "declared"
            verified_at = None
        else:
            verification_level = "verified"
            verified_at = now_utc()
        norm_origin_db = ver["origin_db"]
        origin_id_int = ver["origin_id"]
        origin_ref_canon = ver["origin_ref"]
    elif (verify_session_log or "").strip():
        sver = _verify_session_log(
            verify_session_log,
            effective_verbatim,
            allow_sentence_split=(utterance_id is not None),
            where=where,
        )
        verification_level = "verified"
        verified_at = now_utc()
        session_log_ref = sver["session_log_ref"]

    return {
        "actor": "owner",
        "verbatim": effective_verbatim,
        "permanence_reason": clean_reason,
        "source_ref": clean_source_ref,
        "origin_db": norm_origin_db,
        "origin_id": origin_id_int,
        "origin_ref": origin_ref_canon,
        "session_log_ref": session_log_ref,
        "verification_level": verification_level,
        "verified_at": verified_at,
    }


def _object_authority_info(conn: sqlite3.Connection, obj_id: int) -> Tuple[str, str, str]:
    """Return (object_type, sub_type, effective_actor) for an object."""
    row = conn.execute("SELECT object_type FROM objects WHERE id = ?", (int(obj_id),)).fetchone()
    if not row:
        return ("missing", "", "unknown")
    otype = str(row[0])
    sub_type = ""
    default_actor = "agent"
    if otype == "policy":
        default_actor = "owner"
    elif otype == "claim":
        crow = conn.execute("SELECT claim_type FROM claims WHERE object_id = ?", (int(obj_id),)).fetchone()
        sub_type = str(crow[0]) if crow else ""
        default_actor = "owner" if sub_type == "rule" else "agent"
    elif otype == "task":
        default_actor = "agent"
    elif otype == "decision":
        default_actor = "agent"

    actor = default_actor
    if _has_table(conn, "record_provenance"):
        prow = conn.execute(
            "SELECT actor FROM record_provenance WHERE object_id = ?", (int(obj_id),)
        ).fetchone()
        if prow and str(prow[0]) != "legacy":
            actor = str(prow[0])
    return (otype, sub_type, actor)


def _is_owner_authority_target(conn: sqlite3.Connection, obj_id: int) -> bool:
    otype, sub_type, actor = _object_authority_info(conn, obj_id)
    if otype == "policy":
        return True
    if otype == "claim" and sub_type == "rule":
        return True
    if actor == "owner":
        return True
    return False


def _can_supersede_owner_target(conn: sqlite3.Connection, source_id: int) -> bool:
    otype, sub_type, actor = _object_authority_info(conn, source_id)
    if otype == "policy":
        return actor == "owner"
    if otype == "claim" and sub_type == "rule":
        return actor == "owner"
    return False


def _active_holds(
    conn: sqlite3.Connection,
    *,
    operation: Optional[str] = None,
    project: Optional[str] = None,
    include_all: bool = False,
) -> List[Dict[str, Any]]:
    if not _has_table(conn, "holds"):
        return []
    now = now_utc()
    cols = _table_columns(conn, "holds")
    origin_ref_expr = "origin_ref" if "origin_ref" in cols else "''"
    utt_expr = "utterance_id" if "utterance_id" in cols else "NULL"
    sl_expr = "session_log_ref" if "session_log_ref" in cols else "''"
    pl_expr = "partial_lifts_json" if "partial_lifts_json" in cols else "'[]'"
    rows = conn.execute(
        f"""
        SELECT id, source_object_id, project, operations_json, reason, verbatim_text,
               release_condition, valid_until, status, actor, source_ref,
               origin_db, origin_id, {origin_ref_expr}, {utt_expr}, {sl_expr},
               verification_level, verified_at,
               started_at, lifted_at, lifted_reason, lifted_verbatim, lifted_source_ref, {pl_expr}
        FROM holds
        ORDER BY started_at DESC, id DESC
        """
    ).fetchall()
    result: List[Dict[str, Any]] = []
    op_want = (operation or "").strip().lower()
    proj_want = (project or "").strip().lower()
    for r in rows:
        ops = json.loads(r[3] or '["all"]')
        status = str(r[8])
        valid_until = r[7]
        effective_status = "expired" if (status == "active" and valid_until is not None and int(valid_until) <= now) else status
        if not include_all and effective_status != "active":
            continue
        if proj_want and str(r[2] or "").strip().lower() not in ("", proj_want):
            continue
        ops_lower = [str(x).strip().lower() for x in ops]
        if op_want and op_want != "all":
            if "all" not in ops_lower and op_want not in ops_lower:
                continue
        result.append(
            {
                "hold_id": int(r[0]),
                "source_object_id": r[1],
                "project": str(r[2] or ""),
                "operations": ops,
                "reason": str(r[4]),
                "verbatim_text": str(r[5]),
                "release_condition": str(r[6]),
                "valid_until": valid_until,
                "status": effective_status,
                "actor": str(r[9]),
                "source_ref": str(r[10] or ""),
                "origin_db": str(r[11] or ""),
                "origin_id": r[12],
                "origin_ref": str(r[13] or (f"object:{r[12]}" if r[12] is not None else "")),
                "utterance_id": r[14],
                "session_log_ref": str(r[15] or ""),
                "verification_level": str(r[16] or "declared"),
                "verified_at": r[17],
                "started_at": int(r[18]),
                "lifted_at": r[19],
                "lifted_reason": str(r[20] or ""),
                "lifted_verbatim": str(r[21] or ""),
                "lifted_source_ref": str(r[22] or ""),
                "partial_lifts": json.loads(r[23] or "[]"),
            }
        )
    return result


def _open_orders(
    conn: sqlite3.Connection,
    *,
    include_closed: bool = False,
    task_object_id: Optional[int] = None,
) -> List[Dict[str, Any]]:
    has_meta = _has_table(conn, "task_meta")
    has_links = _has_table(conn, "task_workflow_links")
    has_prov = _has_table(conn, "record_provenance")
    tm_cols = _table_columns(conn, "task_meta") if has_meta else set()
    prov_cols = _table_columns(conn, "record_provenance") if has_prov else set()
    where = []
    params: List[Any] = []
    if task_object_id is not None:
        where.append("t.object_id = ?")
        params.append(int(task_object_id))
    elif not include_closed:
        where.append("t.status IN ('open', 'in_progress', 'blocked')")
    where_sql = ("WHERE " + " AND ".join(where)) if where else ""
    if has_meta:
        canc_expr = "COALESCE(m.items_cancelled, 0)" if "items_cancelled" in tm_cols else "0"
        obs_r_expr = "COALESCE(m.obsolete_reason, '')" if "obsolete_reason" in tm_cols else "''"
        canc_r_expr = "COALESCE(m.cancelled_reason, '')" if "cancelled_reason" in tm_cols else "''"
        done_i_expr = "COALESCE(m.done_items_json, '[]')" if "done_items_json" in tm_cols else "'[]'"
        obs_i_expr = "COALESCE(m.obsolete_items_json, '[]')" if "obsolete_items_json" in tm_cols else "'[]'"
        canc_i_expr = "COALESCE(m.cancelled_items_json, '[]')" if "cancelled_items_json" in tm_cols else "'[]'"
        sql = f"""
            SELECT t.object_id, t.title, t.summary, t.status, t.priority,
                   t.opened_at, t.closed_at, t.due_at,
                   COALESCE(m.kind, 'operational_order'),
                   COALESCE(m.executor, ''),
                   COALESCE(m.scope, ''),
                   COALESCE(m.expected_outcome, ''),
                   COALESCE(m.outcome_summary, ''),
                   m.items_total,
                   COALESCE(m.items_done, 0),
                   COALESCE(m.items_obsolete, 0),
                   {canc_expr},
                   {obs_r_expr},
                   {canc_r_expr},
                   COALESCE(m.closed_reason, ''),
                   COALESCE(m.closed_by, ''),
                   {done_i_expr},
                   {obs_i_expr},
                   {canc_i_expr}
            FROM tasks t
            LEFT JOIN task_meta m ON m.task_object_id = t.object_id
            {where_sql}
            ORDER BY CASE t.priority WHEN 'critical' THEN 0 WHEN 'high' THEN 1 WHEN 'normal' THEN 2 ELSE 3 END,
                     COALESCE(t.opened_at, t.created_at) DESC, t.id DESC
        """
    else:
        sql = f"""
            SELECT t.object_id, t.title, t.summary, t.status, t.priority,
                   t.opened_at, t.closed_at, t.due_at,
                   'operational_order', '', '', '', '', NULL, 0, 0, 0, '', '', '', '', '[]', '[]', '[]'
            FROM tasks t
            {where_sql}
            ORDER BY COALESCE(t.opened_at, t.created_at) DESC, t.id DESC
        """
    rows = conn.execute(sql, params).fetchall()
    orders: List[Dict[str, Any]] = []
    for r in rows:
        oid = int(r[0])
        items_total = r[13]
        items_done = int(r[14] or 0)
        items_obsolete = int(r[15] or 0)
        items_cancelled = int(r[16] or 0)
        items_remaining = (
            max(0, int(items_total) - items_done - items_obsolete - items_cancelled)
            if items_total is not None
            else None
        )
        linked_wfs: List[str] = []
        if has_links:
            linked_wfs = [
                str(w[0])
                for w in conn.execute(
                    """
                    SELECT wt.wf_id
                    FROM task_workflow_links twl
                    JOIN workflow_tasks wt ON wt.id = twl.workflow_task_id
                    WHERE twl.task_object_id = ?
                    ORDER BY wt.sequence_no ASC
                    """,
                    (oid,),
                ).fetchall()
            ]
        prov: Optional[Dict[str, Any]] = None
        if has_prov:
            oref_expr = "origin_ref" if "origin_ref" in prov_cols else "''"
            utt_expr = "utterance_id" if "utterance_id" in prov_cols else "NULL"
            prow = conn.execute(
                f"SELECT actor, source_ref, verbatim_text, delivered_by, origin_db, origin_id, {oref_expr}, {utt_expr}, verification_level "
                "FROM record_provenance WHERE object_id = ?",
                (oid,),
            ).fetchone()
            if prow:
                prov = {
                    "actor": str(prow[0]),
                    "source_ref": str(prow[1] or ""),
                    "verbatim_text": str(prow[2] or ""),
                    "delivered_by": str(prow[3] or ""),
                    "origin_db": str(prow[4] or ""),
                    "origin_id": prow[5],
                    "origin_ref": str(prow[6] or (f"object:{prow[5]}" if prow[5] is not None else "")),
                    "utterance_id": prow[7],
                    "verification_level": str(prow[8] or "declared"),
                }
        orders.append(
            {
                "object_id": oid,
                "title": str(r[1]),
                "summary": str(r[2] or ""),
                "status": str(r[3]),
                "priority": str(r[4]),
                "opened_at": r[5],
                "closed_at": r[6],
                "due_at": r[7],
                "kind": str(r[8]),
                "executor": str(r[9]),
                "scope": str(r[10]),
                "expected_outcome": str(r[11]),
                "outcome_summary": str(r[12]),
                "items_total": items_total,
                "items_done": items_done,
                "items_obsolete": items_obsolete,
                "items_cancelled": items_cancelled,
                "items_remaining": items_remaining,
                "done_items": json.loads(r[21] or "[]"),
                "obsolete_items": json.loads(r[22] or "[]"),
                "cancelled_items": json.loads(r[23] or "[]"),
                "obsolete_reason": str(r[17]),
                "cancelled_reason": str(r[18]),
                "closed_reason": str(r[19]),
                "closed_by": str(r[20]),
                "linked_wfs": linked_wfs,
                "provenance": prov,
            }
        )
    return orders


def _active_approvals(
    conn: sqlite3.Connection, *, include_all: bool = False
) -> List[Dict[str, Any]]:
    if not _has_table(conn, "approvals"):
        return []
    now = now_utc()
    cols = _table_columns(conn, "approvals")
    op_expr = "operation" if "operation" in cols else "''"
    oref_expr = "origin_ref" if "origin_ref" in cols else "''"
    rdb_expr = "root_origin_db" if "root_origin_db" in cols else "''"
    rref_expr = "root_origin_ref" if "root_origin_ref" in cols else "''"
    utt_expr = "utterance_id" if "utterance_id" in cols else "NULL"
    ck_expr = "consent_key" if "consent_key" in cols else "''"
    sl_expr = "session_log_ref" if "session_log_ref" in cols else "''"
    sle_expr = "session_log_event" if "session_log_event" in cols else "''"
    ev_expr = "owner_event_at" if "owner_event_at" in cols else "NULL"
    qv_expr = "question_verified" if "question_verified" in cols else "0"
    ec_at_expr = "execution_claimed_at" if "execution_claimed_at" in cols else "NULL"
    ec_by_expr = "execution_claimed_by" if "execution_claimed_by" in cols else "''"
    rr_expr = "reconciliation_required" if "reconciliation_required" in cols else "0"
    rn_expr = "reconciliation_note" if "reconciliation_note" in cols else "''"
    bound_expr = "decision_json != ''" if "decision_json" in cols else "0"
    rows = conn.execute(
        f"""
        SELECT id, source_object_id, project, action, {op_expr}, params_json, question_text,
               owner_answer_verbatim, source_ref, origin_db, origin_id, {oref_expr}, {utt_expr},
               verification_level, verified_at, max_amount, currency, valid_until,
               status, reserved_by, reserved_at, resolved_at, resolution_note, created_at,
               {ck_expr}, {sl_expr}, {ec_at_expr}, {ec_by_expr},
               {rdb_expr}, {rref_expr}, {sle_expr}, {ev_expr}, {qv_expr}, {rr_expr}, {rn_expr}, {bound_expr}
        FROM approvals
        ORDER BY created_at DESC, id DESC
        """
    ).fetchall()
    out: List[Dict[str, Any]] = []
    for r in rows:
        status = str(r[18])
        valid_until = r[17]
        rec_req = bool(r[33])
        eff_status = (
            "expired"
            if status == "available" and valid_until is not None and int(valid_until) <= now
            else status
        )
        if not include_all and not rec_req and eff_status not in ("available", "reserved", "unknown"):
            continue
        out.append(
            {
                "approval_id": int(r[0]),
                "source_object_id": r[1],
                "project": str(r[2] or ""),
                "action": str(r[3]),
                "operation": str(r[4] or ""),
                "params": json.loads(r[5] or "{}"),
                "question_text": str(r[6]),
                "owner_answer_verbatim": str(r[7]),
                "source_ref": str(r[8] or ""),
                "origin_db": str(r[9] or ""),
                "origin_id": r[10],
                "origin_ref": str(r[11] or (f"object:{r[10]}" if r[10] is not None else "")),
                "root_origin_db": str(r[28] or ""),
                "root_origin_ref": str(r[29] or ""),
                "utterance_id": r[12],
                "verification_level": str(r[13] or "declared"),
                "verified_at": r[14],
                "owner_event_at": r[31],
                "question_verified": bool(r[32]),
                "max_amount": r[15],
                "currency": str(r[16] or ""),
                "valid_until": valid_until,
                "status": eff_status,
                "reserved_by": str(r[19] or ""),
                "reserved_at": r[20],
                "resolved_at": r[21],
                "resolution_note": str(r[22] or ""),
                "created_at": int(r[23]),
                "consent_key": str(r[24] or ""),
                "session_log_ref": str(r[25] or ""),
                "session_log_event": str(r[30] or ""),
                "execution_claimed_at": r[26],
                "execution_claimed_by": str(r[27] or ""),
                "reconciliation_required": rec_req,
                "reconciliation_note": str(r[34] or ""),
                "decision_bound": bool(r[35]),
            }
        )
    return out


# ---------------------------------------------------------------------------
# Relations helper


def add_relation(
    conn: sqlite3.Connection,
    source_id: int,
    relation: str,
    target_id: int,
    *,
    evidence_chunk_id: Optional[int] = None,
    confidence: float = 1.0,
    allow_owner_override: bool = False,
    auth_verified: bool = False,
) -> None:
    if relation in ("supersedes", "invalidates") and not allow_owner_override:
        if _is_owner_authority_target(conn, target_id):
            if not _can_supersede_owner_target(conn, source_id):
                src_type, src_sub, src_actor = _object_authority_info(conn, source_id)
                tgt_type, tgt_sub, tgt_actor = _object_authority_info(conn, target_id)
                src_label = f"{src_type}:{src_sub}" if src_sub else src_type
                tgt_label = f"{tgt_type}:{tgt_sub}" if tgt_sub else tgt_type
                die(
                    f"authority violation: #{source_id} ({src_label}, actor={src_actor}) cannot "
                    f"{relation} owner-authority record #{target_id} ({tgt_label}, actor={tgt_actor}); "
                    "only a newer active owner policy/rule or authorized reclassify-record may replace an owner directive",
                    where="authority",
                    code=3,
                )
            src_live, src_eff, src_created, _src_title, _src_texts = _object_live_and_timestamp(conn, source_id)
            _tgt_live, tgt_eff, tgt_created, tgt_title, _tgt_texts = _object_live_and_timestamp(conn, target_id)
            if not src_live:
                die(
                    f"authority violation: inactive/superseded/retired record #{source_id} cannot "
                    f"{relation} owner-authority record #{target_id}",
                    where="authority",
                    code=3,
                )
            if (
                src_eff < tgt_eff
                or src_created < tgt_created
                or (src_eff == tgt_eff and src_created == tgt_created and int(source_id) <= int(target_id))
            ):
                die(
                    f"authority violation: older record #{source_id} (effective={src_eff}, created={src_created}) "
                    f"cannot {relation} newer owner-authority record #{target_id} "
                    f"(effective={tgt_eff}, created={tgt_created})",
                    where="authority",
                    code=3,
                )
            # A historical retires_policy_id is evidence of a previous change,
            # never a reusable authorization to apply or reactivate an edge.
            if not auth_verified:
                die("changing an owner directive requires a fresh scoped approval", where="authority", code=3)
            if not _has_table(conn, "record_provenance") or not conn.execute(
                "SELECT 1 FROM record_provenance WHERE object_id=? AND actor='owner' "
                "AND verification_level='verified'", (source_id,),
            ).fetchone():
                die("new rule requires its own verified source", where="authority", code=3)
    ts = now_utc()
    changed = conn.execute(
        """
        INSERT INTO relations
            (source_object_id, relation, target_object_id, confidence,
             evidence_chunk_id, status, created_at)
        VALUES (?,?,?,?,?,'active',?)
        ON CONFLICT(source_object_id, relation, target_object_id) DO UPDATE
            SET status='active', retracted_at=NULL, confidence=excluded.confidence,
                evidence_chunk_id=excluded.evidence_chunk_id
            WHERE relations.status='retracted'
        """,
        (source_id, relation, target_id, confidence, evidence_chunk_id, ts),
    )
    if auth_verified and changed.rowcount != 1:
        die("owner relation is already active", where="authority", code=3)


# ---------------------------------------------------------------------------
# Generated views — re-render + re-materialize from source_query.
#
# `generated_views` rows are materialized snapshots ("current_state",
# "project_overview", ...). After the original migration nobody keeps them in
# sync with the typed tables, so the bottom of session-context can disagree
# with the top. These helpers re-execute each row's source_query, render the
# body deterministically (same shape as the migration produced, so idempotent
# re-runs report 0 refreshed), and re-materialize index_docs/FTS/vector when
# the body changes.


def _stringify_generated_view_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


def _escape_generated_view_cell(value: Any) -> str:
    return _stringify_generated_view_value(value).replace("|", "\\|").replace("\n", "<br>")


def _pretty_generated_view_column(name: str) -> str:
    mapping = {
        "k": "kind",
        "run_id": "id",
        "run_title": "title/run_title",
    }
    if name in mapping:
        return mapping[name]
    return name.replace("_", " ")


def _render_generic_generated_view(
    title: str,
    columns: Sequence[str],
    rows: Sequence[Dict[str, Any]],
) -> str:
    lines = [f"# {title}", ""]
    if not rows:
        lines.append("_No rows._")
        return "\n".join(lines)
    headers = [_pretty_generated_view_column(col) for col in columns]
    lines.append("| " + " | ".join(headers) + " |")
    lines.append("|" + "|".join(["---"] * len(headers)) + "|")
    for row in rows:
        lines.append(
            "| "
            + " | ".join(_escape_generated_view_cell(row.get(col, "")) for col in columns)
            + " |"
        )
    return "\n".join(lines)


def _render_project_overview_generated_view(
    title: str,
    row: Dict[str, Any],
) -> str:
    lines = [
        f"# {title}",
        "",
        f"- Entities: **{_stringify_generated_view_value(row.get('entities_total', 0))}**",
        f"- Active claims: **{_stringify_generated_view_value(row.get('active_claims', 0))}**",
        f"- Active decisions: **{_stringify_generated_view_value(row.get('active_decisions', 0))}**",
        f"- Active policies: **{_stringify_generated_view_value(row.get('active_policies', 0))}**",
        (
            "- Workflow tasks: "
            f"**{_stringify_generated_view_value(row.get('wf_total', 0))}** across "
            f"**{_stringify_generated_view_value(row.get('runs_total', 0))}** runs in "
            f"**{_stringify_generated_view_value(row.get('tranches_total', 0))}** tranches"
        ),
        f"- Orchestration events: **{_stringify_generated_view_value(row.get('events_total', 0))}**",
    ]
    return "\n".join(lines)


def _render_current_state_generated_view(
    title: str,
    rows: Sequence[Dict[str, Any]],
) -> str:
    lines = [f"# {title}", ""]
    if not rows:
        lines.append("_No rows._")
        return "\n".join(lines)
    lines.append("| kind | id | title/run_title | status |")
    lines.append("|---|---|---|---|")
    for row in rows:
        lines.append(
            "| "
            + " | ".join(
                [
                    _escape_generated_view_cell(row.get("k", "")),
                    _escape_generated_view_cell(row.get("run_id", "")),
                    _escape_generated_view_cell(row.get("run_title", "")),
                    _escape_generated_view_cell(row.get("status", "")),
                ]
            )
            + " |"
        )
    return "\n".join(lines)


def render_generated_view_body(
    view_name: str,
    title: str,
    columns: Sequence[str],
    rows: Sequence[Dict[str, Any]],
) -> str:
    if view_name == PROJECT_OVERVIEW_VIEW_NAME and len(rows) == 1:
        return _render_project_overview_generated_view(title, rows[0])
    if view_name == CURRENT_STATE_VIEW_NAME:
        return _render_current_state_generated_view(title, rows)
    return _render_generic_generated_view(title, columns, rows)


def _generated_view_embedding_text(title: str, view_name: str, body: str) -> str:
    text = f"{title}\n{view_name}\n{body}"
    if len(text) <= MAX_GENERATED_VIEW_EMBEDDING_CHARS:
        return text
    return text[: MAX_GENERATED_VIEW_EMBEDDING_CHARS - 3] + "..."


def collect_generated_view_refresh_plan(
    conn: sqlite3.Connection,
    *,
    view_names: Optional[Sequence[str]] = None,
) -> List[Dict[str, Any]]:
    rows = conn.execute(
        """
        SELECT gv.object_id, gv.view_name, gv.title, gv.body, gv.generated_at, gv.source_query,
               COALESCE(id.summary, gv.view_name), COALESCE(id.tags, 'view ' || gv.view_name),
               COALESCE(id.aliases, '')
        FROM generated_views gv
        LEFT JOIN index_docs id ON id.object_id = gv.object_id
        ORDER BY gv.view_name <> 'stale_or_conflicting_items', gv.view_name
        """
    ).fetchall()
    requested = {name.strip() for name in (view_names or []) if (name or "").strip()}
    available = {str(row[1]) for row in rows}
    missing = sorted(requested - available)
    if missing:
        die(
            f"generated_view(s) not found: {', '.join(missing)}",
            where="refresh-views",
            code=2,
        )

    plan: List[Dict[str, Any]] = []
    for row in rows:
        object_id, view_name, title, current_body, generated_at, source_query, summary, tags, aliases = row
        if requested and view_name not in requested:
            continue
        if not (source_query or "").strip():
            raise ValueError(f"generated_view '{view_name}' has empty source_query")
        if view_name != "stale_or_conflicting_items":  # the one that lists replaced records; it goes first
            _hide_replaced(conn)
        try:
            cursor = conn.execute(source_query)
        except sqlite3.Error as exc:
            raise ValueError(
                f"failed to execute source_query for generated_view '{view_name}': {exc}"
            ) from exc
        columns = [desc[0] for desc in (cursor.description or [])]
        result_rows = [dict(zip(columns, result_row)) for result_row in cursor.fetchall()]
        new_body = render_generated_view_body(view_name, title, columns, result_rows)
        plan.append(
            {
                "object_id": int(object_id),
                "view_name": str(view_name),
                "title": str(title),
                "summary": str(summary or view_name),
                "tags": str(tags or f"view {view_name}"),
                "aliases": str(aliases or ""),
                "generated_at": int(generated_at),
                "row_count": len(result_rows),
                "body_length": len(current_body or ""),
                "new_body_length": len(new_body),
                "changed": new_body != (current_body or ""),
                "new_body": new_body,
            }
        )
    return plan


def apply_generated_view_refresh_plan(
    conn: sqlite3.Connection,
    plan: Sequence[Dict[str, Any]],
    ts: int,
) -> List[Dict[str, Any]]:
    refreshed: List[Dict[str, Any]] = []
    for item in plan:
        if not item["changed"]:
            continue
        object_id = int(item["object_id"])
        view_name = str(item["view_name"])
        title = str(item["title"])
        new_body = str(item["new_body"])
        conn.execute(
            "UPDATE generated_views SET body=?, generated_at=? WHERE object_id=?",
            (new_body, ts, object_id),
        )
        conn.execute("UPDATE objects SET updated_at=? WHERE id=?", (ts, object_id))
        materialize(
            conn,
            object_id,
            "view",  # objects.object_type allows 'view', not 'generated_view'
            title=title,
            summary=str(item["summary"]),
            body=new_body,
            tags=str(item["tags"]),
            aliases=str(item["aliases"]),
            embedding_text=_generated_view_embedding_text(title, view_name, new_body),
            ts=ts,
        )
        refreshed.append(
            {
                "view_name": view_name,
                "object_id": object_id,
                "row_count": int(item["row_count"]),
                "generated_at_before": int(item["generated_at"]),
                "generated_at_after": ts,
                "body_length_before": int(item["body_length"]),
                "body_length_after": int(item["new_body_length"]),
            }
        )
    return refreshed


def refresh_generated_views(
    db_path: Path,
    *,
    view_names: Optional[Sequence[str]] = None,
    dry_run: bool = False,
) -> Dict[str, Any]:
    read_conn = connect(db_path, need_vec=False)
    try:
        plan = collect_generated_view_refresh_plan(read_conn, view_names=view_names)
    finally:
        read_conn.close()

    changed = [item for item in plan if item["changed"]]
    result = {
        "ok": True,
        "dry_run": dry_run,
        "count": len(plan),
        "refreshed": len(changed),
        "views": [
            {
                "view_name": item["view_name"],
                "object_id": item["object_id"],
                "changed": item["changed"],
                "row_count": item["row_count"],
                "generated_at_before": item["generated_at"],
                "body_length_before": item["body_length"],
                "body_length_after": item["new_body_length"],
            }
            for item in plan
        ],
    }
    if dry_run or not changed:
        return result

    ts = now_utc()
    write_conn = connect(db_path, need_vec=True)
    try:
        write_conn.execute("BEGIN IMMEDIATE")
        refreshed = apply_generated_view_refresh_plan(write_conn, changed, ts)
        write_conn.execute("COMMIT")
    except BaseException:
        try:
            write_conn.rollback()
        except sqlite3.Error:
            pass
        raise
    finally:
        write_conn.close()
    refreshed_by_name = {item["view_name"]: item for item in refreshed}
    for view in result["views"]:
        applied = refreshed_by_name.get(view["view_name"])
        if applied:
            view.update(
                {
                    "generated_at_after": applied["generated_at_after"],
                    "body_length_after": applied["body_length_after"],
                }
            )
    return result


def cmd_refresh_views(args: argparse.Namespace) -> None:
    if not args.all and not args.view:
        die(
            "refresh-views requires --all or at least one --view NAME",
            where="refresh-views",
            code=2,
        )
    result = refresh_generated_views(
        resolve_db_path(),
        view_names=None if args.all else args.view,
        dry_run=args.dry_run,
    )
    json.dump(result, sys.stdout, ensure_ascii=False)
    sys.stdout.write("\n")


# ---------------------------------------------------------------------------
# Read commands


def _clip(text: Any, limit: int) -> str:
    one_line = " ".join(str(text or "").split())
    return one_line if len(one_line) <= limit else one_line[: limit - 1].rstrip() + "…"


RECALL_TEXT_CHARS = 1500
DIRECTIVES_DEFAULT_BYTE_LIMIT = 8000
DIRECTIVES_MIN_BYTE_LIMIT = 1024


def _recall_text(
    oid: int,
    field: str,
    text: str,
    body: str = "",
    *,
    limit: int = RECALL_TEXT_CHARS,
) -> Dict[str, str]:
    """The text of a recall hit, at most `limit` characters of it.

    A text shown in part says so and names the command that prints it whole. So
    does a document section: its summary is only the start of its body. A record
    without a summary is shown by its body. When a shorter or different summary
    stands in front of a distinct body, `summary_only` warns the reader to run
    `memgraph show <id>`.
    """
    has_summary = bool(text and text.strip())
    primary = text if has_summary else body
    body_str = body or ""
    if has_summary and body_str.startswith(primary):
        whole = body_str
        shown = primary[:limit]
        if shown == whole or shown.strip() == whole.strip():
            return {field: primary}
        return {
            field: shown + "…",
            "truncated": f"{len(shown)} of {len(whole)} characters, whole text: show {oid}",
        }
    shown = primary[:limit]
    result: Dict[str, str]
    if len(shown) < len(primary):
        result = {
            field: shown + "…",
            "truncated": f"{len(shown)} of {len(primary)} characters, whole text: show {oid}",
        }
    else:
        result = {field: primary}
    body_stripped = body_str.strip()
    shown_stripped = shown.strip()
    if (
        has_summary
        and body_stripped
        and body_stripped != shown_stripped
        and body_stripped not in shown_stripped
    ):
        result["summary_only"] = (
            f"summary shown ({len(shown)} chars); full record is {len(body_str)} chars"
            f" — run: memgraph show {oid}"
        )
    return result


# index_docs with the status of the row, for the record types whose texts repeat it.
_INDEX_WITH_STATUS = """(
    SELECT i.*, w.agent_role, COALESCE(w.status, r.status, t.status) AS status
    FROM index_docs i
    LEFT JOIN workflow_tasks w ON w.object_id = i.object_id
    LEFT JOIN runs r ON r.object_id = i.object_id
    LEFT JOIN tranches t ON t.object_id = i.object_id
)"""


def _status_texts(summary: str, body: str, tags: str, status: str, agent: Optional[str]) -> List[str]:
    """The index texts of a task (it has an agent), run or tranche, naming the status of its row.

    Only the word that the open- command or an old import wrote is replaced: notes
    and the record's own words stay."""
    if agent:
        # "agent=A status=S …", tags "agent:A,status:S"; import: "S | A", "agent:A status:S …", "workflow_task S A"
        a = re.escape(agent)
        summary = re.sub(rf"(?<=agent={a} status=)\w+|\w+(?= \| {a})", status, summary, count=1)
        body = re.sub(rf"(?<=\Aagent:{a} status:)\w+", status, body)
        tags = re.sub(rf"(?<=agent:{a},status:)\w+|(?<=workflow_task )\w+(?= {a})", status, tags, count=1)
    else:
        # tags "status:S,tranche:T" of a run, "tranche,status:S" of a tranche; import: first line
        # "status:S" or "milestone:M phase:P status:S", tags "run S" or "status:S"
        body = re.sub(r"(?m)\A((?:milestone:.* )?status:)\w+$", rf"\g<1>{status}", body)
        tags = re.sub(r"\A((?:tranche,)?status:|run )\w+", rf"\g<1>{status}", tags)
        if tags.startswith("tranche:"):  # open-run used to write no status
            tags = f"status:{status},{tags}"
    return [summary, body, tags]


def _renew_status_texts(conn: sqlite3.Connection) -> None:
    """After a status change. Word search reads the stored texts, so all of them are
    brought up to date: older entries still name the status their record was opened with."""
    for oid, status, agent, *texts in conn.execute(
        f"SELECT object_id, status, agent_role, summary, body, tags FROM {_INDEX_WITH_STATUS} WHERE status IS NOT NULL"
    ).fetchall():
        fresh = _status_texts(*texts, status, agent)
        if fresh != texts:
            conn.execute("UPDATE index_docs SET summary=?, body=?, tags=? WHERE object_id=?", (*fresh, oid))


def _live_sql(alias: str, *, validity: bool = True) -> str:
    """SQL condition: the row is neither replaced by another record nor expired."""
    cond = f"""NOT EXISTS (
        SELECT 1 FROM relations inv
        WHERE inv.target_object_id = {alias}.object_id
          AND inv.relation IN ('invalidates','supersedes') AND inv.status = 'active')"""
    if validity:
        cond += f" AND ({alias}.valid_until IS NULL OR {alias}.valid_until > {now_utc()})"
    return cond


def _hide_replaced(conn: sqlite3.Connection) -> None:
    """From here on this connection sees only claims, decisions and policies in
    force. A record replaced through an edge keeps its own status 'active', so
    a query that checks the status alone would still show it."""
    for table in ("claims", "decisions", "policies"):
        conn.execute(
            f"CREATE TEMP VIEW IF NOT EXISTS {table} AS SELECT t.* FROM main.{table} t"
            f" WHERE {_live_sql('t', validity=table != 'policies')}"
        )


OPEN_RUN_SQL = "('planned','open','in_progress','awaiting_review','paused')"
CLOSED_WF_SQL = (
    "('done','done_no_findings','done_with_findings','accepted','closed','cancelled','published')"
)
# An event x belongs to its task; without one, to its run, then to its tranche.
_WORK_OPEN_SQL = f"""(CASE
    WHEN x.task_id IS NOT NULL THEN EXISTS (
        SELECT 1 FROM workflow_tasks w WHERE w.id = x.task_id AND w.status NOT IN {CLOSED_WF_SQL})
    WHEN x.run_id IS NOT NULL THEN EXISTS (
        SELECT 1 FROM runs w WHERE w.id = x.run_id AND w.status IN {OPEN_RUN_SQL})
    ELSE EXISTS (
        SELECT 1 FROM tranches w WHERE w.id = x.tranche_id AND w.status IN ('planned','open'))
    END)"""
# A task spec s is history only when a task points at it and every such task is closed.
_SPEC_CLOSED_SQL = f"""(
    SELECT COUNT(*) > 0 AND SUM(w.status NOT IN {CLOSED_WF_SQL}) = 0 FROM workflow_tasks w
    WHERE instr(lower(replace(w.packet_path, '\\', '/')) || '/', lower(replace(s.path, 'spec.md', ''))) > 0
       OR lower(s.path) = lower('.agent/tasks/' || w.wf_id || '/spec.md'))"""


def _spec_is_closed(conn: sqlite3.Connection, path: str) -> bool:
    return bool(
        conn.execute(f"SELECT {_SPEC_CLOSED_SQL} FROM (SELECT ? AS path) s", (path,)).fetchone()[0]
    )


def collect_live_directives(conn: sqlite3.Connection) -> List[Dict[str, Any]]:
    """Return live standing directives: active/locked policies and active rules only.

    Decisions are deliberately excluded. Their permanence must be promoted manually
    to a policy or rule; title, tag and wording heuristics are not authority.
    """
    records: List[Dict[str, Any]] = []

    def day(epoch: Optional[int]) -> str:
        return time.strftime("%Y-%m-%d", time.gmtime(int(epoch))) if epoch else "—"

    for oid, ts, name, source_file, text in conn.execute(
        f"""
        SELECT p.object_id, p.effective_from, p.policy_name, p.source_file, p.policy_text
        FROM policies p
        WHERE p.status IN ('active','locked') AND {_live_sql('p', validity=False)}
        """
    ).fetchall():
        records.append(
            {
                "object_id": int(oid),
                "kind": "policy",
                "timestamp": int(ts or 0),
                "date": day(ts),
                "title": str(name or "").strip(),
                "source_file": str(source_file or "").strip(),
                "text": str(text or ""),
            }
        )

    for oid, ts, stmt in conn.execute(
        f"""
        SELECT c.object_id, c.recorded_at, c.statement
        FROM claims c
        WHERE c.status = 'active' AND c.claim_type = 'rule' AND {_live_sql('c')}
        """
    ).fetchall():
        records.append(
            {
                "object_id": int(oid),
                "kind": "rule",
                "timestamp": int(ts or 0),
                "date": day(ts),
                "title": "",
                "source_file": "",
                "text": str(stmt or ""),
            }
        )

    records.sort(key=lambda r: (-int(r["timestamp"] or 0), -int(r["object_id"])))
    return records


def _directives_snapshot(records: Sequence[Dict[str, Any]]) -> str:
    payload = [
        [
            r["object_id"], r["kind"], r["timestamp"], r["title"],
            r["source_file"], r["text"],
        ]
        for r in records
    ]
    raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:12]


def _directive_entry_head(rec: Dict[str, Any], part: Optional[Tuple[int, int]] = None) -> str:
    head = f"#{rec['object_id']} [{rec['kind']}] {rec['date']}"
    if rec["title"]:
        head += f" {rec['title']}"
    if rec["source_file"]:
        head += f" ({rec['source_file']})"
    if part is not None:
        head += f" [part {part[0]}/{part[1]}]"
    return head


def _format_directive_entry(
    rec: Dict[str, Any], text: str, part: Optional[Tuple[int, int]] = None
) -> str:
    head = _directive_entry_head(rec, part=part)
    return f"{head}\n{text}" if text else head


def _split_utf8_chunks(text: str, max_bytes: int) -> List[str]:
    """Split text into non-empty chunks, each <= max_bytes UTF-8 bytes,
    preferring newline then space then UTF-8 character boundaries without losing any char."""
    if max_bytes < 16:
        raise ValueError(f"chunk byte budget too small ({max_bytes})")
    chunks: List[str] = []
    pos = 0
    n = len(text)
    while pos < n:
        lo, hi = pos + 1, n
        while lo < hi:
            mid = (lo + hi + 1) // 2
            if len(text[pos:mid].encode("utf-8")) <= max_bytes:
                lo = mid
            else:
                hi = mid - 1
        end = lo
        if end < n:
            nl = text.rfind("\n", pos + (end - pos) // 2, end)
            if nl != -1 and nl >= pos:
                end = nl + 1
            else:
                sp = text.rfind(" ", pos + (end - pos) * 3 // 4, end)
                if sp != -1 and sp >= pos:
                    end = sp + 1
        chunks.append(text[pos:end])
        pos = end
    return chunks


def _render_directives_page_str(
    page_no: int,
    total_pages: int,
    items: Sequence[Dict[str, Any]],
    total_records: int,
    snapshot: str,
) -> str:
    if total_records == 0:
        header = (
            f"=== memgraph directives (page 1 of 1 | records 0..0 of 0"
            f" | ids: none | snapshot {snapshot}) ==="
        )
        footer = f"=== end of directives: 0 directives delivered (snapshot {snapshot}) ==="
        return f"{header}\n\n{footer}\n"
    first_idx = items[0]["record_index"]
    last_idx = items[-1]["record_index"]
    seen_ids: List[int] = []
    for item in items:
        oid = item["object_id"]
        if not seen_ids or seen_ids[-1] != oid:
            seen_ids.append(oid)
    id_list = ",".join(str(oid) for oid in seen_ids)
    header = (
        f"=== memgraph directives (page {page_no} of {total_pages}"
        f" | records {first_idx}..{last_idx} of {total_records}"
        f" | ids: {id_list} | snapshot {snapshot}) ==="
    )
    if page_no < total_pages:
        footer = (
            f"Next page: memgraph/memgraph directives --page {page_no + 1}"
            f" (snapshot {snapshot}, {total_pages - page_no} page(s) remaining)"
        )
    else:
        footer = (
            f"=== end of directives: {total_records} directives delivered"
            f" (snapshot {snapshot}) ==="
        )
    body = "\n\n".join(item["rendered"] for item in items)
    return f"{header}\n\n{body}\n\n{footer}\n"


def paginate_directives(
    records: Sequence[Dict[str, Any]],
    byte_limit: int = DIRECTIVES_DEFAULT_BYTE_LIMIT,
) -> Tuple[str, List[List[Dict[str, Any]]]]:
    """Pack directive records into pages so every rendered text page is <= byte_limit UTF-8 bytes."""
    if byte_limit < DIRECTIVES_MIN_BYTE_LIMIT:
        raise ValueError(f"byte_limit must be >= {DIRECTIVES_MIN_BYTE_LIMIT}")
    snapshot = _directives_snapshot(records)
    total_records = len(records)
    if total_records == 0:
        return snapshot, [[]]

    def pack(digits: int) -> List[List[Dict[str, Any]]]:
        total_pages_upper = 10 ** digits - 1
        worst_page_no = 10 ** (digits - 1)

        def fits(page_items: Sequence[Dict[str, Any]]) -> bool:
            candidate = _render_directives_page_str(
                worst_page_no, total_pages_upper, page_items, total_records, snapshot
            )
            return len(candidate.encode("utf-8")) <= byte_limit

        pages: List[List[Dict[str, Any]]] = []
        current: List[Dict[str, Any]] = []

        for idx, rec in enumerate(records, start=1):
            whole_item = {
                **rec,
                "record_index": idx,
                "rendered": _format_directive_entry(rec, rec["text"]),
                "part": None,
                "total_parts": None,
            }
            if current and fits([*current, whole_item]):
                current.append(whole_item)
                continue
            if current:
                pages.append(current)
                current = []
            if fits([whole_item]) or not rec["text"]:
                current = [whole_item]
                continue

            part_upper = 999
            while True:
                empty_item = {
                    **rec,
                    "record_index": idx,
                    "rendered": _format_directive_entry(rec, "", part=(part_upper, part_upper)) + "\n",
                    "part": part_upper,
                    "total_parts": part_upper,
                }
                overhead = len(
                    _render_directives_page_str(
                        worst_page_no, total_pages_upper, [empty_item], total_records, snapshot
                    ).encode("utf-8")
                )
                chunk_budget = byte_limit - overhead
                chunks = _split_utf8_chunks(rec["text"], chunk_budget)
                if len(chunks) <= part_upper:
                    break
                part_upper = len(chunks) * 10

            total_parts = len(chunks)
            for part_no, chunk_text in enumerate(chunks, start=1):
                part_item = {
                    **rec,
                    "text": chunk_text,
                    "record_index": idx,
                    "rendered": _format_directive_entry(
                        rec, chunk_text, part=(part_no, total_parts)
                    ),
                    "part": part_no,
                    "total_parts": total_parts,
                }
                pages.append([part_item])

        if current:
            pages.append(current)
        return pages

    digits = max(4, len(str(max(1, total_records * 10))))
    pages = pack(digits)
    if len(pages) >= 10 ** digits:
        pages = pack(len(str(len(pages))) + 1)
    return snapshot, pages


def cmd_directives(args: argparse.Namespace) -> None:
    page = int(args.page)
    byte_limit = int(args.byte_limit)
    if page < 1:
        die("--page must be >= 1", where="directives", code=2)
    if byte_limit < DIRECTIVES_MIN_BYTE_LIMIT:
        die(
            f"--byte-limit must be >= {DIRECTIVES_MIN_BYTE_LIMIT}",
            where="directives",
            code=2,
        )
    conn = connect(resolve_db_path(), need_vec=False)
    try:
        records = collect_live_directives(conn)
    finally:
        conn.close()
    snapshot, pages = paginate_directives(records, byte_limit=byte_limit)
    total_pages = len(pages)
    if page > total_pages:
        die(
            f"page {page} out of range (total_pages={total_pages}, snapshot={snapshot})",
            where="directives",
            code=2,
        )
    page_items = pages[page - 1]
    if args.format == "json":
        seen_ids: List[int] = []
        for item in page_items:
            if not seen_ids or seen_ids[-1] != item["object_id"]:
                seen_ids.append(item["object_id"])
        directives_out: List[Dict[str, Any]] = []
        for item in page_items:
            entry: Dict[str, Any] = {
                "object_id": item["object_id"],
                "kind": item["kind"],
                "date": item["date"],
                "timestamp": item["timestamp"],
                "title": item["title"],
                "source_file": item["source_file"],
                "text": item["text"],
            }
            if item["part"] is not None:
                entry["part"] = item["part"]
                entry["total_parts"] = item["total_parts"]
            directives_out.append(entry)
        json.dump(
            {
                "ok": True,
                "page": page,
                "total_pages": total_pages,
                "byte_limit": byte_limit,
                "total_directives": len(records),
                "snapshot": snapshot,
                "has_next": page < total_pages,
                "ids": seen_ids,
                "directives": directives_out,
            },
            sys.stdout,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
        return

    rendered = _render_directives_page_str(
        page, total_pages, page_items, len(records), snapshot
    )
    sys.stdout.write(rendered)


def render_startup_slice(conn: sqlite3.Connection, db_size: int = 0) -> str:
    """Digest for a fresh session, never longer than SLICE_MAX_CHARS.

    Priority order:
      1. Active temporary holds / stops (holds) — ALWAYS first!
      2. Standing rules and owner orders (policies + claim:rule) + paging footer
      3. Open operational orders (tasks)
      4. Active one-off approvals (approvals)
      5. Recent agent decisions + proposed decisions
      6. Active risks of the last 14 days
      7. Unfinished work (tranches, WFs, runs) + Latest recorded next steps
      8. Next WF + Maintenance (if due)

    Every section has its own character budget and says how many records did
    not fit, so nothing is dropped silently. Pure SQL: no writes and no API call."""
    out = [
        "=== memgraph startup slice ===",
        "A digest, not the whole memory; commands go through the repo wrapper memgraph/memgraph. "
        "Before non-trivial work: memgraph recall \"<topic>\"; full text of #N: memgraph show N.",
    ]

    next_wf = conn.execute("SELECT COALESCE(MAX(sequence_no),0)+1 FROM workflow_tasks").fetchone()[0]
    due = sum(len(ids) for ids in prune_candidates(conn).values())
    tail = ["", f"Next WF: WF-{next_wf}"]
    if due >= 200 or (due and db_size > GITHUB_FILE_LIMIT // 2) or db_size > GITHUB_FILE_LIMIT * 4 // 5:
        tail.append(
            f"Maintenance: {due} records are past their search term, memory.db is "
            f"{db_size / 1048576:.0f} MiB (GitHub refuses files over 100 MiB). Write them out: "
            "memgraph prune --list FILE; read every line; then: memgraph prune --apply FILE"
        )
    tail.append("=== end of slice ===")
    tail_len = len("\n".join(tail)) + 1

    def current_len() -> int:
        return len("\n".join(out))

    def section(
        title: str,
        budget: int,
        rows: Sequence[str],
        more: str,
        *,
        footer_line: Optional[str] = None,
    ) -> None:
        if not rows:
            return
        head = f"{title} ({len(rows)}):"
        extra_footer = (len(footer_line) + 1) if footer_line else 0
        more_reserve = len(f"- … {len(rows)} more: {more}") + 1
        avail_total = SLICE_MAX_CHARS - current_len() - tail_len - len(head) - 2 - extra_footer
        if avail_total <= 0:
            if footer_line and current_len() + extra_footer + tail_len <= SLICE_MAX_CHARS:
                out.append(footer_line)
            return
        eff_budget = min(budget, max(0, avail_total))
        shown: List[str] = []
        used = 0
        for idx, row in enumerate(rows):
            remaining_after = len(rows) - (idx + 1)
            need_more = more_reserve if remaining_after > 0 else 0
            if used + len(row) + 1 + need_more > eff_budget:
                break
            shown.append(row)
            used += len(row) + 1
        if not shown and rows:
            max_first = max(40, eff_budget - (more_reserve if len(rows) > 1 else 0) - 1)
            if max_first < eff_budget:
                shown.append(_clip(rows[0], max_first))
        out.extend(["", head, *shown])
        if len(shown) < len(rows):
            more_line = f"- … {len(rows) - len(shown)} more: {more}"
            if current_len() + len(more_line) + 1 + extra_footer + tail_len <= SLICE_MAX_CHARS:
                out.append(more_line)
        if footer_line and current_len() + len(footer_line) + 1 + tail_len <= SLICE_MAX_CHARS:
            out.append(footer_line)

    def day(epoch: Optional[int]) -> str:
        return time.strftime("%Y-%m-%d", time.gmtime(int(epoch))) if epoch else "—"

    def dated(oid: int, epoch: Optional[int], text: str, limit: int) -> str:
        # Most records open with their own date; do not spend the budget on it twice.
        text = re.sub(r"^\s*\d{4}-\d{2}-\d{2}[.,:;]?\s+", "", str(text or ""))
        return f"- #{oid} {day(epoch)} {_clip(text, limit)}"

    # 1. ACTIVE HOLDS / STOPS — ALWAYS FIRST
    audit_status = _holds_audit_status(conn)
    holds = _active_holds(conn)
    hold_rows: List[str] = []
    if audit_status == "pending_audit":
        hold_rows.append(
            "- AUDIT PENDING (fail-closed): legacy holds not yet verified after migration; "
            "run promote-legacy-hold on active stops and confirm with `memgraph verify-holds-audit`"
        )
    if holds:
        for h in holds:
            ops_str = ",".join(h["operations"])
            until = f" until {day(h['valid_until'])}" if h["valid_until"] else ""
            hold_rows.append(
                f"- hold:{h['hold_id']} [{ops_str}{until}] {_clip(h['reason'], 110)} | "
                f"release: {_clip(h['release_condition'], 60)}"
            )
    if hold_rows:
        section(
            "ACTIVE HOLDS — STOP / RESTRICTIONS",
            850,
            hold_rows,
            "memgraph list-holds",
        )

    # 2. Standing rules and owner orders + mandatory directives footer
    directives = collect_live_directives(conn)
    if directives:
        directives_footer = (
            f"- Full untruncated text of all {len(directives)} directives:"
            " memgraph/memgraph directives --page 1"
        )
        dir_budget = 1450 if holds else 1600
        section(
            "Standing rules and owner orders, newest first",
            max(400, dir_budget - len(directives_footer) - 1),
            [
                dated(
                    r["object_id"],
                    r["timestamp"],
                    f"{r['title']}: {r['text']}" if r["title"] else r["text"],
                    170,
                )
                for r in directives
            ],
            "memgraph recall \"<topic>\" --type policy,claim",
            footer_line=directives_footer,
        )

    # 3. Open operational orders (tasks)
    orders = _open_orders(conn)
    if orders:
        order_rows = []
        for o in orders:
            prog = ""
            if o["items_total"] is not None:
                prog = (
                    f" ({o['items_done']}/{o['items_total']} done"
                    + (f", {o['items_obsolete']} obsolete" if o["items_obsolete"] else "")
                    + (f", {o['items_cancelled']} cancelled" if o.get("items_cancelled") else "")
                    + f", {o['items_remaining']} open)"
                )
            order_rows.append(
                f"- #{o['object_id']} [{o['status']}] {_clip(o['title'], 120)}{prog}"
            )
        section(
            "Open operational orders",
            650,
            order_rows,
            "memgraph order-status",
        )

    # 4. Active one-off approvals (available / reserved / unknown / reconciliation_required)
    approvals = _active_approvals(conn)
    if approvals:
        app_rows = []
        for a in approvals:
            extra = ""
            if a.get("reconciliation_required"):
                extra = " [RECONCILIATION REQUIRED: verify both DBs before retry]"
            elif a["status"] == "unknown":
                extra = " [RESULT UNKNOWN: verify before retry]"
            elif a["status"] == "reserved":
                extra = f" [reserved by {a['reserved_by']}]"
            elif not a["decision_bound"]:
                extra = " [NO EXECUTABLE DECISION]"
            amt = f" (max {a['max_amount']} {a['currency']}".rstrip() + ")" if a["max_amount"] is not None else ""
            app_rows.append(
                f"- approval:{a['approval_id']} [{a['status']}] {_clip(a['action'], 90)}{amt}{extra}"
            )
        section(
            "Active one-off approvals",
            450,
            app_rows,
            "memgraph list-approvals",
        )

    # 5. Agent decisions
    for title, status, budget in (
        ("Recent decisions", "active", 900 if (holds or orders) else 1000),
        ("Proposed, not yet adopted", "proposed", 280),
    ):
        section(
            title, budget,
            [
                dated(oid, ts, text, 140)
                for oid, ts, text in conn.execute(
                    f"""
                    SELECT d.object_id, COALESCE(d.decided_at, d.updated_at), d.title
                    FROM decisions d WHERE d.status = ? AND {_live_sql('d')}
                    ORDER BY 2 DESC, d.id DESC
                    """,
                    (status,),
                )
            ],
            "memgraph recall \"<topic>\" --type decision",
        )

    # 6. Risks of the last 14 days
    section(
        "Risks of the last 14 days", 380,
        [
            dated(oid, ts, text, 120)
            for oid, ts, text in conn.execute(
                f"""
                SELECT c.object_id, c.recorded_at, c.statement FROM claims c
                WHERE c.status = 'active' AND c.claim_type = 'risk' AND {_live_sql('c')}
                  AND c.recorded_at >= ? ORDER BY c.recorded_at DESC, c.id DESC
                """,
                (now_utc() - 14 * 86400,),
            )
        ],
        "memgraph recall \"<topic>\" --type claim",
    )

    # 7. Unfinished work + continuation point
    section(
        "Unfinished work", 950,
        [
            f"- {name} [{status}] {_clip(title, 110)}"
            for name, status, title in conn.execute(
                f"""
                SELECT name, status, title FROM (
                    SELECT 'tranche ' || tranche_name AS name, status, scope AS title,
                           0 AS kind, opened_at AS seq
                    FROM tranches WHERE status IN ('planned','open')
                    UNION ALL
                    SELECT wf_id, status, title, 1, sequence_no
                    FROM workflow_tasks WHERE status NOT IN {CLOSED_WF_SQL}
                    UNION ALL
                    SELECT run_id, status, run_title, 2, sequence_no
                    FROM runs WHERE status IN {OPEN_RUN_SQL}
                ) ORDER BY kind, seq DESC
                """
            )
        ],
        "memgraph session-context --only active_tranches,top_open_wf,open_runs; close what is finished",
    )
    section(
        "Latest recorded next steps", 680,
        [
            f"- {day(ts)} {name} {_clip(details, 120)} | next: {_clip(step, 180)}"
            # The last event of each unfinished task; of finished work only the very last
            # event in the DB: any later one means that the work has moved on.
            for ts, name, details, step in conn.execute(
                f"""
                SELECT x.happened_at, x.name, x.details, x.next_action
                FROM (
                    SELECT oe.*, COALESCE(wt.wf_id || ' [' || wt.status || ']', r.run_id, '') AS name,
                        ROW_NUMBER() OVER (
                            PARTITION BY COALESCE('w' || oe.task_id, 'r' || oe.run_id, 't' || oe.tranche_id)
                            ORDER BY oe.happened_at DESC, oe.id DESC) AS nth_of_work,
                        ROW_NUMBER() OVER (ORDER BY oe.happened_at DESC, oe.id DESC) AS nth
                    FROM orchestration_events oe
                    LEFT JOIN workflow_tasks wt ON wt.id = oe.task_id
                    LEFT JOIN runs r ON r.id = oe.run_id
                ) x
                WHERE x.nth_of_work = 1 AND ({_WORK_OPEN_SQL} OR x.nth = 1 AND x.happened_at >= ?)
                  AND TRIM(x.next_action) NOT IN ('', 'await kickoff', 'queue first WF', 'queue first run')
                ORDER BY x.nth LIMIT 2
                """,
                (now_utc() - 14 * 86400,),
            )
        ],
        "memgraph timeline --run <run_id>",
    )

    out.extend(tail)
    return "\n".join(out)


def cmd_session_context(args: argparse.Namespace) -> None:
    db_path = resolve_db_path()
    if args.format == "text" and not args.only:
        sconn = connect(db_path)
        try:
            print(render_startup_slice(sconn, db_path.stat().st_size))
        finally:
            sconn.close()
        return
    conn = connect(db_path, need_vec=False)
    _hide_replaced(conn)
    data: Dict[str, Any] = {}

    data["meta"] = dict(conn.execute("SELECT key, value FROM meta").fetchall())
    data["active_holds"] = _active_holds(conn)
    data["open_orders"] = _open_orders(conn)
    data["active_approvals"] = _active_approvals(conn)

    data["active_policies"] = [
        dict(zip(["policy_name", "scope", "status", "effective_from", "source_file"], row))
        for row in conn.execute(
            """
            SELECT policy_name, scope, status, effective_from, source_file
            FROM policies
            WHERE status IN ('active','locked')
            ORDER BY effective_from DESC, id DESC
            """
        )
    ]

    data["open_runs"] = [
        dict(
            zip(
                ["run_id", "sequence_no", "status", "run_title", "tranche", "opened_at"],
                row,
            )
        )
        for row in conn.execute(
            """
            SELECT r.run_id, r.sequence_no, r.status, r.run_title,
                   COALESCE(t.tranche_name,''), r.opened_at
            FROM runs r LEFT JOIN tranches t ON t.id = r.tranche_id
            WHERE r.status IN ('planned','open','in_progress','awaiting_review','paused')
            ORDER BY r.sequence_no DESC
            """
        )
    ]

    next_wf_row = conn.execute(
        "SELECT COALESCE(MAX(sequence_no),0)+1 FROM workflow_tasks"
    ).fetchone()
    next_wf = next_wf_row[0] if next_wf_row else 1
    data["next_wf"] = {"sequence_no": next_wf, "wf_id": f"WF-{next_wf}"}

    data["active_tranches"] = [
        dict(zip(["tranche_name", "milestone", "phase", "status"], row))
        for row in conn.execute(
            """
            SELECT tranche_name, milestone, phase, status
            FROM tranches
            WHERE status IN ('planned','open')
            ORDER BY opened_at DESC
            """
        )
    ]

    data["recent_orchestration"] = [
        dict(zip(["event_type", "happened_at", "wf_id", "run_id", "agent_role", "details"], row))
        for row in conn.execute(
            """
            SELECT oe.event_type, oe.happened_at, wt.wf_id, r.run_id,
                   oe.agent_role, oe.details
            FROM orchestration_events oe
            LEFT JOIN workflow_tasks wt ON wt.id = oe.task_id
            LEFT JOIN runs r ON r.id = oe.run_id
            ORDER BY oe.happened_at DESC
            LIMIT 15
            """
        )
    ]

    data["top_open_wf"] = [
        dict(zip(["wf_id", "sequence_no", "status", "agent_role", "title"], row))
        for row in conn.execute(
            f"""
            SELECT wf_id, sequence_no, status, agent_role, title
            FROM workflow_tasks
            WHERE status NOT IN {CLOSED_WF_SQL}
            ORDER BY sequence_no ASC
            """
        )
    ]

    # -------------------------------------------------------------------
    # OPERATIONAL LAYER — tranche / run narrative.
    # This layer is where closeout narrative ("M5.R2 accepted",
    # "integrated send deferred", "canonical runtime = …") actually lives
    # after migration. Must be surfaced BEFORE knowledge-layer blocks so
    # "what's active now" can be answered without opening markdown.
    # -------------------------------------------------------------------

    # Block: recent tranche-level events in the last 14 days — full
    # details + next_action verbatim. run_id FK on these rows is often
    # NULL in the migrated snapshot, so we don't force a runs join and
    # instead expose tranche_name when tranche_id is wired.
    data["recent_tranche_events"] = [
        dict(
            zip(
                ["event_type", "happened_at", "tranche_name", "agent_role",
                 "details", "next_action"],
                row,
            )
        )
        for row in conn.execute(
            """
            SELECT oe.event_type,
                   oe.happened_at,
                   COALESCE(t.tranche_name,''),
                   COALESCE(oe.agent_role,''),
                   oe.details,
                   oe.next_action
            FROM orchestration_events oe
            LEFT JOIN tranches t ON t.id = oe.tranche_id
            WHERE oe.event_type IN (
                    'tranche_closed','tranche_boundary_set',
                    'run_accept','run_acceptance','run_closeout','closeout'
                  )
              AND oe.happened_at >= unixepoch('now','-14 days')
            ORDER BY oe.happened_at DESC
            """
        )
    ]

    # Block: current tranche narrative — scope + deferred_to_next whole.
    data["current_tranches"] = [
        dict(
            zip(
                ["tranche_name", "milestone", "phase", "status",
                 "scope", "deferred_to_next", "opened_at", "closed_at"],
                row,
            )
        )
        for row in conn.execute(
            """
            SELECT tranche_name, milestone, phase, status,
                   scope, deferred_to_next, opened_at, closed_at
            FROM tranches
            WHERE status IN ('open','accepted')
            ORDER BY opened_at DESC
            """
        )
    ]

    # Block: recent run closeouts — last 5 runs in a closed state,
    # using runs.boundary_decision (which already contains the per-run
    # goal/scope/exit narrative) plus the matching run_accept/closeout
    # event text if present.
    data["recent_run_closeouts"] = []
    for row in conn.execute(
        """
        SELECT r.run_id, r.sequence_no, r.run_title, r.status,
               r.closed_at, r.boundary_decision,
               COALESCE(t.tranche_name,'')
        FROM runs r
        LEFT JOIN tranches t ON t.id = r.tranche_id
        WHERE r.status IN ('closed_accepted','closed_rejected','stopped')
        ORDER BY COALESCE(r.closed_at, r.opened_at) DESC
        LIMIT 5
        """
    ):
        run_id, seq, title, status, closed_at, boundary_decision, tranche = row
        evt = conn.execute(
            """
            SELECT event_type, happened_at, details, next_action
            FROM orchestration_events
            WHERE run_id = (SELECT id FROM runs WHERE run_id = ?)
              AND event_type IN (
                'run_accept','run_acceptance','run_closeout','closeout'
              )
            ORDER BY happened_at DESC
            LIMIT 1
            """,
            (run_id,),
        ).fetchone()
        data["recent_run_closeouts"].append({
            "run_id": run_id,
            "sequence_no": seq,
            "run_title": title,
            "status": status,
            "closed_at": closed_at,
            "tranche_name": tranche,
            "boundary_decision": boundary_decision,
            "latest_event": (
                dict(zip(
                    ["event_type", "happened_at", "details", "next_action"],
                    evt,
                )) if evt else None
            ),
        })

    # Block: deferred items — every tranche_boundary_set event plus any
    # event whose details or next_action mentions deferred/next-tranche
    # language. Full text, no truncation.
    data["deferred_items"] = [
        dict(
            zip(
                ["event_type", "happened_at", "tranche_name",
                 "details", "next_action"],
                row,
            )
        )
        for row in conn.execute(
            """
            SELECT oe.event_type,
                   oe.happened_at,
                   COALESCE(t.tranche_name,''),
                   oe.details,
                   oe.next_action
            FROM orchestration_events oe
            LEFT JOIN tranches t ON t.id = oe.tranche_id
            WHERE oe.event_type = 'tranche_boundary_set'
               OR LOWER(oe.details) LIKE '%deferred%'
               OR LOWER(oe.details) LIKE '%next tranche%'
               OR LOWER(oe.details) LIKE '%integrated send%'
               OR LOWER(oe.next_action) LIKE '%deferred%'
               OR LOWER(oe.next_action) LIKE '%next tranche%'
               OR LOWER(oe.next_action) LIKE '%integrated send%'
            ORDER BY oe.happened_at DESC
            LIMIT 20
            """
        )
    ]

    # -------------------------------------------------------------------
    # KNOWLEDGE LAYER — decisions, baseline claims, risks. These augment
    # the operational layer; they are not a substitute for it.
    # -------------------------------------------------------------------

    # Block: recent adopted decisions (narrative of what was decided).
    # Schema CHECK allows status IN proposed/active/superseded/invalidated/rejected/archived.
    # 'accepted' is kept in the IN-list for forward-compat even though no row carries it today.
    data["recent_decisions"] = [
        dict(
            zip(
                ["decision_id", "title", "summary", "rationale", "consequences",
                 "status", "decided_at"],
                row,
            )
        )
        for row in conn.execute(
            """
            SELECT d.id,
                   d.title,
                   d.summary,
                   d.rationale,
                   d.consequences,
                   d.status,
                   COALESCE(d.decided_at, d.updated_at)
            FROM decisions d
            WHERE d.status IN ('active','accepted')
            ORDER BY COALESCE(d.decided_at, d.updated_at) DESC, d.id DESC
            LIMIT 7
            """
        )
    ]

    # Block: current baseline — active claims (fact|status|rule) about
    # system|project entities via 'about' relation. This is the "what is true
    # about the project right now" layer.
    data["current_baseline"] = [
        dict(
            zip(
                ["claim_type", "statement", "entity", "entity_type",
                 "confidence", "recorded_at"],
                row,
            )
        )
        for row in conn.execute(
            """
            SELECT c.claim_type,
                   c.statement,
                   e.display_name,
                   e.entity_type,
                   c.confidence,
                   c.recorded_at
            FROM claims c
            JOIN relations r
              ON r.source_object_id = c.object_id
             AND r.relation = 'about'
             AND r.status = 'active'
            JOIN entities e
              ON e.object_id = r.target_object_id
            WHERE c.status = 'active'
              AND c.claim_type IN ('fact','status','rule')
              AND e.entity_type IN ('system','project')
            ORDER BY c.recorded_at DESC, c.id DESC
            """
        )
    ]

    # Block: deferred / next candidates — status-claims that signal what is
    # explicitly parked or queued, plus proposed (not-yet-adopted) decisions.
    data["deferred_next"] = {
        "claims": [
            dict(zip(["statement", "confidence", "recorded_at"], row))
            for row in conn.execute(
                """
                SELECT statement, confidence, recorded_at
                FROM claims
                WHERE status = 'active'
                  AND claim_type = 'status'
                  AND (statement LIKE '%deferred%'
                       OR statement LIKE '%next tranche%'
                       OR statement LIKE '%next phase%'
                       OR statement LIKE '%next candidate%')
                ORDER BY recorded_at DESC
                """
            )
        ],
        "proposed_decisions": [
            dict(zip(["decision_id", "title", "summary", "rationale",
                      "consequences", "decided_at"], row))
            for row in conn.execute(
                """
                SELECT id, title, summary, rationale, consequences,
                       COALESCE(decided_at, updated_at)
                FROM decisions
                WHERE status = 'proposed'
                ORDER BY COALESCE(decided_at, updated_at) DESC, id DESC
                """
            )
        ],
    }

    # Block: recent blockers — active risk-claims recorded in the last 14 days.
    data["recent_blockers"] = [
        dict(
            zip(
                ["statement", "confidence", "recorded_at"],
                row,
            )
        )
        for row in conn.execute(
            """
            SELECT statement, confidence, recorded_at
            FROM claims
            WHERE status = 'active'
              AND claim_type = 'risk'
              AND recorded_at >= unixepoch('now','-14 days')
            ORDER BY recorded_at DESC
            """
        )
    ]

    # Rendered from source_query on the fly: always current, nothing is written.
    data["views"] = {}
    for item in collect_generated_view_refresh_plan(conn):
        if item["view_name"] in (PROJECT_OVERVIEW_VIEW_NAME, CURRENT_STATE_VIEW_NAME):
            data["views"][item["view_name"]] = {"title": item["title"], "body": item["new_body"]}

    if args.only:
        wanted = [name.strip() for name in args.only.split(",") if name.strip()]
        unknown = sorted(set(wanted) - set(data))
        if unknown:
            die(f"no such block: {', '.join(unknown)}; there are: {', '.join(data)}",
                where="session-context", code=2)
        data = {name: data[name] for name in wanted}
    json.dump({"ok": True, "context": data}, sys.stdout, ensure_ascii=False, indent=2)
    sys.stdout.write("\n")


def _recall_source_metadata(
    conn: sqlite3.Connection, object_ids: Sequence[int]
) -> Dict[int, Dict[str, str]]:
    """Resolve chunk object IDs to explicit provenance metadata for recall output."""
    if not object_ids:
        return {}
    placeholders = ",".join("?" * len(object_ids))
    rows = conn.execute(
        f"""
        SELECT c.object_id, s.path, s.source_role, s.source_category
        FROM chunks c
        JOIN sources s ON s.id = c.source_id
        WHERE c.object_id IN ({placeholders})
        """,
        list(object_ids),
    ).fetchall()
    return {
        int(object_id): {
            "source_path": str(path),
            "source_role": str(source_role),
            "source_category": str(source_category),
        }
        for object_id, path, source_role, source_category in rows
    }


def _recall_invalidation_sources(
    conn: sqlite3.Connection, object_ids: Sequence[int]
) -> Dict[int, List[int]]:
    """Resolve active invalidates/supersedes edges targeting recall candidates."""
    if not object_ids:
        return {}
    placeholders = ",".join("?" * len(object_ids))
    rows = conn.execute(
        f"""
        SELECT DISTINCT target_object_id, source_object_id
        FROM relations
        WHERE target_object_id IN ({placeholders})
          AND relation IN ('invalidates', 'supersedes')
          AND status='active'
        ORDER BY target_object_id, source_object_id
        """,
        list(object_ids),
    ).fetchall()
    result: Dict[int, List[int]] = {}
    for target_object_id, source_object_id in rows:
        result.setdefault(int(target_object_id), []).append(int(source_object_id))
    return result


def _recall_directive_texts(
    conn: sqlite3.Connection,
    by_id: Dict[int, Tuple[Any, ...]],
) -> Dict[int, str]:
    """Fetch full original text for live policy and claim(rule) recall hits."""
    policy_ids: List[int] = []
    claim_ids: List[int] = []
    for oid, row in by_id.items():
        otype = row[1]
        if otype == "policy":
            policy_ids.append(oid)
        elif otype == "claim":
            claim_ids.append(oid)

    full_texts: Dict[int, str] = {}

    if policy_ids:
        marks = ",".join("?" * len(policy_ids))
        for oid, policy_text in conn.execute(
            f"SELECT object_id, policy_text FROM policies WHERE object_id IN ({marks})",
            policy_ids,
        ).fetchall():
            text = str(policy_text or "")
            if text:
                full_texts[int(oid)] = text

    if claim_ids:
        marks = ",".join("?" * len(claim_ids))
        for oid, statement in conn.execute(
            f"SELECT object_id, statement FROM claims WHERE object_id IN ({marks}) AND claim_type = 'rule'",
            claim_ids,
        ).fetchall():
            text = str(statement or "")
            if text:
                full_texts[int(oid)] = text

    return full_texts


def _recall_retired_ids(conn: sqlite3.Connection, object_ids: Sequence[int]) -> Set[int]:
    """Candidates whose own row says they no longer hold: retired by status
    or past valid_until. Replacement edges are resolved separately."""
    if not object_ids:
        return set()
    marks = ",".join("?" * len(object_ids))
    ids = list(object_ids)
    rows = conn.execute(
        f"""
        SELECT object_id FROM claims WHERE object_id IN ({marks})
          AND (status IN ('superseded','invalidated','archived') OR valid_until <= ?)
        UNION
        SELECT object_id FROM decisions WHERE object_id IN ({marks})
          AND (status IN ('superseded','invalidated','rejected','archived') OR valid_until <= ?)
        UNION
        SELECT object_id FROM policies WHERE object_id IN ({marks})
          AND status IN ('retired','superseded')
        UNION
        SELECT object_id FROM tasks WHERE object_id IN ({marks})
          AND status IN ('done','cancelled','archived')
        """,
        [*ids, now_utc(), *ids, now_utc(), *ids, *ids],
    ).fetchall()
    return {int(row[0]) for row in rows}


def _rank_recall_scores(
    ordered_scores: Sequence[Tuple[int, float]],
    source_metadata: Dict[int, Dict[str, str]],
) -> List[Tuple[int, float, float, float]]:
    """Apply the project-source authority boundary after semantic fusion.

    External Codex-memory Markdown is a searchable provenance archive, not a
    project decision source. Its content remains discoverable, but it receives
    a visible, deterministic penalty so current repo evidence wins close ties.
    """
    ranked: List[Tuple[int, float, float, float]] = []
    for object_id, raw_score in ordered_scores:
        role = source_metadata.get(object_id, {}).get("source_role")
        authority_weight = 0.75 if role == "external_memory_archive" else 1.0
        ranked.append(
            (
                int(object_id),
                float(raw_score) * authority_weight,
                float(raw_score),
                authority_weight,
            )
        )
    return sorted(
        ranked,
        key=lambda row: (row[1], row[3], row[2]),
        reverse=True,
    )


# ---------------------------------------------------------------------------
# prune: old process records leave the search index, never the database


# A record that mentions whoever gives the orders never ages out, whatever type it
# was saved as. Deliberately wide: a kept trace costs little, a lost order a lot.
# A home folder in a path (/Users/name) is not a mention.
_OWNER_RE = re.compile(
    r"owner|(?<![/\\])user|operator|verbatim|владел|пользовател|оператор|заказчик|дословн|«", re.I
)


# How agents phrase a step log ("Observed result ... Next safe action ...").
# LIKE ignores case only for ASCII, so Cyrillic stems start at the second letter.
_STEP_LOG_SQL = "(" + " OR ".join(f"c.statement LIKE '%{words}%'" for words in (
    "next action", "next safe action", "intended action", "observed result",
    "verified state", "lifecycle result", "lifecycle checkpoint", "atomic lifecycle",
    "ледующее действие", "ледующее безопасное действие", "аблюдаемый результат",
    "роверенное состояние", "амеченное действие",
)) + ")"
# Age does not tell knowledge from a trace: facts and observations leave search by
# age only when they are step logs. meta value "off" lifts that for one project.
KEEP_KNOWLEDGE_KEY = "prune_keep_knowledge"
# index_docs tag: kept or brought back on purpose, never leaves by age. Tags are searched,
# so it is no natural word; "restored" is the same mark as the first version wrote it.
KEEP_TAG = "noprune"
_KEPT_SQL = f"(',' || i.tags || ',' LIKE '%,{KEEP_TAG},%' OR ',' || i.tags || ',' LIKE '%,restored,%')"
# First line of a prune list, then the path of the DB it was written from. The records
# themselves do not tell two worktrees of one project apart.
PRUNE_LIST_HEAD = "# memgraph prune list of "


_LINKED_SQL = """EXISTS (
    SELECT 1 FROM relations r WHERE r.status = 'active'
      AND (r.source_object_id = i.object_id OR r.target_object_id = i.object_id))"""


def _same_file(a: Any, b: Any) -> bool:
    try:  # unlike a comparison of names, right for symlinks and letter case
        return os.path.samefile(a, b)
    except (OSError, ValueError):
        return False


def keeps_knowledge(conn: sqlite3.Connection) -> bool:
    row = conn.execute("SELECT value FROM meta WHERE key=?", (KEEP_KNOWLEDGE_KEY,)).fetchone()
    return row is None or row[0] != "off"


def prune_candidates(conn: sqlite3.Connection) -> Dict[str, List[int]]:
    """Object ids that are still in search but past their term, by category.

    A task spec is due as a file: all its sections or none."""
    log_only = ("observation", "fact") if keeps_knowledge(conn) else ()
    plan: Dict[str, List[int]] = {}
    conn.create_function("mentions_owner", 1, lambda text: bool(_OWNER_RE.search(str(text))))

    def collect(name: str, days: int, rows_sql: str) -> None:
        """rows_sql yields object_id, ts and said: the words that may be the owner's."""
        plan[name] = [
            int(row[0])
            for row in conn.execute(
                f"""
                SELECT x.object_id FROM ({rows_sql}) x JOIN index_docs i ON i.object_id = x.object_id
                WHERE x.ts < ? AND NOT {_KEPT_SQL} AND NOT {_LINKED_SQL} AND NOT mentions_owner(x.said)
                """,
                (now_utc() - days * 86400,),
            )
        ]

    for claim_type, days in PRUNE_CLAIM_DAYS.items():
        only_log = claim_type in log_only
        collect(
            f"claim:{claim_type} older than {days}d" + (", step log only" if only_log else ""), days,
            f"""
            SELECT c.object_id, c.recorded_at AS ts, c.statement AS said FROM claims c
            WHERE c.claim_type = '{claim_type}' {"AND " + _STEP_LOG_SQL if only_log else ""}
            """,
        )
    days = PRUNE_PROCESS_DAYS
    collect(
        f"orchestration_event older than {days}d", days,
        f"""
        SELECT x.object_id, x.happened_at AS ts,
               x.details || ' ' || x.next_action || ' ' || COALESCE(x.agent_role, '') AS said
        FROM orchestration_events x WHERE NOT {_WORK_OPEN_SQL}
        """,
    )
    collect(
        f"review_gate older than {days}d", days,
        f"""
        SELECT x.object_id, x.created_at AS ts,
               x.findings_summary || ' ' || COALESCE(x.reviewer_agent, '') AS said
        FROM (SELECT *, NULL AS run_id, NULL AS tranche_id FROM review_gates) x
        WHERE NOT {_WORK_OPEN_SQL}
        """,
    )
    collect(
        f"section of a closed task's spec, unchanged for {days}d", days,
        f"""
        SELECT k.object_id, f.imported_at AS ts, '' AS said
        FROM sources f JOIN chunks k ON k.source_id = f.id
        WHERE f.id IN (SELECT s.id FROM sources s WHERE s.source_role = 'task_spec' AND {_SPEC_CLOSED_SQL})
          AND f.id NOT IN (
            -- a section lost from the index would leave unread: ingest-docs repairs it first
            SELECT h.source_id FROM chunks h LEFT JOIN index_docs i ON i.object_id = h.object_id
            WHERE (i.object_id IS NULL AND h.extraction_status = 'parsed_structural')
               OR {_KEPT_SQL} OR {_LINKED_SQL})
        """,
    )
    return plan


def prune_lines(conn: sqlite3.Connection, ids: Iterable[int]) -> List[str]:
    """One line per record with its whole text, oldest first, for reading before they leave.
    A spec takes a line per section, in the order of the file."""
    wanted = set(ids)
    return [
        " ".join(f"#{oid} {time.strftime('%Y-%m-%d', time.gmtime(ts))} {kind}: {text}".split())
        for oid, ts, kind, text, *_ in conn.execute(
            """
            SELECT object_id, recorded_at, claim_type, statement, 0, 0 FROM claims
            UNION ALL
            SELECT object_id, happened_at,
                   'event ' || event_type || COALESCE(' by ' || NULLIF(agent_role, ''), ''),
                   details || CASE WHEN TRIM(next_action) = '' THEN '' ELSE ' | next: ' || next_action END, 0, 0
            FROM orchestration_events
            UNION ALL
            SELECT object_id, created_at,
                   'review ' || verdict || COALESCE(' by ' || NULLIF(reviewer_agent, ''), ''),
                   findings_summary, 0, 0
            FROM review_gates
            UNION ALL
            SELECT k.object_id, s.imported_at, 'spec ' || s.path || ' § ' || k.heading_path, k.body,
                   s.id, k.chunk_order
            FROM chunks k JOIN sources s ON s.id = k.source_id
            ORDER BY 2, 5, 6, 1
            """
        )
        if oid in wanted
    ]


def read_prune_list(conn: sqlite3.Connection, path: str, db_path: Path) -> Tuple[Set[int], Set[int]]:
    """Ids to archive and ids marked `keep` in a file that prune --list wrote for this DB."""
    cold: Set[int] = set()
    keep: Set[int] = set()
    read: Set[str] = set()
    try:
        # utf-8-sig: Windows editors add a byte-order mark
        lines = Path(path).read_text(encoding="utf-8-sig").splitlines()
    except (OSError, UnicodeDecodeError) as exc:
        die(f"cannot read {path}: {exc}", where="prune --apply", code=2)
    # Two parts joined again hold the head twice.
    heads = [line[len(PRUNE_LIST_HEAD):].strip() for line in lines if line.startswith(PRUNE_LIST_HEAD)]
    if not heads or not all(_same_file(head, db_path) for head in heads):
        die(f"{path} was written from {heads or 'no named database'}, this one is {db_path}; "
            "write the list again here with prune --list; nothing was changed",
            where="prune --apply", code=2)
    for number, line in enumerate(lines, start=1):
        match = re.match(r"\s*(keep\s+)?(#(\d+)\s.*)", line + " ", re.I)
        if match:
            (keep if match[1] else cold).add(int(match[3]))
            read.add(" ".join(match[2].split()))
        elif line.strip() and not line.startswith(PRUNE_LIST_HEAD):
            die(f"{path}, line {number} is neither '#ID …' nor 'keep #ID …'; nothing was changed",
                where="prune --apply", code=2)
    changed = read - {" ".join(line.split()) for line in prune_lines(conn, cold | keep)}
    if changed:  # what was read is not what would leave
        die(f"{path}: the database does not hold these records as written there: "
            f"{sorted(int(line[1:].split()[0]) for line in changed)}; delete their lines or write the "
            "list again; nothing was changed", where="prune --apply", code=2)
    return cold - keep, keep


def apply_prune(conn: sqlite3.Connection, cold: Iterable[int], keep: Iterable[int] = ()) -> None:
    """Drop the search projections of the cold records and tag the kept ones, in
    one transaction. A chunk stands for its whole file.

    Typed rows and chunk texts stay. memory_vec is rebuilt because vec0 does
    not return the space of deleted rows."""
    vec_ddl = conn.execute("SELECT sql FROM sqlite_master WHERE name='memory_vec'").fetchone()[0]
    try:
        conn.execute("BEGIN IMMEDIATE")
        for table, ids in (("cold", cold), ("kept", keep)):
            conn.execute(f"CREATE TEMP TABLE {table}(id INTEGER PRIMARY KEY)")
            conn.executemany(f"INSERT OR IGNORE INTO {table} VALUES (?)", ((i,) for i in ids))
            conn.execute(
                f"""
                INSERT OR IGNORE INTO {table} SELECT object_id FROM chunks WHERE source_id IN (
                    SELECT source_id FROM chunks WHERE object_id IN (SELECT id FROM {table}))
                """
            )
        conn.execute(
            "UPDATE index_docs SET tags = tags || ? WHERE object_id IN (SELECT id FROM kept)",
            (f",{KEEP_TAG}",),
        )
        vectors = conn.execute(
            "SELECT rowid, embedding FROM memory_vec WHERE rowid NOT IN (SELECT id FROM cold)"
        ).fetchall()
        # A replaced, void or doubtful record keeps saying so in the archive.
        conn.execute(
            "UPDATE claims SET status='archived'"
            " WHERE status='active' AND object_id IN (SELECT id FROM cold)"
        )
        conn.execute(
            """
            UPDATE sources SET source_role=? WHERE id IN (
                SELECT source_id FROM chunks WHERE object_id IN (SELECT id FROM cold))
            """,
            (ARCHIVED_SPEC_ROLE,),
        )
        conn.execute(
            "UPDATE chunks SET extraction_status='ignored' WHERE object_id IN (SELECT id FROM cold)"
        )
        conn.execute("DELETE FROM index_docs WHERE object_id IN (SELECT id FROM cold)")
        conn.execute("DELETE FROM embedding_meta WHERE object_id IN (SELECT id FROM cold)")
        conn.execute("DROP TABLE memory_vec")
        conn.execute(vec_ddl)
        conn.executemany("INSERT INTO memory_vec(rowid, embedding) VALUES (?,?)", vectors)
        conn.execute("DROP TABLE cold")
        conn.execute("DROP TABLE kept")
        conn.execute("COMMIT")
    except BaseException:
        conn.rollback()
        raise


def _compact(conn: sqlite3.Connection) -> None:
    try:  # space only; another open session may hold the file
        conn.execute("INSERT INTO memory_fts(memory_fts) VALUES('optimize')")
        conn.execute("VACUUM")
        if conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0]:
            log("done, but another session is reading the DB and memory.db itself is not updated yet: "
                "do not commit it before that session lets go")
    except sqlite3.OperationalError as exc:
        log(f"done, but the file was not compacted: {exc}")


def _event_projection(event_type: str, work: str, details: str, next_action: str) -> Dict[str, str]:
    text = details + (f" | next: {next_action}" if next_action.strip() else "")
    return {
        "title": f"{event_type} {work}".strip(),
        "summary": text,
        "body": text,
        "tags": event_type,
        "embedding_text": compose_embedding_text(
            [("Event", event_type), ("Work", work), ("Note", details), ("Next", next_action)]
        ),
    }


def restore_records(conn: sqlite3.Connection, ids: Sequence[int]) -> Dict[str, Any]:
    """Bring claims, events and reviews that left search back into it: all of the given ids or none.

    Only prune's own mark is undone: a record that was replaced, void or
    doubtful before it left comes back as such, never as an active one."""
    wanted = set(ids)
    found = {
        int(oid): (kind, project(*row))
        for kind, project, rows_sql in (
            ("claim", _claim_projection,
             "SELECT x.object_id, x.claim_type, x.statement, COALESCE(e.canonical_name, '')"
             " FROM claims x LEFT JOIN entities e ON e.object_id = x.entity_object_id"),
            ("orchestration_event", _event_projection,
             "SELECT x.object_id, x.event_type, COALESCE(t.wf_id, r.run_id, n.tranche_name, ''),"
             " x.details, x.next_action FROM orchestration_events x"
             " LEFT JOIN workflow_tasks t ON t.id = x.task_id LEFT JOIN runs r ON r.id = x.run_id"
             " LEFT JOIN tranches n ON n.id = x.tranche_id"),
            ("review_gate", _review_projection,
             "SELECT x.object_id, x.review_type, t.wf_id, x.verdict, x.findings_count, x.findings_summary"
             " FROM review_gates x JOIN workflow_tasks t ON t.id = x.task_id"),
        )
        for oid, *row in conn.execute(
            f"{rows_sql} WHERE NOT EXISTS (SELECT 1 FROM index_docs i WHERE i.object_id = x.object_id)"
        )
        if oid in wanted
    }
    missing = sorted(wanted - found.keys())
    if missing:
        die(f"not claims, events or reviews outside search: {missing}; nothing was changed "
            "(a task spec returns with ingest-docs once its file changes or its task is reopened)",
            where="prune --restore", code=2)
    vectors = call_embed_batch([doc["embedding_text"] for _, doc in found.values()])
    ts = now_utc()
    try:
        conn.execute("BEGIN IMMEDIATE")
        for (oid, (kind, doc)), vec in zip(found.items(), vectors):
            doc["tags"] += f",{KEEP_TAG}"
            conn.execute(
                "UPDATE claims SET status='active' WHERE status='archived' AND object_id=?", (oid,))
            materialize(conn, oid, kind, **doc, aliases="", ts=ts, precomputed_vec=vec)
        conn.execute("COMMIT")
    except BaseException:
        conn.rollback()
        raise
    void = _recall_retired_ids(conn, ids) | set(_recall_invalidation_sources(conn, ids))
    return {"restored": len(found), "no_longer_in_force": sorted(void)}


def similar_pairs(conn: sqlite3.Connection, limit: int) -> List[Dict[str, Any]]:
    """Closest pairs of live decisions/rules/policies, for a human-level check
    of whether the newer one replaced the older one. Age alone cannot tell."""
    rows = conn.execute(
        f"""
        WITH live AS (
            SELECT d.object_id, d.title AS text, COALESCE(d.decided_at, d.updated_at) AS ts
            FROM decisions d WHERE d.status = 'active' AND {_live_sql('d')}
            UNION ALL
            SELECT c.object_id, c.statement, c.recorded_at
            FROM claims c WHERE c.status = 'active' AND c.claim_type = 'rule' AND {_live_sql('c')}
            UNION ALL
            SELECT p.object_id, p.policy_name, p.effective_from
            FROM policies p WHERE p.status IN ('active','locked') AND {_live_sql('p', validity=False)}
        ), vecs AS MATERIALIZED (
            SELECT live.*, v.embedding FROM live JOIN memory_vec v ON v.rowid = live.object_id
        )
        SELECT a.object_id, a.ts, a.text, b.object_id, b.ts, b.text,
               vec_distance_cosine(a.embedding, b.embedding) AS distance
        FROM vecs a JOIN vecs b ON (a.ts, a.object_id) < (b.ts, b.object_id)
        ORDER BY distance LIMIT ?
        """,
        (limit,),
    ).fetchall()
    return [
        {
            "older": int(a), "older_date": time.strftime("%Y-%m-%d", time.gmtime(ats)),
            "older_text": _clip(at, 200),
            "newer": int(b), "newer_date": time.strftime("%Y-%m-%d", time.gmtime(bts)),
            "newer_text": _clip(bt, 200), "similarity": round(1 - float(dist), 3),
        }
        for a, ats, at, b, bts, bt, dist in rows
    ]


def cmd_prune(args: argparse.Namespace) -> None:
    db_path = resolve_db_path()
    conn = connect(db_path, need_vec=True)
    if args.pairs:
        json.dump({"ok": True, "pairs": similar_pairs(conn, args.pairs)}, sys.stdout,
                  ensure_ascii=False, indent=1)
        sys.stdout.write("\n")
        return
    if args.restore:
        json.dump({"ok": True, **restore_records(conn, args.restore)}, sys.stdout)
        _compact(conn)
        sys.stdout.write("\n")
        return
    if args.keep_knowledge:
        conn.execute("INSERT OR REPLACE INTO meta(key, value) VALUES (?, ?)",
                     (KEEP_KNOWLEDGE_KEY, args.keep_knowledge))
        conn.commit()
    plan = prune_candidates(conn)
    due = {oid for ids in plan.values() for oid in ids}
    result: Dict[str, Any] = {
        "ok": True,
        "applied": False,
        "keep_knowledge": keeps_knowledge(conn),
        "due": {name: len(ids) for name, ids in plan.items()},
        "total": len(due),
        "in_search_before": conn.execute("SELECT COUNT(*) FROM index_docs").fetchone()[0],
        "size_mib_before": round(db_path.stat().st_size / 1048576, 1),
    }
    flow = (
        "memgraph prune --list FILE writes every record that is due, in full (FILE outside any "
        "repository); read every line; put 'keep ' before a record that a future session may need "
        "and delete the lines you did not read, but not the first one: it names this database, and "
        "every part of a split list needs it; then memgraph prune --apply FILE. Nothing is deleted "
        "from the database: recall --archived finds it, prune --restore ID returns a claim, an "
        "event or a review"
    )
    if args.list:
        root = target_repo_root()
        folder = Path(os.path.realpath(args.list)).parent
        # Git answers for every tree: this one may be a worktree inside the main repository.
        if (any(_same_file(parent, root) for parent in (folder, *folder.parents))
                or _ingest_git_toplevel(folder)):
            die(f"{args.list} is inside a repository, where it could be committed; "
                "name a file outside it", where="prune --list", code=2)
        lines = prune_lines(conn, due)
        try:
            with open(args.list, "x", encoding="utf-8", newline="\n") as out:  # never over your marks
                out.writelines(line + "\n" for line in [f"{PRUNE_LIST_HEAD}{db_path}", *lines])
        except OSError as exc:
            die(f"cannot write {args.list}: {exc}", where="prune --list", code=2)
        result.update(file=args.list, lines=len(lines), characters=sum(map(len, lines)), next=flow)
    elif args.apply is None:
        result["next"] = flow
    elif not args.apply:
        die(f"--apply needs the file you have read: {flow}", where="prune --apply", code=2)
    else:
        cold, keep = read_prune_list(conn, args.apply, db_path)
        listed = len(cold | keep)
        cold &= due
        # A spec leaves as a file: one section not read or kept holds all of it.
        source = dict(conn.execute("SELECT object_id, source_id FROM chunks"))
        held = {source[oid] for oid in due - cold if oid in source}
        cold = {oid for oid in cold if source.get(oid) not in held}
        keep &= {row[0] for row in conn.execute("SELECT object_id FROM index_docs")}
        if cold or keep:
            apply_prune(conn, cold, keep)
            _compact(conn)
        result.update(
            applied=True, left_search=len(cold), kept=len(keep), untouched=listed - len(cold | keep),
            in_search_after=conn.execute("SELECT COUNT(*) FROM index_docs").fetchone()[0],
            size_mib_after=round(db_path.stat().st_size / 1048576, 1),
        )
    json.dump(result, sys.stdout, ensure_ascii=False)
    sys.stdout.write("\n")


def archived_fact_matches(conn: sqlite3.Connection, query: str) -> int:
    """Archived facts holding most of the query words: what recall no longer shows."""
    words = {w for w in re.findall(r"\w+", query.casefold()) if len(w) > 2}
    if not words:
        return 0
    rows = conn.execute(
        f"""
        SELECT c.statement FROM claims c
        WHERE c.claim_type='fact' AND c.status NOT IN ('superseded','invalidated') AND {_live_sql("c")}
          AND NOT EXISTS (SELECT 1 FROM index_docs i WHERE i.object_id = c.object_id)
        """
    )
    return sum(
        sum(word in folded for word in words) * 3 >= len(words) * 2
        for folded in (str(row[0]).casefold() for row in rows)
    )


def recall_archived(args: argparse.Namespace) -> None:
    """Word search over records without a search projection (including closed tasks). No API call."""
    conn = connect(resolve_db_path())
    # A two-letter word counts only at the start of a word, a longer one anywhere.
    words = [re.compile(w if len(w) > 2 else rf"\b{w}")
             for w in re.findall(r"\w\w+", args.query.casefold())]
    has_tm = _has_table(conn, "task_meta")
    has_prov = _has_table(conn, "record_provenance")
    task_text_expr = "t.title || ' ' || t.summary"
    task_joins = ""
    if has_tm:
        task_text_expr += " || ' ' || COALESCE(tm.outcome_summary, '') || ' ' || COALESCE(tm.closed_reason, '')"
        task_joins += " LEFT JOIN task_meta tm ON tm.task_object_id = t.object_id"
    if has_prov:
        task_text_expr += " || ' ' || COALESCE(rp.verbatim_text, '')"
        task_joins += " LEFT JOIN record_provenance rp ON rp.object_id = t.object_id"
    rows = conn.execute(
        f"""
        SELECT x.object_id, x.kind, x.ts, x.text, x.status FROM (
            SELECT object_id, 'claim' AS kind, recorded_at AS ts, statement AS text,
                   CASE WHEN valid_until <= unixepoch() THEN 'expired' ELSE status END AS status
            FROM claims
            UNION ALL
            SELECT t.object_id, 'task', COALESCE(t.closed_at, t.updated_at, t.created_at),
                   {task_text_expr}, t.status
            FROM tasks t{task_joins}
            UNION ALL
            SELECT object_id, 'decision', COALESCE(decided_at, updated_at, created_at),
                   title || ' ' || summary || ' ' || decision_text, status
            FROM decisions
            UNION ALL
            SELECT object_id, 'orchestration_event', happened_at, details || ' ' || next_action, ''
            FROM orchestration_events
            UNION ALL
            SELECT object_id, 'review_gate', created_at, findings_summary, '' FROM review_gates
            UNION ALL
            SELECT object_id, 'chunk', imported_at, heading_path || ' ' || body, '' FROM chunks
        ) x WHERE NOT EXISTS (SELECT 1 FROM index_docs i WHERE i.object_id = x.object_id)
        """
    ).fetchall()
    scored = []
    for oid, kind, ts, text, status in rows:
        folded = str(text).casefold()
        matched = sum(bool(word.search(folded)) for word in words)
        if matched:
            scored.append((matched, int(ts), int(oid), str(kind), str(text), str(status)))
    scored.sort(reverse=True)
    scored = scored[: max(1, int(args.k))]
    replaced = _recall_invalidation_sources(conn, [row[2] for row in scored])
    hits = [
        {"object_id": oid, "object_type": kind, "date": time.strftime("%Y-%m-%d", time.gmtime(ts)),
         "words_matched": f"{matched}/{len(words)}", **_recall_text(oid, "text", text),
         **({"status": status} if status not in ("", "active", "archived") else {}),
         **({"invalidated_by": replaced[oid]} if oid in replaced else {})}
        for matched, ts, oid, kind, text, status in scored
    ]
    json.dump({"ok": True, "query": args.query, "archived": True, "count": len(hits), "hits": hits},
              sys.stdout, ensure_ascii=False)
    sys.stdout.write("\n")


def cmd_recall(args: argparse.Namespace) -> None:
    query = args.query
    if not query or not query.strip():
        die("empty query", where="recall", code=2)
    if args.archived:
        recall_archived(args)
        return
    requested_top_k = max(1, int(args.k))
    top_k = min(requested_top_k, MAX_SQLITE_VEC_K)
    vector_k_requested = max(top_k * 5, top_k)
    vector_k = min(vector_k_requested, MAX_SQLITE_VEC_K)
    if top_k != requested_top_k:
        log(
            "recall: --k clamped "
            f"from {requested_top_k} to {top_k} "
            f"(sqlite-vec limit is {MAX_SQLITE_VEC_K + 1})"
        )
    elif vector_k != vector_k_requested:
        log(
            "recall: vector k clamped "
            f"from {vector_k_requested} to {vector_k} "
            f"(requested --k {top_k}; sqlite-vec limit is {MAX_SQLITE_VEC_K + 1})"
        )

    conn = connect(resolve_db_path(), need_vec=True)

    # Vector leg
    vec_rows: List[Tuple[int, float]] = []
    vec_enabled = True
    try:
        vec = call_embed(query)
        vec_json = json.dumps(vec, separators=(",", ":"))
        try:
            vec_rows = [
                (int(r[0]), float(r[1]))
                for r in conn.execute(
                    """
                    SELECT rowid, distance
                    FROM memory_vec
                    WHERE embedding MATCH vec_f32(?) AND k = ?
                    ORDER BY distance
                    """,
                    (vec_json, vector_k),
                )
            ]
        except sqlite3.OperationalError as e:
            log(f"vector leg disabled after k={vector_k}: {e}")
            vec_enabled = False
    except SystemExit:
        raise

    # Lexical leg
    def escape_fts(q: str) -> str:
        toks = [t for t in q.replace('"', " ").split() if t]
        if not toks:
            return '""'
        return " OR ".join(f'"{t}"' for t in toks)

    fts_query = escape_fts(query)
    fts_rows: List[Tuple[int, float]] = []
    try:
        fts_rows = [
            (int(r[0]), float(r[1]))
            for r in conn.execute(
                """
                SELECT rowid, rank
                FROM memory_fts
                WHERE memory_fts MATCH ?
                ORDER BY rank
                LIMIT ?
                """,
                (fts_query, top_k * 5),
            )
        ]
    except sqlite3.OperationalError as e:
        log(f"fts leg failed: {e}")

    # RRF fusion
    score: Dict[int, float] = {}
    for rank, (oid, _) in enumerate(vec_rows, start=1):
        score[oid] = score.get(oid, 0.0) + 1.0 / (RRF_K + rank)
    for rank, (oid, _) in enumerate(fts_rows, start=1):
        score[oid] = score.get(oid, 0.0) + 1.0 / (RRF_K + rank)

    if not score:
        json.dump(
            {
                "ok": True,
                "query": query,
                "vector_leg": vec_enabled,
                "count": 0,
                "hits": [],
            },
            sys.stdout,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
        return

    ordered = sorted(score.items(), key=lambda kv: kv[1], reverse=True)
    ids = [oid for oid, _ in ordered]

    type_filter: Optional[List[str]] = None
    if args.type:
        type_filter = [t.strip() for t in args.type.split(",") if t.strip()]

    placeholders = ",".join("?" * len(ids))
    rows = conn.execute(
        f"""
        SELECT object_id, object_type, title, summary, body, tags, status, agent_role
        FROM {_INDEX_WITH_STATUS}
        WHERE object_id IN ({placeholders})
        """,
        ids,
    ).fetchall()
    by_id = {int(r[0]): r for r in rows}
    source_metadata = _recall_source_metadata(conn, ids)
    invalidation_sources = _recall_invalidation_sources(conn, ids)
    retired_ids = _recall_retired_ids(conn, ids)
    directive_texts = _recall_directive_texts(conn, by_id)
    ranked_scores = _rank_recall_scores(ordered, source_metadata)

    hits: List[Dict[str, Any]] = []
    for oid, adjusted_score, raw_score, authority_weight in ranked_scores:
        if oid not in by_id:
            continue
        _, otype, title, summary, body, tags, status, agent = by_id[oid]
        if type_filter and otype not in type_filter:
            continue
        if (oid in invalidation_sources or oid in retired_ids) and not args.include_invalidated:
            continue
        if status:
            summary, body, tags = _status_texts(summary, body, tags, status, agent)
        if oid in directive_texts:
            text_fields = {"summary": directive_texts[oid]}
        else:
            text_fields = _recall_text(oid, "summary", summary, body)
        hit = {
            "object_id": int(oid),
            "object_type": otype,
            "title": title,
            **text_fields,
            "tags": tags,
            "score": round(float(adjusted_score), 6),
            "raw_score": round(float(raw_score), 6),
            "authority_weight": authority_weight,
        }
        if oid in source_metadata:
            hit.update(source_metadata[oid])
        if oid in invalidation_sources:
            hit["invalidated_by"] = invalidation_sources[oid]
        if oid in retired_ids:
            hit["retired"] = True
        hits.append(hit)
        if len(hits) >= top_k:
            break

    output = {
        "ok": True,
        "query": query,
        "vector_leg": vec_enabled,
        "top_k": top_k,
        "count": len(hits),
        "hits": hits,
    }
    archived = archived_fact_matches(conn, query)
    if archived:
        output["archived_facts"] = f"{archived} older facts also match: recall --archived"
    json.dump(output, sys.stdout, ensure_ascii=False)
    sys.stdout.write("\n")


def cmd_next_wf(args: argparse.Namespace) -> None:
    conn = connect(resolve_db_path())
    n = conn.execute(
        "SELECT COALESCE(MAX(sequence_no),0)+1 FROM workflow_tasks"
    ).fetchone()[0]
    json.dump(
        {"ok": True, "sequence_no": int(n), "wf_id": f"WF-{int(n)}"},
        sys.stdout,
    )
    sys.stdout.write("\n")


def cmd_next_run(args: argparse.Namespace) -> None:
    conn = connect(resolve_db_path())
    n = conn.execute("SELECT COALESCE(MAX(sequence_no),0)+1 FROM runs").fetchone()[0]
    today = time.strftime("%Y-%m-%d", time.gmtime())
    json.dump(
        {
            "ok": True,
            "sequence_no": int(n),
            "run_id": f"run-{int(n):03d}_{today}",
            "run_date": today,
        },
        sys.stdout,
    )
    sys.stdout.write("\n")


def cmd_policy(args: argparse.Namespace) -> None:
    conn = connect(resolve_db_path())
    frag = f"%{args.fragment}%"
    rows = conn.execute(
        """
        SELECT object_id, policy_name, scope, status, effective_from, source_file,
               policy_text
        FROM policies
        WHERE policy_name LIKE ? OR policy_text LIKE ?
        ORDER BY effective_from DESC
        """,
        (frag, frag),
    ).fetchall()
    # A policy replaced through an edge keeps its own status 'active': say what holds.
    replaced = _recall_invalidation_sources(conn, [r[0] for r in rows])
    hits = [
        {
            "object_id": r[0],
            "policy_name": r[1],
            "scope": r[2],
            "status": "superseded" if r[0] in replaced else r[3],
            **({"invalidated_by": replaced[r[0]]} if r[0] in replaced else {}),
            "effective_from": r[4],
            "source_file": r[5],
            "policy_text": r[6],
        }
        for r in sorted(rows, key=lambda r: r[0] in replaced)
    ]
    json.dump({"ok": True, "count": len(hits), "hits": hits}, sys.stdout, ensure_ascii=False)
    sys.stdout.write("\n")


def cmd_entity(args: argparse.Namespace) -> None:
    conn = connect(resolve_db_path())
    _hide_replaced(conn)
    name = args.name.strip().lower()
    row = conn.execute(
        """
        SELECT id, object_id, entity_type, canonical_name, display_name,
               aliases_json, summary, status
        FROM entities
        WHERE LOWER(canonical_name) = ?
           OR EXISTS (
               SELECT 1 FROM json_each(aliases_json)
               WHERE LOWER(value) = ?
           )
        """,
        (name, name),
    ).fetchone()
    if not row:
        json.dump({"ok": True, "found": False}, sys.stdout)
        sys.stdout.write("\n")
        return
    (ent_id, object_id, etype, canonical, display, aliases, summary, status) = row
    claims = [
        dict(zip(["statement", "claim_type", "status", "confidence"], r))
        for r in conn.execute(
            """
            SELECT statement, claim_type, status, confidence
            FROM claims
            WHERE entity_object_id = ? AND status = 'active'
            ORDER BY recorded_at DESC
            """,
            (object_id,),
        )
    ]
    events = [
        dict(zip(["event_type", "title", "happened_at"], r))
        for r in conn.execute(
            """
            SELECT event_type, title, happened_at
            FROM events
            WHERE entity_object_id = ?
            ORDER BY happened_at DESC
            """,
            (object_id,),
        )
    ]
    json.dump(
        {
            "ok": True,
            "found": True,
            "entity": {
                "id": ent_id,
                "object_id": object_id,
                "entity_type": etype,
                "canonical_name": canonical,
                "display_name": display,
                "aliases": json.loads(aliases or "[]"),
                "summary": summary,
                "status": status,
            },
            "active_claims": claims,
            "recent_events": events,
        },
        sys.stdout,
        ensure_ascii=False,
    )
    sys.stdout.write("\n")


def cmd_timeline(args: argparse.Namespace) -> None:
    if not args.run and not args.wf:
        die("timeline requires --run or --wf", where="timeline", code=2)
    conn = connect(resolve_db_path())
    where = []
    params: List[Any] = []
    if args.run:
        where.append("r.run_id = ?")
        params.append(args.run)
    if args.wf:
        where.append("wt.wf_id = ?")
        params.append(args.wf)
    rows = conn.execute(
        f"""
        SELECT oe.happened_at, oe.event_type, wt.wf_id, r.run_id,
               oe.agent_role, oe.previous_pushed_sha,
               oe.details, oe.next_action,
               oe.source_file, oe.source_line
        FROM orchestration_events oe
        LEFT JOIN workflow_tasks wt ON wt.id = oe.task_id
        LEFT JOIN runs r ON r.id = oe.run_id
        WHERE {' AND '.join(where)}
        ORDER BY oe.happened_at ASC, oe.id ASC
        """,
        params,
    ).fetchall()
    hits = [
        dict(
            zip(
                [
                    "happened_at",
                    "event_type",
                    "wf_id",
                    "run_id",
                    "agent_role",
                    "previous_pushed_sha",
                    "details",
                    "next_action",
                    "source_file",
                    "source_line",
                ],
                r,
            )
        )
        for r in rows
    ]
    json.dump({"ok": True, "count": len(hits), "events": hits}, sys.stdout, ensure_ascii=False)
    sys.stdout.write("\n")


TYPED_TABLE_BY_OBJECT_TYPE = {
    "policy": "policies",
    "decision": "decisions",
    "claim": "claims",
    "run": "runs",
    "tranche": "tranches",
    "workflow_task": "workflow_tasks",
    "orchestration_event": "orchestration_events",
    "review_gate": "review_gates",
    "entity": "entities",
    "event": "events",
    "task": "tasks",
    "view": "generated_views",
    "chunk": "chunks",
    "source": "sources",
}


def _row_to_dict(conn: sqlite3.Connection, table: str, row: Tuple) -> Dict[str, Any]:
    cols = [c[1] for c in conn.execute(f"PRAGMA table_info({table})").fetchall()]
    return dict(zip(cols, row))


def _row_says(row: Dict[str, Any], text: str) -> bool:
    """The typed row already holds this index text: inside one value, or as
    several values under their column names, the way index bodies are composed."""
    values = sorted((v for v in row.values() if isinstance(v, str) and v), key=len, reverse=True)
    if any(text in value for value in values):
        return True
    for value in values:
        text = text.replace(value, " ")
    return set(re.findall(r"\w+", text.casefold())) <= set(re.split(r"[_ ]", " ".join(row)))


def cmd_show(args: argparse.Namespace) -> None:
    """Return the full, untruncated representation of one object, each text once.

    Includes: objects row, the typed structured-table row, the index_docs entry
    (its summary and body only where they say more than the typed row), the
    primary_evidence_chunk body (for claim/decision/workflow_task when set), and
    every relation touching the object (incoming + outgoing) with the peer's
    title and object_type.
    """
    conn = connect(resolve_db_path(), need_vec=False)
    raw_id = str(args.object_id).strip()
    if raw_id.lower().startswith("hold:"):
        try:
            hid = int(raw_id.split(":", 1)[1])
        except ValueError:
            die(f"invalid hold id '{raw_id}'", where="show", code=2)
        holds = [h for h in _active_holds(conn, include_all=True) if h["hold_id"] == hid]
        if not holds:
            die(f"hold {hid} not found", where="show", code=2)
        json.dump({"ok": True, "hold": holds[0]}, sys.stdout, ensure_ascii=False, indent=2)
        sys.stdout.write("\n")
        return
    if raw_id.lower().startswith("approval:"):
        try:
            aid = int(raw_id.split(":", 1)[1])
        except ValueError:
            die(f"invalid approval id '{raw_id}'", where="show", code=2)
        apps = [a for a in _active_approvals(conn, include_all=True) if a["approval_id"] == aid]
        if not apps:
            die(f"approval {aid} not found", where="show", code=2)
        json.dump({"ok": True, "approval": apps[0]}, sys.stdout, ensure_ascii=False, indent=2)
        sys.stdout.write("\n")
        return

    if raw_id.lower().startswith("utterance:"):
        try:
            uid = int(raw_id.split(":", 1)[1])
        except ValueError:
            die(f"invalid utterance id '{raw_id}'", where="show", code=2)
        if not _has_table(conn, "owner_utterances"):
            die("owner_utterances table missing", where="show", code=2)
        urow = conn.execute("SELECT * FROM owner_utterances WHERE id = ?", (uid,)).fetchone()
        if not urow:
            die(f"utterance {uid} not found", where="show", code=2)
        udict = _row_to_dict(conn, "owner_utterances", urow)
        derived_objects: List[Dict[str, Any]] = []
        if _has_table(conn, "record_provenance") and "utterance_id" in _table_columns(conn, "record_provenance"):
            for oid_row in conn.execute(
                """
                SELECT rp.object_id, o.object_type
                FROM record_provenance rp JOIN objects o ON o.id = rp.object_id
                WHERE rp.utterance_id = ? ORDER BY rp.object_id ASC
                """,
                (uid,),
            ).fetchall():
                derived_objects.append({"object_id": int(oid_row[0]), "object_type": str(oid_row[1])})
        derived_holds: List[int] = []
        if _has_table(conn, "holds") and "utterance_id" in _table_columns(conn, "holds"):
            derived_holds = [int(r[0]) for r in conn.execute("SELECT id FROM holds WHERE utterance_id=? ORDER BY id ASC", (uid,)).fetchall()]
        derived_approvals: List[int] = []
        if _has_table(conn, "approvals") and "utterance_id" in _table_columns(conn, "approvals"):
            derived_approvals = [int(r[0]) for r in conn.execute("SELECT id FROM approvals WHERE utterance_id=? ORDER BY id ASC", (uid,)).fetchall()]
        json.dump(
            {
                "ok": True,
                "utterance": udict,
                "derived_objects": derived_objects,
                "derived_holds": derived_holds,
                "derived_approvals": derived_approvals,
            },
            sys.stdout,
            ensure_ascii=False,
            indent=2,
        )
        sys.stdout.write("\n")
        return

    try:
        obj_id = int(raw_id)
    except (TypeError, ValueError):
        die(
            f"object_id must be an integer (or hold:N / approval:N / utterance:N), got '{args.object_id}'",
            where="show",
            code=2,
        )

    obj_row = conn.execute(
        "SELECT id, object_type, created_at, updated_at FROM objects WHERE id = ?",
        (obj_id,),
    ).fetchone()
    if not obj_row:
        die(f"object {obj_id} not found", where="show", code=2)

    object_type = obj_row[1]
    result: Dict[str, Any] = {
        "object_id": int(obj_row[0]),
        "object_type": object_type,
        "created_at": obj_row[2],
        "updated_at": obj_row[3],
    }
    replaced_by = _recall_invalidation_sources(conn, [obj_id])
    if replaced_by:
        result["invalidated_by"] = replaced_by[obj_id]

    typed_table = TYPED_TABLE_BY_OBJECT_TYPE.get(object_type)
    typed_dict: Dict[str, Any] = {}
    evidence_chunk_id: Optional[int] = None
    if typed_table:
        typed_row = conn.execute(
            f"SELECT * FROM {typed_table} WHERE object_id = ?",
            (obj_id,),
        ).fetchone()
        if typed_row is not None:
            typed_dict = _row_to_dict(conn, typed_table, typed_row)
            typed_dict.pop("normalized_statement", None)  # the statement in lower case
            result["typed"] = typed_dict
            if typed_dict.get("primary_evidence_chunk_id"):
                try:
                    evidence_chunk_id = int(typed_dict["primary_evidence_chunk_id"])
                except (TypeError, ValueError):
                    evidence_chunk_id = None

    idx_row = conn.execute(
        "SELECT title, summary, body, tags, aliases, indexed_at FROM index_docs WHERE object_id = ?",
        (obj_id,),
    ).fetchone()
    if idx_row is not None:
        if object_type in ("workflow_task", "run", "tranche") and typed_dict:
            title, *texts, aliases, indexed_at = idx_row
            texts = _status_texts(*texts, typed_dict["status"], typed_dict.get("agent_role"))
            idx_row = (title, *texts, aliases, indexed_at)
        index_doc = dict(zip(["title", "summary", "body", "tags", "aliases", "indexed_at"], idx_row))
        for field in ("summary", "body"):
            if _row_says(typed_dict, index_doc[field]):
                del index_doc[field]
        result["index_doc"] = index_doc

    if evidence_chunk_id is not None:
        chunk_row = conn.execute(
            """
            SELECT c.id, c.object_id, c.source_id, c.chunk_order, c.heading_path, c.body,
                   c.detected_date, c.extraction_status, c.content_hash, c.imported_at,
                   s.path, s.source_category, s.source_role
            FROM chunks c LEFT JOIN sources s ON s.id = c.source_id
            WHERE c.object_id = ?
            """,
            (evidence_chunk_id,),
        ).fetchone()
        if chunk_row is not None:
            result["primary_evidence_chunk"] = dict(
                zip(
                    [
                        "id", "object_id", "source_id", "chunk_order", "heading_path", "body",
                        "detected_date", "extraction_status", "content_hash", "imported_at",
                        "source_path", "source_type", "source_role",
                    ],
                    chunk_row,
                )
            )

    outgoing = [
        dict(
            zip(
                ["relation", "target_object_id", "target_object_type", "target_title",
                 "confidence", "status", "evidence_chunk_id", "created_at"],
                r,
            )
        )
        for r in conn.execute(
            """
            SELECT r.relation, r.target_object_id, o.object_type, i.title,
                   r.confidence, r.status, r.evidence_chunk_id, r.created_at
            FROM relations r
            LEFT JOIN objects o ON o.id = r.target_object_id
            LEFT JOIN index_docs i ON i.object_id = r.target_object_id
            WHERE r.source_object_id = ?
            ORDER BY r.created_at ASC, r.id ASC
            """,
            (obj_id,),
        )
    ]
    incoming = [
        dict(
            zip(
                ["relation", "source_object_id", "source_object_type", "source_title",
                 "confidence", "status", "evidence_chunk_id", "created_at"],
                r,
            )
        )
        for r in conn.execute(
            """
            SELECT r.relation, r.source_object_id, o.object_type, i.title,
                   r.confidence, r.status, r.evidence_chunk_id, r.created_at
            FROM relations r
            LEFT JOIN objects o ON o.id = r.source_object_id
            LEFT JOIN index_docs i ON i.object_id = r.source_object_id
            WHERE r.target_object_id = ?
            ORDER BY r.created_at ASC, r.id ASC
            """,
            (obj_id,),
        )
    ]
    result["relations"] = {"outgoing": outgoing, "incoming": incoming}
    if _has_table(conn, "record_provenance"):
        prow = conn.execute(
            "SELECT * FROM record_provenance WHERE object_id = ?", (obj_id,)
        ).fetchone()
        if prow is not None:
            prov_dict = _row_to_dict(conn, "record_provenance", prow)
            if prov_dict.get("verbatim_text") and _row_says(typed_dict, prov_dict["verbatim_text"]):
                del prov_dict["verbatim_text"]
            result["provenance"] = prov_dict
            utt_id = prov_dict.get("utterance_id")
            if utt_id is not None and _has_table(conn, "owner_utterances"):
                urow = conn.execute(
                    "SELECT id, source_ref, full_verbatim, recorded_at, verification_level "
                    "FROM owner_utterances WHERE id = ?",
                    (int(utt_id),),
                ).fetchone()
                if urow:
                    result["original_utterance"] = {
                        "utterance_id": int(urow[0]),
                        "source_ref": str(urow[1] or ""),
                        "full_verbatim": str(urow[2] or ""),
                        "recorded_at": int(urow[3] or 0),
                        "verification_level": str(urow[4] or "declared"),
                    }
    if object_type == "task":
        if _has_table(conn, "task_meta"):
            tmrow = conn.execute(
                "SELECT * FROM task_meta WHERE task_object_id = ?", (obj_id,)
            ).fetchone()
            if tmrow is not None:
                result["task_meta"] = _row_to_dict(conn, "task_meta", tmrow)
        if _has_table(conn, "task_workflow_links"):
            result["linked_wfs"] = [
                str(w[0])
                for w in conn.execute(
                    """
                    SELECT wt.wf_id FROM task_workflow_links twl
                    JOIN workflow_tasks wt ON wt.id = twl.workflow_task_id
                    WHERE twl.task_object_id = ?
                    ORDER BY wt.sequence_no ASC
                    """,
                    (obj_id,),
                ).fetchall()
            ]

    json.dump({"ok": True, "object": result}, sys.stdout, ensure_ascii=False, indent=2)
    sys.stdout.write("\n")


# ---------------------------------------------------------------------------
# Write commands


def cmd_write_decision(args: argparse.Namespace) -> None:
    ts = now_utc()
    title = args.title.strip()
    summary = args.summary.strip()
    decision = args.decision.strip()
    rationale = (args.rationale or "").strip()
    consequences = (args.consequences or "").strip()
    if not (title and summary and decision):
        die("write-decision requires --title, --summary, --decision", where="write-decision", code=2)

    embedding_text = compose_embedding_text(
        [
            ("Title", title),
            ("Summary", summary),
            ("Decision", decision),
            ("Rationale", rationale),
            ("Consequences", consequences),
        ]
    )

    if args.dry_run:
        json.dump(
            {
                "ok": True,
                "dry_run": True,
                "object_type": "decision",
                "embedding_text": embedding_text,
                "embedding_text_hash": sha256_text(embedding_text),
            },
            sys.stdout,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
        return

    actor = getattr(args, "actor", "agent") or "agent"
    if actor not in ("agent", "megaorchestrator"):
        die(
            "write-decision records an agent/megaorchestrator decision only (--actor agent|megaorchestrator); "
            "owner directives belong in write-policy, open-order, set-hold, or create-approval",
            where="write-decision",
            code=3,
        )
    tags = (args.tags or "").strip()
    if getattr(args, "durable", False):
        tag_parts = [t for t in tags.split(",") if t]
        if "durable" not in tag_parts:
            tag_parts.append("durable")
        tags = ",".join(tag_parts)

    conn = connect(resolve_db_path(), need_vec=True)
    try:
        conn.execute("BEGIN IMMEDIATE")
        obj_id = insert_object(conn, "decision", ts)
        conn.execute(
            """
            INSERT INTO decisions(
                object_id, title, summary, decision_text, rationale, consequences,
                status, decided_at, valid_from, valid_until,
                primary_evidence_chunk_id, created_at, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            (
                obj_id,
                title,
                summary,
                decision,
                rationale,
                consequences,
                args.status,
                ts,
                args.valid_from or ts,
                args.valid_until,
                args.evidence_chunk,
                ts,
                ts,
            ),
        )
        _record_provenance(
            conn,
            obj_id,
            actor=actor,
            source_session=(getattr(args, "source_session", "") or "").strip(),
            source_ref=(getattr(args, "source_ref", "") or "").strip(),
            verbatim_text=decision,
            scope=(getattr(args, "scope", "") or ("durable" if getattr(args, "durable", False) else "")).strip(),
            ts=ts,
        )
        materialize(
            conn,
            obj_id,
            "decision",
            title=title,
            summary=summary,
            body=decision + ("\n\nRationale:\n" + rationale if rationale else "")
                 + ("\n\nConsequences:\n" + consequences if consequences else ""),
            tags=tags,
            aliases="",
            embedding_text=embedding_text,
            ts=ts,
        )
        if getattr(args, "order_id", None) is not None:
            add_relation(conn, obj_id, "relates_to", int(args.order_id))
        for rel_target in args.relates_to or []:
            add_relation(conn, obj_id, args.relation or "relates_to", int(rel_target))
        conn.execute("COMMIT")
    except BaseException:
        conn.rollback()
        raise
    json.dump({"ok": True, "object_id": obj_id, "type": "decision", "actor": actor}, sys.stdout)
    sys.stdout.write("\n")


def _claim_projection(claim_type: str, statement: str, entity: str) -> Dict[str, str]:
    return {
        "title": f"[{claim_type}] {statement[:80]}",
        "summary": statement,
        "body": statement,
        "tags": claim_type + (f",entity:{entity}" if entity else ""),
        "embedding_text": compose_embedding_text(
            [("ClaimType", claim_type), ("Statement", statement), ("Entity", entity)]
        ),
    }


def cmd_write_claim(args: argparse.Namespace) -> None:
    ts = now_utc()
    statement = args.statement.strip()
    if not statement:
        die("write-claim requires --statement", where="write-claim", code=2)
    claim_type = args.type
    if claim_type not in {"fact", "requirement", "constraint", "assumption",
                          "rule", "observation", "gotcha", "risk", "status"}:
        die(f"invalid --type {claim_type}", where="write-claim", code=2)
    # Never auto-assign owner authorship: omitted --actor always defaults to "agent".
    raw_actor = getattr(args, "actor", None)
    actor = raw_actor if raw_actor else "agent"
    origin_db = (getattr(args, "origin_db", "") or "").strip()
    origin_id_raw = getattr(args, "origin_id", None)
    utterance_id = getattr(args, "utterance_id", None)
    allow_legacy_claim = bool(getattr(args, "allow_legacy_claim", False))
    verification_level = "declared"
    verified_at: Optional[int] = None
    origin_id_int: Optional[int] = None
    origin_ref_canon = ""
    session_log_ref = ""
    norm_origin_db = _canonical_origin_db(origin_db)
    permanence_reason = (getattr(args, "permanence_reason", "") or "").strip()
    source_ref = (getattr(args, "source_ref", "") or "").strip()
    verify_session_log_path = (getattr(args, "verify_session_log", "") or "").strip()

    if claim_type == "rule":
        conn_chk = connect(resolve_db_path(), need_vec=False) if utterance_id is not None else None
        try:
            validated = _validate_standing_rule_write(
                actor=raw_actor,
                stored_text=statement,
                verbatim_arg=(getattr(args, "verbatim", "") or ""),
                permanence_reason=permanence_reason,
                source_ref=source_ref,
                origin_db=origin_db,
                origin_ref_raw=origin_id_raw,
                verify_origin=bool(getattr(args, "verify_origin", False)),
                verify_session_log=verify_session_log_path,
                allow_legacy_claim=allow_legacy_claim,
                utterance_id=utterance_id,
                conn_for_utterance=conn_chk,
                where="write-claim",
            )
        finally:
            if conn_chk is not None:
                conn_chk.close()
        actor = validated["actor"]
        permanence_reason = validated["permanence_reason"]
        source_ref = validated["source_ref"]
        norm_origin_db = validated["origin_db"]
        origin_id_int = validated["origin_id"]
        origin_ref_canon = validated["origin_ref"]
        session_log_ref = validated["session_log_ref"]
        verification_level = validated["verification_level"]
        verified_at = validated["verified_at"]
    else:
        if origin_id_raw is not None and str(origin_id_raw).strip():
            okind, onum, origin_ref_canon = _parse_origin_ref(origin_id_raw, where="write-claim")
            origin_id_int = onum if okind == "object" else None
        if utterance_id is not None:
            conn_u = connect(resolve_db_path(), need_vec=False)
            try:
                uinfo = _verify_utterance_binding(
                    conn_u,
                    int(utterance_id),
                    (getattr(args, "verbatim", "") or statement),
                    where="write-claim",
                )
                if uinfo.get("verification_level") == "verified":
                    verification_level = "verified"
                    verified_at = ts
                    session_log_ref = uinfo.get("session_log_ref", "")
            finally:
                conn_u.close()
        if getattr(args, "verify_origin", False):
            ver = _verify_origin_record(
                origin_db,
                origin_id_raw,
                (getattr(args, "verbatim", "") or statement),
                expected_actor=actor,
                allow_legacy_claim=allow_legacy_claim,
                where="write-claim",
            )
            orig_vl = str(ver.get("origin_verification_level") or "declared")
            if orig_vl != "declared":
                verification_level = "verified"
                verified_at = ts
            norm_origin_db = ver["origin_db"]
            origin_id_int = ver["origin_id"]
            origin_ref_canon = ver["origin_ref"]
        elif verify_session_log_path:
            sver = _verify_session_log(
                verify_session_log_path,
                (getattr(args, "verbatim", "") or statement),
                where="write-claim",
            )
            verification_level = "verified"
            verified_at = ts
            session_log_ref = sver["session_log_ref"]

    # M4: If write-claim simultaneously creates supersedes/invalidates edges onto any
    # owner-authority target, run the exact same unified authorization check BEFORE writing!
    rel_kind = args.relation or "about"
    rel_auth_map: Dict[int, Dict[str, Any]] = {}
    if rel_kind in ("supersedes", "invalidates") and (args.relates_to or []):
        conn_rel = connect(resolve_db_path(), need_vec=False)
        try:
            for rel_target_raw in args.relates_to:
                rt = int(rel_target_raw)
                if _is_owner_authority_target(conn_rel, rt):
                    if claim_type != "rule" or actor != "owner":
                        die(
                            f"authority violation: claim ({claim_type}, actor={actor}) cannot "
                            f"{rel_kind} owner-authority record #{rt}",
                            where="write-claim",
                            code=3,
                        )
                    if verification_level != "verified":
                        die("new rule requires its own verified source", where="write-claim", code=3)
                    _tl, teff, tcr, ttitle, _tt = _object_live_and_timestamp(conn_rel, rt)
                    rel_auth_map[rt] = _verify_owner_change_auth(
                        conn_rel,
                        target_oid=rt,
                        target_title=ttitle,
                        target_min_ts=max(teff, tcr),
                        allowed_approval_actions=("supersede_directive" if args.relation == "supersedes" else "invalidate_directive",),
                        approval_id=getattr(args, "approval_id", None),
                        approval_token=(getattr(args, "approval_token", "") or ""),
                        auth_id=None,
                        auth_verbatim=statement,
                        origin_db=origin_db,
                        origin_id=origin_id_raw,
                        verify_origin=False,
                        verify_session_log=verify_session_log_path,
                        require_target_mention=True,
                        intent="change_directive",
                        where="write-claim",
                    )
        finally:
            conn_rel.close()

    entity_object_id: Optional[int] = None
    if args.entity:
        conn_pre = connect(resolve_db_path())
        row = conn_pre.execute(
            "SELECT object_id FROM entities WHERE LOWER(canonical_name)=?",
            (args.entity.lower(),),
        ).fetchone()
        conn_pre.close()
        if row:
            entity_object_id = int(row[0])
        else:
            log(f"warning: entity '{args.entity}' not found; storing claim without entity link")

    doc = _claim_projection(claim_type, statement, args.entity or "")

    if args.dry_run:
        json.dump(
            {
                "ok": True,
                "dry_run": True,
                "object_type": "claim",
                "claim_type": claim_type,
                "actor": actor,
                "verification_level": verification_level,
                "embedding_text": doc["embedding_text"],
            },
            sys.stdout,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
        return

    conn = connect(resolve_db_path(), need_vec=True)
    try:
        conn.execute("BEGIN IMMEDIATE")
        obj_id = insert_object(conn, "claim", ts)
        conn.execute(
            """
            INSERT INTO claims(
                object_id, entity_object_id, claim_type, statement, normalized_statement,
                status, confidence, valid_from, valid_until, recorded_at,
                primary_evidence_chunk_id, created_at, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            (
                obj_id,
                entity_object_id,
                claim_type,
                statement,
                statement.lower(),
                args.status,
                args.confidence,
                args.valid_from or ts,
                args.valid_until,
                ts,
                args.evidence_chunk,
                ts,
                ts,
            ),
        )
        _record_provenance(
            conn,
            obj_id,
            actor=actor,
            source_session=(getattr(args, "source_session", "") or "").strip(),
            source_ref=source_ref,
            verbatim_text=(getattr(args, "verbatim", "") or statement).strip(),
            scope=(getattr(args, "scope", "") or "").strip(),
            permanence_reason=permanence_reason,
            delivered_by=(getattr(args, "delivered_by", "") or "").strip(),
            origin_db=norm_origin_db,
            origin_id=origin_id_int,
            origin_ref=origin_ref_canon,
            session_log_ref=session_log_ref,
            utterance_id=utterance_id,
            verification_level=verification_level,
            verified_at=verified_at,
            ts=ts,
        )
        materialize(
            conn,
            obj_id,
            "claim",
            **doc,
            aliases="",
            ts=ts,
        )
        for rel_target in args.relates_to or []:
            rt = int(rel_target)
            if rt in rel_auth_map:
                _consume_auth_approval_in_tx(
                    conn, rel_auth_map[rt], note=f"{rel_kind} #{rt} via claim #{obj_id}", ts=ts, by="write-claim"
                )
            add_relation(conn, obj_id, rel_kind, rt, auth_verified=(rt in rel_auth_map))
        conn.execute("COMMIT")
    except BaseException:
        conn.rollback()
        raise
    json.dump(
        {
            "ok": True,
            "object_id": obj_id,
            "type": "claim",
            "actor": actor,
            "verification_level": verification_level,
        },
        sys.stdout,
    )
    sys.stdout.write("\n")


def cmd_write_entity(args: argparse.Namespace) -> None:
    ts = now_utc()
    canonical = args.name.strip()
    display = (args.display or canonical).strip()
    etype = args.type
    aliases = json.loads(args.aliases) if args.aliases else []
    if not isinstance(aliases, list):
        die("--aliases must be a JSON array", where="write-entity", code=2)
    summary = (args.summary or "").strip()

    conn = connect(resolve_db_path(), need_vec=True)
    existing = conn.execute(
        "SELECT id, object_id FROM entities WHERE entity_type=? AND canonical_name=?",
        (etype, canonical),
    ).fetchone()
    if existing:
        json.dump(
            {"ok": True, "existing": True, "id": existing[0], "object_id": existing[1]},
            sys.stdout,
        )
        sys.stdout.write("\n")
        return

    embedding_text = compose_embedding_text(
        [
            ("EntityType", etype),
            ("Name", canonical),
            ("Aliases", ", ".join(aliases)),
            ("Summary", summary),
        ]
    )
    if args.dry_run:
        json.dump(
            {"ok": True, "dry_run": True, "embedding_text": embedding_text},
            sys.stdout,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
        return

    try:
        conn.execute("BEGIN IMMEDIATE")
        obj_id = insert_object(conn, "entity", ts)
        conn.execute(
            """
            INSERT INTO entities(
                object_id, entity_type, canonical_name, display_name,
                aliases_json, summary, status, first_seen_at, last_seen_at,
                created_at, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?)
            """,
            (
                obj_id,
                etype,
                canonical,
                display,
                json.dumps(aliases, ensure_ascii=False),
                summary,
                "active",
                ts,
                ts,
                ts,
                ts,
            ),
        )
        materialize(
            conn,
            obj_id,
            "entity",
            title=display,
            summary=summary,
            body=summary,
            tags=etype,
            aliases=", ".join(aliases),
            embedding_text=embedding_text,
            ts=ts,
        )
        conn.execute("COMMIT")
    except Exception:
        conn.rollback()
        raise
    json.dump({"ok": True, "object_id": obj_id, "type": "entity"}, sys.stdout)
    sys.stdout.write("\n")


def cmd_alias_entity(args: argparse.Namespace) -> None:
    ts = now_utc()
    conn = connect(resolve_db_path(), need_vec=True)
    row = conn.execute(
        "SELECT id, object_id, aliases_json, canonical_name, display_name, entity_type, summary "
        "FROM entities WHERE canonical_name = ?",
        (args.canonical,),
    ).fetchone()
    if not row:
        die(f"entity '{args.canonical}' not found", where="alias-entity", code=2)
    ent_id, obj_id, aliases_json, canonical, display, etype, summary = row
    current = set(json.loads(aliases_json or "[]"))
    add_list = json.loads(args.add)
    if not isinstance(add_list, list):
        die("--add must be a JSON array", where="alias-entity", code=2)
    merged = sorted(current.union(add_list))
    if list(merged) == sorted(current):
        json.dump({"ok": True, "object_id": obj_id, "changed": False}, sys.stdout)
        sys.stdout.write("\n")
        return

    embedding_text = compose_embedding_text(
        [
            ("EntityType", etype),
            ("Name", canonical),
            ("Aliases", ", ".join(merged)),
            ("Summary", summary or ""),
        ]
    )
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "UPDATE entities SET aliases_json=?, updated_at=?, last_seen_at=? WHERE id=?",
            (json.dumps(merged, ensure_ascii=False), ts, ts, ent_id),
        )
        materialize(
            conn,
            obj_id,
            "entity",
            title=display,
            summary=summary or "",
            body=summary or "",
            tags=etype,
            aliases=", ".join(merged),
            embedding_text=embedding_text,
            ts=ts,
        )
        conn.execute("COMMIT")
    except Exception:
        conn.rollback()
        raise
    json.dump({"ok": True, "object_id": obj_id, "changed": True}, sys.stdout)
    sys.stdout.write("\n")


def _resolve_run_id_arg(conn: sqlite3.Connection, raw: str) -> int:
    """Accept either 'run-123_2026-04-15' or bare sequence '123' or 'WF-style run-id'."""
    if raw.startswith("run-"):
        row = conn.execute("SELECT id FROM runs WHERE run_id = ?", (raw,)).fetchone()
    else:
        row = conn.execute(
            "SELECT id FROM runs WHERE sequence_no = ?", (int(raw),)
        ).fetchone()
    if not row:
        die(f"run '{raw}' not found", where="open-wf", code=2)
    return int(row[0])


def cmd_open_wf(args: argparse.Namespace) -> None:
    ts = now_utc()
    title = args.title.strip()
    agent = args.agent.strip()
    packet = (args.packet or "").strip()
    acceptance = (args.acceptance or "").strip()
    validation = (args.validation or "").strip()
    owned_files = args.owned_files or "[]"
    forbidden = args.forbidden or "[]"
    try:
        json.loads(owned_files)
        json.loads(forbidden)
    except json.JSONDecodeError as e:
        die(f"--owned-files / --forbidden must be JSON arrays: {e}", where="open-wf", code=2)
    if not title or not agent:
        die("open-wf requires --title and --agent", where="open-wf", code=2)

    conn = connect(resolve_db_path(), need_vec=True)
    run_row = conn.execute(
        "SELECT id FROM runs WHERE run_id = ? OR sequence_no = CAST(? AS INTEGER)",
        (args.run, args.run),
    ).fetchone()
    if not run_row:
        die(f"run '{args.run}' not found", where="open-wf", code=2)
    run_db_id = int(run_row[0])

    next_seq = conn.execute(
        "SELECT COALESCE(MAX(sequence_no),0)+1 FROM workflow_tasks"
    ).fetchone()[0]
    wf_id = f"WF-{next_seq}"

    embedding_text = compose_embedding_text(
        [
            ("WF", wf_id),
            ("Title", title),
            ("Agent", agent),
            ("OwnedFiles", owned_files),
            ("Forbidden", forbidden),
            ("Acceptance", acceptance),
            ("Validation", validation),
        ]
    )
    if args.dry_run:
        json.dump(
            {"ok": True, "dry_run": True, "wf_id": wf_id, "embedding_text": embedding_text},
            sys.stdout,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
        return

    try:
        conn.execute("BEGIN IMMEDIATE")
        obj_id = insert_object(conn, "workflow_task", ts)
        conn.execute(
            """
            INSERT INTO workflow_tasks(
                object_id, wf_id, sequence_no, run_id, agent_role, packet_path, title,
                status, opened_at, owned_files_json, forbidden_paths_json,
                acceptance_criteria, validation_commands, discovered_only_in_agent_log
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,0)
            """,
            (
                obj_id,
                wf_id,
                next_seq,
                run_db_id,
                agent,
                packet,
                title,
                args.status,
                ts,
                owned_files,
                forbidden,
                acceptance,
                validation,
            ),
        )
        materialize(
            conn,
            obj_id,
            "workflow_task",
            title=f"{wf_id} {title}",
            summary=f"agent={agent} status={args.status} packet={packet}",
            body=(f"Acceptance: {acceptance}\nValidation: {validation}\n"
                  f"Owned: {owned_files}\nForbidden: {forbidden}"),
            tags=f"agent:{agent},status:{args.status}",
            aliases="",
            embedding_text=embedding_text,
            ts=ts,
        )
        # orchestration event
        oe_obj_id = insert_object(conn, "orchestration_event", ts)
        conn.execute(
            """
            INSERT INTO orchestration_events(
                object_id, event_type, happened_at, run_id, task_id, tranche_id,
                agent_role, previous_pushed_sha, details, next_action,
                source_file, source_line, source_primary
            ) VALUES (?,?,?,?,?,NULL,?,?,?,?,?,?,1)
            """,
            (
                oe_obj_id,
                "task_assignment",
                ts,
                run_db_id,
                # refer to workflow_tasks.id
                conn.execute("SELECT id FROM workflow_tasks WHERE object_id=?", (obj_id,)).fetchone()[0],
                agent,
                args.sha or None,
                f"opened {wf_id}: {title}",
                "await kickoff",
                "memgraph.py",
                0,
            ),
        )
        oe_embed = compose_embedding_text(
            [("Event", "task_assignment"), ("WF", wf_id), ("Agent", agent), ("Title", title)]
        )
        materialize(
            conn,
            oe_obj_id,
            "orchestration_event",
            title=f"task_assignment {wf_id}",
            summary=f"agent={agent}",
            body=title,
            tags="task_assignment",
            aliases="",
            embedding_text=oe_embed,
            ts=ts,
        )
        conn.execute("COMMIT")
    except Exception:
        conn.rollback()
        raise
    json.dump({"ok": True, "object_id": obj_id, "wf_id": wf_id, "sequence_no": next_seq}, sys.stdout)
    sys.stdout.write("\n")


def cmd_wf_status(args: argparse.Namespace) -> None:
    ts = now_utc()
    conn = connect(resolve_db_path(), need_vec=True)
    row = conn.execute(
        "SELECT id, run_id, agent_role, title FROM workflow_tasks WHERE wf_id=?",
        (args.wf,),
    ).fetchone()
    if not row:
        die(f"workflow_task '{args.wf}' not found", where="wf-status", code=2)
    wf_db_id, run_db_id, agent, title = row

    completion_ts = ts if args.status in ("done", "done_no_findings", "done_with_findings",
                                          "accepted", "closed", "cancelled", "published") else None

    mapping = {
        "kickoff": "task_kickoff",
        "in_progress": "checkpoint",
        "awaiting_review": "review_launch",
        "reviewed_with_findings": "review_result",
        "findings": "review_result",
        "blocked": "pause",
        "blocked_for_remediation": "task_transition",
        "remediation": "task_relaunch",
        "done": "task_completion",
        "done_with_findings": "task_completion",
        "done_no_findings": "task_completion",
        "accepted": "run_accept",
        "closed": "task_completion",
        "cancelled": "task_transition",
        "paused": "pause",
        "checkpoint": "checkpoint",
        "verification": "verification_complete",
    }
    event_type = mapping.get(args.status, "task_transition")

    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "UPDATE workflow_tasks SET status=?, completed_at=COALESCE(?, completed_at) WHERE id=?",
            (args.status, completion_ts, wf_db_id),
        )
        _renew_status_texts(conn)

        oe_obj_id = insert_object(conn, "orchestration_event", ts)
        conn.execute(
            """
            INSERT INTO orchestration_events(
                object_id, event_type, happened_at, run_id, task_id, tranche_id,
                agent_role, previous_pushed_sha, details, next_action,
                source_file, source_line, source_primary
            ) VALUES (?,?,?,?,?,NULL,?,?,?,?,?,?,1)
            """,
            (
                oe_obj_id,
                event_type,
                ts,
                run_db_id,
                wf_db_id,
                agent,
                args.sha or None,
                f"{args.wf} -> {args.status}" + (f" :: {args.note}" if args.note else ""),
                args.next_action or "",
                "memgraph.py",
                0,
            ),
        )
        oe_embed = compose_embedding_text(
            [("Event", event_type), ("WF", args.wf), ("Status", args.status),
             ("Note", args.note or ""), ("SHA", args.sha or "")]
        )
        materialize(
            conn,
            oe_obj_id,
            "orchestration_event",
            title=f"{event_type} {args.wf}",
            summary=f"status={args.status}",
            body=args.note or title,
            tags=event_type,
            aliases="",
            embedding_text=oe_embed,
            ts=ts,
        )
        conn.execute("COMMIT")
    except Exception:
        conn.rollback()
        raise

    open_linked_orders: List[Dict[str, Any]] = []
    if completion_ts is not None and _has_table(conn, "task_workflow_links"):
        linked_ids = [
            int(r[0])
            for r in conn.execute(
                """
                SELECT twl.task_object_id
                FROM task_workflow_links twl
                JOIN tasks t ON t.object_id = twl.task_object_id
                WHERE twl.workflow_task_id = ?
                  AND t.status IN ('open', 'in_progress', 'blocked')
                ORDER BY twl.task_object_id ASC
                """,
                (wf_db_id,),
            ).fetchall()
        ]
        for tid in linked_ids:
            found = _open_orders(conn, task_object_id=tid)
            if found:
                open_linked_orders.append(found[0])
        if open_linked_orders:
            log(
                f"notice: {args.wf} closed, but {len(open_linked_orders)} linked operational "
                "order(s) remain open; update with `order-status` or confirm completion with `close-order`"
            )

    payload: Dict[str, Any] = {
        "ok": True,
        "wf_id": args.wf,
        "new_status": args.status,
        "event": event_type,
    }
    if open_linked_orders:
        payload["open_linked_orders"] = [
            {
                "object_id": o["object_id"],
                "title": o["title"],
                "status": o["status"],
                "items_total": o["items_total"],
                "items_done": o["items_done"],
                "items_obsolete": o["items_obsolete"],
                "items_remaining": o["items_remaining"],
            }
            for o in open_linked_orders
        ]
    json.dump(payload, sys.stdout, ensure_ascii=False)
    sys.stdout.write("\n")


def cmd_open_run(args: argparse.Namespace) -> None:
    ts = now_utc()
    conn = connect(resolve_db_path(), need_vec=True)
    next_seq = conn.execute("SELECT COALESCE(MAX(sequence_no),0)+1 FROM runs").fetchone()[0]
    today = time.strftime("%Y-%m-%d", time.gmtime())
    run_id = f"run-{next_seq:03d}_{today}"
    tranche_db_id: Optional[int] = None
    if args.tranche:
        row = conn.execute(
            "SELECT id FROM tranches WHERE tranche_name=?",
            (args.tranche,),
        ).fetchone()
        if not row:
            die(f"tranche '{args.tranche}' not found", where="open-run", code=2)
        tranche_db_id = int(row[0])

    embedding_text = compose_embedding_text(
        [("Run", run_id), ("Title", args.title or ""), ("Tranche", args.tranche or "")]
    )
    if args.dry_run:
        json.dump(
            {"ok": True, "dry_run": True, "run_id": run_id, "embedding_text": embedding_text},
            sys.stdout,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
        return

    try:
        conn.execute("BEGIN IMMEDIATE")
        obj_id = insert_object(conn, "run", ts)
        conn.execute(
            """
            INSERT INTO runs(
                object_id, run_id, sequence_no, run_date, run_title, tranche_id,
                opened_at, status, boundary_decision
            ) VALUES (?,?,?,?,?,?,?,?,?)
            """,
            (
                obj_id,
                run_id,
                next_seq,
                today,
                args.title or "",
                tranche_db_id,
                ts,
                "open",
                args.boundary or "",
            ),
        )
        materialize(
            conn,
            obj_id,
            "run",
            title=run_id,
            summary=args.title or "",
            body=args.boundary or "",
            tags=f"status:open,tranche:{args.tranche or ''}",
            aliases="",
            embedding_text=embedding_text,
            ts=ts,
        )
        run_db_id = conn.execute("SELECT id FROM runs WHERE object_id=?", (obj_id,)).fetchone()[0]
        oe_obj_id = insert_object(conn, "orchestration_event", ts)
        conn.execute(
            """
            INSERT INTO orchestration_events(
                object_id, event_type, happened_at, run_id, task_id, tranche_id,
                agent_role, previous_pushed_sha, details, next_action,
                source_file, source_line, source_primary
            ) VALUES (?,?,?,?,NULL,?,?,?,?,?,?,?,1)
            """,
            (
                oe_obj_id,
                "run_open",
                ts,
                run_db_id,
                tranche_db_id,
                "orchestrator",
                None,
                f"opened {run_id}: {args.title or ''}",
                "queue first WF",
                "memgraph.py",
                0,
            ),
        )
        oe_embed = compose_embedding_text([("Event", "run_open"), ("Run", run_id)])
        materialize(
            conn,
            oe_obj_id,
            "orchestration_event",
            title=f"run_open {run_id}",
            summary=args.title or "",
            body="",
            tags="run_open",
            aliases="",
            embedding_text=oe_embed,
            ts=ts,
        )
        conn.execute("COMMIT")
    except Exception:
        conn.rollback()
        raise
    json.dump({"ok": True, "object_id": obj_id, "run_id": run_id, "sequence_no": next_seq}, sys.stdout)
    sys.stdout.write("\n")


def cmd_close_run(args: argparse.Namespace) -> None:
    ts = now_utc()
    conn = connect(resolve_db_path(), need_vec=True)
    row = conn.execute(
        "SELECT id, object_id, run_title FROM runs WHERE run_id=?",
        (args.run,),
    ).fetchone()
    if not row:
        die(f"run '{args.run}' not found", where="close-run", code=2)
    run_db_id, obj_id, run_title = row
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "UPDATE runs SET status=?, closed_at=? WHERE id=?",
            (args.status, ts, run_db_id),
        )
        _renew_status_texts(conn)
        oe_obj_id = insert_object(conn, "orchestration_event", ts)
        conn.execute(
            """
            INSERT INTO orchestration_events(
                object_id, event_type, happened_at, run_id, task_id, tranche_id,
                agent_role, previous_pushed_sha, details, next_action,
                source_file, source_line, source_primary
            ) VALUES (?,?,?,?,NULL,NULL,?,?,?,?,?,?,1)
            """,
            (
                oe_obj_id,
                "run_closeout",
                ts,
                run_db_id,
                "orchestrator",
                args.sha or None,
                f"closed {args.run} -> {args.status}" + (f" :: {args.note}" if args.note else ""),
                "",
                "memgraph.py",
                0,
            ),
        )
        oe_embed = compose_embedding_text(
            [("Event", "run_closeout"), ("Run", args.run), ("Status", args.status), ("SHA", args.sha or "")]
        )
        materialize(
            conn,
            oe_obj_id,
            "orchestration_event",
            title=f"run_closeout {args.run}",
            summary=f"status={args.status}",
            body=args.note or "",
            tags="run_closeout",
            aliases="",
            embedding_text=oe_embed,
            ts=ts,
        )
        conn.execute("COMMIT")
    except Exception:
        conn.rollback()
        raise
    json.dump({"ok": True, "run_id": args.run, "new_status": args.status}, sys.stdout)
    sys.stdout.write("\n")


def cmd_open_tranche(args: argparse.Namespace) -> None:
    ts = now_utc()
    conn = connect(resolve_db_path(), need_vec=True)

    existing = conn.execute(
        "SELECT id, status FROM tranches WHERE tranche_name = ?",
        (args.tranche,),
    ).fetchone()
    if existing:
        die(
            f"tranche '{args.tranche}' already exists (status='{existing[1]}'); "
            f"use close-tranche or pick another name",
            where="open-tranche",
            code=2,
        )

    milestone = args.milestone or ""
    phase = args.phase or ""
    scope = args.scope or ""
    deferred = args.deferred_to_next or ""

    embedding_text = compose_embedding_text([
        ("Tranche", args.tranche),
        ("Milestone", milestone),
        ("Phase", phase),
        ("Scope", scope),
    ])

    if args.dry_run:
        json.dump(
            {
                "ok": True, "dry_run": True,
                "tranche": args.tranche, "status": "open",
                "embedding_text": embedding_text,
            },
            sys.stdout, ensure_ascii=False,
        )
        sys.stdout.write("\n")
        return

    try:
        conn.execute("BEGIN IMMEDIATE")
        obj_id = insert_object(conn, "tranche", ts)
        conn.execute(
            """
            INSERT INTO tranches(
                object_id, tranche_name, milestone, phase, scope,
                deferred_to_next, opened_at, status
            ) VALUES (?,?,?,?,?,?,?,?)
            """,
            (obj_id, args.tranche, milestone, phase, scope, deferred, ts, "open"),
        )
        materialize(
            conn, obj_id, "tranche",
            title=args.tranche,
            summary=f"{milestone} {phase}".strip() or args.tranche,
            body=scope,
            tags=f"tranche,status:open",
            aliases="",
            embedding_text=embedding_text,
            ts=ts,
        )
        tr_db_id = conn.execute(
            "SELECT id FROM tranches WHERE object_id=?", (obj_id,),
        ).fetchone()[0]

        oe_obj_id = insert_object(conn, "orchestration_event", ts)
        conn.execute(
            """
            INSERT INTO orchestration_events(
                object_id, event_type, happened_at, run_id, task_id, tranche_id,
                agent_role, previous_pushed_sha, details, next_action,
                source_file, source_line, source_primary
            ) VALUES (?,?,?,NULL,NULL,?,?,NULL,?,?,?,?,1)
            """,
            (
                oe_obj_id, "tranche_open", ts, tr_db_id,
                "orchestrator", scope, "queue first run",
                "memgraph.py", 0,
            ),
        )
        oe_embed = compose_embedding_text([
            ("Event", "tranche_open"),
            ("Tranche", args.tranche),
            ("Milestone", milestone),
            ("Phase", phase),
        ])
        materialize(
            conn, oe_obj_id, "orchestration_event",
            title=f"tranche_open {args.tranche}",
            summary="status=open",
            body=scope,
            tags=f"tranche_open,status:open",
            aliases="",
            embedding_text=oe_embed,
            ts=ts,
        )
        conn.execute("COMMIT")
    except Exception:
        conn.rollback()
        raise

    json.dump(
        {
            "ok": True, "tranche": args.tranche,
            "status": "open", "opened_at": ts,
            "tranche_db_id": tr_db_id,
        },
        sys.stdout,
    )
    sys.stdout.write("\n")


def cmd_update_tranche(args: argparse.Namespace) -> None:
    """Patch tranche fields (scope/milestone/phase/deferred_to_next/status) and re-materialize.

    Used to align an existing tranche with the canonical plan when a stale
    field was written before the plan got rewritten. Does not insert events
    by itself; if a status flip is needed use close-tranche instead.
    """
    ts = now_utc()
    conn = connect(resolve_db_path(), need_vec=True)

    row = conn.execute(
        "SELECT id, object_id, tranche_name, milestone, phase, scope, deferred_to_next, status "
        "FROM tranches WHERE tranche_name = ?",
        (args.tranche,),
    ).fetchone()
    if not row:
        die(f"tranche '{args.tranche}' not found", where="update-tranche", code=2)
    tr_id, tr_obj_id, tr_name, milestone, phase, scope, deferred, status = row

    new_milestone = args.milestone if args.milestone is not None else milestone
    new_phase = args.phase if args.phase is not None else phase
    new_scope = args.scope if args.scope is not None else scope
    new_deferred = args.deferred_to_next if args.deferred_to_next is not None else deferred

    if args.dry_run:
        json.dump({
            "ok": True, "dry_run": True, "tranche": tr_name,
            "milestone": new_milestone, "phase": new_phase,
            "scope_chars": len(new_scope or ""),
            "deferred_to_next_chars": len(new_deferred or ""),
        }, sys.stdout, ensure_ascii=False)
        sys.stdout.write("\n")
        return

    embedding_text = compose_embedding_text([
        ("Tranche", tr_name),
        ("Milestone", new_milestone or ""),
        ("Phase", new_phase or ""),
        ("Scope", new_scope or ""),
    ])
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "UPDATE tranches SET milestone=?, phase=?, scope=?, deferred_to_next=? WHERE id=?",
            (new_milestone, new_phase, new_scope, new_deferred, tr_id),
        )
        conn.execute("UPDATE objects SET updated_at=? WHERE id=?", (ts, tr_obj_id))
        materialize(
            conn, tr_obj_id, "tranche",
            title=tr_name,
            summary=f"{new_milestone or ''} {new_phase or ''}".strip() or tr_name,
            body=new_scope or "",
            tags=f"tranche,status:{status}",
            aliases="",
            embedding_text=embedding_text,
            ts=ts,
        )
        conn.execute("COMMIT")
    except Exception:
        conn.rollback()
        raise

    json.dump({
        "ok": True, "tranche": tr_name, "status": status,
        "updated_at": ts, "scope_chars": len(new_scope or ""),
    }, sys.stdout)
    sys.stdout.write("\n")


def cmd_close_tranche(args: argparse.Namespace) -> None:
    ts = now_utc()
    conn = connect(resolve_db_path(), need_vec=True)

    row = conn.execute(
        """
        SELECT id, object_id, tranche_name, milestone, phase, status, closed_at
          FROM tranches
         WHERE tranche_name = ?
        """,
        (args.tranche,),
    ).fetchone()
    if not row:
        die(f"tranche '{args.tranche}' not found", where="close-tranche", code=2)
    tr_id, tr_obj_id, tr_name, milestone, phase, cur_status, cur_closed = row

    if cur_status in ("closed", "accepted", "stopped") and not args.force:
        die(
            f"tranche '{tr_name}' already in terminal status '{cur_status}' "
            f"(closed_at={cur_closed}); pass --force to rewrite",
            where="close-tranche",
            code=3,
        )

    details_source = "empty"
    details = args.details or ""
    if details:
        details_source = "explicit"
    else:
        fallback = conn.execute(
            """
            SELECT oe.details
              FROM orchestration_events oe
              LEFT JOIN runs r ON r.id = oe.run_id
             WHERE oe.event_type IN ('run_accept', 'run_acceptance')
               AND (oe.tranche_id = ?
                    OR (r.run_title LIKE ? AND oe.tranche_id IS NULL))
             ORDER BY oe.happened_at DESC
             LIMIT 1
            """,
            (tr_id, f"%{tr_name}%"),
        ).fetchone()
        if fallback and fallback[0]:
            details = fallback[0]
            details_source = "fallback_run_accept"

    next_action = args.next_action or ""
    status_new = args.status
    sha = args.sha or None

    if args.dry_run:
        json.dump(
            {
                "dry_run": True,
                "tranche": tr_name,
                "current_status": cur_status,
                "new_status": status_new,
                "closed_at_would_be": ts,
                "details_source": details_source,
                "details_preview": details[:240],
                "next_action_preview": next_action[:240],
                "sha": sha or "",
            },
            sys.stdout,
            indent=2,
        )
        sys.stdout.write("\n")
        return

    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "UPDATE tranches SET status=?, closed_at=? WHERE id=?",
            (status_new, ts, tr_id),
        )
        _renew_status_texts(conn)
        oe_obj_id = insert_object(conn, "orchestration_event", ts)
        conn.execute(
            """
            INSERT INTO orchestration_events(
                object_id, event_type, happened_at, run_id, task_id, tranche_id,
                agent_role, previous_pushed_sha, details, next_action,
                source_file, source_line, source_primary
            ) VALUES (?,?,?,NULL,NULL,?,?,?,?,?,?,?,1)
            """,
            (
                oe_obj_id,
                "tranche_closed",
                ts,
                tr_id,
                "orchestrator",
                sha,
                details,
                next_action,
                "memgraph.py",
                0,
            ),
        )
        oe_embed = compose_embedding_text([
            ("Event", "tranche_closed"),
            ("Tranche", tr_name),
            ("Milestone", milestone),
            ("Phase", phase),
            ("Status", status_new),
            ("SHA", sha or ""),
            ("Details", details),
        ])
        materialize(
            conn,
            oe_obj_id,
            "orchestration_event",
            title=f"tranche_closed {tr_name}",
            summary=f"status={status_new}",
            body=details,
            tags=f"tranche_closed,status:{status_new}",
            aliases="",
            embedding_text=oe_embed,
            ts=ts,
        )
        conn.execute("COMMIT")
    except Exception:
        conn.rollback()
        raise

    json.dump(
        {
            "ok": True,
            "tranche": tr_name,
            "new_status": status_new,
            "closed_at": ts,
            "orchestration_event_object_id": oe_obj_id,
            "details_source": details_source,
        },
        sys.stdout,
    )
    sys.stdout.write("\n")


def cmd_current_tranches(args: argparse.Namespace) -> None:
    conn = connect(resolve_db_path(), need_vec=False)
    rows = [
        dict(
            zip(
                ["tranche_name", "milestone", "phase", "status",
                 "scope", "deferred_to_next", "opened_at", "closed_at"],
                row,
            )
        )
        for row in conn.execute(
            """
            SELECT tranche_name, milestone, phase, status,
                   scope, deferred_to_next, opened_at, closed_at
            FROM tranches
            WHERE status IN ('open','accepted')
            ORDER BY opened_at DESC
            """
        )
    ]

    if args.format == "json":
        json.dump(rows, sys.stdout, indent=2)
        sys.stdout.write("\n")
        return

    def _ts(epoch):
        if not epoch:
            return "—"
        return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(int(epoch)))

    out: List[str] = []
    out.append(f"Current tranches ({len(rows)}):")
    for t in rows:
        out.append(
            f"  - {t['tranche_name']} [{t['status']}] "
            f"{t['milestone']}/{t['phase']} "
            f"(opened {_ts(t['opened_at'])}"
            + (f", closed {_ts(t['closed_at'])}" if t['closed_at'] else "")
            + ")"
        )
        if t["scope"]:
            out.append("    scope:")
            for line in t["scope"].splitlines():
                out.append(f"      {line}")
        if t["deferred_to_next"]:
            out.append("    deferred_to_next:")
            for line in t["deferred_to_next"].splitlines():
                out.append(f"      {line}")
    sys.stdout.write("\n".join(out) + "\n")


def _review_projection(
    review_type: str, wf_id: str, verdict: str, findings: int, summary: str
) -> Dict[str, str]:
    return {
        "title": f"review {review_type} {wf_id} {verdict}",
        "summary": summary,
        "body": summary,
        "tags": f"verdict:{verdict},type:{review_type}",
        "embedding_text": compose_embedding_text(
            [("Review", review_type), ("WF", wf_id), ("Verdict", verdict),
             ("Findings", str(findings)), ("Summary", summary)]
        ),
    }


def cmd_write_review(args: argparse.Namespace) -> None:
    ts = now_utc()
    conn = connect(resolve_db_path(), need_vec=True)
    row = conn.execute(
        "SELECT id FROM workflow_tasks WHERE wf_id=?",
        (args.wf,),
    ).fetchone()
    if not row:
        die(f"workflow_task '{args.wf}' not found", where="write-review", code=2)
    wf_db_id = int(row[0])

    try:
        conn.execute("BEGIN IMMEDIATE")
        obj_id = insert_object(conn, "review_gate", ts)
        conn.execute(
            """
            INSERT INTO review_gates(
                object_id, task_id, review_type, verdict, findings_count,
                findings_summary, reviewed_at, reviewer_agent, created_at
            ) VALUES (?,?,?,?,?,?,?,?,?)
            """,
            (
                obj_id,
                wf_db_id,
                args.type,
                args.verdict,
                args.findings,
                args.summary or "",
                ts,
                args.reviewer or "",
                ts,
            ),
        )
        materialize(
            conn,
            obj_id,
            "review_gate",
            **_review_projection(args.type, args.wf, args.verdict, args.findings, args.summary or ""),
            aliases="",
            ts=ts,
        )
        conn.execute("COMMIT")
    except Exception:
        conn.rollback()
        raise
    json.dump({"ok": True, "object_id": obj_id, "wf": args.wf, "verdict": args.verdict}, sys.stdout)
    sys.stdout.write("\n")


def _check_directive_event_order(
    conn: sqlite3.Connection, basis: Dict[str, Any], event_at: int, *, where: str,
) -> None:
    """A delayed approval cannot reverse a later owner decision on the same directive."""
    if basis.get("kind") not in ("replace", "invalidate", "restore", "reclassify"):
        return
    # Compare seconds from verified owner events, not registration or execution times.
    # Use the decision's target even when the original params used target_ids.
    rows = conn.execute(
        """
        SELECT project FROM approvals
        WHERE status='consumed' AND verification_level='verified' AND owner_event_at>?
          AND CASE WHEN json_valid(decision_json) THEN
              json_extract(decision_json, '$.basis.target_id')=?
              AND json_extract(decision_json, '$.basis.kind') IN ('replace','invalidate','restore','reclassify')
          END
        """,
        (event_at, basis["target_id"]),
    )
    project = target_repo_root().name.casefold()
    if any(row[0].casefold() == project for row in rows):
        die("a later owner decision has already changed this directive", where=where, code=3)


def _verify_owner_change_auth(
    conn: sqlite3.Connection,
    *,
    target_oid: Optional[int],
    target_title: str,
    target_min_ts: int,
    allowed_approval_actions: Sequence[str],
    approval_id: Optional[int],
    approval_token: str,
    auth_id: Any,
    auth_verbatim: str,
    origin_db: str,
    origin_id: Any,
    verify_origin: bool,
    verify_session_log: str = "",
    require_target_mention: bool = True,
    require_origin_match_db: str = "",
    strict_after: bool = False,
    intent: str = "change_directive",
    requested_ops: Optional[Sequence[str]] = None,
    where: str,
) -> Dict[str, Any]:
    """Verify a concrete, active, newer, EXTERNALLY VERIFIED, SCOPED owner decision for
    retiring, reclassifying, cancelling, retracting, superseding, or lifting an
    owner-governed record (M2, M4, Owner Condition #5, WF-17 Defect 1).

    - Requires an explicit single-use verified `approval` (--approval-id) or verified origin
      approval / already-lifted origin hold (--verify-origin).
    - Direct bare `--verify-session-log` bypass is REJECTED because log presence proves only
      utterance origin, never action/object/operation scope.
    - Time ordering strictly compares authentic `owner_event_at` (NEVER registration `created_at`!)."""
    now = now_utc()
    if approval_id is not None:
        if not _has_table(conn, "approvals"):
            die("approvals table missing; run `memgraph migrate` first", where=where, code=2)
        acols = _table_columns(conn, "approvals")
        ev_expr = "owner_event_at" if "owner_event_at" in acols else "NULL"
        qv_expr = "question_verified" if "question_verified" in acols else "0"
        mst_expr = "matched_source_text" if "matched_source_text" in acols else "''"
        rr_expr = "reconciliation_required" if "reconciliation_required" in acols else "0"
        rdb_expr = "root_origin_db" if "root_origin_db" in acols else "''"
        row = conn.execute(
            f"SELECT action, project, operation, params_json, status, reservation_token, valid_until, "
            f"created_at, verification_level, origin_db, origin_ref, owner_answer_verbatim, question_text, "
            f"{ev_expr}, {qv_expr}, {mst_expr}, {rr_expr}, {rdb_expr}, utterance_id "
            "FROM approvals WHERE id = ?",
            (int(approval_id),),
        ).fetchone()
        if not row:
            die(f"authorization failed: approval:{approval_id} not found", where=where, code=3)
        (
            a_act, a_proj, a_op, a_params_json, a_status, a_tok, a_until,
            a_created, a_vlevel, a_odb, a_oref, a_ans, a_q,
            a_event_at, a_qv, a_mst, a_rec_req, a_rdb, a_utt_id,
        ) = row
        if str(a_act) not in allowed_approval_actions:
            die(
                f"authorization failed: approval:{approval_id} has action '{a_act}', "
                f"expected one of {', '.join(allowed_approval_actions)}",
                where=where,
                code=3,
            )
        if str(a_vlevel) != "verified":
            die(
                f"authorization failed: approval:{approval_id} has verification_level='{a_vlevel}', not 'verified'; "
                "self-declared local approvals cannot grant new authority (verify via --verify-session-log or --verify-origin)",
                where=where,
                code=3,
            )
        if int(a_rec_req or 0) != 0:
            die(
                f"authorization failed: approval:{approval_id} requires reconciliation across DBs before use",
                where=where,
                code=3,
            )
        if require_origin_match_db:
            want_odb = _canonical_origin_db(require_origin_match_db)
            if (
                _canonical_origin_db(str(a_odb or "")) != want_odb
                and _canonical_origin_db(str(a_rdb or "")) != want_odb
            ):
                die(
                    f"authorization failed: cross-DB governed record requires verified approval originating from {require_origin_match_db}",
                    where=where,
                    code=3,
                )
        if a_until is not None and int(a_until) <= now:
            die(f"authorization failed: approval:{approval_id} has expired", where=where, code=3)
        if a_odb and str(a_status) != "reserved":
            die("reserve forwarded approval at the origin before use", where=where, code=3)
        # Defect 1 & 5: ALWAYS compare authentic owner_event_at (NEVER registration created_at!)
        if a_event_at is None:
            die(
                f"authorization failed: approval:{approval_id} lacks an authentic owner_event_at timestamp "
                "from the owner session transcript (registration time cannot prove event ordering)",
                where=where,
                code=3,
            )
        eff_event_ts = int(a_event_at)
        if strict_after:
            if eff_event_ts <= int(target_min_ts):
                die(
                    f"authorization failed: approval:{approval_id} owner event time (owner_event_at={eff_event_ts}) "
                    f"must be strictly newer than target (ts={target_min_ts})",
                    where=where,
                    code=3,
                )
        elif eff_event_ts < int(target_min_ts):
            die(
                f"authorization failed: approval:{approval_id} owner event time (owner_event_at={eff_event_ts}) "
                f"is older than target (ts={target_min_ts})",
                where=where,
                code=3,
            )
        if str(a_status) == "reserved":
            if not approval_token or str(a_tok) != approval_token.strip():
                die(
                    f"authorization failed: approval:{approval_id} is reserved and requires matching --approval-token",
                    where=where,
                    code=3,
                )
        elif str(a_status) != "available":
            die(
                f"authorization failed: approval:{approval_id} is not usable (status={a_status})",
                where=where,
                code=3,
            )
        params = _normalize_approval_params(str(a_act), json.loads(a_params_json or "{}"))
        if target_oid is not None:
            matched_target = False
            if params.get("target_id") == int(target_oid):
                matched_target = True
            elif params.get("hold_id") == int(target_oid):
                matched_target = True
            elif isinstance(params.get("target_ids"), list) and int(target_oid) in params["target_ids"]:
                matched_target = True
            elif intent == "lift_hold" and target_title and "hold_id" not in params:
                proj_param = str(params.get("project") or a_proj or "").strip().lower()
                if proj_param and proj_param == target_title.strip().lower():
                    matched_target = True
            elif str(a_act) in ("cancel_order", "cancel_order_items"):
                # Allow order cancellation approval if target_id omitted only when project matches or explicitly bound
                if params.get("target_id") is None and not params.get("target_ids"):
                    matched_target = True
            if not matched_target:
                die(
                    f"authorization failed: approval:{approval_id} params {params} do not specifically target #{target_oid}",
                    where=where,
                    code=3,
                )
        if intent == "lift_hold" and _normalize_verbatim(auth_verbatim) != _normalize_verbatim(a_ans):
            die("release text differs from approved owner answer", where=where, code=3)
        if intent == "lift_hold":
            allowed_ops_raw = params.get("operations")
            if not allowed_ops_raw or not isinstance(allowed_ops_raw, list):
                die(
                    f"authorization failed: approval:{approval_id} lacks explicit params.operations list "
                    "for lifting a hold (implicit wildcard lift is forbidden)",
                    where=where,
                    code=3,
                )
            allowed_ops = _validate_operations(",".join(str(x) for x in allowed_ops_raw), allow_multiple=True, where=where)
            if requested_ops and "all" not in allowed_ops:
                extra_ops = [op for op in requested_ops if op not in allowed_ops]
                if extra_ops:
                    die(
                        f"authorization failed: approval:{approval_id} only authorizes lifting {allowed_ops}, "
                        f"not {list(requested_ops)}",
                        where=where,
                        code=3,
                    )
        decision = _stored_decision(conn, int(approval_id), where)
        _check_directive_event_order(conn, decision["basis"], eff_event_ts, where=where)
        if intent != "lift_hold" and str(a_proj).casefold() != target_repo_root().name.casefold():
            die("different project from approved record", where=where, code=3)
        if intent == "lift_hold":
            if str(a_proj).casefold() != target_title.casefold():
                die("different project from approved release", where=where, code=3)
            reason = decision["basis"].get("hold_reason")
            if reason:
                actual = conn.execute("SELECT reason FROM holds WHERE id=?", (target_oid,)).fetchone()
                if not actual or reason != actual[0].casefold():
                    die("different hold from approved release", where=where, code=3)
        return {
            "mode": "approval",
            "basis": decision["basis"],
            "approval_id": int(approval_id),
            "approval_status": str(a_status),
            "approval_token": str(a_tok or ""),
            "origin_db": str(a_odb or ""),
            "origin_ref": str(a_oref or ""),
            "owner_event_at": eff_event_ts,
            "verification_level": "verified",
            "verbatim": str(a_ans or ""),
            "params": params,
        }

    if verify_origin:
        if require_origin_match_db:
            if _canonical_origin_db(origin_db) != _canonical_origin_db(require_origin_match_db):
                die(
                    f"authorization failed: release/change must verify against origin DB {require_origin_match_db}",
                    where=where,
                    code=3,
                )
        ver = _verify_origin_record(
            origin_db,
            origin_id,
            auth_verbatim,
            expected_actor="owner",
            require_active=True,
            allow_lifted_hold=(intent == "lift_hold"),
            min_timestamp=None if strict_after else target_min_ts,
            strict_after_ts=target_min_ts if strict_after else None,
            where=where,
        )
        _check_intent_text(auth_verbatim, intent=intent, where=where)
        # A forwarded one-off decision must be reserved at the source. Only the
        # propagation of an already lifted hold is a state sync, not a new use.
        if intent != "lift_hold" or ver.get("origin_type") not in ("hold_lifted", "hold_partial_lift"):
            die("register and reserve the verified origin approval:N before use", where=where, code=3)
        if str(ver.get("origin_project") or "").casefold() != target_title.casefold():
            die("origin hold belongs to another project", where=where, code=3)
        binding = conn.execute("SELECT origin_ref FROM holds WHERE id=?", (target_oid,)).fetchone()
        if not require_origin_match_db or not binding or binding[0] != ver["origin_ref"]:
            die("release must refer to the local hold's original center hold", where=where, code=3)
        if "all" not in ver["origin_operations"] and not set(requested_ops or ()).issubset(ver["origin_operations"]):
            die("requested operations exceed the origin release", where=where, code=3)
        return {
            "mode": "origin",
            "release_approval_id": ver["release_approval_id"],
            "origin_db": ver["origin_db"],
            "origin_id": ver["origin_id"],
            "origin_ref": ver["origin_ref"],
            "verification_level": "verified",
            "verbatim": auth_verbatim.strip(),
        }

    if (verify_session_log or "").strip():
        die(
            "authorization violation: direct --verify-session-log cannot bypass scoped approval verification "
            "for lifting a hold or modifying/cancelling an owner directive (WF-17 Defect 1); "
            "register a concrete, scoped, single-use approval via `create-approval --actor owner "
            f"--action {allowed_approval_actions[0]} --params '{{...}}' --verify-session-log <transcript.jsonl>` "
            "and pass --approval-id <id>",
            where=where,
            code=3,
        )

    if auth_id is not None and str(auth_id).strip():
        die(
            "authorization violation: unverified local --auth-id / --release-record-id cannot grant authority "
            "to lift an owner hold or modify an owner directive (Owner Condition #5); supply a verified "
            "targeted --approval-id (register and reserve forwarded approvals first)",
            where=where,
            code=3,
        )

    die(
        "authorization violation: modifying an active owner directive or lifting an owner hold requires "
        "a scoped, single-use, externally verified approval (--approval-id verified via session log/origin, "
        "or synchronization of the matching already lifted origin hold)",
        where=where,
        code=3,
    )


def _recheck_approval_chain_holds(
    conn: sqlite3.Connection,
    auth_info: Dict[str, Any],
    *,
    project: str,
    operations: Sequence[str],
    except_local_hold_id: Optional[int],
    where: str,
) -> None:
    """Fail closed if a new hold appeared after a forwarded approval was reserved.

    A lift may ignore only its exact local target hold. Equal numeric IDs in an
    upstream center are independent records and must still block the change.
    """
    def check_center(center: sqlite3.Connection, exempt_id: Optional[int] = None) -> None:
        if (not _has_table(center, "holds") or not _has_table(center, "meta")
                or not center.execute("SELECT 1 FROM meta WHERE key='holds_audit_status' AND value='verified'").fetchone()):
            die("holds audit is not verified", where=where, code=HOLD_BLOCKED_EXIT_CODE)
        for op in operations:
            for hold in _active_holds(center, operation=op, project=project):
                if hold["hold_id"] != exempt_id:
                    die(f"blocked by active hold:{hold['hold_id']} (op={op})",
                        where=where, code=HOLD_BLOCKED_EXIT_CODE)

    check_center(conn, except_local_hold_id)
    if not auth_info.get("origin_db"):
        return
    # A mirrored release has a hold:N origin. Follow the consumed approval
    # that actually released it, including every forwarding center.
    ref = auth_info["origin_ref"]
    if auth_info["mode"] == "origin":
        ref = f"approval:{auth_info['release_approval_id']}"
    hops = _collect_upstream_approval_chain(
        resolve_db_path(), auth_info["origin_db"], ref, where=where)
    if not hops:
        die("missing upstream approval chain", where=where, code=3)
    def release_identity(center: sqlite3.Connection, aid: int, status: str) -> tuple:
        decision = _stored_decision(center, aid, where)
        row = center.execute(
            "SELECT question_text, owner_answer_verbatim, session_log_event, consent_key "
            "FROM approvals WHERE id=? AND verification_level='verified' "
            "AND status=? AND reconciliation_required=0", (aid, status)
        ).fetchone()
        allowed = decision["params"].get("operations", [])
        if (not row or decision["project"].casefold() != project.casefold()
                or decision["action"] not in ("lift_hold", "resume_project")
                or ("all" not in allowed and not set(operations).issubset(allowed))):
            die("unconfirmed release at approval center", where=where, code=3)
        return (decision, *row)

    mirrored = auth_info["mode"] == "origin"
    expected = None if mirrored else release_identity(conn, auth_info["approval_id"], "reserved")
    for db, upstream_id in hops:
        try:
            upstream = sqlite3.connect(Path(db).resolve().as_uri() + "?mode=ro", uri=True, timeout=5.0)
            try:
                check_center(upstream)
                identity = release_identity(upstream, upstream_id, "consumed" if mirrored else "reserved")
                if expected is not None and identity != expected:
                    die("release differs from approval at another center", where=where, code=3)
                expected = identity
            finally:
                upstream.close()
        except sqlite3.Error:
            die("cannot recheck active holds in upstream center", where=where, code=3)


def _consume_auth_approval_in_tx(
    conn: sqlite3.Connection, auth_info: Dict[str, Any], *, note: str, ts: int, by: str
) -> None:
    """Atomically consume an approval used to authorize a governance mutation."""
    if auth_info.get("mode") != "approval":
        return
    # A later owner decision may have committed since the initial check.
    _check_directive_event_order(conn, auth_info["basis"], auth_info["owner_event_at"], where=by)
    aid = int(auth_info["approval_id"])
    if auth_info["approval_status"] == "available":
        tok = secrets.token_hex(12)
        cur = conn.execute(
            """
            UPDATE approvals
            SET status='consumed', reserved_by=?, reserved_at=?, reservation_token=?,
                resolved_at=?, resolution_note=?, updated_at=?
            WHERE id=? AND status='available'
            """,
            (by, ts, tok, ts, note, ts, aid),
        )
        if cur.rowcount != 1:
            die(f"approval:{aid} could not be consumed atomically", where="authority", code=3)
    else:
        cur = conn.execute(
            """
            UPDATE approvals
            SET status='consumed', resolved_at=?, resolution_note=?, updated_at=?
            WHERE id=? AND status='reserved' AND reservation_token=?
            """,
            (ts, note, ts, aid, auth_info["approval_token"]),
        )
        if cur.rowcount != 1:
            die(f"reserved approval:{aid} could not be consumed atomically", where="authority", code=3)

    if auth_info.get("origin_db"):
        # These are SQL-only changes. Resolve the reservations in the same transaction
        # as the local mutation, so a missing or conflicting center leaves it blocked.
        hops = _collect_upstream_approval_chain(
            resolve_db_path(), auth_info["origin_db"], auth_info["origin_ref"], where="authority")
        if not hops:
            die("missing upstream approval reservation", where="authority", code=3)
        for idx, (db, upstream_id) in enumerate(hops):
            alias = f"authority_center_{idx}"
            try:
                conn.execute(f"ATTACH DATABASE ? AS {alias}", (db,))
                consumed = conn.execute(
                    f"UPDATE {alias}.approvals SET status='consumed', resolved_at=?, resolution_note=?, updated_at=? "
                    "WHERE id=? AND status='reserved' AND reservation_token=? AND verification_level='verified' "
                    "AND reconciliation_required=0 AND (valid_until IS NULL OR valid_until>?)",
                    (ts, note, ts, upstream_id, auth_info["approval_token"], ts))
            except sqlite3.Error:
                die("cannot settle upstream approval reservation", where="authority", code=3)
            if consumed.rowcount != 1:
                die("upstream reservation changed before execution", where="authority", code=3)


def cmd_write_policy(args: argparse.Namespace) -> None:
    ts = now_utc()
    text = (args.text or "").strip()
    name = (args.name or "").strip()
    if not (text and name):
        die("write-policy requires --name and --text", where="write-policy", code=2)

    utterance_id = getattr(args, "utterance_id", None)
    conn_pre = connect(resolve_db_path(), need_vec=False)
    try:
        validated = _validate_standing_rule_write(
            actor=getattr(args, "actor", None),
            stored_text=text,
            verbatim_arg=(getattr(args, "verbatim", "") or ""),
            permanence_reason=(getattr(args, "permanence_reason", "") or ""),
            source_ref=(getattr(args, "source_ref", "") or args.source_file or ""),
            origin_db=(getattr(args, "origin_db", "") or ""),
            origin_ref_raw=getattr(args, "origin_id", None),
            verify_origin=bool(getattr(args, "verify_origin", False)),
            verify_session_log=(getattr(args, "verify_session_log", "") or ""),
            allow_legacy_claim=bool(getattr(args, "allow_legacy_claim", False)),
            utterance_id=utterance_id,
            conn_for_utterance=conn_pre if utterance_id is not None else None,
            where="write-policy",
        )
        new_eff = args.effective_from or ts
        old: Tuple[Optional[int], Optional[str], Optional[str], Optional[int]] = (None, None, None, None)
        retirement_auth: Optional[Dict[str, Any]] = None
        if args.retires:
            _check_intent_text(text, intent="change_directive", where="write-policy")
            old_row = conn_pre.execute(
                "SELECT id, policy_name, status, MAX(effective_from, created_at) FROM policies WHERE object_id=?",
                (int(args.retires),),
            ).fetchone()
            if old_row is None:
                die(
                    f"--retires: no policy has object_id {args.retires}; `policy <fragment>` prints it",
                    where="write-policy",
                    code=2,
                )
            old = (int(old_row[0]), str(old_row[1]), str(old_row[2]), int(old_row[3] or 0))
            if not (args.retirement_reason or "").strip():
                die(
                    "--retires requires non-empty --retirement-reason explaining the owner replacement",
                    where="write-policy",
                    code=2,
                )
            if old[2] not in ("active", "locked") or not _object_live_and_timestamp(conn_pre, int(args.retires))[0]:
                die(
                    f"--retires: policy #{args.retires} is not active (status={old[2]})",
                    where="write-policy",
                    code=3,
                )
            if new_eff < (old[3] or 0):
                die(
                    f"authority violation: older effective_from ({new_eff}) cannot retire newer policy "
                    f"#{args.retires} (effective_from={old[3]})",
                    where="write-policy",
                    code=3,
                )
            retirement_auth = _verify_owner_change_auth(
                conn_pre,
                target_oid=int(args.retires),
                target_title=str(old[1] or ""),
                target_min_ts=int(old[3] or 0),
                allowed_approval_actions=("retire_policy", "supersede_directive"),
                approval_id=getattr(args, "approval_id", None),
                approval_token=(getattr(args, "approval_token", "") or ""),
                auth_id=getattr(args, "auth_id", None),
                auth_verbatim=(getattr(args, "auth_verbatim", "") or text),
                origin_db=(getattr(args, "origin_db", "") or ""),
                origin_id=getattr(args, "origin_id", None),
                verify_origin=bool(getattr(args, "verify_origin", False)),
                verify_session_log=(getattr(args, "verify_session_log", "") or ""),
                require_target_mention=True,
                intent="change_directive",
                where="write-policy",
            )
            if retirement_auth["basis"]["kind"] != "replace" or validated["verification_level"] != "verified":
                die("replacement requires both a replacement decision and a verified source for the new rule",
                    where="write-policy", code=3)
    finally:
        conn_pre.close()

    embedding_text = compose_embedding_text(
        [
            ("Policy", name),
            ("Scope", args.scope),
            ("Status", args.status),
            ("Text", text),
        ]
    )

    if getattr(args, "dry_run", False):
        json.dump(
            {
                "ok": True,
                "dry_run": True,
                "object_type": "policy",
                "policy_name": name,
                "scope": args.scope,
                "status": args.status,
                "retires": args.retires,
                "retired": old[1],
                "verification_level": validated["verification_level"],
                "embedding_text": embedding_text,
            },
            sys.stdout,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
        return

    conn = connect(resolve_db_path(), need_vec=True)
    try:
        conn.execute("BEGIN IMMEDIATE")
        obj_id = insert_object(conn, "policy", ts)
        conn.execute(
            """
            INSERT INTO policies(
                object_id, policy_name, effective_from, source_file, status,
                policy_text, scope, retires_policy_id, created_at, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?)
            """,
            (
                obj_id,
                name,
                new_eff,
                args.source_file,
                args.status,
                text,
                args.scope,
                old[0],
                ts,
                ts,
            ),
        )
        _record_provenance(
            conn,
            obj_id,
            actor="owner",
            source_session=(getattr(args, "source_session", "") or "").strip(),
            source_ref=validated["source_ref"],
            verbatim_text=validated["verbatim"],
            scope=args.scope,
            permanence_reason=validated["permanence_reason"],
            delivered_by=(getattr(args, "delivered_by", "") or "").strip(),
            origin_db=validated["origin_db"],
            origin_id=validated["origin_id"],
            origin_ref=validated["origin_ref"],
            session_log_ref=validated.get("session_log_ref", ""),
            utterance_id=utterance_id,
            verification_level=validated["verification_level"],
            verified_at=validated["verified_at"],
            ts=ts,
        )
        if args.retires:
            if retirement_auth is not None:
                _consume_auth_approval_in_tx(
                    conn, retirement_auth, note=f"retired policy #{args.retires} via #{obj_id}", ts=ts, by="write-policy"
                )
            conn.execute(
                # A locked policy remains locked under the active replacement edge.
                "UPDATE policies SET status=CASE WHEN status='locked' THEN status ELSE 'superseded' END, "
                "retired_at=?, retirement_reason=? WHERE id=?",
                (ts, args.retirement_reason.strip(), old[0]),
            )
            add_relation(conn, obj_id, "supersedes", int(args.retires), auth_verified=retirement_auth is not None)
        materialize(
            conn,
            obj_id,
            "policy",
            title=name,
            summary=f"{args.scope} :: {args.status}",
            body=text,
            tags=f"scope:{args.scope},status:{args.status}",
            aliases="",
            embedding_text=embedding_text,
            ts=ts,
            skip_embedding=bool(getattr(args, "no_embed", False)),
        )
        conn.execute("COMMIT")
    except BaseException:
        conn.rollback()
        raise
    json.dump(
        {
            "ok": True,
            "object_id": obj_id,
            "policy_name": name,
            "retired": old[1],
            "verification_level": validated["verification_level"],
        },
        sys.stdout,
        ensure_ascii=False,
    )
    sys.stdout.write("\n")


def cmd_write_relation(args: argparse.Namespace) -> None:
    conn = connect(resolve_db_path())
    source_id = int(args.source)
    target_id = int(args.target)
    auth_info: Optional[Dict[str, Any]] = None
    if args.relation in ("supersedes", "invalidates") and _is_owner_authority_target(conn, target_id):
        actor = (getattr(args, "actor", None) or "agent").strip()
        reason = (getattr(args, "reason", "") or "").strip()
        if actor != "owner" or not reason:
            die(
                f"authority violation: linking '{args.relation}' onto owner-authority record #{target_id} "
                "requires explicit --actor owner and non-empty --reason",
                where="write-relation",
                code=3,
            )
        src_live, src_eff, src_created, _src_title, src_texts = _object_live_and_timestamp(conn, source_id)
        _tgt_live, tgt_eff, tgt_created, tgt_title, _tgt_texts = _object_live_and_timestamp(conn, target_id)
        if not _can_supersede_owner_target(conn, source_id):
            die(
                f"authority violation: #{source_id} is not an owner policy or claim:rule and cannot "
                f"{args.relation} #{target_id}",
                where="write-relation",
                code=3,
            )
        if not src_live:
            die(
                f"authority violation: inactive/superseded/retired record #{source_id} cannot "
                f"{args.relation} #{target_id}",
                where="write-relation",
                code=3,
            )
        if (
            src_eff < tgt_eff
            or src_created < tgt_created
            or (src_eff == tgt_eff and src_created == tgt_created and source_id <= target_id)
        ):
            die(
                f"authority violation: older record #{source_id} cannot {args.relation} newer owner record #{target_id}",
                where="write-relation",
                code=3,
            )
        auth_info = _verify_owner_change_auth(
            conn,
            target_oid=target_id,
            target_title=tgt_title,
            target_min_ts=max(tgt_eff, tgt_created),
            allowed_approval_actions=("supersede_directive" if args.relation == "supersedes" else "invalidate_directive",),
            approval_id=getattr(args, "approval_id", None),
            approval_token=(getattr(args, "approval_token", "") or ""),
            auth_id=getattr(args, "auth_id", None),
            auth_verbatim=(getattr(args, "auth_verbatim", "") or ("\n".join(src_texts) if src_texts else "")),
            origin_db=(getattr(args, "origin_db", "") or ""),
            origin_id=getattr(args, "origin_id", None),
            verify_origin=bool(getattr(args, "verify_origin", False)),
            verify_session_log=(getattr(args, "verify_session_log", "") or ""),
            require_target_mention=True,
            intent="change_directive",
            where="write-relation",
        )
    ts = now_utc()
    try:
        conn.execute("BEGIN IMMEDIATE")
        if auth_info is not None:
            _consume_auth_approval_in_tx(
                conn, auth_info, note=f"{args.relation} #{target_id} via #{source_id}", ts=ts, by="write-relation"
            )
        add_relation(
            conn,
            source_id,
            args.relation,
            target_id,
            evidence_chunk_id=args.evidence_chunk,
            confidence=args.confidence,
            auth_verified=(auth_info is not None),
        )
        conn.execute("COMMIT")
    except BaseException:
        conn.rollback()
        raise
    json.dump(
        {"ok": True, "source": args.source, "relation": args.relation, "target": args.target},
        sys.stdout,
    )
    sys.stdout.write("\n")


def cmd_retract_relation(args: argparse.Namespace) -> None:
    """Mark one typed edge retracted (never deleted): recall then stops treating
    its target as invalidated/superseded while the edge stays as history.

    Retracting a supersedes/invalidates edge on an owner-authority record requires
    explicit --actor owner, --reason, and verifiable owner authorization."""
    conn = connect(resolve_db_path())
    source_id = int(args.source)
    target_id = int(args.target)
    auth_info: Optional[Dict[str, Any]] = None
    if args.relation in ("supersedes", "invalidates") and _is_owner_authority_target(conn, target_id):
        actor = (getattr(args, "actor", None) or "agent").strip()
        reason = (getattr(args, "reason", "") or "").strip()
        if actor != "owner" or not reason:
            die(
                f"authority violation: retracting '{args.relation}' on owner-authority record "
                f"#{target_id} requires --actor owner and a non-empty --reason",
                where="retract-relation",
                code=3,
            )
        rel_row = conn.execute(
            "SELECT created_at FROM relations WHERE source_object_id=? AND relation=? AND target_object_id=? AND status='active'",
            (source_id, args.relation, target_id),
        ).fetchone()
        rel_ts = int(rel_row[0] or 0) if rel_row else 0
        _, _, _, tgt_title, _ = _object_live_and_timestamp(conn, target_id)
        auth_info = _verify_owner_change_auth(
            conn,
            target_oid=target_id,
            target_title=tgt_title,
            target_min_ts=rel_ts,
            allowed_approval_actions=("retract_relation", "restore_directive"),
            approval_id=getattr(args, "approval_id", None),
            approval_token=(getattr(args, "approval_token", "") or ""),
            auth_id=getattr(args, "auth_id", None),
            auth_verbatim=(getattr(args, "auth_verbatim", "") or ""),
            origin_db=(getattr(args, "origin_db", "") or ""),
            origin_id=getattr(args, "origin_id", None),
            verify_origin=bool(getattr(args, "verify_origin", False)),
            verify_session_log=(getattr(args, "verify_session_log", "") or ""),
            require_target_mention=True,
            intent="change_directive",
            where="retract-relation",
        )
    ts = now_utc()
    try:
        conn.execute("BEGIN IMMEDIATE")
        if auth_info is not None:
            _consume_auth_approval_in_tx(
                conn, auth_info, note=f"retracted {args.relation} #{source_id}->#{target_id}", ts=ts, by="retract-relation"
            )
        cur = conn.execute(
            """
            UPDATE relations SET status='retracted', retracted_at=?
            WHERE source_object_id=? AND relation=? AND target_object_id=? AND status='active'
            """,
            (ts, source_id, args.relation, target_id),
        )
        if auth_info is not None and cur.rowcount != 1:
            die("no active owner relation to restore", where="retract-relation", code=3)
        if auth_info is not None and args.relation == "supersedes":
            # Only write-policy --retires also changed the target's own status.
            # Ordinary edges, reclassifications and independent holds stay untouched.
            conn.execute(
                """
                UPDATE policies SET status=CASE WHEN status='locked' THEN status ELSE 'active' END,
                                    retired_at=NULL, updated_at=?
                WHERE object_id=? AND status IN ('superseded','locked')
                  AND id=(SELECT retires_policy_id FROM policies WHERE object_id=?)
                """,
                (ts, target_id, source_id),
            )
        conn.execute("COMMIT")
    except BaseException:
        conn.rollback()
        raise
    json.dump(
        {"ok": cur.rowcount == 1, "retracted": cur.rowcount, "source": args.source,
         "relation": args.relation, "target": args.target},
        sys.stdout,
    )
    sys.stdout.write("\n")


# ---------------------------------------------------------------------------
# Governance commands: migrate, utterances, operational orders, holds, approvals,
# origin verification, and controlled reclassification


def cmd_migrate(args: argparse.Namespace) -> None:
    """Explicit, idempotent, strictly additive migration for governance tables & columns.

    Inspects actual sqlite_master tables and PRAGMA table_info (works identically on
    schema_version 1, schema_version 2 with custom project tables like candidate_records,
    governance v1, or current governance v2). Never alters or drops existing data, and
    never overwrites an existing backup file."""
    db_path = resolve_db_path()
    conn = connect(db_path, need_vec=False)
    try:
        meta = dict(conn.execute("SELECT key, value FROM meta").fetchall())
        cur_schema = str(meta.get("schema_version", "1"))
        cur_gov = str(meta.get("governance_schema_version", ""))
        existing_tables = {
            str(r[0])
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        missing = [t for t in GOVERNANCE_TABLES if t not in existing_tables]
        missing_cols = _missing_governance_columns(conn)
        core_known = {
            "meta", "migration_log", "objects", "sources", "chunks", "policies",
            "tranches", "runs", "workflow_tasks", "workflow_dependencies",
            "orchestration_events", "review_gates", "entities", "claims",
            "decisions", "tasks", "events", "relations", "generated_views",
            "index_docs", "memory_fts", "memory_vec", "embedding_meta",
            "extraction_cache", *GOVERNANCE_TABLES,
        }
        extra_tables = sorted(
            t for t in existing_tables
            if t not in core_known
            and not t.startswith(("sqlite_", "memory_fts_", "memory_vec_"))
        )
        needs_meta_bump = cur_gov != GOVERNANCE_SCHEMA_VERSION
        already_current = (not missing) and (not missing_cols) and (not needs_meta_bump)

        if args.dry_run or already_current:
            json.dump(
                {
                    "ok": True,
                    "dry_run": bool(args.dry_run),
                    "already_current": already_current,
                    "db": str(db_path),
                    "current_schema_version": cur_schema,
                    "current_governance_version": cur_gov or None,
                    "target_governance_version": GOVERNANCE_SCHEMA_VERSION,
                    "missing_tables": missing,
                    "missing_columns": {t: [c for c, _ in cols] for t, cols in missing_cols.items()},
                    "preserved_extra_tables": extra_tables,
                },
                sys.stdout,
                ensure_ascii=False,
            )
            sys.stdout.write("\n")
            return

        backup_path: Optional[Path] = None
        if args.backup:
            raw_backup = str(args.backup)
            bp = Path(raw_backup).expanduser().resolve()
            is_dir_target = bp.is_dir() or raw_backup.endswith(("/", os.sep))
            check_dir = bp if is_dir_target else bp.parent
            root = target_repo_root()
            if any(_same_file(parent, root) for parent in (check_dir, *check_dir.parents)) or _ingest_git_toplevel(check_dir):
                die(
                    f"--backup path {bp} is inside a repository; choose a path outside any repo",
                    where="migrate",
                    code=2,
                )
            if is_dir_target:
                bp.mkdir(parents=True, exist_ok=True)
                proj_slug = re.sub(r"[^A-Za-z0-9_.-]+", "_", root.name).strip("_") or "project"
                stamp_str = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
                bp = bp / f"{proj_slug}-pre-migrate-{stamp_str}-{secrets.token_hex(3)}.db"
            else:
                bp.parent.mkdir(parents=True, exist_ok=True)
            if bp.exists():
                die(
                    f"--backup path {bp} already exists; refusing to overwrite existing backup — "
                    "pass a new unique file path or a backup directory",
                    where="migrate",
                    code=2,
                )
            try:
                fd = os.open(str(bp), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
                os.close(fd)
            except FileExistsError:
                die(
                    f"--backup path {bp} already exists; refusing to overwrite existing backup",
                    where="migrate",
                    code=2,
                )
            bconn = sqlite3.connect(str(bp))
            try:
                conn.backup(bconn)
            except BaseException:
                bconn.close()
                try:
                    bp.unlink()
                except OSError:
                    pass
                raise
            finally:
                bconn.close()
            backup_path = bp

        ts = now_utc()
        added_cols_report: Dict[str, List[str]] = {}
        try:
            conn.execute("BEGIN IMMEDIATE")
            for stmt in GOVERNANCE_DDL.split(";"):
                s = stmt.strip()
                if s:
                    conn.execute(s)
            for tbl, col_defs in _missing_governance_columns(conn).items():
                for col_name, col_sql in col_defs:
                    conn.execute(f"ALTER TABLE {tbl} ADD COLUMN {col_name} {col_sql}")
                    added_cols_report.setdefault(tbl, []).append(col_name)
            for idx_stmt in GOVERNANCE_EXTRA_INDEXES:
                conn.execute(idx_stmt)
            conn.execute(
                "INSERT INTO meta(key, value) VALUES ('governance_schema_version', ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (GOVERNANCE_SCHEMA_VERSION,),
            )
            # M1: fail-closed holds audit gap protection!
            # When migrating an existing non-empty DB that did not previously have verified
            # holds audit status, mark holds_audit_status='pending_audit' so check-hold
            # returns exit 10 (blocked=true, uncertain=true) until legacy holds across
            # claims/decisions/tasks are audited/promoted and confirmed via verify-holds-audit.
            existing_audit = meta.get("holds_audit_status")
            had_existing_objects = (
                conn.execute("SELECT COUNT(*) FROM objects").fetchone()[0] > 0
            )
            if existing_audit == "verified":
                new_audit_status = "verified"
            elif ("holds" in missing or not existing_audit) and had_existing_objects:
                new_audit_status = "pending_audit"
            else:
                new_audit_status = "verified"
            conn.execute(
                "INSERT INTO meta(key, value) VALUES ('holds_audit_status', ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (new_audit_status,),
            )
            try:
                cur_num = int(cur_schema)
            except ValueError:
                cur_num = 1
            new_schema = str(max(cur_num, 3))
            conn.execute(
                "INSERT INTO meta(key, value) VALUES ('schema_version', ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (new_schema,),
            )
            conn.execute(
                """
                INSERT INTO migration_log(phase, status, started_at, finished_at, counts_json, notes)
                VALUES (?, 'done', ?, ?, ?, ?)
                """,
                (
                    f"governance_v{GOVERNANCE_SCHEMA_VERSION}",
                    ts,
                    ts,
                    json.dumps(
                        {
                            "tables_created": missing,
                            "columns_added": added_cols_report,
                            "preserved_extra_tables": extra_tables,
                            "prior_schema_version": cur_schema,
                            "new_schema_version": new_schema,
                            "holds_audit_status": new_audit_status,
                        },
                        ensure_ascii=False,
                    ),
                    f"Additive governance v{GOVERNANCE_SCHEMA_VERSION} migration from schema_version={cur_schema}",
                ),
            )
            conn.execute("COMMIT")
        except BaseException:
            conn.rollback()
            raise

        json.dump(
            {
                "ok": True,
                "dry_run": False,
                "already_current": False,
                "db": str(db_path),
                "prior_schema_version": cur_schema,
                "new_schema_version": new_schema,
                "governance_schema_version": GOVERNANCE_SCHEMA_VERSION,
                "holds_audit_status": new_audit_status,
                "tables_created": missing,
                "columns_added": added_cols_report,
                "preserved_extra_tables": extra_tables,
                "backup": str(backup_path) if backup_path else None,
            },
            sys.stdout,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
    finally:
        conn.close()


def _scan_unpromoted_legacy_hold_candidates(conn: sqlite3.Connection) -> List[Dict[str, Any]]:
    """Scan active claims, decisions, tasks, and policies for probable unpromoted stops (M1)."""
    promoted: Set[int] = set()
    if _has_table(conn, "holds"):
        promoted = {
            int(r[0])
            for r in conn.execute(
                "SELECT source_object_id FROM holds WHERE source_object_id IS NOT NULL"
            ).fetchall()
        }
    candidates: List[Dict[str, Any]] = []
    for otype, sql in (
        (
            "claim",
            f"SELECT c.object_id, c.claim_type, c.statement, c.recorded_at FROM claims c "
            f"WHERE c.status='active' AND {_live_sql('c')} ORDER BY c.recorded_at DESC, c.id DESC",
        ),
        (
            "decision",
            f"SELECT d.object_id, d.title, d.decision_text, COALESCE(d.decided_at, d.created_at) FROM decisions d "
            f"WHERE d.status='active' AND {_live_sql('d')} ORDER BY 4 DESC, d.id DESC",
        ),
        (
            "task",
            "SELECT t.object_id, t.title, t.summary, COALESCE(t.opened_at, t.created_at) FROM tasks t "
            "WHERE t.status IN ('open','in_progress','blocked') ORDER BY 4 DESC, t.id DESC",
        ),
    ):
        for oid, sub, body, ts_val in conn.execute(sql).fetchall():
            if int(oid) in promoted:
                continue
            combined = f"{sub}\n{body}"
            if _LEGACY_HOLD_SCAN_RE.search(combined) and (
                _is_legacy_owner_quoted_claim(combined) or _LEGACY_OWNER_QUOTE_HEADER_RE.search(combined)
            ):
                candidates.append(
                    {
                        "object_id": int(oid),
                        "object_type": otype,
                        "label": str(sub or "")[:120],
                        "recorded_at": int(ts_val or 0),
                    }
                )
    return candidates


def cmd_verify_holds_audit(args: argparse.Namespace) -> None:
    """Audit unpromoted legacy stops across claims/decisions/tasks and mark holds_audit_status='verified' (M1)."""
    conn = connect(resolve_db_path(), need_vec=False)
    try:
        _ensure_governance_tables(conn, "verify-holds-audit")
        candidates = _scan_unpromoted_legacy_hold_candidates(conn)
        active_holds = _active_holds(conn)
        cur_status = _holds_audit_status(conn)
        if getattr(args, "dry_run", False):
            json.dump(
                {
                    "ok": True,
                    "dry_run": True,
                    "current_holds_audit_status": cur_status,
                    "active_holds_count": len(active_holds),
                    "unpromoted_candidates_count": len(candidates),
                    "unpromoted_candidates": candidates,
                },
                sys.stdout,
                ensure_ascii=False,
            )
            sys.stdout.write("\n")
            return
        note = (getattr(args, "note", "") or "").strip()
        if not note:
            die("verify-holds-audit requires --note summarizing the audit of legacy stops", where="verify-holds-audit", code=2)
        if candidates and not getattr(args, "confirm_no_missing_holds", False):
            die(
                f"holds audit blocked: found {len(candidates)} unpromoted legacy stop candidate(s) "
                f"(ids: {[c['object_id'] for c in candidates]}); promote active stops with "
                "`promote-legacy-hold --source-id <id>` or pass --confirm-no-missing-holds if verified inactive",
                where="verify-holds-audit",
                code=3,
            )
        ts = now_utc()
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT INTO meta(key, value) VALUES ('holds_audit_status', 'verified') "
            "ON CONFLICT(key) DO UPDATE SET value = 'verified'"
        )
        conn.execute(
            "INSERT INTO migration_log(phase, status, started_at, finished_at, counts_json, notes) "
            "VALUES ('holds_audit', 'done', ?, ?, ?, ?)",
            (
                ts,
                ts,
                json.dumps(
                    {
                        "active_holds_count": len(active_holds),
                        "reviewed_unpromoted_candidates": [c["object_id"] for c in candidates],
                    },
                    ensure_ascii=False,
                ),
                note,
            ),
        )
        conn.execute("COMMIT")
        json.dump(
            {
                "ok": True,
                "holds_audit_status": "verified",
                "active_holds_count": len(active_holds),
                "unpromoted_candidates_count": len(candidates),
            },
            sys.stdout,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
    except BaseException:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()


def cmd_verify_session_log(args: argparse.Namespace) -> None:
    """Verify an existing stored record (approval:N, hold:N, utterance:N, or object_id)
    directly against a trusted owner session JSONL transcript (Owner Condition #5 + Defects 1, 3, 5)."""
    conn = connect(resolve_db_path(), need_vec=False)
    try:
        _ensure_governance_tables(conn, "verify-session-log")
        raw_id = str(args.id).strip()
        log_path = (args.session_log or "").strip()
        ts = now_utc()

        if raw_id.lower().startswith("approval:"):
            aid = int(raw_id.split(":", 1)[1])
            row = conn.execute(
                "SELECT project, action, operation, params_json, question_text, owner_answer_verbatim, "
                "source_ref, origin_db, origin_ref, root_origin_db, root_origin_ref, utterance_id, max_amount, currency, valid_until, session_log_event "
                "FROM approvals WHERE id = ?",
                (aid,),
            ).fetchone()
            if not row:
                die(f"approval {aid} not found", where="verify-session-log", code=2)
            a_proj, a_act, a_op, a_pjson, a_q, a_ans, a_sref, a_odb, a_oref, a_rdb, a_rref, a_uid, a_max, a_cur, a_until, old_event = row
            if a_odb or a_oref or a_rdb or a_rref:
                die("a forwarded approval must be verified at its center", where="verify-session-log", code=3)
            sver = _verify_session_log(
                log_path,
                str(a_ans or ""),
                require_timestamp=True,
                allow_sentence_split=(a_uid is not None),
                where="verify-session-log",
            )
            _require_session_log_center(sver, where="verify-session-log")
            if old_event and old_event != sver["session_log_event"]:
                die("cannot replace the original consent event", where="verify-session-log", code=3)
            params_norm = _normalize_approval_params(str(a_act), json.loads(a_pjson or "{}"))
            sem = _validate_owner_authorization_semantics(
                action=str(a_act),
                operation=str(a_op or ""),
                params=params_norm,
                project=str(a_proj or ""),
                question=str(a_q or ""),
                answer=str(a_ans or ""),
                full_message=sver["matched_text"],
                prev_assistant_text=sver["prev_assistant_text"],
                require_session_context=True,
                max_amount=a_max, currency=a_cur or "", valid_until=a_until,
                where="verify-session-log",
            )
            new_ck = _compute_consent_key(
                root_origin_db=str(a_rdb or ""),
                root_origin_ref=str(a_rref or ""),
                origin_db=str(a_odb or ""),
                origin_ref=str(a_oref or ""),
                utterance_id=a_uid,
                session_log_event=sver["session_log_event"],
                session_log_ref=sver["session_log_ref"],
                source_ref=str(a_sref or ""),
                answer=str(a_ans or ""),
                decision_json=sem["decision_json"],
            )
            _check_prior_consent(conn, sver["session_log_event"], sem["decision_json"],
                                 exclude_id=aid, where="verify-session-log")
            dup = conn.execute(
                "SELECT id, status FROM approvals WHERE consent_key = ? AND id != ?",
                (new_ck, aid),
            ).fetchone()
            if dup:
                die(
                    f"duplicate one-off approval rejected on session-log verification (Defect 3): "
                    f"same owner consent is already registered as approval:{dup[0]} (status={dup[1]})",
                    where="verify-session-log",
                    code=3,
                )
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                """
                UPDATE approvals
                SET verification_level='verified', verified_at=?, session_log_ref=?,
                    session_log_event=?, owner_event_at=?, question_verified=?,
                    matched_source_text=?, decision_json=?, consent_key=?, params_json=?, updated_at=?
                WHERE id=?
                """,
                (
                    ts,
                    sver["session_log_ref"],
                    sver["session_log_event"],
                    sver["msg_ts"],
                    1 if sem["question_verified"] else 0,
                    sver["matched_text"],
                    sem["decision_json"],
                    new_ck,
                    json.dumps(params_norm, ensure_ascii=False, sort_keys=True),
                    ts,
                    aid,
                ),
            )
            conn.execute("COMMIT")
            json.dump(
                {
                    "ok": True,
                    "target": f"approval:{aid}",
                    "question_verified": sem["question_verified"],
                    "owner_event_at": sver["msg_ts"],
                    **sver,
                },
                sys.stdout,
                ensure_ascii=False,
            )
            sys.stdout.write("\n")
            return

        if raw_id.lower().startswith("hold:"):
            hid = int(raw_id.split(":", 1)[1])
            row = conn.execute("SELECT verbatim_text FROM holds WHERE id = ?", (hid,)).fetchone()
            if not row:
                die(f"hold {hid} not found", where="verify-session-log", code=2)
            sver = _verify_session_log(log_path, str(row[0] or ""), where="verify-session-log")
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE holds SET verification_level='verified', verified_at=?, session_log_ref=?, owner_event_at=?, updated_at=? WHERE id=?",
                (ts, sver["session_log_ref"], sver["msg_ts"], ts, hid),
            )
            conn.execute("COMMIT")
            json.dump({"ok": True, "target": f"hold:{hid}", **sver}, sys.stdout, ensure_ascii=False)
            sys.stdout.write("\n")
            return

        if raw_id.lower().startswith("utterance:"):
            uid = int(raw_id.split(":", 1)[1])
            row = conn.execute("SELECT full_verbatim, session_log_event FROM owner_utterances WHERE id = ?", (uid,)).fetchone()
            if not row:
                die(f"utterance {uid} not found", where="verify-session-log", code=2)
            sver = _verify_session_log(log_path, str(row[0] or ""), where="verify-session-log")
            if row[1] and row[1] != sver["session_log_event"]:
                die("cannot replace the original owner event", where="verify-session-log", code=3)
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE owner_utterances SET verification_level='verified', verified_at=?, session_log_ref=?, "
                "session_log_event=?, owner_event_at=?, question_hash=?, updated_at=? WHERE id=?",
                (ts, sver["session_log_ref"], sver["session_log_event"], sver["msg_ts"],
                 sha256_text(_last_question(sver["prev_assistant_text"])), ts, uid),
            )
            conn.execute("COMMIT")
            json.dump({"ok": True, "target": f"utterance:{uid}", **sver}, sys.stdout, ensure_ascii=False)
            sys.stdout.write("\n")
            return

        oid = int(raw_id)
        prow = conn.execute(
            "SELECT verbatim_text FROM record_provenance WHERE object_id = ?", (oid,)
        ).fetchone()
        if not prow or not str(prow[0] or "").strip():
            die(f"object #{oid} has no provenance verbatim_text", where="verify-session-log", code=2)
        sver = _verify_session_log(log_path, str(prow[0]), where="verify-session-log")
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "UPDATE record_provenance SET verification_level='verified', verified_at=?, session_log_ref=?, owner_event_at=?, updated_at=? WHERE object_id=?",
            (ts, sver["session_log_ref"], sver["msg_ts"], ts, oid),
        )
        conn.execute("COMMIT")
        json.dump({"ok": True, "object_id": oid, **sver}, sys.stdout, ensure_ascii=False)
        sys.stdout.write("\n")
    except BaseException:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()


def cmd_verify_origin(args: argparse.Namespace) -> None:
    """Verify a stored record (object ID, hold:N, approval:N, or utterance:N) against its origin DB.
    Never promotes a 'declared' origin record to 'verified' (WF-17 Defect 2)."""
    conn = connect(resolve_db_path(), need_vec=False)
    try:
        _ensure_governance_tables(conn, "verify-origin")
        raw_id = str(args.id).strip()
        allow_legacy = bool(getattr(args, "allow_legacy_claim", False))
        ts = now_utc()

        if raw_id.lower().startswith("hold:"):
            hid = int(raw_id.split(":", 1)[1])
            row = conn.execute(
                "SELECT origin_db, origin_id, origin_ref, verbatim_text, actor FROM holds WHERE id = ?",
                (hid,),
            ).fetchone()
            if not row:
                die(f"hold {hid} not found", where="verify-origin", code=2)
            oref = str(row[2] or "").strip() or (f"object:{row[1]}" if row[1] is not None else "")
            ver = _verify_origin_record(
                str(row[0] or ""), oref, str(row[3] or ""),
                expected_actor=str(row[4] or "owner"),
                allow_legacy_claim=allow_legacy,
                where="verify-origin",
            )
            new_vl = "declared" if ver.get("origin_verification_level") == "declared" else "verified"
            conn.execute(
                "UPDATE holds SET verification_level=?, verified_at=?, updated_at=? WHERE id=?",
                (new_vl, ts if new_vl == "verified" else None, ts, hid),
            )
            json.dump({"ok": True, "target": f"hold:{hid}", "verification_level": new_vl, **ver}, sys.stdout, ensure_ascii=False)
            sys.stdout.write("\n")
            return

        if raw_id.lower().startswith("approval:"):
            aid = int(raw_id.split(":", 1)[1])
            row = conn.execute(
                "SELECT origin_db, origin_id, origin_ref, owner_answer_verbatim, question_text, "
                "project, action, operation, params_json, max_amount, currency, valid_until "
                "FROM approvals WHERE id = ?",
                (aid,),
            ).fetchone()
            if not row:
                die(f"approval {aid} not found", where="verify-origin", code=2)
            oref = str(row[2] or "").strip() or (f"object:{row[1]}" if row[1] is not None else "")
            ver, _hops, rdb, rref = _verify_origin_approval_chain(
                str(row[0] or ""),
                oref,
                expected_answer=str(row[3] or ""),
                expected_question=str(row[4] or ""),
                where="verify-origin",
            )
            decision = ver["origin_decision"]
            fields = ("project", "action", "operation", "params", "max_amount", "currency", "valid_until")
            proposed = (*row[5:8], json.loads(row[8]), *row[9:])
            if any(decision[k] != value for k, value in zip(fields, proposed)):
                die("declared terms differ from the issuing center", where="verify-origin", code=3)
            try:
                conn.execute(
                    "UPDATE approvals SET verification_level='verified', verified_at=?, "
                    "root_origin_db=?, root_origin_ref=?, owner_event_at=?, session_log_event=?, "
                    "question_verified=?, matched_source_text=?, decision_json=?, consent_key=?, updated_at=? WHERE id=?",
                    (ts, rdb, rref, ver["origin_event_at"], ver["origin_session_log_event"],
                     ver["origin_question_verified"], ver["origin_matched_source_text"],
                     json.dumps(decision, ensure_ascii=False, sort_keys=True), ver["origin_consent_key"], ts, aid),
                )
            except sqlite3.IntegrityError:
                die("duplicate original consent", where="verify-origin", code=3)
            json.dump({"ok": True, "target": f"approval:{aid}", "root_origin_db": rdb, "root_origin_ref": rref, **ver}, sys.stdout, ensure_ascii=False)
            sys.stdout.write("\n")
            return

        if raw_id.lower().startswith("utterance:"):
            uid = int(raw_id.split(":", 1)[1])
            row = conn.execute(
                "SELECT origin_db, origin_ref, full_verbatim FROM owner_utterances WHERE id = ?",
                (uid,),
            ).fetchone()
            if not row:
                die(f"utterance {uid} not found", where="verify-origin", code=2)
            ver = _verify_origin_record(
                str(row[0] or ""), str(row[1] or ""), str(row[2] or ""),
                expected_actor="owner",
                allow_legacy_claim=allow_legacy,
                where="verify-origin",
            )
            new_vl = "declared" if ver.get("origin_verification_level") == "declared" else "verified"
            conn.execute(
                "UPDATE owner_utterances SET verification_level=?, verified_at=?, updated_at=? WHERE id=?",
                (new_vl, ts if new_vl == "verified" else None, ts, uid),
            )
            json.dump({"ok": True, "target": f"utterance:{uid}", "verification_level": new_vl, **ver}, sys.stdout, ensure_ascii=False)
            sys.stdout.write("\n")
            return

        oid = int(raw_id)
        prow = conn.execute(
            "SELECT actor, origin_db, origin_id, origin_ref, verbatim_text FROM record_provenance WHERE object_id = ?",
            (oid,),
        ).fetchone()
        if not prow:
            die(f"object #{oid} has no record_provenance row", where="verify-origin", code=2)
        oref = str(prow[3] or "").strip() or (f"object:{prow[2]}" if prow[2] is not None else "")
        ver = _verify_origin_record(
            str(prow[1] or ""), oref, str(prow[4] or ""),
            expected_actor=str(prow[0] or "owner"),
            allow_legacy_claim=allow_legacy,
            where="verify-origin",
        )
        new_vl = "declared" if ver.get("origin_verification_level") == "declared" else "verified"
        conn.execute(
            "UPDATE record_provenance SET verification_level=?, verified_at=?, updated_at=? WHERE object_id=?",
            (new_vl, ts if new_vl == "verified" else None, ts, oid),
        )
        json.dump({"ok": True, "object_id": oid, "verification_level": new_vl, **ver}, sys.stdout, ensure_ascii=False)
        sys.stdout.write("\n")
    finally:
        conn.close()


def cmd_record_utterance(args: argparse.Namespace) -> None:
    """Store an intact original owner message in owner_utterances (pure SQL, zero API call)."""
    if (getattr(args, "actor", None) or "").strip() != "owner":
        die(
            "authority violation: record-utterance requires explicit --actor owner",
            where="record-utterance",
            code=3,
        )
    verbatim = (args.verbatim or "").strip()
    source_ref = (args.source_ref or "").strip()
    if not verbatim:
        die("record-utterance requires non-empty --verbatim", where="record-utterance", code=2)
    if not source_ref:
        die("record-utterance requires non-empty --source-ref", where="record-utterance", code=2)

    ts = now_utc()
    origin_db = _canonical_origin_db(getattr(args, "origin_db", "") or "")
    origin_id_raw = getattr(args, "origin_id", None)
    origin_ref_canon = ""
    if origin_id_raw is not None and str(origin_id_raw).strip():
        _, _, origin_ref_canon = _parse_origin_ref(origin_id_raw, where="record-utterance")
    verification_level = "declared"
    verified_at: Optional[int] = None
    session_log_ref = ""
    session_log_event = ""
    owner_event_at: Optional[int] = None
    if getattr(args, "verify_origin", False):
        ver = _verify_origin_record(
            origin_db,
            origin_id_raw,
            verbatim,
            expected_actor="owner",
            allow_legacy_claim=bool(getattr(args, "allow_legacy_claim", False)),
            where="record-utterance",
        )
        orig_vl = str(ver.get("origin_verification_level") or "declared")
        if orig_vl != "declared":
            verification_level = "verified"
            verified_at = ts
        origin_db = ver["origin_db"]
        origin_ref_canon = ver["origin_ref"]
        owner_event_at = ver.get("origin_event_at")
    elif (getattr(args, "verify_session_log", "") or "").strip():
        sver = _verify_session_log(
            getattr(args, "verify_session_log", ""),
            verbatim,
            where="record-utterance",
        )
        verification_level = "verified"
        verified_at = ts
        session_log_ref = sver["session_log_ref"]
        session_log_event = sver["session_log_event"]
        owner_event_at = sver["msg_ts"]

    dedup_key = _compute_utterance_dedup_key(source_ref, verbatim)
    if getattr(args, "dry_run", False):
        json.dump(
            {
                "ok": True,
                "dry_run": True,
                "type": "owner_utterance",
                "source_ref": source_ref,
                "verification_level": verification_level,
                "session_log_ref": session_log_ref,
                "session_log_event": session_log_event,
                "owner_event_at": owner_event_at,
                "length": len(verbatim),
            },
            sys.stdout,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
        return

    conn = connect(resolve_db_path(), need_vec=False)
    try:
        _ensure_governance_tables(conn, "record-utterance")
        existing_u = conn.execute(
            "SELECT id, verification_level, parse_status FROM owner_utterances WHERE dedup_key = ?",
            (dedup_key,),
        ).fetchone()
        if existing_u:
            json.dump(
                {
                    "ok": True,
                    "already_recorded": True,
                    "utterance_id": int(existing_u[0]),
                    "utterance_ref": f"utterance:{int(existing_u[0])}",
                    "verification_level": str(existing_u[1]),
                    "parse_status": str(existing_u[2] or "raw"),
                },
                sys.stdout,
                ensure_ascii=False,
            )
            sys.stdout.write("\n")
            return
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                """
                INSERT INTO owner_utterances(
                    actor, source_session, source_ref, full_verbatim, dedup_key, delivered_by,
                    origin_db, origin_ref, session_log_ref, session_log_event, owner_event_at,
                    question_hash, parse_status, expected_parts_digest, verification_level, verified_at,
                    recorded_at, created_at, updated_at
                ) VALUES ('owner',?,?,?,?,?,?,?,?,?,?,?,'raw','',?,?,?,?,?)
                """,
                (
                    (getattr(args, "source_session", "") or "").strip(),
                    source_ref,
                    verbatim,
                    dedup_key,
                    (getattr(args, "delivered_by", "") or "").strip(),
                    origin_db,
                    origin_ref_canon,
                    session_log_ref,
                    session_log_event,
                    owner_event_at,
                    sha256_text(_last_question(sver["prev_assistant_text"])) if session_log_event else "",
                    verification_level,
                    verified_at,
                    ts,
                    ts,
                    ts,
                ),
            )
            uid = int(cur.lastrowid)
            conn.execute("COMMIT")
        except BaseException:
            conn.rollback()
            raise

        json.dump(
            {
                "ok": True,
                "utterance_id": uid,
                "utterance_ref": f"utterance:{uid}",
                "verification_level": verification_level,
                "session_log_ref": session_log_ref,
                "session_log_event": session_log_event,
                "owner_event_at": owner_event_at,
                "parse_status": "raw",
            },
            sys.stdout,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
    finally:
        conn.close()


def cmd_reclassify_record(args: argparse.Namespace) -> None:
    """Controlled reclassification of a misclassified policy or claim(rule) into an operational order.

    Removing ANY active/locked standing directive from `directives` requires explicit
    `--actor owner` AND verifiable newer active owner authorization targeting that exact record
    via a verified `--approval-id`. Reserve a forwarded approval at its center first."""
    reason = (args.reason or "").strip()
    if not reason:
        die("reclassify-record requires a non-empty --reason", where="reclassify-record", code=2)
    if (getattr(args, "actor", None) or "").strip() != "owner":
        die(
            "reclassification rejected: reclassify-record requires explicit --actor owner and verifiable "
            "owner authorization",
            where="reclassify-record",
            code=3,
        )
    target_oid = int(args.id)

    conn = connect(resolve_db_path(), need_vec=not args.dry_run and not getattr(args, "no_embed", False))
    _ensure_governance_tables(conn, "reclassify-record")
    obj = conn.execute("SELECT object_type, created_at FROM objects WHERE id = ?", (target_oid,)).fetchone()
    if not obj:
        die(f"object #{target_oid} not found", where="reclassify-record", code=2)
    otype, obj_created_at = str(obj[0]), int(obj[1] or 0)

    title = ""
    original_text = ""
    current_status = ""
    target_ts = obj_created_at
    if otype == "policy":
        r = conn.execute(
            "SELECT policy_name, policy_text, status, effective_from FROM policies WHERE object_id = ?",
            (target_oid,),
        ).fetchone()
        if not r:
            die(f"policy row missing for #{target_oid}", where="reclassify-record", code=2)
        title, original_text, current_status = str(r[0]), str(r[1]), str(r[2])
        target_ts = max(obj_created_at, int(r[3] or 0))
        if current_status not in ("active", "locked"):
            die(
                f"policy #{target_oid} is not active/locked (status={current_status})",
                where="reclassify-record",
                code=2,
            )
    elif otype == "claim":
        r = conn.execute(
            "SELECT claim_type, statement, status, recorded_at FROM claims WHERE object_id = ?",
            (target_oid,),
        ).fetchone()
        if not r or str(r[0]) != "rule":
            die(
                f"reclassify-record only reclassifies policy or claim:rule (got #{target_oid})",
                where="reclassify-record",
                code=2,
            )
        original_text, current_status = str(r[1]), str(r[2])
        title = original_text[:100]
        target_ts = max(obj_created_at, int(r[3] or 0))
        if current_status != "active":
            die(
                f"claim:rule #{target_oid} is not active (status={current_status})",
                where="reclassify-record",
                code=2,
            )
    else:
        die(
            f"reclassify-record only reclassifies policy or claim:rule (got {otype})",
            where="reclassify-record",
            code=2,
        )

    auth_info = _verify_owner_change_auth(
        conn,
        target_oid=target_oid,
        target_title=title,
        target_min_ts=target_ts,
        allowed_approval_actions=("reclassify_record", "reclassify_directive"),
        approval_id=getattr(args, "approval_id", None),
        approval_token=(getattr(args, "approval_token", "") or ""),
        auth_id=getattr(args, "auth_id", None),
        auth_verbatim=(getattr(args, "auth_verbatim", "") or ""),
        origin_db=(getattr(args, "origin_db", "") or ""),
        origin_id=getattr(args, "origin_id", None),
        verify_origin=bool(getattr(args, "verify_origin", False)),
        verify_session_log=(getattr(args, "verify_session_log", "") or ""),
        require_target_mention=True,
        intent="change_directive",
        where="reclassify-record",
    )

    if (args.close_status or "") != auth_info.get("basis", {}).get("close_status", ""):
        die("reclassification must preserve the approved task status", where="reclassify-record", code=3)
    if args.dry_run:
        json.dump(
            {
                "ok": True,
                "dry_run": True,
                "source_object_id": target_oid,
                "source_type": otype,
                "to": args.to,
                "close_status": args.close_status,
                "title": title,
                "reason": reason,
                "authorization": {
                    "mode": auth_info["mode"],
                    "verification_level": auth_info["verification_level"],
                    "origin_ref": auth_info.get("origin_ref", ""),
                },
            },
            sys.stdout,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
        return

    ts = now_utc()
    task_status = args.close_status or "open"
    closed_at = ts if task_status in ("done", "cancelled") else None
    try:
        conn.execute("BEGIN IMMEDIATE")
        _consume_auth_approval_in_tx(
            conn, auth_info, note=f"reclassified #{target_oid} to operational_order: {reason}", ts=ts, by="reclassify-record"
        )
        new_oid = insert_object(conn, "task", ts)
        conn.execute(
            """
            INSERT INTO tasks(
                object_id, title, summary, status, priority,
                opened_at, closed_at, created_at, updated_at
            ) VALUES (?,?,?,?,'normal',?,?,?,?)
            """,
            (new_oid, title, original_text, task_status, ts, closed_at, ts, ts),
        )
        conn.execute(
            """
            INSERT INTO task_meta(
                task_object_id, kind, executor, scope, expected_outcome,
                outcome_summary, closed_reason, closed_by, updated_at
            ) VALUES (?,'operational_order','','','',?,?,?,?)
            """,
            (
                new_oid,
                (args.outcome or reason).strip(),
                f"reclassified from #{target_oid}: {reason}" if closed_at else "",
                "reclassify-record" if closed_at else "",
                ts,
            ),
        )
        _record_provenance(
            conn,
            new_oid,
            actor="owner",
            source_ref=auth_info.get("origin_ref") or f"reclassified:#{target_oid}",
            verbatim_text=original_text,
            origin_db=auth_info.get("origin_db") or str(resolve_db_path()),
            origin_id=auth_info.get("origin_id"),
            origin_ref=auth_info.get("origin_ref") or f"object:{target_oid}",
            verification_level=auth_info["verification_level"],
            verified_at=ts if auth_info["verification_level"] == "verified" else None,
            ts=ts,
        )
        if task_status == "open":
            emb_text = compose_embedding_text([("Order", title), ("Text", original_text)])
            materialize(
                conn,
                new_oid,
                "task",
                title=title,
                summary=original_text,
                body=original_text,
                tags=f"operational_order,status:{task_status}",
                aliases="",
                embedding_text=emb_text,
                ts=ts,
                skip_embedding=bool(args.no_embed),
            )
        if otype == "policy":
            conn.execute(
                "UPDATE policies SET status='retired', retired_at=?, retirement_reason=? WHERE object_id=?",
                (ts, f"reclassified to operational order #{new_oid}: {reason}", target_oid),
            )
        else:
            conn.execute(
                "UPDATE claims SET status='superseded', updated_at=? WHERE object_id=?",
                (ts, target_oid),
            )
        _delete_search_projections(conn, target_oid)
        add_relation(conn, new_oid, "supersedes", target_oid, allow_owner_override=True)
        conn.execute("COMMIT")
    except BaseException:
        conn.rollback()
        raise

    json.dump(
        {
            "ok": True,
            "reclassified_from": target_oid,
            "new_task_object_id": new_oid,
            "task_status": task_status,
            "reason": reason,
            "authorization_mode": auth_info["mode"],
            "verification_level": auth_info["verification_level"],
        },
        sys.stdout,
        ensure_ascii=False,
    )
    sys.stdout.write("\n")


def cmd_open_order(args: argparse.Namespace) -> None:
    """Open an operational order in `tasks` (never touches policies or directives)."""
    ts = now_utc()
    title = (args.title or "").strip()
    verbatim = (args.verbatim or args.summary or "").strip()
    if not title and verbatim:
        title = _clip(verbatim, 100)
    if not (title and verbatim):
        die("open-order requires --title and --verbatim (or --summary)", where="open-order", code=2)

    # Never auto-assign owner authorship; default is agent.
    actor = (getattr(args, "actor", None) or "agent").strip()
    origin_db = _canonical_origin_db(getattr(args, "origin_db", "") or "")
    origin_id_raw = getattr(args, "origin_id", None)
    utterance_id = getattr(args, "utterance_id", None)
    origin_id_int: Optional[int] = None
    origin_ref_canon = ""
    if origin_id_raw is not None and str(origin_id_raw).strip():
        okind, onum, origin_ref_canon = _parse_origin_ref(origin_id_raw, where="open-order")
        origin_id_int = onum if okind == "object" else None
    verification_level = "declared"
    verified_at: Optional[int] = None
    session_log_ref = ""
    if utterance_id is not None:
        conn_u = connect(resolve_db_path(), need_vec=False)
        try:
            uinfo = _verify_utterance_binding(conn_u, int(utterance_id), verbatim, where="open-order")
            if uinfo.get("verification_level") == "verified":
                verification_level = "verified"
                verified_at = ts
                session_log_ref = uinfo.get("session_log_ref", "")
        finally:
            conn_u.close()
    if args.verify_origin:
        ver = _verify_origin_record(
            origin_db,
            origin_id_raw,
            verbatim,
            expected_actor=actor,
            allow_legacy_claim=bool(getattr(args, "allow_legacy_claim", False)),
            where="open-order",
        )
        orig_vl = str(ver.get("origin_verification_level") or "declared")
        if orig_vl != "declared":
            verification_level = "verified"
            verified_at = ts
        origin_db = ver["origin_db"]
        origin_id_int = ver["origin_id"]
        origin_ref_canon = ver["origin_ref"]
    elif (getattr(args, "verify_session_log", "") or "").strip():
        sver = _verify_session_log(
            getattr(args, "verify_session_log", ""),
            verbatim,
            allow_sentence_split=(utterance_id is not None),
            where="open-order",
        )
        verification_level = "verified"
        verified_at = ts
        session_log_ref = sver["session_log_ref"]

    items_total = args.items_total
    if items_total is not None and items_total < 1:
        die("--items-total must be >= 1", where="open-order", code=2)

    emb_text = compose_embedding_text(
        [
            ("Order", title),
            ("Verbatim", verbatim),
            ("Scope", args.scope or ""),
            ("ExpectedOutcome", args.expected_outcome or ""),
        ]
    )
    if args.dry_run:
        json.dump(
            {
                "ok": True,
                "dry_run": True,
                "object_type": "task",
                "title": title,
                "actor": actor,
                "items_total": items_total,
                "verification_level": verification_level,
                "embedding_text": emb_text,
            },
            sys.stdout,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
        return

    conn = connect(resolve_db_path(), need_vec=not args.no_embed)
    _ensure_governance_tables(conn, "open-order")

    wf_db_ids: List[Tuple[str, int]] = []
    for wf_code in args.wf or []:
        row = conn.execute(
            "SELECT id, wf_id FROM workflow_tasks WHERE wf_id = ?", (wf_code,)
        ).fetchone()
        if not row:
            die(f"workflow_task '{wf_code}' not found", where="open-order", code=2)
        wf_db_ids.append((str(row[1]), int(row[0])))

    try:
        conn.execute("BEGIN IMMEDIATE")
        oid = insert_object(conn, "task", ts)
        conn.execute(
            """
            INSERT INTO tasks(
                object_id, title, summary, status, priority,
                opened_at, due_at, created_at, updated_at
            ) VALUES (?,?,?,'open',?,?,?,?,?)
            """,
            (oid, title, verbatim, args.priority, ts, args.due_at, ts, ts),
        )
        conn.execute(
            """
            INSERT INTO task_meta(
                task_object_id, kind, executor, scope, expected_outcome,
                items_total, items_done, items_obsolete, items_cancelled, updated_at
            ) VALUES (?,?,?,?,?,?,0,0,0,?)
            """,
            (
                oid,
                args.kind,
                (args.executor or "").strip(),
                (args.scope or "").strip(),
                (args.expected_outcome or "").strip(),
                items_total,
                ts,
            ),
        )
        _record_provenance(
            conn,
            oid,
            actor=actor,
            source_session=(args.source_session or "").strip(),
            source_ref=(args.source_ref or "").strip(),
            verbatim_text=verbatim,
            scope=(args.scope or "").strip(),
            delivered_by=(args.delivered_by or "").strip(),
            origin_db=origin_db,
            origin_id=origin_id_int,
            origin_ref=origin_ref_canon,
            session_log_ref=session_log_ref,
            utterance_id=utterance_id,
            verification_level=verification_level,
            verified_at=verified_at,
            ts=ts,
        )
        for _wf_name, wf_id_int in wf_db_ids:
            conn.execute(
                "INSERT OR IGNORE INTO task_workflow_links(task_object_id, workflow_task_id, created_at) "
                "VALUES (?,?,?)",
                (oid, wf_id_int, ts),
            )
        materialize(
            conn,
            oid,
            "task",
            title=title,
            summary=verbatim,
            body=verbatim + (f"\n\nExpected outcome: {args.expected_outcome}" if args.expected_outcome else ""),
            tags=f"{args.kind},status:open,priority:{args.priority}",
            aliases="",
            embedding_text=emb_text,
            ts=ts,
            skip_embedding=bool(args.no_embed),
        )
        conn.execute("COMMIT")
    except BaseException:
        conn.rollback()
        raise
    finally:
        conn.close()

    json.dump(
        {
            "ok": True,
            "object_id": oid,
            "type": "task",
            "status": "open",
            "title": title,
            "actor": actor,
            "items_total": items_total,
            "linked_wfs": [w for w, _ in wf_db_ids],
            "verification_level": verification_level,
        },
        sys.stdout,
        ensure_ascii=False,
    )
    sys.stdout.write("\n")


def cmd_order_status(args: argparse.Namespace) -> None:
    """List operational orders (pure SQL read) or update progress/partial counts on one order.

    Prevents silent dropping of remaining scope (reducing items_total is forbidden;
    obsolete items require a reason; cancelling items on an owner order requires owner
    authorization). Reopening a closed order clears closed_at and restores index_docs."""
    mutating = any(
        [
            args.status is not None,
            args.items_done is not None,
            args.items_obsolete is not None,
            getattr(args, "items_cancelled", None) is not None,
            getattr(args, "done_items", None) is not None,
            getattr(args, "obsolete_items", None) is not None,
            getattr(args, "cancelled_items", None) is not None,
            args.items_total is not None,
            args.outcome is not None,
            args.executor is not None,
            bool(args.link_wf),
            bool(args.unlink_wf),
        ]
    )
    if not mutating:
        conn = connect(resolve_db_path(), need_vec=False)
        try:
            orders = _open_orders(
                conn,
                include_closed=bool(args.all),
                task_object_id=int(args.id) if args.id is not None else None,
            )
        finally:
            conn.close()
        json.dump(
            {"ok": True, "count": len(orders), "orders": orders},
            sys.stdout,
            ensure_ascii=False,
            indent=2,
        )
        sys.stdout.write("\n")
        return

    if args.id is None:
        die("order-status updates require --id OBJECT_ID", where="order-status", code=2)
    conn_peek = connect(resolve_db_path(), need_vec=False)
    try:
        _ensure_governance_tables(conn_peek, "order-status")
        oid = int(args.id)
        found = _open_orders(conn_peek, include_closed=True, task_object_id=oid)
        if not found:
            die(f"operational order #{oid} not found", where="order-status", code=2)
        cur = found[0]
    finally:
        conn_peek.close()

    reopening = cur["status"] in ("done", "cancelled", "archived") and args.status in (
        "open", "in_progress", "blocked"
    )
    if cur["status"] in ("done", "cancelled", "archived") and not reopening:
        die(
            f"operational order #{oid} is already {cur['status']}; pass --status open|in_progress|blocked to reopen",
            where="order-status",
            code=2,
        )

    conn = connect(resolve_db_path(), need_vec=reopening and not bool(getattr(args, "no_embed", False)))
    _ensure_governance_tables(conn, "order-status")

    new_status = args.status or cur["status"]
    if args.items_total is not None:
        if args.items_total < 1:
            die("--items-total must be >= 1", where="order-status", code=2)
        if cur["items_total"] is not None and int(args.items_total) < int(cur["items_total"]):
            die(
                f"authority violation: cannot reduce items_total on order #{oid} from {cur['items_total']} "
                f"to {args.items_total}; preserve original scope and record obsolete items (--items-obsolete) "
                "or owner-authorized cancellations (--items-cancelled)",
                where="order-status",
                code=3,
            )
    new_done_items = _parse_tracked_items(
        getattr(args, "done_items", None),
        kind="done",
        existing_items=cur.get("done_items", []),
        where="order-status",
    )
    new_obs_items = _parse_tracked_items(
        getattr(args, "obsolete_items", None),
        kind="obsolete",
        existing_items=cur.get("obsolete_items", []),
        where="order-status",
    )
    new_canc_items = _parse_tracked_items(
        getattr(args, "cancelled_items", None),
        kind="cancelled",
        existing_items=cur.get("cancelled_items", []),
        where="order-status",
    )
    _validate_tracked_item_sets(
        done_items=new_done_items,
        obsolete_items=new_obs_items,
        cancelled_items=new_canc_items,
        where="order-status",
    )

    new_total = args.items_total if args.items_total is not None else cur["items_total"]
    new_done = (
        args.items_done
        if args.items_done is not None
        else (len(new_done_items) if getattr(args, "done_items", None) is not None else cur["items_done"])
    )
    new_obs = (
        args.items_obsolete
        if args.items_obsolete is not None
        else (len(new_obs_items) if getattr(args, "obsolete_items", None) is not None else cur["items_obsolete"])
    )
    new_canc = (
        args.items_cancelled
        if getattr(args, "items_cancelled", None) is not None
        else (len(new_canc_items) if getattr(args, "cancelled_items", None) is not None else cur.get("items_cancelled", 0))
    )
    if new_done < 0 or new_obs < 0 or new_canc < 0:
        die("--items-done, --items-obsolete, and --items-cancelled must be >= 0", where="order-status", code=2)
    # Defect 7: reconcile counts with unique per-item IDs whenever a list is used OR items_total > 1
    multi_item_order = new_total is not None and int(new_total) > 1
    if (
        getattr(args, "done_items", None) is not None
        or new_done_items
        or (multi_item_order and (args.items_done is not None and new_done > 0))
    ):
        if len(new_done_items) != new_done:
            die(
                f"per-item count mismatch: items_done is {new_done} but unique done_items has "
                f"{len(new_done_items)} id(s); provide exact unique item IDs in --done-items "
                "(or omit --items-done to derive the count from --done-items)",
                where="order-status",
                code=2,
            )
    if new_total is not None and new_done + new_obs + new_canc > new_total:
        die(
            f"items_done ({new_done}) + items_obsolete ({new_obs}) + items_cancelled ({new_canc}) "
            f"exceeds items_total ({new_total})",
            where="order-status",
            code=2,
        )
    new_outcome = args.outcome.strip() if args.outcome is not None else cur["outcome_summary"]
    new_obs_reason = (
        (getattr(args, "obsolete_reason", None) or "").strip()
        if getattr(args, "obsolete_reason", None) is not None
        else cur.get("obsolete_reason", "")
    )
    # M8: increasing items_obsolete MUST provide structured --obsolete-items (id + objective reason)
    # matching the exact count, and NEVER accepts pending/waiting work disguised as obsolete!
    if new_obs > cur["items_obsolete"] or getattr(args, "obsolete_items", None) is not None:
        if len(new_obs_items) != new_obs:
            die(
                f"M8 per-item tracking required: items_obsolete is {new_obs} but --obsolete-items has "
                f"{len(new_obs_items)} item(s); pass JSON array of {{\"id\":\"...\",\"reason\":\"...\"}} "
                "documenting each objectively closed item (pending items must stay open)",
                where="order-status",
                code=2,
            )
        if not new_obs_reason and new_obs_items:
            new_obs_reason = "; ".join(f"{x['id']}: {x['reason']}" for x in new_obs_items)
    if new_obs_reason and _PENDING_DISGUISED_AS_OBSOLETE_RE.search(new_obs_reason):
        die(
            f"invalid --obsolete-reason '{new_obs_reason}': describes pending/waiting items rather than "
            "objective external closure",
            where="order-status",
            code=3,
        )
    new_canc_reason = (
        (getattr(args, "cancelled_reason", None) or "").strip()
        if getattr(args, "cancelled_reason", None) is not None
        else cur.get("cancelled_reason", "")
    )

    order_actor = (cur.get("provenance") or {}).get("actor", "agent")
    canc_auth: Optional[Dict[str, Any]] = None
    if new_canc > cur.get("items_cancelled", 0) or getattr(args, "cancelled_items", None) is not None:
        if new_canc > 0 and len(new_canc_items) != new_canc:
            die(
                f"per-item tracking required: items_cancelled is {new_canc} but --cancelled-items has "
                f"{len(new_canc_items)} item(s); pass JSON array of {{\"id\":\"...\",\"reason\":\"...\"}}",
                where="order-status",
                code=2,
            )
        if not new_canc_reason and new_canc_items:
            new_canc_reason = "; ".join(f"{x['id']}: {x['reason']}" for x in new_canc_items)
        if order_actor == "owner" and new_canc > cur.get("items_cancelled", 0):
            if (getattr(args, "actor", None) or "agent").strip() != "owner":
                die(
                    f"authority violation: cancelling remaining items on owner order #{oid} requires "
                    "explicit --actor owner and verifiable owner cancellation authorization",
                    where="order-status",
                    code=3,
                )
            canc_auth = _verify_owner_change_auth(
                conn,
                target_oid=oid,
                target_title=cur["title"],
                target_min_ts=int(cur.get("opened_at") or 0),
                allowed_approval_actions=("cancel_order", "cancel_order_items"),
                approval_id=getattr(args, "approval_id", None),
                approval_token=(getattr(args, "approval_token", "") or ""),
                auth_id=getattr(args, "auth_id", None),
                auth_verbatim=(getattr(args, "auth_verbatim", "") or ""),
                origin_db=(getattr(args, "origin_db", "") or ""),
                origin_id=getattr(args, "origin_id", None),
                verify_origin=bool(getattr(args, "verify_origin", False)),
                verify_session_log=(getattr(args, "verify_session_log", "") or ""),
                require_target_mention=False,
                intent="change_directive",
                where="order-status",
            )

    if canc_auth and canc_auth["basis"].get("kind") == "cancel_order_items":
        if new_canc - cur.get("items_cancelled", 0) != canc_auth["basis"]["count"]:
            die("cancellation count differs from owner decision", where="order-status", code=3)
    new_exec = args.executor.strip() if args.executor is not None else cur["executor"]
    ts = now_utc()

    try:
        conn.execute("BEGIN IMMEDIATE")
        if canc_auth is not None:
            _consume_auth_approval_in_tx(
                conn, canc_auth, note=f"cancelled items on order #{oid}: {new_canc_reason or new_outcome}", ts=ts, by="order-status"
            )
        if reopening:
            conn.execute(
                "UPDATE tasks SET status=?, closed_at=NULL, updated_at=? WHERE object_id=?",
                (new_status, ts, oid),
            )
        else:
            conn.execute(
                "UPDATE tasks SET status=?, updated_at=? WHERE object_id=?",
                (new_status, ts, oid),
            )
        conn.execute(
            """
            INSERT INTO task_meta(
                task_object_id, kind, executor, scope, expected_outcome,
                outcome_summary, items_total, items_done, items_obsolete, items_cancelled,
                done_items_json, obsolete_items_json, cancelled_items_json,
                obsolete_reason, cancelled_reason, closed_reason, closed_by, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(task_object_id) DO UPDATE SET
                executor = excluded.executor,
                outcome_summary = excluded.outcome_summary,
                items_total = excluded.items_total,
                items_done = excluded.items_done,
                items_obsolete = excluded.items_obsolete,
                items_cancelled = excluded.items_cancelled,
                done_items_json = excluded.done_items_json,
                obsolete_items_json = excluded.obsolete_items_json,
                cancelled_items_json = excluded.cancelled_items_json,
                obsolete_reason = excluded.obsolete_reason,
                cancelled_reason = excluded.cancelled_reason,
                closed_reason = CASE WHEN ? THEN '' ELSE task_meta.closed_reason END,
                closed_by = CASE WHEN ? THEN '' ELSE task_meta.closed_by END,
                updated_at = excluded.updated_at
            """,
            (
                oid,
                cur["kind"],
                new_exec,
                cur["scope"],
                cur["expected_outcome"],
                new_outcome,
                new_total,
                new_done,
                new_obs,
                new_canc,
                json.dumps(new_done_items, ensure_ascii=False),
                json.dumps(new_obs_items, ensure_ascii=False),
                json.dumps(new_canc_items, ensure_ascii=False),
                new_obs_reason,
                new_canc_reason,
                "" if reopening else cur["closed_reason"],
                "" if reopening else cur["closed_by"],
                ts,
                1 if reopening else 0,
                1 if reopening else 0,
            ),
        )
        for wf_code in args.link_wf or []:
            wrow = conn.execute("SELECT id FROM workflow_tasks WHERE wf_id=?", (wf_code,)).fetchone()
            if not wrow:
                die(f"workflow_task '{wf_code}' not found", where="order-status", code=2)
            conn.execute(
                "INSERT OR IGNORE INTO task_workflow_links(task_object_id, workflow_task_id, created_at) "
                "VALUES (?,?,?)",
                (oid, int(wrow[0]), ts),
            )
        for wf_code in args.unlink_wf or []:
            wrow = conn.execute("SELECT id FROM workflow_tasks WHERE wf_id=?", (wf_code,)).fetchone()
            if wrow:
                conn.execute(
                    "DELETE FROM task_workflow_links WHERE task_object_id=? AND workflow_task_id=?",
                    (oid, int(wrow[0])),
                )
        has_idx = (
            conn.execute("SELECT 1 FROM index_docs WHERE object_id=?", (oid,)).fetchone()
            is not None
        )
        if reopening or not has_idx:
            verbatim = (cur.get("provenance") or {}).get("verbatim_text") or cur["summary"]
            emb_text = compose_embedding_text(
                [
                    ("Order", cur["title"]),
                    ("Verbatim", verbatim),
                    ("Scope", cur["scope"]),
                    ("ExpectedOutcome", cur["expected_outcome"]),
                ]
            )
            materialize(
                conn,
                oid,
                "task",
                title=cur["title"],
                summary=verbatim,
                body=verbatim + (f"\n\nExpected outcome: {cur['expected_outcome']}" if cur["expected_outcome"] else ""),
                tags=f"{cur['kind']},status:{new_status},priority:{cur['priority']}",
                aliases="",
                embedding_text=emb_text,
                ts=ts,
                skip_embedding=bool(getattr(args, "no_embed", False)),
            )
        else:
            conn.execute(
                "UPDATE index_docs SET tags=? WHERE object_id=?",
                (f"{cur['kind']},status:{new_status},priority:{cur['priority']}", oid),
            )
        conn.execute("COMMIT")
    except BaseException:
        conn.rollback()
        raise

    updated = _open_orders(conn, include_closed=True, task_object_id=oid)[0]
    json.dump({"ok": True, "reopened": reopening, "order": updated}, sys.stdout, ensure_ascii=False)
    sys.stdout.write("\n")


def cmd_close_order(args: argparse.Namespace) -> None:
    """Close or cancel an operational order, drop its search projections, and archive
    linked temporary (non-durable) agent decisions.

    NEVER drops unfinished items silently (there is no --force-partial bypass). All
    tracked items must be explicitly accounted for as done, obsolete (with reason),
    or owner-cancelled before closing as 'done'. Cancelling an owner order requires
    explicit --actor owner and verifiable owner cancellation authorization."""
    outcome = (args.outcome or "").strip()
    if not outcome:
        die("close-order requires --outcome describing verified execution or cancellation", where="close-order", code=2)
    oid = int(args.id)
    conn = connect(resolve_db_path(), need_vec=True)
    _ensure_governance_tables(conn, "close-order")
    found = _open_orders(conn, include_closed=True, task_object_id=oid)
    if not found:
        die(f"operational order #{oid} not found", where="close-order", code=2)
    cur = found[0]
    final_done_items = _parse_tracked_items(
        getattr(args, "done_items", None),
        kind="done",
        existing_items=cur.get("done_items", []),
        where="close-order",
    )
    final_obs_items = _parse_tracked_items(
        getattr(args, "obsolete_items", None),
        kind="obsolete",
        existing_items=cur.get("obsolete_items", []),
        where="close-order",
    )
    final_canc_items = _parse_tracked_items(
        getattr(args, "cancelled_items", None),
        kind="cancelled",
        existing_items=cur.get("cancelled_items", []),
        where="close-order",
    )
    _validate_tracked_item_sets(
        done_items=final_done_items,
        obsolete_items=final_obs_items,
        cancelled_items=final_canc_items,
        where="close-order",
    )

    final_done = (
        args.items_done
        if args.items_done is not None
        else (len(final_done_items) if getattr(args, "done_items", None) is not None else cur["items_done"])
    )
    final_obs = (
        args.items_obsolete
        if args.items_obsolete is not None
        else (len(final_obs_items) if getattr(args, "obsolete_items", None) is not None else cur["items_obsolete"])
    )
    final_canc = (
        args.items_cancelled
        if getattr(args, "items_cancelled", None) is not None
        else (len(final_canc_items) if getattr(args, "cancelled_items", None) is not None else cur.get("items_cancelled", 0))
    )
    if final_done < 0 or final_obs < 0 or final_canc < 0:
        die("--items-done, --items-obsolete, and --items-cancelled must be >= 0", where="close-order", code=2)
    total = cur["items_total"]
    multi_item_order = total is not None and int(total) > 1
    if (
        getattr(args, "done_items", None) is not None
        or final_done_items
        or (multi_item_order and final_done > 0)
    ):
        if len(final_done_items) != final_done:
            die(
                f"per-item count mismatch: items_done is {final_done} but unique done_items has "
                f"{len(final_done_items)} id(s); provide exact unique item IDs in --done-items "
                "(or omit --items-done to derive the count from --done-items)",
                where="close-order",
                code=3,
            )
    # M8 + Defect 7: NEVER silently copy --outcome into obsolete_reason; require structured per-item
    # obsolete_items matching items_obsolete and reject pending/no-reply items disguised as obsolete!
    if final_obs > cur["items_obsolete"] or (final_obs > 0 and len(final_obs_items) != final_obs) or getattr(args, "obsolete_items", None) is not None:
        if len(final_obs_items) != final_obs:
            die(
                f"M8 per-item tracking required: items_obsolete is {final_obs} but obsolete_items has "
                f"{len(final_obs_items)} item(s); provide --obsolete-items JSON array of "
                "{{\"id\":\"...\",\"closure_type\":\"...\",\"reason\":\"...\",\"evidence\":\"...\"}} "
                "(never disguise pending/waiting items as obsolete)",
                where="close-order",
                code=3,
            )
    if final_canc > cur.get("items_cancelled", 0) or (final_canc > 0 and len(final_canc_items) != final_canc) or getattr(args, "cancelled_items", None) is not None:
        if len(final_canc_items) != final_canc:
            die(
                f"per-item tracking required: items_cancelled is {final_canc} but cancelled_items has "
                f"{len(final_canc_items)} item(s); provide --cancelled-items JSON array of "
                "{{\"id\":\"...\",\"reason\":\"...\"}}",
                where="close-order",
                code=3,
            )

    if total is not None:
        if final_done + final_obs + final_canc > total:
            die(
                f"items_done ({final_done}) + items_obsolete ({final_obs}) + items_cancelled ({final_canc}) "
                f"exceeds items_total ({total})",
                where="close-order",
                code=2,
            )
        remaining = total - final_done - final_obs - final_canc
        if args.status == "done" and remaining > 0:
            die(
                f"cannot close order #{oid} as 'done': {remaining} of {total} item(s) still open "
                f"({final_done} done, {final_obs} obsolete, {final_canc} cancelled); keep the order open "
                "until completed, obsolete, or cancelled by the owner",
                where="close-order",
                code=3,
            )

    order_actor = (cur.get("provenance") or {}).get("actor", "agent")
    canc_auth: Optional[Dict[str, Any]] = None
    needs_owner_cancel = (args.status == "cancelled" or final_canc > cur.get("items_cancelled", 0)) and order_actor == "owner"
    if needs_owner_cancel:
        if (getattr(args, "actor", None) or "agent").strip() != "owner":
            die(
                f"authority violation: cancelling owner operational order #{oid} (or its items) requires "
                "explicit --actor owner and verifiable owner cancellation authorization",
                where="close-order",
                code=3,
            )
        canc_auth = _verify_owner_change_auth(
            conn,
            target_oid=oid,
            target_title=cur["title"],
            target_min_ts=int(cur.get("opened_at") or 0),
            allowed_approval_actions=("cancel_order", "cancel_order_items"),
            approval_id=getattr(args, "approval_id", None),
            approval_token=(getattr(args, "approval_token", "") or ""),
            auth_id=getattr(args, "auth_id", None),
            auth_verbatim=(getattr(args, "auth_verbatim", "") or ""),
            origin_db=(getattr(args, "origin_db", "") or ""),
            origin_id=getattr(args, "origin_id", None),
            verify_origin=bool(getattr(args, "verify_origin", False)),
            verify_session_log=(getattr(args, "verify_session_log", "") or ""),
            require_target_mention=False,
            intent="change_directive",
            where="close-order",
        )

    if canc_auth and canc_auth["basis"].get("kind") == "cancel_order_items":
        if final_canc - cur.get("items_cancelled", 0) != canc_auth["basis"]["count"]:
            die("cancellation count differs from owner decision", where="close-order", code=3)
        # A decision about N items cannot close an entire order with other items outstanding.
        if total is None or final_done + final_obs + final_canc != total:
            die("item cancellation does not cover the whole order; use order-status to keep the rest open",
                where="close-order", code=3)
    obs_reason = (getattr(args, "obsolete_reason", None) or "").strip() or cur.get("obsolete_reason", "")
    if not obs_reason and final_obs_items:
        obs_reason = "; ".join(f"{x['id']}: {x['reason']}" for x in final_obs_items)
    if obs_reason and _PENDING_DISGUISED_AS_OBSOLETE_RE.search(obs_reason):
        die(
            f"invalid --obsolete-reason '{obs_reason}': pending/waiting items cannot be marked obsolete",
            where="close-order",
            code=3,
        )
    canc_reason = (getattr(args, "cancelled_reason", None) or "").strip() or cur.get("cancelled_reason", "")
    if not canc_reason and final_canc_items:
        canc_reason = "; ".join(f"{x['id']}: {x['reason']}" for x in final_canc_items)

    ts = now_utc()
    archived_decisions: List[int] = []
    kept_durable_decisions: List[int] = []
    try:
        conn.execute("BEGIN IMMEDIATE")
        if canc_auth is not None:
            _consume_auth_approval_in_tx(
                conn, canc_auth, note=f"cancelled order #{oid}: {outcome}", ts=ts, by="close-order"
            )
        conn.execute(
            "UPDATE tasks SET status=?, closed_at=?, updated_at=? WHERE object_id=?",
            (args.status, ts, ts, oid),
        )
        conn.execute(
            """
            INSERT INTO task_meta(
                task_object_id, kind, executor, scope, expected_outcome,
                outcome_summary, items_total, items_done, items_obsolete, items_cancelled,
                done_items_json, obsolete_items_json, cancelled_items_json,
                obsolete_reason, cancelled_reason, closed_reason, closed_by, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(task_object_id) DO UPDATE SET
                outcome_summary = excluded.outcome_summary,
                items_done = excluded.items_done,
                items_obsolete = excluded.items_obsolete,
                items_cancelled = excluded.items_cancelled,
                done_items_json = excluded.done_items_json,
                obsolete_items_json = excluded.obsolete_items_json,
                cancelled_items_json = excluded.cancelled_items_json,
                obsolete_reason = excluded.obsolete_reason,
                cancelled_reason = excluded.cancelled_reason,
                closed_reason = excluded.closed_reason,
                closed_by = excluded.closed_by,
                updated_at = excluded.updated_at
            """,
            (
                oid,
                cur["kind"],
                cur["executor"],
                cur["scope"],
                cur["expected_outcome"],
                outcome,
                total,
                final_done,
                final_obs,
                final_canc,
                json.dumps(final_done_items, ensure_ascii=False),
                json.dumps(final_obs_items, ensure_ascii=False),
                json.dumps(final_canc_items, ensure_ascii=False),
                obs_reason,
                canc_reason,
                outcome,
                (args.closed_by or "agent").strip(),
                ts,
            ),
        )
        _delete_search_projections(conn, oid)

        # Complete temporary (non-durable) agent decisions linked to this operational order.
        linked_decs = conn.execute(
            """
            SELECT DISTINCT d.object_id, COALESCE(i.tags, ''), COALESCE(rp.scope, '')
            FROM relations r
            JOIN decisions d ON d.object_id = r.source_object_id
            LEFT JOIN index_docs i ON i.object_id = d.object_id
            LEFT JOIN record_provenance rp ON rp.object_id = d.object_id
            WHERE r.target_object_id = ?
              AND r.relation = 'relates_to'
              AND r.status = 'active'
              AND d.status IN ('active', 'proposed')
            ORDER BY d.object_id ASC
            """,
            (oid,),
        ).fetchall()
        for dec_oid, dec_tags, dec_scope in linked_decs:
            tag_set = {t.strip().lower() for t in str(dec_tags or "").split(",") if t.strip()}
            is_durable = ("durable" in tag_set) or (str(dec_scope or "").strip().lower() == "durable")
            if is_durable:
                kept_durable_decisions.append(int(dec_oid))
            else:
                conn.execute(
                    "UPDATE decisions SET status='archived', valid_until=COALESCE(valid_until, ?), updated_at=? "
                    "WHERE object_id=?",
                    (ts, ts, int(dec_oid)),
                )
                _delete_search_projections(conn, int(dec_oid))
                archived_decisions.append(int(dec_oid))

        conn.execute("COMMIT")
    except BaseException:
        conn.rollback()
        raise

    json.dump(
        {
            "ok": True,
            "object_id": oid,
            "status": args.status,
            "outcome": outcome,
            "items_total": total,
            "items_done": final_done,
            "items_obsolete": final_obs,
            "items_cancelled": final_canc,
            "removed_from_active_search": True,
            "archived_temporary_decisions": archived_decisions,
            "kept_durable_decisions": kept_durable_decisions,
        },
        sys.stdout,
        ensure_ascii=False,
    )
    sys.stdout.write("\n")


def cmd_set_hold(args: argparse.Namespace) -> None:
    """Record a local offline temporary hold or project stop (pure SQL, zero API calls)."""
    reason = (args.reason or "").strip()
    verbatim = (args.verbatim or "").strip()
    if not (reason and verbatim):
        die("set-hold requires --reason and --verbatim", where="set-hold", code=2)
    ops = _validate_operations(args.operations or "all", allow_multiple=True, where="set-hold")
    actor = (getattr(args, "actor", None) or "megaorchestrator").strip()
    if actor not in ("owner", "megaorchestrator"):
        die("set-hold --actor must be 'owner' or 'megaorchestrator'", where="set-hold", code=2)

    ts = now_utc()
    origin_db = _canonical_origin_db(getattr(args, "origin_db", "") or "")
    origin_id_raw = getattr(args, "origin_id", None)
    utterance_id = getattr(args, "utterance_id", None)
    origin_id_int: Optional[int] = None
    origin_ref_canon = ""
    if origin_id_raw is not None and str(origin_id_raw).strip():
        okind, onum, origin_ref_canon = _parse_origin_ref(origin_id_raw, where="set-hold")
        origin_id_int = onum if okind == "object" else None
    verification_level = "declared"
    verified_at: Optional[int] = None
    session_log_ref = ""

    if utterance_id is not None:
        conn_u = connect(resolve_db_path(), need_vec=False)
        try:
            uinfo = _verify_utterance_binding(conn_u, int(utterance_id), verbatim, where="set-hold")
            if uinfo.get("verification_level") == "verified":
                verification_level = "verified"
                verified_at = ts
                session_log_ref = uinfo.get("session_log_ref", "")
        finally:
            conn_u.close()
    if args.verify_origin:
        ver = _verify_origin_record(
            origin_db,
            origin_id_raw,
            verbatim,
            expected_actor=actor,
            allow_legacy_claim=bool(getattr(args, "allow_legacy_claim", False)),
            where="set-hold",
        )
        orig_vl = str(ver.get("origin_verification_level") or "declared")
        if orig_vl != "declared":
            verification_level = "verified"
            verified_at = ts
        origin_db = ver["origin_db"]
        origin_id_int = ver["origin_id"]
        origin_ref_canon = ver["origin_ref"]
    elif (getattr(args, "verify_session_log", "") or "").strip():
        sver = _verify_session_log(
            getattr(args, "verify_session_log", ""),
            verbatim,
            allow_sentence_split=(utterance_id is not None),
            where="set-hold",
        )
        verification_level = "verified"
        verified_at = ts
        session_log_ref = sver["session_log_ref"]

    project = (args.project or target_repo_root().name).strip()
    _validate_hold_project(verbatim, project, where="set-hold")
    _validate_hold_expiry(verbatim, args.valid_until, where="set-hold")
    if args.verify_origin:
        _validate_hold_origin(ver, project, ops, args.valid_until, where="set-hold")
    if not (args.verify_origin and ver.get("origin_type") == "hold"):
        # A whole-project stop also covers operations omitted by the caller.
        if _is_full_project_stop(verbatim):
            ops = ["all"]
        part = {"category": "temporary_hold", "verbatim": verbatim, "_ops": ops}
        if _detect_unextracted_mixed_restriction(verbatim, [part]):
            die("hold omits a prohibited operation", where="set-hold", code=3)
    release_cond = (args.release_condition or "explicit_owner_release").strip()
    if getattr(args, "dry_run", False):
        json.dump(
            {
                "ok": True,
                "dry_run": True,
                "type": "hold",
                "project": project,
                "operations": ops,
                "actor": actor,
                "release_condition": release_cond,
                "valid_until": args.valid_until,
                "verification_level": verification_level,
                "session_log_ref": session_log_ref,
            },
            sys.stdout,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
        return

    conn = connect(resolve_db_path(), need_vec=False)
    _ensure_governance_tables(conn, "set-hold")
    try:
        conn.execute("BEGIN IMMEDIATE")
        cur = conn.execute(
            """
            INSERT INTO holds(
                source_object_id, project, operations_json, reason, verbatim_text,
                release_condition, valid_until, status, actor, source_ref,
                origin_db, origin_id, origin_ref, session_log_ref, utterance_id,
                verification_level, verified_at, started_at, created_at, updated_at
            ) VALUES (?,?,?,?,?,?,?,'active',?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            (
                args.source_object_id,
                project,
                json.dumps(ops, ensure_ascii=False),
                reason,
                verbatim,
                release_cond,
                args.valid_until,
                actor,
                (args.source_ref or "").strip(),
                origin_db,
                origin_id_int,
                origin_ref_canon,
                session_log_ref,
                utterance_id,
                verification_level,
                verified_at,
                ts,
                ts,
                ts,
            ),
        )
        hold_id = int(cur.lastrowid)
        conn.execute("COMMIT")
    except BaseException:
        conn.rollback()
        raise

    json.dump(
        {
            "ok": True,
            "hold_id": hold_id,
            "project": project,
            "operations": ops,
            "status": "active",
            "actor": actor,
            "release_condition": release_cond,
            "valid_until": args.valid_until,
            "verification_level": verification_level,
            "session_log_ref": session_log_ref,
        },
        sys.stdout,
        ensure_ascii=False,
    )
    sys.stdout.write("\n")


def cmd_promote_legacy_hold(args: argparse.Namespace) -> None:
    """Explicitly promote a pre-governance historical stop stored as a claim, decision,
    or open task (M1: e.g. #427 in orchestrator, #603 in freelance, #6823 decision in
    videomaker_app) into the `holds` table while preserving original object type, quote,
    and provenance. Idempotent: repeating promotion of the same record returns the
    existing hold without duplicates."""
    raw_sid = getattr(args, "source_id", None)
    raw_cid = getattr(args, "claim_id", None)
    if raw_sid is None and raw_cid is None:
        die("promote-legacy-hold requires --source-id OBJECT_ID (or legacy alias --claim-id)", where="promote-legacy-hold", code=2)
    if raw_sid is not None and raw_cid is not None and int(raw_sid) != int(raw_cid):
        die("--source-id and --claim-id cannot differ", where="promote-legacy-hold", code=2)
    source_oid = int(raw_sid if raw_sid is not None else raw_cid)
    reason = (args.reason or "").strip()
    verbatim = (args.verbatim or "").strip()
    if not (reason and verbatim):
        die("promote-legacy-hold requires --reason and --verbatim", where="promote-legacy-hold", code=2)
    ops = _validate_operations(args.operations or "all", allow_multiple=True, where="promote-legacy-hold")

    conn = connect(resolve_db_path(), need_vec=False)
    _ensure_governance_tables(conn, "promote-legacy-hold")
    obj_row = conn.execute(
        "SELECT object_type, created_at FROM objects WHERE id = ?", (source_oid,)
    ).fetchone()
    if not obj_row:
        die(f"object #{source_oid} not found", where="promote-legacy-hold", code=2)
    otype, obj_created = str(obj_row[0]), int(obj_row[1] or 0)
    if otype not in ("claim", "decision", "task"):
        die(
            f"promote-legacy-hold supports claim, decision, or task records (got #{source_oid} of type '{otype}')",
            where="promote-legacy-hold",
            code=2,
        )

    # Reject any post-migration agent/megaorchestrator record: cannot forge a legacy hold after migration!
    prow = conn.execute(
        "SELECT actor, verification_level FROM record_provenance WHERE object_id = ?",
        (source_oid,),
    ).fetchone()
    if prow and str(prow[0]) in ("agent", "megaorchestrator"):
        die(
            f"authority violation: {otype} #{source_oid} has provenance actor={prow[0]} and is not a legacy owner stop",
            where="promote-legacy-hold",
            code=3,
        )

    source_text = ""
    rec_ts = obj_created
    sub_type = otype
    if otype == "claim":
        row = conn.execute(
            "SELECT claim_type, statement, status, recorded_at FROM claims WHERE object_id = ?",
            (source_oid,),
        ).fetchone()
        if not row:
            die(f"claim #{source_oid} not found", where="promote-legacy-hold", code=2)
        sub_type, source_text, cstatus, rec_ts = str(row[0]), str(row[1] or ""), str(row[2]), int(row[3] or obj_created)
        if cstatus != "active":
            die(f"claim #{source_oid} is not active (status={cstatus})", where="promote-legacy-hold", code=3)
        if sub_type != "rule" and not _is_legacy_owner_quoted_claim(source_text):
            die(
                f"authority violation: claim #{source_oid} ({sub_type}) does not contain an explicit verbatim owner quote («...»)",
                where="promote-legacy-hold",
                code=3,
            )
    elif otype == "decision":
        row = conn.execute(
            "SELECT title, summary, decision_text, status, COALESCE(decided_at, created_at) FROM decisions WHERE object_id = ?",
            (source_oid,),
        ).fetchone()
        if not row:
            die(f"decision #{source_oid} not found", where="promote-legacy-hold", code=2)
        _dt, _ds, dtext, dstatus, rec_ts = str(row[0] or ""), str(row[1] or ""), str(row[2] or ""), str(row[3]), int(row[4] or obj_created)
        if dstatus != "active":
            die(f"decision #{source_oid} is not active (status={dstatus})", where="promote-legacy-hold", code=3)
        source_text = dtext
        if not _is_legacy_owner_quoted_claim(source_text):
            die(
                f"authority violation: decision #{source_oid} does not contain an explicit verbatim owner quote («...»)",
                where="promote-legacy-hold",
                code=3,
            )
    elif otype == "task":
        row = conn.execute(
            "SELECT title, summary, status, COALESCE(opened_at, created_at) FROM tasks WHERE object_id = ?",
            (source_oid,),
        ).fetchone()
        if not row:
            die(f"task #{source_oid} not found", where="promote-legacy-hold", code=2)
        _tt, tsum, tstatus, rec_ts = str(row[0] or ""), str(row[1] or ""), str(row[2]), int(row[3] or obj_created)
        if tstatus not in ("open", "in_progress", "blocked"):
            die(f"task #{source_oid} is not open/active (status={tstatus})", where="promote-legacy-hold", code=3)
        source_text = tsum
        if not (_is_legacy_owner_quoted_claim(source_text) or (prow and str(prow[0]) == "owner")):
            die(
                f"authority violation: task #{source_oid} is not an owner task and does not contain an explicit verbatim owner quote («...»)",
                where="promote-legacy-hold",
                code=3,
            )

    if not _verbatim_matches_source(verbatim, [source_text], allow_sentence_split=False, allow_individual_quotes=True):
        die(
            f"authority violation: --verbatim does not match the exact quoted owner words in {otype} #{source_oid}",
            where="promote-legacy-hold",
            code=3,
        )

    project = (args.project or target_repo_root().name).strip()
    _validate_hold_project(verbatim, project, where="promote-legacy-hold")
    _validate_hold_expiry(verbatim, args.valid_until, where="promote-legacy-hold")
    existing_hold = conn.execute(
        "SELECT id, project, operations_json, verification_level, origin_ref FROM holds "
        "WHERE source_object_id = ? AND status = 'active'",
        (source_oid,),
    ).fetchone()
    if existing_hold:
        ex_id, ex_proj, ex_ops_json, ex_vlevel, ex_oref = existing_hold
        ex_ops = json.loads(ex_ops_json or '["all"]')
        if str(ex_proj).strip().lower() == project.lower() and sorted(ex_ops) == sorted(ops):
            json.dump(
                {
                    "ok": True,
                    "already_promoted": True,
                    "hold_id": int(ex_id),
                    "promoted_source_id": source_oid,
                    "promoted_claim_id": source_oid,
                    "promoted_source_type": otype,
                    "project": str(ex_proj),
                    "operations": ex_ops,
                    "status": "active",
                    "verification_level": str(ex_vlevel),
                    "origin_ref": str(ex_oref or ""),
                },
                sys.stdout,
                ensure_ascii=False,
            )
            sys.stdout.write("\n")
            return
        die(
            f"active hold:{ex_id} already exists for {otype} #{source_oid} with different scope "
            f"(project={ex_proj}, operations={ex_ops})",
            where="promote-legacy-hold",
            code=3,
        )

    ts = now_utc()
    origin_db = _canonical_origin_db(getattr(args, "origin_db", "") or "")
    origin_id_raw = getattr(args, "origin_id", None)
    origin_id_int: Optional[int] = None
    origin_ref_canon = ""
    if origin_id_raw is not None and str(origin_id_raw).strip():
        okind, onum, origin_ref_canon = _parse_origin_ref(origin_id_raw, where="promote-legacy-hold")
        origin_id_int = onum if okind == "object" else None
    verification_level = "legacy"
    verified_at: Optional[int] = None
    if getattr(args, "verify_origin", False):
        ver = _verify_origin_record(
            origin_db,
            origin_id_raw,
            verbatim,
            expected_actor="owner",
            allow_legacy_claim=bool(getattr(args, "allow_legacy_claim", False)),
            where="promote-legacy-hold",
        )
        _validate_hold_origin(ver, project, ops, args.valid_until, where="promote-legacy-hold")
        if ver.get("origin_verification_level") != "declared":
            verification_level = "verified"
            verified_at = ts
        origin_db = ver["origin_db"]
        origin_id_int = ver["origin_id"]
        origin_ref_canon = ver["origin_ref"]
    if not (args.verify_origin and ver.get("origin_type") == "hold"):
        part = {"category": "temporary_hold", "verbatim": verbatim, "_ops": ops}
        if _detect_unextracted_mixed_restriction(verbatim, [part]):
            die("hold omits a prohibited operation", where="promote-legacy-hold", code=3)

    release_cond = (args.release_condition or "explicit_owner_release").strip()
    source_ref_val = (args.source_ref or f"legacy-{otype}:#{source_oid}").strip()
    if getattr(args, "dry_run", False):
        json.dump(
            {
                "ok": True,
                "dry_run": True,
                "source_id": source_oid,
                "claim_id": source_oid,
                "source_type": otype,
                "project": project,
                "operations": ops,
                "verification_level": verification_level,
                "origin_ref": origin_ref_canon,
            },
            sys.stdout,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
        return

    try:
        conn.execute("BEGIN IMMEDIATE")
        _record_provenance(
            conn,
            source_oid,
            actor="owner",
            source_ref=source_ref_val,
            verbatim_text=verbatim,
            scope=project,
            origin_db=origin_db,
            origin_id=origin_id_int,
            origin_ref=origin_ref_canon,
            verification_level=verification_level,
            verified_at=verified_at,
            ts=ts,
        )
        cur = conn.execute(
            """
            INSERT INTO holds(
                source_object_id, project, operations_json, reason, verbatim_text,
                release_condition, valid_until, status, actor, source_ref,
                origin_db, origin_id, origin_ref, verification_level, verified_at,
                started_at, created_at, updated_at
            ) VALUES (?,?,?,?,?,?,?,'active','owner',?,?,?,?,?,?,?,?,?)
            """,
            (
                source_oid,
                project,
                json.dumps(ops, ensure_ascii=False),
                reason,
                verbatim,
                release_cond,
                args.valid_until,
                source_ref_val,
                origin_db,
                origin_id_int,
                origin_ref_canon,
                verification_level,
                verified_at,
                rec_ts or ts,
                ts,
                ts,
            ),
        )
        hold_id = int(cur.lastrowid)
        conn.execute("COMMIT")
    except BaseException:
        conn.rollback()
        raise

    json.dump(
        {
            "ok": True,
            "already_promoted": False,
            "hold_id": hold_id,
            "promoted_source_id": source_oid,
            "promoted_claim_id": source_oid,
            "promoted_source_type": otype,
            "project": project,
            "operations": ops,
            "status": "active",
            "verification_level": verification_level,
            "origin_ref": origin_ref_canon,
        },
        sys.stdout,
        ensure_ascii=False,
    )
    sys.stdout.write("\n")


def cmd_check_hold(args: argparse.Namespace) -> None:
    """Fail-closed local offline check for active holds (pure SQL, zero API calls).

    Validates --operation against VALID_HOLD_OPERATIONS. Fails CLOSED (blocked=true,
    uncertain=true, exit 10) if:
      - the DB is unmigrated (holds table missing), OR
      - holds_audit_status == 'pending_audit' (M1: gap between migrate and hold promotion), OR
      - an active hold matches the project (or global scope) and operation."""
    op = _validate_operations(args.operation or "all", allow_multiple=False, where="check-hold")[0]
    conn = connect(resolve_db_path(), need_vec=False)
    migrated = _has_table(conn, "holds")
    proj = "" if getattr(args, "all_projects", False) else (args.project or target_repo_root().name).strip()
    if not migrated:
        json.dump(
            {
                "ok": False,
                "blocked": True,
                "migrated": False,
                "uncertain": True,
                "holds_audit_status": "unmigrated",
                "operation": op,
                "project": proj,
                "count": 0,
                "active_holds": [],
                "error": (
                    "holds table missing (unmigrated DB): fail-closed block until `memgraph migrate` "
                    "and hold verification complete"
                ),
            },
            sys.stdout,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
        if not args.no_exit_code:
            raise SystemExit(HOLD_BLOCKED_EXIT_CODE)
        return

    audit_status = _holds_audit_status(conn)
    holds = _active_holds(conn, operation=op, project=proj)
    if audit_status != "verified":
        json.dump(
            {
                "ok": False,
                "blocked": True,
                "migrated": True,
                "uncertain": True,
                "holds_audit_status": audit_status,
                "operation": op,
                "project": proj,
                "count": len(holds),
                "active_holds": holds,
                "error": (
                    f"legacy holds audit pending (holds_audit_status={audit_status}): fail-closed block "
                    "between migrate and holds audit; promote active legacy stops across claims/decisions/tasks "
                    "and confirm with `memgraph verify-holds-audit`"
                ),
            },
            sys.stdout,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
        if not args.no_exit_code:
            raise SystemExit(HOLD_BLOCKED_EXIT_CODE)
        return

    blocked = bool(holds)
    json.dump(
        {
            "ok": True,
            "blocked": blocked,
            "migrated": True,
            "uncertain": False,
            "holds_audit_status": audit_status,
            "operation": op,
            "project": proj,
            "count": len(holds),
            "active_holds": holds,
        },
        sys.stdout,
        ensure_ascii=False,
    )
    sys.stdout.write("\n")
    if blocked and not args.no_exit_code:
        raise SystemExit(HOLD_BLOCKED_EXIT_CODE)


def cmd_list_holds(args: argparse.Namespace) -> None:
    conn = connect(resolve_db_path(), need_vec=False)
    try:
        holds = _active_holds(conn, include_all=bool(args.all))
    finally:
        conn.close()
    json.dump(
        {"ok": True, "count": len(holds), "holds": holds},
        sys.stdout,
        ensure_ascii=False,
        indent=2,
    )
    sys.stdout.write("\n")


def cmd_lift_hold(args: argparse.Namespace) -> None:
    """Lift an active hold fully or partially (--operations). Never auto-assigns --actor owner.

    M2 + Owner Condition #5:
    Lifting any owner-set hold (or explicit_owner_release hold) requires explicit
    `--actor owner` AND externally verified STRICTLY NEWER owner release authorization
    for that exact project/hold/operations (verified `--approval-id` with action
    lift_hold/resume_project, or `--origin-db` + `--origin-id hold:N` + `--verify-origin`
    syncing a release on the original hold — never a general policy, the stop record itself,
    a same-timestamp text, a self-declared local record, or a repeat-stop phrase)."""
    reason = (args.reason or "").strip()
    verbatim = (args.verbatim or "").strip()
    if not (reason and verbatim):
        die("lift-hold requires --reason and --verbatim", where="lift-hold", code=2)
    actor = (getattr(args, "actor", None) or "agent").strip()
    conn = connect(resolve_db_path(), need_vec=False)
    _ensure_governance_tables(conn, "lift-hold")
    hid = int(args.id)
    hcols = _table_columns(conn, "holds")
    pl_expr = "partial_lifts_json" if "partial_lifts_json" in hcols else "'[]'"
    row = conn.execute(
        f"SELECT status, actor, project, operations_json, release_condition, started_at, "
        f"origin_db, source_object_id, {pl_expr} FROM holds WHERE id = ?",
        (hid,),
    ).fetchone()
    if not row:
        die(f"hold #{hid} not found", where="lift-hold", code=2)
    h_status, h_actor, h_proj, h_ops_json, h_rel_cond, h_started, h_origin_db, h_source_oid, h_pl_json = row
    if str(h_status) != "active":
        die(f"hold #{hid} is not active (status={h_status})", where="lift-hold", code=2)

    cur_ops = [str(x).strip().lower() for x in json.loads(h_ops_json or '["all"]')]
    raw_lift_ops = (getattr(args, "operations", "") or "").strip()
    if raw_lift_ops:
        lift_ops = _validate_operations(raw_lift_ops, allow_multiple=True, where="lift-hold")
    else:
        lift_ops = list(cur_ops)

    # Compute remaining operations after lift (supports partial lift!)
    if "all" in lift_ops:
        remaining_ops: List[str] = []
        effective_lifted_ops = list(cur_ops)
    else:
        expanded_cur = list(CONCRETE_HOLD_OPERATIONS) if "all" in cur_ops else list(cur_ops)
        unknown_to_hold = [op for op in lift_ops if op not in expanded_cur]
        if unknown_to_hold:
            die(
                f"lift-hold --operations {unknown_to_hold} are not active on hold #{hid} (current={cur_ops})",
                where="lift-hold",
                code=2,
            )
        remaining_ops = [op for op in expanded_cur if op not in lift_ops]
        effective_lifted_ops = list(lift_ops)
    is_partial = len(remaining_ops) > 0

    requires_owner = (str(h_actor) == "owner") or (str(h_rel_cond) == "explicit_owner_release")
    auth_info: Optional[Dict[str, Any]] = None
    if requires_owner:
        if actor != "owner":
            die(
                f"authority violation: hold #{hid} requires explicit --actor owner and externally verified "
                "strictly newer owner release authorization (default actor is 'agent')",
                where="lift-hold",
                code=3,
            )
        _check_intent_text(verbatim, intent="lift_hold", where="lift-hold")
        auth_id = getattr(args, "release_record_id", None) or getattr(args, "auth_id", None)
        if auth_id is not None and h_source_oid is not None:
            akind, anum, _ = _parse_origin_ref(auth_id, where="lift-hold")
            if akind == "object" and anum == int(h_source_oid):
                die(
                    f"authority violation: hold #{hid}'s own stop record #{h_source_oid} cannot authorize lifting it",
                    where="lift-hold",
                    code=3,
                )
        auth_info = _verify_owner_change_auth(
            conn,
            target_oid=hid,
            target_title=str(h_proj or ""),
            target_min_ts=int(h_started or 0),
            allowed_approval_actions=("lift_hold", "resume_project"),
            approval_id=getattr(args, "approval_id", None),
            approval_token=(getattr(args, "approval_token", "") or ""),
            auth_id=auth_id,
            auth_verbatim=verbatim,
            origin_db=(getattr(args, "origin_db", "") or ""),
            origin_id=getattr(args, "origin_id", None),
            verify_origin=bool(getattr(args, "verify_origin", False)),
            verify_session_log=(getattr(args, "verify_session_log", "") or ""),
            require_target_mention=False,
            require_origin_match_db=str(h_origin_db or ""),
            strict_after=True,
            intent="lift_hold",
            requested_ops=effective_lifted_ops,
            where="lift-hold",
        )
    elif actor not in ("owner", "megaorchestrator"):
        die(
            f"authority violation: hold #{hid} cannot be lifted by actor={actor}",
            where="lift-hold",
            code=3,
        )

    if getattr(args, "dry_run", False):
        if auth_info is not None:
            _recheck_approval_chain_holds(
                conn,
                auth_info,
                project=str(h_proj or ""),
                operations=effective_lifted_ops,
                except_local_hold_id=hid,
                where="lift-hold",
            )
        json.dump(
            {
                "ok": True,
                "dry_run": True,
                "hold_id": hid,
                "would_lift": True,
                "partial_lift": is_partial,
                "lifted_operations": effective_lifted_ops,
                "remaining_operations": remaining_ops,
                "actor": actor,
                "authorization": auth_info["mode"] if auth_info else actor,
            },
            sys.stdout,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
        return

    ts = now_utc()
    try:
        conn.execute("BEGIN IMMEDIATE")
        if auth_info is not None:
            _recheck_approval_chain_holds(
                conn,
                auth_info,
                project=str(h_proj or ""),
                operations=effective_lifted_ops,
                except_local_hold_id=hid,
                where="lift-hold",
            )
            _consume_auth_approval_in_tx(
                conn,
                auth_info,
                note=f"{'partially lifted' if is_partial else 'lifted'} hold:{hid} ({','.join(effective_lifted_ops)}): {reason}",
                ts=ts,
                by="lift-hold",
            )
        if is_partial:
            plifts = json.loads(h_pl_json or "[]")
            plifts.append(
                {
                    "lifted_at": ts,
                    "lifted_operations": effective_lifted_ops,
                    "remaining_operations": remaining_ops,
                    "reason": reason,
                    "verbatim": verbatim,
                    "source_ref": (args.source_ref or (auth_info.get("origin_ref", "") if auth_info else "")).strip(),
                    "approval_id": auth_info.get("approval_id") if auth_info else None,
                }
            )
            conn.execute(
                """
                UPDATE holds
                SET operations_json=?, partial_lifts_json=?, updated_at=?
                WHERE id=? AND status='active'
                """,
                (
                    json.dumps(remaining_ops, ensure_ascii=False),
                    json.dumps(plifts, ensure_ascii=False),
                    ts,
                    hid,
                ),
            )
        else:
            conn.execute(
                """
                UPDATE holds
                SET status='lifted', lifted_at=?, lifted_reason=?, lifted_verbatim=?,
                    lifted_source_ref=?, lifted_origin_db=?, lifted_origin_ref=?,
                    lifted_by_approval_id=?, updated_at=?
                WHERE id=? AND status='active'
                """,
                (
                    ts,
                    reason,
                    verbatim,
                    (args.source_ref or (auth_info.get("origin_ref", "") if auth_info else "")).strip(),
                    (auth_info.get("origin_db", "") if auth_info else ""),
                    (auth_info.get("origin_ref", "") if auth_info else ""),
                    auth_info.get("approval_id") if auth_info else None,
                    ts,
                    hid,
                ),
            )
        conn.execute("COMMIT")
    except BaseException:
        conn.rollback()
        raise
    json.dump(
        {
            "ok": True,
            "hold_id": hid,
            "status": "active" if is_partial else "lifted",
            "partial_lift": is_partial,
            "lifted_operations": effective_lifted_ops,
            "remaining_operations": remaining_ops,
            "lifted_at": ts,
            "authorization_mode": auth_info["mode"] if auth_info else actor,
        },
        sys.stdout,
        ensure_ascii=False,
    )
    sys.stdout.write("\n")


def cmd_create_approval(args: argparse.Namespace) -> None:
    """Register a one-off owner approval with question, verbatim answer, operation, and parameters.

    Enforces (M5, M6, Owner Condition #5, WF-17 Defects 1-3 & 5):
    - explicit --actor owner (never auto-assigned)
    - normalized parameters and canonical event-based consent_key across ALL statuses
      (same owner decision cannot be registered twice via default/explicit params, utterance,
      retroactive verify, or intermediary forwarding; arbitrary --consent-slot rejected)
    - positive-evidence semantic/scope check: rejects questions, info-requests, refusals,
      and over-broad scopes ('только поиск, отправку не открывай')
    - authentic owner_event_at from session transcript or origin approval (NEVER registration time)
    - --verify-origin accepts ONLY a concrete verified `approval:N` and walks the entire
      forwarding chain (A -> B -> C) up to the root authoritative center."""
    if (getattr(args, "actor", None) or "").strip() != "owner":
        die(
            "authority violation: create-approval requires explicit --actor owner "
            "(owner consent is never auto-assigned)",
            where="create-approval",
            code=3,
        )
    action = (args.action or "").strip()
    question = (args.question or "").strip()
    answer = (args.answer or "").strip()
    if not (action and question and answer):
        die("create-approval requires --action, --question, and --answer", where="create-approval", code=2)
    try:
        raw_params = json.loads(args.params or "{}")
        if not isinstance(raw_params, dict):
            raise ValueError("must be JSON object")
    except Exception as exc:
        die(f"--params must be a valid JSON object: {exc}", where="create-approval", code=2)
    params_obj = _normalize_approval_params(action, raw_params)

    raw_op = (getattr(args, "operation", "") or "").strip()
    if raw_op:
        operation = _validate_operations(raw_op, allow_multiple=False, where="create-approval")[0]
    elif args.max_amount is not None:
        operation = "spend"
    else:
        operation = ""

    ts = now_utc()
    origin_db = _canonical_origin_db(getattr(args, "origin_db", "") or "")
    origin_id_raw = getattr(args, "origin_id", None)
    utterance_id = getattr(args, "utterance_id", None)
    source_ref = (getattr(args, "source_ref", "") or "").strip()
    verify_session_log_path = (getattr(args, "verify_session_log", "") or "").strip()
    if not (source_ref or (origin_db and origin_id_raw is not None) or utterance_id is not None or verify_session_log_path):
        die(
            "create-approval requires --source-ref, --utterance-id, --verify-session-log, or --origin-db + --origin-id",
            where="create-approval",
            code=2,
        )

    origin_id_int: Optional[int] = None
    origin_ref_canon = ""
    root_origin_db = ""
    root_origin_ref = ""
    if origin_id_raw is not None and str(origin_id_raw).strip():
        okind, onum, origin_ref_canon = _parse_origin_ref(origin_id_raw, where="create-approval")
        origin_id_int = onum if okind == "object" else None

    project = (args.project or _implicit_action_project(action)).strip()
    verification_level = "declared"
    verified_at: Optional[int] = None
    session_log_ref = ""
    session_log_event = ""
    owner_event_at: Optional[int] = None
    question_verified = False
    matched_source_text = answer
    prev_assistant_text = ""

    if (origin_db or origin_ref_canon) and (verify_session_log_path or utterance_id is not None):
        die("a forwarded approval requires only its verified origin approval", where="create-approval", code=3)
    if utterance_id is not None:
        conn_u = connect(resolve_db_path(), need_vec=False)
        try:
            uinfo = _verify_utterance_binding(conn_u, int(utterance_id), answer, where="create-approval")
            if uinfo["verification_level"] == "verified" and (not uinfo["session_log_event"] or uinfo["owner_event_at"] is None):
                die("a forwarded or undated utterance cannot grant local authority", where="create-approval", code=3)
            if uinfo["question_hash"] and uinfo["question_hash"] == sha256_text(_normalize_verbatim(question)):
                prev_assistant_text = question
            matched_source_text = uinfo.get("full_verbatim") or answer
            session_log_ref = uinfo.get("session_log_ref", "")
            session_log_event = uinfo.get("session_log_event", "")
            owner_event_at = uinfo.get("owner_event_at")
            if uinfo.get("verification_level") == "verified":
                verification_level = "verified"
                verified_at = ts
        finally:
            conn_u.close()

    if args.verify_origin:
        # Defect 2: forwarded approval MUST reference a concrete verified approval:N (NEVER utterance/object/declared!)
        ver, _hops, rdb, rref = _verify_origin_approval_chain(
            origin_db,
            origin_id_raw,
            expected_answer=answer,
            expected_question=question,
            where="create-approval",
        )
        if ver["origin_status"] != "available":
            die(
                f"origin approval {ver['origin_ref']} is not available (status={ver['origin_status']})",
                where="create-approval",
                code=3,
            )
        if ver.get("origin_action") and ver["origin_action"] != action:
            die(
                f"action mismatch with origin {ver['origin_ref']}: origin has '{ver['origin_action']}', got '{action}'",
                where="create-approval",
                code=3,
            )
        orig_op = str(ver.get("origin_operation") or "").strip().lower()
        if orig_op:
            if operation and operation != orig_op:
                die(
                    f"operation mismatch with origin {ver['origin_ref']}: origin has '{orig_op}', got '{operation}'",
                    where="create-approval",
                    code=3,
                )
            operation = orig_op
        elif operation:
            die(
                f"operation mismatch with origin {ver['origin_ref']}: origin has unspecified operation, cannot narrow to '{operation}'",
                where="create-approval",
                code=3,
            )
        if ver.get("origin_project"):
            if not project or ver["origin_project"].strip().lower() != project.lower():
                die(
                    f"project mismatch with origin {ver['origin_ref']}: origin has '{ver['origin_project']}', got '{project}'",
                    where="create-approval",
                    code=3,
                )
        if ver.get("origin_max_amount") is not None:
            if args.max_amount is None:
                die(
                    f"max_amount mismatch with origin {ver['origin_ref']}: origin caps amount at {ver['origin_max_amount']}, cannot omit --max-amount",
                    where="create-approval",
                    code=3,
                )
            if float(args.max_amount) > float(ver["origin_max_amount"]):
                die(
                    f"max_amount {args.max_amount} exceeds origin {ver['origin_ref']} max_amount {ver['origin_max_amount']}",
                    where="create-approval",
                    code=3,
                )
        if ver.get("origin_currency"):
            if not args.currency or ver["origin_currency"].strip().upper() != args.currency.strip().upper():
                die(
                    f"currency mismatch with origin {ver['origin_ref']}: origin has '{ver['origin_currency']}', got '{args.currency}'",
                    where="create-approval",
                    code=3,
                )
        if ver.get("origin_valid_until") is not None:
            if args.valid_until is None or int(args.valid_until) > int(ver["origin_valid_until"]):
                die(
                    f"valid_until mismatch with origin {ver['origin_ref']}: origin expires at {ver['origin_valid_until']}, "
                    f"got {args.valid_until}",
                    where="create-approval",
                    code=3,
                )
        orig_params = _normalize_approval_params(action, ver.get("origin_params") or {})
        if orig_params != params_obj:
            die(
                f"params mismatch with origin {ver['origin_ref']}: origin has {orig_params}, got {params_obj}",
                where="create-approval",
                code=3,
            )
        verification_level = "verified"
        verified_at = ts
        origin_db = ver["origin_db"]
        origin_id_int = ver["origin_id"]
        origin_ref_canon = ver["origin_ref"]
        root_origin_db = rdb
        root_origin_ref = rref
        owner_event_at = ver.get("origin_event_at")
        question_verified = bool(ver.get("origin_question_verified"))
        matched_source_text = ver.get("origin_matched_source_text") or answer
        session_log_event = str(ver.get("origin_session_log_event") or "")
    elif verify_session_log_path:
        sver = _verify_session_log(
            verify_session_log_path,
            answer,
            require_timestamp=True,
            allow_sentence_split=(utterance_id is not None),
            where="create-approval",
        )
        _require_session_log_center(sver, where="create-approval")
        verification_level = "verified"
        verified_at = ts
        session_log_ref = sver["session_log_ref"]
        session_log_event = sver["session_log_event"]
        owner_event_at = sver["msg_ts"]
        matched_source_text = sver["matched_text"]
        prev_assistant_text = sver["prev_assistant_text"]
        if not source_ref:
            source_ref = session_log_ref

    if args.verify_origin:
        # A forwarded grant carries the original decision, never a new reading of its text.
        decision = dict(ver["origin_decision"], project=project, max_amount=args.max_amount,
                        currency=(args.currency or "").strip(), valid_until=args.valid_until)
        decision_json = json.dumps(decision, ensure_ascii=False, sort_keys=True)
    else:
        sem = _validate_owner_authorization_semantics(
            action=action, operation=operation, params=params_obj, project=project, question=question,
            answer=answer, full_message=matched_source_text, prev_assistant_text=prev_assistant_text,
            require_session_context=verification_level == "verified", max_amount=args.max_amount,
            currency=args.currency or "", valid_until=args.valid_until, where="create-approval",
        )
        question_verified = bool(sem["question_verified"])
        decision_json = sem["decision_json"]

    _validate_consent_slot(args.consent_slot, decision_json, where="create-approval")
    consent_key = ver["origin_consent_key"] if args.verify_origin else _compute_consent_key(
        root_origin_db=root_origin_db,
        root_origin_ref=root_origin_ref,
        origin_db=origin_db,
        origin_ref=origin_ref_canon,
        utterance_id=utterance_id,
        session_log_event=session_log_event,
        session_log_ref=session_log_ref,
        source_ref=source_ref,
        answer=answer,
        decision_json=decision_json,
    )

    conn = connect(resolve_db_path(), need_vec=False)
    try:
        _ensure_governance_tables(conn, "create-approval")
        if origin_db and origin_ref_canon:
            dup = conn.execute(
                "SELECT id, status FROM approvals WHERE origin_db=? AND origin_ref=?",
                (origin_db, origin_ref_canon),
            ).fetchone()
            if dup:
                die(
                    f"duplicate one-off approval rejected: origin ({origin_db}, {origin_ref_canon}) is already "
                    f"registered as approval:{dup[0]} (status={dup[1]})",
                    where="create-approval",
                    code=3,
                )
        if args.source_object_id is not None:
            dup_src = conn.execute(
                "SELECT id, status FROM approvals WHERE source_object_id=?",
                (int(args.source_object_id),),
            ).fetchone()
            if dup_src:
                die(
                    f"duplicate one-off approval rejected: source_object_id #{args.source_object_id} is already "
                    f"registered as approval:{dup_src[0]} (status={dup_src[1]})",
                    where="create-approval",
                    code=3,
                )
        _check_prior_consent(conn, session_log_event, decision_json, where="create-approval")
        dup_ck = conn.execute(
            "SELECT id, status FROM approvals WHERE consent_key=?",
            (consent_key,),
        ).fetchone()
        if dup_ck:
            die(
                f"duplicate one-off approval rejected (M5/Defect 3): same owner consent is already registered as "
                f"approval:{dup_ck[0]} (status={dup_ck[1]}); one owner approval cannot be registered or used twice",
                where="create-approval",
                code=3,
            )

        if getattr(args, "dry_run", False):
            json.dump(
                {
                    "ok": True,
                    "dry_run": True,
                    "type": "approval",
                    "project": project,
                    "action": action,
                    "operation": operation,
                    "params": params_obj,
                    "max_amount": args.max_amount,
                    "currency": (args.currency or "").strip(),
                    "origin_ref": origin_ref_canon,
                    "root_origin_db": root_origin_db,
                    "root_origin_ref": root_origin_ref,
                    "session_log_ref": session_log_ref,
                    "session_log_event": session_log_event,
                    "owner_event_at": owner_event_at,
                    "question_verified": question_verified,
                    "decision_bound": bool(decision_json),
                    "consent_key": consent_key,
                    "verification_level": verification_level,
                },
                sys.stdout,
                ensure_ascii=False,
            )
            sys.stdout.write("\n")
            return

        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                """
                INSERT INTO approvals(
                    source_object_id, project, action, operation, params_json, question_text,
                    owner_answer_verbatim, consent_key, source_ref, origin_db, origin_id, origin_ref,
                    root_origin_db, root_origin_ref, session_log_ref, session_log_event,
                    owner_event_at, question_verified, matched_source_text, decision_json, utterance_id,
                    verification_level, verified_at, max_amount, currency, valid_until,
                    status, created_at, updated_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'available',?,?)
                """,
                (
                    args.source_object_id,
                    project,
                    action,
                    operation,
                    json.dumps(params_obj, ensure_ascii=False, sort_keys=True),
                    question,
                    answer,
                    consent_key,
                    source_ref,
                    origin_db,
                    origin_id_int,
                    origin_ref_canon,
                    root_origin_db,
                    root_origin_ref,
                    session_log_ref,
                    session_log_event,
                    owner_event_at,
                    1 if question_verified else 0,
                    matched_source_text,
                    decision_json,
                    utterance_id,
                    verification_level,
                    verified_at,
                    args.max_amount,
                    (args.currency or "").strip(),
                    args.valid_until,
                    ts,
                    ts,
                ),
            )
            aid = int(cur.lastrowid)
            conn.execute("COMMIT")
        except sqlite3.IntegrityError as exc:
            conn.rollback()
            die(f"duplicate one-off approval rejected: {exc}", where="create-approval", code=3)
        except BaseException:
            conn.rollback()
            raise

        json.dump(
            {
                "ok": True,
                "approval_id": aid,
                "project": project,
                "action": action,
                "operation": operation,
                "params": params_obj,
                "status": "available",
                "max_amount": args.max_amount,
                "currency": (args.currency or "").strip(),
                "origin_ref": origin_ref_canon,
                "root_origin_db": root_origin_db,
                "root_origin_ref": root_origin_ref,
                "session_log_ref": session_log_ref,
                "session_log_event": session_log_event,
                "owner_event_at": owner_event_at,
                "question_verified": question_verified,
                "decision_bound": bool(decision_json),
                "consent_key": consent_key,
                "verification_level": verification_level,
            },
            sys.stdout,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
    finally:
        conn.close()


def _collect_upstream_approval_chain(
    local_db_path: Path,
    origin_db: str,
    origin_ref: str,
    *,
    where: str,
) -> List[Tuple[str, int]]:
    """Return upstream approval hops ordered from ROOT authoritative center -> nearest intermediary.
    Fails CLOSED if any upstream DB in the chain is missing or unreadable (WF-17 Defect 2)."""
    hops_near_to_root: List[Tuple[str, int]] = []
    visited: Set[Tuple[str, int]] = set()
    cur_db = _canonical_origin_db(origin_db)
    cur_ref = str(origin_ref or "").strip()
    local_canon = str(local_db_path.expanduser().resolve())

    for _depth in range(8):
        if not (cur_db and cur_ref.lower().startswith("approval:")):
            break
        if cur_db == local_canon:
            break
        aid = int(cur_ref.split(":", 1)[1])
        if (cur_db, aid) in visited:
            die(f"cyclic upstream approval chain at {cur_db} approval:{aid}", where=where, code=3)
        visited.add((cur_db, aid))
        opath = Path(cur_db).expanduser().resolve()
        if not opath.is_file():
            die(
                f"upstream center unavailable (fail-closed): origin DB not found at {opath}",
                where=where,
                code=3,
            )
        hops_near_to_root.append((str(opath), aid))
        oconn = sqlite3.connect(f"file:{opath}?mode=ro", uri=True, timeout=5.0)
        try:
            if not _has_table(oconn, "approvals"):
                die(f"upstream center {opath} missing approvals table", where=where, code=3)
            ocols = _table_columns(oconn, "approvals")
            odb_expr = "origin_db" if "origin_db" in ocols else "''"
            oref_expr = "origin_ref" if "origin_ref" in ocols else "''"
            row = oconn.execute(
                f"SELECT {odb_expr}, {oref_expr} FROM approvals WHERE id = ?", (aid,)
            ).fetchone()
            if not row:
                die(f"upstream approval:{aid} not found in {opath}", where=where, code=3)
            next_db = _canonical_origin_db(str(row[0] or ""))
            next_ref = str(row[1] or "").strip()
            if next_db == str(opath):
                break
            cur_db, cur_ref = next_db, next_ref
        finally:
            oconn.close()
    else:
        die("upstream approval forwarding chain exceeds maximum depth (8)", where=where, code=3)

    # Reverse so root authoritative center is reserved FIRST!
    hops_near_to_root.reverse()
    return hops_near_to_root


def _reserve_origin_approval_atomic(
    origin_db: str,
    origin_approval_id: int,
    *,
    by: str,
    token: str,
    ts: int,
    project: str,
    check_ops: Sequence[str],
    action: str,
    amount: Optional[float],
    currency: str,
    caller_params: Optional[Dict[str, Any]],
) -> List[str]:
    """Single authoritative reservation center for forwarded approval:N records (M6 + Defect 2).
    Always checks origin holds against the union of origin approval's OWN operation and
    caller check_ops, and verifies origin holds_audit_status, verification_level, and reconciliation state."""
    opath = Path(origin_db).expanduser().resolve()
    if not opath.is_file():
        die(
            f"single-center reservation failed: origin DB not found at {opath}",
            where="reserve-approval",
            code=3,
        )
    oconn = sqlite3.connect(str(opath), isolation_level=None, timeout=5.0)
    try:
        oconn.execute("PRAGMA busy_timeout = 5000")
        oconn.execute("BEGIN IMMEDIATE")
        if _holds_audit_status(oconn) != "verified":
            oconn.rollback()
            die(
                f"blocked: origin DB {opath} has pending holds audit (fail-closed)",
                where="reserve-approval",
                code=HOLD_BLOCKED_EXIT_CODE,
            )
        _stored_decision(oconn, origin_approval_id, "reserve-approval")
        ocols = _table_columns(oconn, "approvals")
        op_expr = "operation" if "operation" in ocols else "''"
        rr_expr = "reconciliation_required" if "reconciliation_required" in ocols else "0"
        orow = oconn.execute(
            f"SELECT project, action, {op_expr}, params_json, max_amount, currency, valid_until, "
            f"status, reserved_by, verification_level, {rr_expr} FROM approvals WHERE id = ?",
            (int(origin_approval_id),),
        ).fetchone()
        if not orow:
            oconn.rollback()
            die(
                f"single-center reservation failed: origin approval:{origin_approval_id} not found in {opath}",
                where="reserve-approval",
                code=3,
            )
        (
            o_proj, o_act, o_op_raw, o_params_json, o_max, o_cur,
            o_until, o_status, o_res_by, o_vlevel, o_rec_req,
        ) = orow
        if str(o_vlevel or "declared") != "verified":
            oconn.rollback()
            die(
                f"authority violation: origin approval:{origin_approval_id} in {opath} is not verified "
                f"(verification_level={o_vlevel})",
                where="reserve-approval",
                code=3,
            )
        if int(o_rec_req or 0) != 0:
            oconn.rollback()
            die(
                f"origin approval:{origin_approval_id} in {opath} requires reconciliation before retry",
                where="reserve-approval",
                code=3,
            )
        o_op = str(o_op_raw or "").strip().lower()
        if o_op and o_op != "all":
            for cop in check_ops:
                if cop and cop != "all" and cop != o_op and not (cop == "spend" and o_max is not None):
                    oconn.rollback()
                    die(
                        f"operation mismatch with origin approval:{origin_approval_id}: "
                        f"origin operation is '{o_op}', caller requested '{cop}'",
                        where="reserve-approval",
                        code=3,
                    )
        origin_ops_to_check: List[str] = []
        for candidate in (o_op, *check_ops):
            if candidate and candidate not in origin_ops_to_check:
                origin_ops_to_check.append(candidate)
        if not origin_ops_to_check:
            origin_ops_to_check = ["all"]
        effective_proj = str(o_proj or project or "").strip()
        for op in origin_ops_to_check:
            oholds = _active_holds(oconn, operation=op, project=effective_proj)
            if oholds:
                oconn.rollback()
                die(
                    f"blocked by active hold:{oholds[0]['hold_id']} in origin DB {opath} (op={op}): "
                    f"{oholds[0]['reason']}",
                    where="reserve-approval",
                    code=HOLD_BLOCKED_EXIT_CODE,
                )
        if str(o_status) != "available":
            oconn.rollback()
            die(
                f"origin approval:{origin_approval_id} in {opath} is already {o_status}"
                + (f" (reserved_by={o_res_by})" if o_res_by else ""),
                where="reserve-approval",
                code=3,
            )
        if o_until is not None and int(o_until) <= ts:
            oconn.execute("UPDATE approvals SET status='expired', updated_at=? WHERE id=?", (ts, int(origin_approval_id)))
            oconn.execute("COMMIT")
            die(f"origin approval:{origin_approval_id} has expired", where="reserve-approval", code=3)
        if o_proj and project and str(o_proj).strip().lower() != project.lower():
            oconn.rollback()
            die(f"project mismatch with origin approval:{origin_approval_id}", where="reserve-approval", code=3)
        if action and str(o_act) != action:
            oconn.rollback()
            die(f"action mismatch with origin approval:{origin_approval_id}", where="reserve-approval", code=3)
        if amount is not None and o_max is not None and float(amount) > float(o_max):
            oconn.rollback()
            die(f"amount {amount} exceeds origin max_amount {o_max}", where="reserve-approval", code=3)
        if currency and o_cur and currency.upper() != str(o_cur).strip().upper():
            oconn.rollback()
            die(f"currency mismatch with origin approval:{origin_approval_id}", where="reserve-approval", code=3)
        o_params = _normalize_approval_params(str(o_act), json.loads(o_params_json or "{}"))
        if o_params:
            norm_caller = _normalize_approval_params(str(o_act), caller_params) if caller_params is not None else None
            if norm_caller is None or norm_caller != o_params:
                oconn.rollback()
                die(f"essential parameters mismatch with origin approval:{origin_approval_id}", where="reserve-approval", code=3)
        elif caller_params is not None and _normalize_approval_params(str(o_act), caller_params):
            oconn.rollback()
            die(
                f"origin approval:{origin_approval_id} does not authorize parameters",
                where="reserve-approval",
                code=3,
            )
        cur = oconn.execute(
            """
            UPDATE approvals
            SET status='reserved', reserved_by=?, reserved_at=?, reservation_token=?, updated_at=?
            WHERE id=? AND status='available'
            """,
            (by, ts, token, ts, int(origin_approval_id)),
        )
        if cur.rowcount != 1:
            oconn.rollback()
            die(f"origin approval:{origin_approval_id} could not be reserved atomically", where="reserve-approval", code=3)
        oconn.execute("COMMIT")
        return origin_ops_to_check
    except SystemExit:
        raise
    except BaseException:
        try:
            oconn.rollback()
        except Exception:
            pass
        raise
    finally:
        oconn.close()


def _release_reserved_hops(reserved_hops: Sequence[Tuple[str, int]], token: str) -> None:
    for db_p, hop_aid in reversed(reserved_hops):
        try:
            oc = sqlite3.connect(db_p, isolation_level=None, timeout=5.0)
            try:
                oc.execute(
                    "UPDATE approvals SET status='available', reserved_by='', reserved_at=NULL, reservation_token='' "
                    "WHERE id=? AND status='reserved' AND reservation_token=?",
                    (hop_aid, token),
                )
            finally:
                oc.close()
        except Exception:
            pass


def cmd_reserve_approval(args: argparse.Namespace) -> None:
    """Atomically reserve an available, EXTERNALLY VERIFIED one-off approval using BEGIN IMMEDIATE.

    Enforces:
    - Owner Condition #5: verification_level == 'verified' (self-declared approvals cannot be reserved!)
    - M1: holds_audit_status == 'verified' (fail-closed during post-migration audit gap)
    - M6 & Defect 2: project scoping, operation-specific hold checks in local DB AND every upstream
      center DB (root + intermediaries), fail-closed when any center is unavailable, normalized
      essential parameter verification, and atomic root-first single-center reservation."""
    aid = int(args.id)
    by = (args.by or "").strip()
    if not by:
        die("reserve-approval requires --by <session_or_agent>", where="reserve-approval", code=2)
    req_op = ""
    if (getattr(args, "operation", "") or "").strip():
        req_op = _validate_operations(args.operation, allow_multiple=False, where="reserve-approval")[0]
    caller_params: Optional[Dict[str, Any]] = None
    if getattr(args, "params", None) is not None:
        try:
            parsed = json.loads(args.params)
            if not isinstance(parsed, dict):
                raise ValueError("must be JSON object")
            caller_params = parsed
        except Exception as exc:
            die(f"--params must be a valid JSON object: {exc}", where="reserve-approval", code=2)

    local_db_path = resolve_db_path()
    conn = connect(local_db_path, need_vec=False)
    ts = now_utc()
    token = secrets.token_hex(12)
    reserved_hops: List[Tuple[str, int]] = []
    origin_ops_checked: List[str] = []
    try:
        _ensure_governance_tables(conn, "reserve-approval")
        acols = _table_columns(conn, "approvals")
        rr_expr = "reconciliation_required" if "reconciliation_required" in acols else "0"
        conn.execute("BEGIN IMMEDIATE")
        if _holds_audit_status(conn) != "verified":
            conn.rollback()
            die(
                "blocked: legacy holds audit pending after migration (run promote-legacy-hold and verify-holds-audit)",
                where="reserve-approval",
                code=HOLD_BLOCKED_EXIT_CODE,
            )
        row = conn.execute(
            f"SELECT project, action, operation, params_json, max_amount, currency, valid_until, "
            f"status, reserved_by, origin_db, origin_ref, verification_level, execution_claimed_at, {rr_expr} "
            "FROM approvals WHERE id = ?",
            (aid,),
        ).fetchone()
        if not row:
            conn.rollback()
            die(f"approval #{aid} not found", where="reserve-approval", code=2)
        (
            a_proj, action, a_op, params_json, max_amount, a_cur, valid_until,
            status, reserved_by, a_odb, a_oref, a_vlevel, a_exec_claimed, a_rec_req,
        ) = row

        if str(a_vlevel or "declared") != "verified":
            conn.rollback()
            die(
                f"authority violation: approval #{aid} has verification_level='{a_vlevel}', not 'verified'; "
                "self-declared approvals cannot be reserved or executed — verify via --verify-session-log "
                "or --verify-origin first (Owner Condition #5)",
                where="reserve-approval",
                code=3,
            )
        decision = _stored_decision(conn, aid, "reserve-approval")
        if int(a_rec_req or 0) != 0:
            conn.rollback()
            die(
                f"approval #{aid} requires cross-DB reconciliation before any retry (run reconcile-approval)",
                where="reserve-approval",
                code=3,
            )
        provenance = conn.execute(
            "SELECT a.owner_event_at, u.parse_status, u.expected_parts_digest, a.utterance_id "
            "FROM approvals a LEFT JOIN owner_utterances u ON u.id=a.utterance_id WHERE a.id=?", (aid,)
        ).fetchone()
        if provenance[0] is None or (provenance[2] and provenance[1] != "parsed_complete"):
            die("approval lacks dated evidence or a complete mixed message", where="reserve-approval", code=3)
        if a_exec_claimed is not None:
            conn.rollback()
            die(
                f"approval #{aid} was already claimed for execution at {a_exec_claimed}; verify outcome before retry",
                where="reserve-approval",
                code=3,
            )

        req_proj = (getattr(args, "project", "") or "").strip()
        if req_proj and a_proj and req_proj.lower() != str(a_proj).strip().lower():
            conn.rollback()
            die(
                f"approval #{aid} is scoped to project '{a_proj}', not '{req_proj}'",
                where="reserve-approval",
                code=3,
            )
        effective_project = (req_proj or str(a_proj or "") or target_repo_root().name).strip()

        stored_op = str(a_op or "").strip().lower()
        if stored_op and req_op and stored_op != "all" and req_op != stored_op:
            conn.rollback()
            die(
                f"approval #{aid} is scoped to operation '{stored_op}', not '{req_op}'",
                where="reserve-approval",
                code=3,
            )

        check_ops: List[str] = []
        for candidate in (stored_op, req_op):
            if candidate and candidate not in check_ops:
                check_ops.append(candidate)
        if (max_amount is not None or args.amount is not None) and "spend" not in check_ops:
            check_ops.append("spend")
        stored_params = _normalize_approval_params(str(action), json.loads(params_json or "{}"))
        # Reserving a release is not executing a blocked operation. Exempt just
        # its named local hold. A mirrored center hold must first be lifted there.
        release_id = None
        if action in ("lift_hold", "resume_project") and not check_ops:
            release_id = stored_params.get("hold_id")
            check_ops = list(stored_params.get("operations") or [])
        if not check_ops:
            check_ops = ["all"]

        for op in check_ops:
            active_holds = _active_holds(conn, operation=op, project=effective_project)
            if release_id is not None:
                active_holds = [h for h in active_holds if h["hold_id"] != release_id]
            if active_holds:
                conn.rollback()
                die(
                    f"blocked by active hold #{active_holds[0]['hold_id']} (project={active_holds[0]['project'] or 'global'}, "
                    f"op={op}): {active_holds[0]['reason']}",
                    where="reserve-approval",
                    code=HOLD_BLOCKED_EXIT_CODE,
                )

        if status != "available":
            conn.rollback()
            die(
                f"approval #{aid} is not available (current status: {status}"
                + (f", reserved_by={reserved_by}" if reserved_by else "")
                + ")",
                where="reserve-approval",
                code=3,
            )
        if valid_until is not None and int(valid_until) <= ts:
            conn.execute("UPDATE approvals SET status='expired', updated_at=? WHERE id=?", (ts, aid))
            conn.execute("COMMIT")
            die(f"approval #{aid} has expired", where="reserve-approval", code=3)
        if args.action and args.action.strip() != str(action):
            conn.rollback()
            die(
                f"approval #{aid} is for action '{action}', not '{args.action.strip()}'",
                where="reserve-approval",
                code=3,
            )
        if (max_amount is None) != (args.amount is None):
            die("a spend reservation requires both an approved cap and an actual amount", where="reserve-approval", code=3)
        if args.amount is not None:
            if not math.isfinite(args.amount) or float(args.amount) < 0:
                conn.rollback()
                die("--amount must be >= 0", where="reserve-approval", code=2)
            if max_amount is not None and float(args.amount) > float(max_amount):
                conn.rollback()
                die(
                    f"requested amount {args.amount} exceeds approved max_amount {max_amount} on approval #{aid}",
                    where="reserve-approval",
                    code=3,
                )
        req_cur = (getattr(args, "currency", "") or "").strip()
        if req_cur and a_cur and req_cur.upper() != str(a_cur).strip().upper():
            conn.rollback()
            die(
                f"requested currency '{req_cur}' does not match approved currency '{a_cur}' on approval #{aid}",
                where="reserve-approval",
                code=3,
            )
        norm_caller_params = (
            _normalize_approval_params(str(action), caller_params) if caller_params is not None else None
        )
        if norm_caller_params is None and decision["basis"]["kind"] == "application":
            norm_caller_params = {"recipient": decision["basis"]["recipient"]}
        if stored_params:
            if norm_caller_params is None:
                conn.rollback()
                die(
                    f"approval #{aid} has essential parameters {stored_params}; pass matching --params JSON",
                    where="reserve-approval",
                    code=3,
                )
            if norm_caller_params != stored_params:
                conn.rollback()
                die(
                    f"essential parameters mismatch on approval #{aid}: expected {json.dumps(stored_params, ensure_ascii=False)}, "
                    f"got {json.dumps(norm_caller_params, ensure_ascii=False)}",
                    where="reserve-approval",
                    code=3,
                )
        elif norm_caller_params:
            conn.rollback()
            die(
                f"approval #{aid} does not authorize parameters; pass an empty --params JSON",
                where="reserve-approval",
                code=3,
            )

        # Single authoritative reservation across the ENTIRE upstream chain (root center first, then intermediaries!)
        if a_odb and str(a_oref or "").strip():
            if not str(a_oref).lower().startswith("approval:"):
                conn.rollback()
                die(
                    f"authority violation: forwarded approval #{aid} has non-approval origin_ref '{a_oref}'; "
                    "cannot reserve without a concrete verified center approval",
                    where="reserve-approval",
                    code=3,
                )
            upstream_hops = _collect_upstream_approval_chain(
                local_db_path, str(a_odb), str(a_oref), where="reserve-approval"
            )
            for hop_db, hop_aid in upstream_hops:
                hop_ops = _reserve_origin_approval_atomic(
                    hop_db,
                    hop_aid,
                    by=by,
                    token=token,
                    ts=ts,
                    project=effective_project,
                    check_ops=check_ops,
                    action=str(action),
                    amount=args.amount,
                    currency=req_cur or str(a_cur or ""),
                    caller_params=norm_caller_params,
                )
                reserved_hops.append((hop_db, hop_aid))
                origin_ops_checked.extend(hop_ops)

        cur = conn.execute(
            """
            UPDATE approvals
            SET status='reserved', reserved_by=?, reserved_at=?, reservation_token=?, updated_at=?
            WHERE id=? AND status='available'
            """,
            (by, ts, token, ts, aid),
        )
        if cur.rowcount != 1:
            conn.rollback()
            _release_reserved_hops(reserved_hops, token)
            die(f"approval #{aid} could not be reserved (concurrent claim)", where="reserve-approval", code=3)
        conn.execute("COMMIT")
    except SystemExit:
        try:
            conn.rollback()
        except Exception:
            pass
        _release_reserved_hops(reserved_hops, token)
        raise
    except BaseException:
        try:
            conn.rollback()
        except Exception:
            pass
        _release_reserved_hops(reserved_hops, token)
        raise
    finally:
        conn.close()

    json.dump(
        {
            "ok": True,
            "approval_id": aid,
            "project": effective_project,
            "action": str(action),
            "decision": decision,
            "operations_checked": sorted(set([*check_ops, *origin_ops_checked])),
            "status": "reserved",
            "reserved_by": by,
            "reservation_token": token,
            "origin_center_reserved": bool(reserved_hops),
            "reserved_centers_count": len(reserved_hops),
        },
        sys.stdout,
        ensure_ascii=False,
    )
    sys.stdout.write("\n")


def cmd_resolve_approval(args: argparse.Namespace) -> None:
    """Resolve a reserved approval locally and across ALL upstream center DBs.
    If any upstream center is unreachable after the action, records reconciliation_required=1
    and retry_allowed=False so both DBs must be reconciled before any retry (WF-17 Defect 2)."""
    aid = int(args.id)
    token = (args.token or "").strip()
    note = (args.note or "").strip()
    if not (token and note):
        die("resolve-approval requires --token and --note", where="resolve-approval", code=2)
    local_db_path = resolve_db_path()
    conn = connect(local_db_path, need_vec=False)
    ts = now_utc()
    a_odb, a_oref, a_rdb, a_rref = "", "", "", ""
    unreconciled: List[Dict[str, Any]] = []
    synced_centers: List[str] = []
    try:
        _ensure_governance_tables(conn, "resolve-approval")
        acols = _table_columns(conn, "approvals")
        rdb_expr = "root_origin_db" if "root_origin_db" in acols else "''"
        rref_expr = "root_origin_ref" if "root_origin_ref" in acols else "''"
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            f"SELECT status, reservation_token, origin_db, origin_ref, {rdb_expr}, {rref_expr} "
            "FROM approvals WHERE id = ?",
            (aid,),
        ).fetchone()
        if not row:
            conn.rollback()
            die(f"approval #{aid} not found", where="resolve-approval", code=2)
        if str(row[0]) != "reserved" or str(row[1]) != token:
            conn.rollback()
            die(
                f"approval #{aid} cannot be resolved (status={row[0]} or reservation token mismatch)",
                where="resolve-approval",
                code=3,
            )
        a_odb, a_oref, a_rdb, a_rref = str(row[2] or ""), str(row[3] or ""), str(row[4] or ""), str(row[5] or "")
        conn.execute(
            "UPDATE approvals SET status=?, resolved_at=?, resolution_note=?, updated_at=? WHERE id=?",
            (args.status, ts, note, ts, aid),
        )
        conn.execute("COMMIT")

        # Sync across ALL upstream center DBs (walk chain, plus direct fallback to root_origin_db if intermediary vanished!)
        targets: List[Tuple[str, int]] = []
        visited: Set[Tuple[str, int]] = set()
        cur_db, cur_ref = _canonical_origin_db(a_odb), a_oref
        local_canon = str(local_db_path.expanduser().resolve())
        for _ in range(8):
            if not (cur_db and cur_ref.lower().startswith("approval:")) or cur_db == local_canon:
                break
            hop_aid = int(cur_ref.split(":", 1)[1])
            if (cur_db, hop_aid) in visited:
                break
            visited.add((cur_db, hop_aid))
            targets.append((cur_db, hop_aid))
            opath = Path(cur_db).expanduser().resolve()
            if not opath.is_file():
                break
            try:
                ro = sqlite3.connect(f"file:{opath}?mode=ro", uri=True, timeout=3.0)
                try:
                    ocols = _table_columns(ro, "approvals")
                    if "origin_db" in ocols and "origin_ref" in ocols:
                        rnext = ro.execute("SELECT origin_db, origin_ref FROM approvals WHERE id=?", (hop_aid,)).fetchone()
                        if rnext:
                            cur_db = _canonical_origin_db(str(rnext[0] or ""))
                            cur_ref = str(rnext[1] or "").strip()
                            continue
                finally:
                    ro.close()
            except Exception:
                pass
            break
        if a_rdb and a_rref.lower().startswith("approval:"):
            r_canon = _canonical_origin_db(a_rdb)
            r_aid = int(a_rref.split(":", 1)[1])
            if r_canon != local_canon and (r_canon, r_aid) not in visited:
                targets.append((r_canon, r_aid))

        for t_db, t_aid in targets:
            opath = Path(t_db).expanduser().resolve()
            if not opath.is_file():
                unreconciled.append({"db": str(opath), "approval_id": t_aid, "error": "center DB unreachable/missing"})
                continue
            try:
                oc = sqlite3.connect(str(opath), isolation_level=None, timeout=5.0)
                try:
                    oc.execute("BEGIN IMMEDIATE")
                    ucur = oc.execute(
                        "UPDATE approvals SET status=?, resolved_at=?, resolution_note=?, updated_at=? "
                        "WHERE id=? AND status='reserved' AND reservation_token=?",
                        (args.status, ts, note, ts, t_aid, token),
                    )
                    if ucur.rowcount != 1:
                        cur_st = oc.execute("SELECT status FROM approvals WHERE id=?", (t_aid,)).fetchone()
                        oc.rollback()
                        if cur_st and str(cur_st[0]) == args.status:
                            synced_centers.append(f"{opath}#approval:{t_aid}")
                        else:
                            unreconciled.append({
                                "db": str(opath),
                                "approval_id": t_aid,
                                "error": f"center status mismatch (current={cur_st[0] if cur_st else 'missing'})",
                            })
                    else:
                        oc.execute("COMMIT")
                        synced_centers.append(f"{opath}#approval:{t_aid}")
                finally:
                    oc.close()
            except Exception as exc:
                unreconciled.append({"db": str(opath), "approval_id": t_aid, "error": str(exc)})

        if unreconciled:
            rec_note = (
                "Upstream center(s) unreachable or diverged after resolution; reconcile BOTH DBs "
                f"before any retry: {json.dumps(unreconciled, ensure_ascii=False)}"
            )
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE approvals SET reconciliation_required=1, reconciliation_note=?, updated_at=? WHERE id=?",
                (rec_note, ts, aid),
            )
            conn.execute("COMMIT")
    except SystemExit:
        raise
    except BaseException:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()

    out: Dict[str, Any] = {
        "ok": True,
        "approval_id": aid,
        "status": args.status,
        "resolved_at": ts,
        "note": note,
        "synced_centers": synced_centers,
        "reconciliation_required": bool(unreconciled),
    }
    if unreconciled:
        out["unreconciled_centers"] = unreconciled
        out["retry_allowed"] = False
    elif args.status == "unknown":
        out["retry_allowed"] = False
    json.dump(out, sys.stdout, ensure_ascii=False)
    sys.stdout.write("\n")


def cmd_reconcile_approval(args: argparse.Namespace) -> None:
    """Reconcile a resolved approval whose upstream center was unreachable during resolve-approval (Defect 2)."""
    aid = int(args.id)
    local_db_path = resolve_db_path()
    conn = connect(local_db_path, need_vec=False)
    ts = now_utc()
    try:
        _ensure_governance_tables(conn, "reconcile-approval")
        row = conn.execute(
            "SELECT status, reservation_token, resolution_note, origin_db, origin_ref, "
            "root_origin_db, root_origin_ref, reconciliation_required "
            "FROM approvals WHERE id = ?",
            (aid,),
        ).fetchone()
        if not row:
            die(f"approval #{aid} not found", where="reconcile-approval", code=2)
        l_status, l_tok, l_note, a_odb, a_oref, a_rdb, a_rref, _l_rec = row
        if l_status not in ("consumed", "unknown", "cancelled"):
            die(
                f"approval #{aid} is in status '{l_status}'; only resolved approvals can be reconciled",
                where="reconcile-approval",
                code=2,
            )
        targets: List[Tuple[str, int]] = []
        if a_odb and str(a_oref or "").lower().startswith("approval:"):
            targets.extend(_collect_upstream_approval_chain(local_db_path, str(a_odb), str(a_oref), where="reconcile-approval"))
        if a_rdb and str(a_rref or "").lower().startswith("approval:"):
            rt = (_canonical_origin_db(a_rdb), int(str(a_rref).split(":", 1)[1]))
            if rt not in targets and rt[0] != str(local_db_path.expanduser().resolve()):
                targets.insert(0, rt)

        reconciled: List[str] = []
        conflicts: List[Dict[str, Any]] = []
        for t_db, t_aid in targets:
            opath = Path(t_db).expanduser().resolve()
            if not opath.is_file():
                die(f"reconciliation failed: center DB still unreachable at {opath}", where="reconcile-approval", code=3)
            oc = sqlite3.connect(str(opath), isolation_level=None, timeout=5.0)
            try:
                oc.execute("BEGIN IMMEDIATE")
                crow = oc.execute(
                    "SELECT status, reservation_token FROM approvals WHERE id = ?", (t_aid,)
                ).fetchone()
                if not crow:
                    oc.rollback()
                    conflicts.append({"db": str(opath), "approval_id": t_aid, "error": "missing"})
                    continue
                c_st, c_tok = str(crow[0]), str(crow[1] or "")
                if c_st == l_status:
                    oc.commit()
                    reconciled.append(f"{opath}#approval:{t_aid}")
                elif c_st == "reserved" and c_tok == str(l_tok or ""):
                    oc.execute(
                        "UPDATE approvals SET status=?, resolved_at=?, resolution_note=?, updated_at=? WHERE id=?",
                        (l_status, ts, f"[reconciled] {l_note}", ts, t_aid),
                    )
                    oc.execute("COMMIT")
                    reconciled.append(f"{opath}#approval:{t_aid}")
                else:
                    oc.rollback()
                    conflicts.append({
                        "db": str(opath),
                        "approval_id": t_aid,
                        "local_status": l_status,
                        "center_status": c_st,
                    })
            finally:
                oc.close()
        if conflicts:
            die(
                f"reconciliation conflict detected; manual inspection required: {json.dumps(conflicts, ensure_ascii=False)}",
                where="reconcile-approval",
                code=3,
            )
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "UPDATE approvals SET reconciliation_required=0, reconciliation_note='', updated_at=? WHERE id=?",
            (ts, aid),
        )
        conn.execute("COMMIT")
        json.dump(
            {
                "ok": True,
                "approval_id": aid,
                "status": l_status,
                "reconciliation_required": False,
                "reconciled_centers": reconciled,
            },
            sys.stdout,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
    finally:
        conn.close()


def cmd_list_approvals(args: argparse.Namespace) -> None:
    conn = connect(resolve_db_path(), need_vec=False)
    try:
        apps = _active_approvals(conn, include_all=bool(args.all))
    finally:
        conn.close()
    json.dump(
        {"ok": True, "count": len(apps), "approvals": apps},
        sys.stdout,
        ensure_ascii=False,
        indent=2,
    )
    sys.stdout.write("\n")


def _mixed_part_signature(cat: str, verbatim: str, *, project: str = "", action: str = "", operations: Sequence[str] = ()) -> Tuple[str, str, str, str, Tuple[str, ...]]:
    return (
        cat.strip().lower(),
        _strip_terminal_dot(_normalize_verbatim(verbatim)).casefold(),
        project.strip().lower(),
        action.strip().lower(),
        tuple(sorted(str(x).strip().lower() for x in operations if str(x).strip())),
    )


def _compute_mixed_parts_digest(validated_parts: Sequence[Dict[str, Any]], default_proj: str) -> str:
    sigs = []
    for p in validated_parts:
        pcat = p["category"]
        pproj = str(p.get("project") or default_proj).strip()
        if pcat == "temporary_hold":
            sig = _mixed_part_signature(pcat, p["verbatim"], project=pproj, operations=p["_ops"])
        elif pcat == "one_off_approval":
            sig = _mixed_part_signature(pcat, p["verbatim"], project=pproj, action=str(p["action"]), operations=[p["_op"]] if p["_op"] else [])
        else:
            sig = _mixed_part_signature(pcat, p["verbatim"])
        # A replay may not silently substitute new terms for an existing decision.
        terms = {k: p[k] for k in ("question", "_params", "max_amount", "currency",
                                      "valid_until", "items_total") if k in p}
        if pcat == "one_off_approval":
            # Preserve the previous mixed-message digest across upgrades.
            listed = _owner_decision(p["verbatim"]).get("order_ids", [])
            terms["_slot"] = str(p["_params"]["order_id"]) if len(listed) > 1 else ""
        sigs.append([*sig, json.dumps(terms, sort_keys=True, ensure_ascii=False)])
    sigs.sort()
    return sha256_text(json.dumps(sigs, ensure_ascii=False, separators=(",", ":")))


def cmd_record_order(args: argparse.Namespace) -> None:
    """Unified owner-input registration router enforcing strict category separation,
    explicit --actor owner, intact mixed-message preservation, and strict --dry-run."""
    if (getattr(args, "actor", None) or "").strip() != "owner":
        die(
            "authority violation: record-order requires explicit --actor owner "
            "(owner authorship is never assigned automatically)",
            where="record-order",
            code=3,
        )
    cat = args.category
    today = time.strftime("%Y-%m-%d", time.gmtime())

    if cat == "mixed":
        full_verbatim = (args.verbatim or "").strip()
        source_ref = (args.source_ref or "").strip()
        if not full_verbatim:
            die("record-order --category mixed requires --verbatim with the full original owner message", where="record-order", code=2)
        if not source_ref:
            die("record-order --category mixed requires --source-ref", where="record-order", code=2)
        try:
            parts = json.loads(args.parts_json or "[]")
            if not isinstance(parts, list) or not parts:
                raise ValueError("must be a non-empty JSON array of part objects")
        except Exception as exc:
            die(f"--parts-json must be a non-empty JSON array: {exc}", where="record-order", code=2)

        default_proj = (args.project or target_repo_root().name).strip()
        # Validate EVERY part up front against full_verbatim BEFORE writing anything!
        validated_parts: List[Dict[str, Any]] = []
        for idx, part in enumerate(parts):
            if not isinstance(part, dict):
                die(f"parts[{idx}] must be a JSON object", where="record-order", code=2)
            pcat = str(part.get("category") or "").strip()
            if pcat not in ("standing_rule", "operational_order", "temporary_hold", "one_off_approval"):
                die(f"parts[{idx}].category invalid: {pcat!r}", where="record-order", code=2)
            raw_verb = str(part.get("verbatim") or "").strip()
            raw_ans = str(part.get("answer") or "").strip()
            # Defect 4: single verbatim source of truth — reject any divergence between verbatim and answer!
            if raw_verb and raw_ans and _normalize_verbatim(raw_verb) != _normalize_verbatim(raw_ans):
                die(
                    f"authority violation: parts[{idx}] 'answer' diverges from 'verbatim'; "
                    "the intact verbatim fragment is the single source of truth for validation and storage",
                    where="record-order",
                    code=3,
                )
            pverb = raw_verb or raw_ans
            if not pverb:
                die(f"parts[{idx}] requires non-empty 'verbatim'", where="record-order", code=2)
            if not _verbatim_matches_source(pverb, [full_verbatim], allow_sentence_split=True):
                die(
                    f"authority violation: parts[{idx}] verbatim does not match an exact complete sentence/quote "
                    "of the full original mixed message",
                    where="record-order",
                    code=3,
                )
            norm_part: Dict[str, Any] = {**part, "category": pcat, "verbatim": pverb, "answer": pverb}
            if pcat == "standing_rule":
                if not str(part.get("permanence_reason") or "").strip():
                    die(f"parts[{idx}] (standing_rule) requires non-empty 'permanence_reason'", where="record-order", code=2)
                pscope = str(part.get("scope") or args.scope or "orchestration").strip()
                if pscope not in ("repo", "orchestration", "execution", "review", "memory", "git", "other"):
                    die(f"parts[{idx}].scope invalid: {pscope!r}", where="record-order", code=2)
                norm_part["_scope"] = pscope
                norm_part["_name"] = str(part.get("name") or part.get("title") or _clip(pverb, 90)).strip()
                norm_part["_source_file"] = str(part.get("source_file") or args.source_file or source_ref).strip()
            elif pcat == "operational_order":
                itot = part.get("items_total")
                if itot is not None and int(itot) < 1:
                    die(f"parts[{idx}].items_total must be >= 1", where="record-order", code=2)
                norm_part["_title"] = str(part.get("title") or part.get("name") or _clip(pverb, 100)).strip()
                norm_part["_priority"] = str(part.get("priority") or "normal").strip()
                if norm_part["_priority"] not in ("low", "normal", "high", "critical"):
                    die(f"parts[{idx}].priority invalid: {norm_part['_priority']!r}", where="record-order", code=2)
            elif pcat == "temporary_hold":
                _validate_hold_project(pverb, str(part.get("project") or default_proj).strip(),
                                       where="record-order", full_message=full_verbatim)
                _validate_hold_expiry(pverb, part.get("valid_until"), where="record-order")
                norm_part["_ops"] = _validate_operations(str(part.get("operations") or "all"), allow_multiple=True, where="record-order")
                if not str(part.get("reason") or part.get("title") or "").strip():
                    die(f"parts[{idx}] (temporary_hold) requires 'reason' or 'title'", where="record-order", code=2)
            elif pcat == "one_off_approval":
                if not (str(part.get("action") or "").strip() and str(part.get("question") or "").strip()):
                    die(f"parts[{idx}] (one_off_approval) requires 'action' and 'question'", where="record-order", code=2)
                if not str(part.get("project") or args.project or "").strip():
                    norm_part["project"] = _implicit_action_project(str(part["action"]))
                raw_op = str(part.get("operation") or "").strip()
                if raw_op:
                    norm_part["_op"] = _validate_operations(raw_op, allow_multiple=False, where="record-order")[0]
                elif part.get("max_amount") is not None:
                    norm_part["_op"] = "spend"
                else:
                    norm_part["_op"] = ""
                raw_p = part.get("params", {})
                if isinstance(raw_p, str):
                    try:
                        parsed_p = json.loads(raw_p or "{}")
                        if not isinstance(parsed_p, dict):
                            raise ValueError("must be JSON object")
                        norm_part["_params"] = _normalize_approval_params(str(part["action"]), parsed_p)
                    except Exception as exc:
                        die(f"parts[{idx}].params invalid JSON object: {exc}", where="record-order", code=2)
                elif isinstance(raw_p, dict):
                    norm_part["_params"] = _normalize_approval_params(str(part["action"]), raw_p)
                else:
                    die(f"parts[{idx}].params must be a JSON object", where="record-order", code=2)
            validated_parts.append(norm_part)

        def fragments(text: str) -> List[str]:
            return [_strip_terminal_dot(v) for v in _SENTENCE_SPLIT_RE.split(text) if v.strip()]

        covered = [s for p in validated_parts for s in fragments(p["verbatim"])]
        if sorted(covered) != sorted(fragments(full_verbatim)):
            die("incomplete mixed message: account for every sentence once", where="record-order", code=3)
        # Defect 4: Reject issuing a standalone approval when the mixed message has an unextracted restriction!
        unextracted = _detect_unextracted_mixed_restriction(full_verbatim, validated_parts)
        if unextracted:
            die(
                f"incomplete mixed-message parse rejected (Defect 4): full message contains restriction clause(s) "
                f"{unextracted} not captured in a companion temporary_hold part; cannot issue one_off_approval "
                "without its companion hold",
                where="record-order",
                code=3,
            )

        ts = now_utc()
        origin_db = _canonical_origin_db(args.origin_db or "")
        origin_id_raw = args.origin_id
        origin_id_int: Optional[int] = None
        origin_ref_canon = ""
        if origin_id_raw is not None and str(origin_id_raw).strip():
            okind, onum, origin_ref_canon = _parse_origin_ref(origin_id_raw, where="record-order")
            origin_id_int = onum if okind == "object" else None
        verification_level = "declared"
        verified_at: Optional[int] = None
        session_log_ref = ""
        session_log_event = ""
        owner_event_at: Optional[int] = None
        prev_assistant_text = ""
        has_approval_part = any(p["category"] == "one_off_approval" for p in validated_parts)
        if has_approval_part and (origin_db or origin_ref_canon or args.verify_origin):
            die("forward approvals separately via a verified approval:N", where="record-order", code=3)
        if args.verify_origin:
            ver = _verify_origin_record(
                origin_db,
                origin_id_raw,
                full_verbatim,
                expected_actor="owner",
                allow_legacy_claim=bool(getattr(args, "allow_legacy_claim", False)),
                where="record-order",
            )
            if ver.get("origin_type") == "hold":
                if len(validated_parts) != 1 or validated_parts[0]["category"] != "temporary_hold":
                    die("mirror the verified hold as one restriction", where="record-order", code=3)
                hold = validated_parts[0]
                _validate_hold_origin(ver, str(hold.get("project") or default_proj).strip(), hold["_ops"],
                                      hold.get("valid_until"), where="record-order")
            orig_vl = str(ver.get("origin_verification_level") or "declared")
            if orig_vl != "declared":
                verification_level = "verified"
                verified_at = ts
            origin_db = ver["origin_db"]
            origin_id_int = ver["origin_id"]
            origin_ref_canon = ver["origin_ref"]
            owner_event_at = ver.get("origin_event_at")
        elif (getattr(args, "verify_session_log", "") or "").strip():
            sver = _verify_session_log(
                getattr(args, "verify_session_log", ""),
                full_verbatim,
                require_timestamp=has_approval_part,
                where="record-order",
            )
            if has_approval_part:
                _require_session_log_center(sver, where="record-order")
            verification_level = "verified"
            verified_at = ts
            session_log_ref = sver["session_log_ref"]
            session_log_event = sver["session_log_event"]
            owner_event_at = sver["msg_ts"]
            prev_assistant_text = sver["prev_assistant_text"]

        distinct_parts = []
        seen_units = set()
        for p in validated_parts:
            if p["category"] == "one_off_approval":
                pproj = str(p.get("project") or default_proj).strip()
                companion_hold_ops = [op for h in validated_parts if h["category"] == "temporary_hold"
                                      and str(h.get("project") or default_proj).strip().casefold() == pproj.casefold()
                                      for op in h["_ops"]]
                sem = _validate_owner_authorization_semantics(
                    action=str(p["action"]).strip(),
                    operation=p["_op"],
                    params=p["_params"],
                    project=pproj,
                    question=str(p["question"]).strip(),
                    answer=p["verbatim"],
                    full_message=full_verbatim,
                    prev_assistant_text=prev_assistant_text,
                    require_session_context=True,
                    max_amount=p.get("max_amount"), currency=p.get("currency") or "", valid_until=p.get("valid_until"),
                    companion_hold_ops=companion_hold_ops,
                    where="record-order",
                )
                _validate_consent_slot(str(p.get("consent_slot") or ""), sem["decision_json"], where="record-order")
                if sem["decision_json"]:
                    unit = json.dumps(_consent_unit(sem["decision_json"]), sort_keys=True)
                    if unit in seen_units:
                        continue  # The original utterance retains both phrasings.
                    seen_units.add(unit)
                p["_question_verified"] = bool(sem["question_verified"])
                p["_decision_json"] = sem["decision_json"] if verification_level == "verified" else ""
            distinct_parts.append(p)
        validated_parts = distinct_parts

        if args.dry_run:
            json.dump(
                {
                    "ok": True,
                    "dry_run": True,
                    "category": "mixed",
                    "source_ref": source_ref,
                    "verification_level": verification_level,
                    "session_log_ref": session_log_ref,
                    "session_log_event": session_log_event,
                    "owner_event_at": owner_event_at,
                    "full_verbatim_length": len(full_verbatim),
                    "parts_count": len(validated_parts),
                    "parts_preview": [
                        {"category": p["category"], "verbatim": p["verbatim"]} for p in validated_parts
                    ],
                },
                sys.stdout,
                ensure_ascii=False,
            )
            sys.stdout.write("\n")
            return

        # M7: Pre-compute optional embeddings BEFORE BEGIN IMMEDIATE
        precomputed_vecs: Dict[int, Optional[List[float]]] = {}
        embedding_status = "skipped" if args.no_embed else "embedded"
        embedding_warnings: List[str] = []
        if not args.no_embed:
            for idx, p in enumerate(validated_parts):
                pcat = p["category"]
                if pcat == "standing_rule":
                    emb_text = compose_embedding_text([
                        ("Policy", p["_name"]),
                        ("Scope", p["_scope"]),
                        ("Status", "active"),
                        ("Text", p["verbatim"]),
                    ])
                elif pcat == "operational_order":
                    emb_text = compose_embedding_text([
                        ("Order", p["_title"]),
                        ("Verbatim", p["verbatim"]),
                        ("Scope", str(p.get("scope") or args.scope or "")),
                        ("ExpectedOutcome", str(p.get("expected_outcome") or "")),
                    ])
                else:
                    continue
                p["_emb_text"] = emb_text
                saved_out = sys.stdout
                err_buf = io.StringIO()
                try:
                    sys.stdout = err_buf
                    precomputed_vecs[idx] = call_embed(emb_text)
                except (SystemExit, Exception) as exc:
                    precomputed_vecs[idx] = None
                    embedding_status = "deferred_offline"
                    captured = err_buf.getvalue().strip()
                    embedding_warnings.append(f"part[{idx}] ({pcat}): {captured or exc}")
                finally:
                    sys.stdout = saved_out
        else:
            for idx, p in enumerate(validated_parts):
                pcat = p["category"]
                if pcat == "standing_rule":
                    p["_emb_text"] = compose_embedding_text([
                        ("Policy", p["_name"]),
                        ("Scope", p["_scope"]),
                        ("Status", "active"),
                        ("Text", p["verbatim"]),
                    ])
                elif pcat == "operational_order":
                    p["_emb_text"] = compose_embedding_text([
                        ("Order", p["_title"]),
                        ("Verbatim", p["verbatim"]),
                        ("Scope", str(p.get("scope") or args.scope or "")),
                        ("ExpectedOutcome", str(p.get("expected_outcome") or "")),
                    ])

        need_vec_ext = any(v is not None for v in precomputed_vecs.values())
        parts_digest = _compute_mixed_parts_digest(validated_parts, default_proj)
        conn = connect(resolve_db_path(), need_vec=need_vec_ext)
        try:
            _ensure_governance_tables(conn, "record-order")
            dedup_key = _compute_utterance_dedup_key(source_ref, full_verbatim)

            # Defect 4: Check parse completeness of any existing utterance row!
            # A raw utterance from `record-utterance` (0 parts) or an incomplete prior parse
            # MUST NOT silently claim already_recorded with missing holds/parts!
            ucols = _table_columns(conn, "owner_utterances")
            ps_expr = "parse_status" if "parse_status" in ucols else "'raw'"
            sle_expr = "session_log_event" if "session_log_event" in ucols else "''"
            ev_expr = "owner_event_at" if "owner_event_at" in ucols else "NULL"
            existing_u = conn.execute(
                f"SELECT id, verification_level, {ps_expr}, session_log_ref, {sle_expr}, {ev_expr}, expected_parts_digest "
                "FROM owner_utterances WHERE dedup_key = ?",
                (dedup_key,),
            ).fetchone()

            existing_uid: Optional[int] = None
            existing_part_sigs: Dict[Tuple[str, str, str, str, Tuple[str, ...]], Dict[str, Any]] = {}
            repaired_incomplete = False
            if existing_u:
                existing_uid = int(existing_u[0])
                ex_vl = str(existing_u[1] or "declared")
                if existing_u[4] and session_log_event and existing_u[4] != session_log_event:
                    die("replay refers to a different owner event", where="record-order", code=3)
                if has_approval_part and not (session_log_event or existing_u[4]) and ex_vl == "verified":
                    die("cannot derive a local permission from a forwarded utterance", where="record-order", code=3)
                if verification_level == "declared" and ex_vl == "verified":
                    verification_level = "verified"
                    verified_at = ts
                if not session_log_ref and existing_u[3]:
                    session_log_ref = str(existing_u[3])
                if not session_log_event and existing_u[4]:
                    session_log_event = str(existing_u[4])
                if owner_event_at is None and existing_u[5] is not None:
                    owner_event_at = int(existing_u[5])

                for r in conn.execute(
                    "SELECT rp.object_id, o.object_type, rp.verbatim_text FROM record_provenance rp "
                    "JOIN objects o ON o.id = rp.object_id WHERE rp.utterance_id = ? ORDER BY rp.object_id ASC",
                    (existing_uid,),
                ).fetchall():
                    cat_k = "standing_rule" if r[1] == "policy" else "operational_order"
                    sig = _mixed_part_signature(cat_k, str(r[2] or ""))
                    existing_part_sigs[sig] = {"category": cat_k, "object_id": int(r[0])}
                for r in conn.execute(
                    "SELECT id, project, operations_json, verbatim_text FROM holds WHERE utterance_id = ? ORDER BY id ASC",
                    (existing_uid,),
                ).fetchall():
                    sig = _mixed_part_signature("temporary_hold", str(r[3] or ""), project=str(r[1] or ""), operations=json.loads(r[2] or '["all"]'))
                    existing_part_sigs[sig] = {"category": "temporary_hold", "hold_id": int(r[0])}
                for r in conn.execute(
                    "SELECT id, project, action, operation, owner_answer_verbatim FROM approvals WHERE utterance_id = ? ORDER BY id ASC",
                    (existing_uid,),
                ).fetchall():
                    op_l = [str(r[3])] if str(r[3] or "").strip() else []
                    sig = _mixed_part_signature("one_off_approval", str(r[4] or ""), project=str(r[1] or ""), action=str(r[2] or ""), operations=op_l)
                    existing_part_sigs[sig] = {"category": "one_off_approval", "approval_id": int(r[0])}

                requested_sigs: List[Tuple[int, Tuple[str, str, str, str, Tuple[str, ...]]]] = []
                for idx, p in enumerate(validated_parts):
                    pcat = p["category"]
                    pproj = str(p.get("project") or default_proj).strip()
                    if pcat == "temporary_hold":
                        sig = _mixed_part_signature(pcat, p["verbatim"], project=pproj, operations=p["_ops"])
                    elif pcat == "one_off_approval":
                        sig = _mixed_part_signature(pcat, p["verbatim"], project=pproj, action=str(p["action"]), operations=[p["_op"]] if p["_op"] else [])
                    else:
                        sig = _mixed_part_signature(pcat, p["verbatim"])
                    requested_sigs.append((idx, sig))
                req_sig_set = {s for _, s in requested_sigs}
                ex_sig_set = set(existing_part_sigs.keys())

                # Conflict if existing parts contain records NOT in requested parts
                extra_existing = ex_sig_set - req_sig_set
                if extra_existing:
                    die(
                        "mixed-message replay conflict (Defect 4): existing dependent parts on utterance "
                        f"utterance:{existing_uid} diverge from requested parts_json",
                        where="record-order",
                        code=3,
                    )
                missing_indices = [idx for idx, sig in requested_sigs if sig not in ex_sig_set]
                if not missing_indices and len(existing_part_sigs) == len(validated_parts):
                    if existing_u[6] and existing_u[6] != parts_digest:
                        die("mixed-message replay changed decision parameters", where="record-order", code=3)
                    # All dependent parts exist and match -> verify parse_status='parsed_complete' and return idempotently
                    if str(existing_u[2] or "raw") != "parsed_complete":
                        conn.execute("BEGIN IMMEDIATE")
                        conn.execute(
                            "UPDATE owner_utterances SET parse_status='parsed_complete', expected_parts_digest=?, updated_at=? WHERE id=?",
                            (parts_digest, ts, existing_uid),
                        )
                        conn.execute("COMMIT")
                    json.dump(
                        {
                            "ok": True,
                            "already_recorded": True,
                            "parse_status": "parsed_complete",
                            "category": "mixed",
                            "utterance_id": existing_uid,
                            "utterance_ref": f"utterance:{existing_uid}",
                            "verification_level": verification_level,
                            "parts": list(existing_part_sigs.values()),
                        },
                        sys.stdout,
                        ensure_ascii=False,
                    )
                    sys.stdout.write("\n")
                    return
                repaired_incomplete = len(existing_part_sigs) > 0
                indices_to_insert = set(missing_indices)
            else:
                indices_to_insert = set(range(len(validated_parts)))

            # SINGLE ATOMIC TRANSACTION for utterance + ALL missing parts (M7 + Defect 4)!
            created_parts: List[Dict[str, Any]] = list(existing_part_sigs.values())
            try:
                conn.execute("BEGIN IMMEDIATE")
                if existing_uid is None:
                    ucur = conn.execute(
                        """
                        INSERT INTO owner_utterances(
                            actor, source_session, source_ref, full_verbatim, dedup_key, delivered_by,
                            origin_db, origin_ref, session_log_ref, session_log_event, owner_event_at,
                            parse_status, expected_parts_digest, verification_level, verified_at,
                            recorded_at, created_at, updated_at
                        ) VALUES ('owner',?,?,?,?,?,?,?,?,?,?,'parsed_complete',?,?,?,?,?,?)
                        """,
                        (
                            (args.source_session or "").strip(),
                            source_ref,
                            full_verbatim,
                            dedup_key,
                            (args.delivered_by or "").strip(),
                            origin_db,
                            origin_ref_canon,
                            session_log_ref,
                            session_log_event,
                            owner_event_at,
                            parts_digest,
                            verification_level,
                            verified_at,
                            ts,
                            ts,
                            ts,
                        ),
                    )
                    uid = int(ucur.lastrowid)
                else:
                    uid = existing_uid
                    conn.execute(
                        """
                        UPDATE owner_utterances
                        SET parse_status='parsed_complete', expected_parts_digest=?,
                            verification_level=?, verified_at=COALESCE(verified_at, ?),
                            session_log_ref=CASE WHEN session_log_ref='' THEN ? ELSE session_log_ref END,
                            session_log_event=CASE WHEN session_log_event='' THEN ? ELSE session_log_event END,
                            owner_event_at=COALESCE(owner_event_at, ?),
                            updated_at=?
                        WHERE id=?
                        """,
                        (
                            parts_digest,
                            verification_level,
                            verified_at,
                            session_log_ref,
                            session_log_event,
                            owner_event_at,
                            ts,
                            uid,
                        ),
                    )

                for idx, p in enumerate(validated_parts):
                    if idx not in indices_to_insert:
                        continue
                    pcat = p["category"]
                    pverb = p["verbatim"]
                    pproj = str(p.get("project") or default_proj).strip()

                    if pcat == "standing_rule":
                        new_eff = p.get("effective_from", args.effective_from) or ts
                        obj_id = insert_object(conn, "policy", ts)
                        conn.execute(
                            """
                            INSERT INTO policies(
                                object_id, policy_name, effective_from, source_file, status,
                                policy_text, scope, retires_policy_id, created_at, updated_at
                            ) VALUES (?,?,?,?,'active',?,?,NULL,?,?)
                            """,
                            (obj_id, p["_name"], new_eff, p["_source_file"], pverb, p["_scope"], ts, ts),
                        )
                        _record_provenance(
                            conn,
                            obj_id,
                            actor="owner",
                            source_session=(args.source_session or "").strip(),
                            source_ref=source_ref,
                            verbatim_text=pverb,
                            scope=p["_scope"],
                            permanence_reason=str(p["permanence_reason"]).strip(),
                            delivered_by=(args.delivered_by or "").strip(),
                            origin_db=origin_db,
                            origin_id=origin_id_int,
                            origin_ref=origin_ref_canon,
                            session_log_ref=session_log_ref,
                            utterance_id=uid,
                            verification_level=verification_level,
                            verified_at=verified_at,
                            ts=ts,
                        )
                        vec = precomputed_vecs.get(idx)
                        materialize(
                            conn,
                            obj_id,
                            "policy",
                            title=p["_name"],
                            summary=f"{p['_scope']} :: active",
                            body=pverb,
                            tags=f"scope:{p['_scope']},status:active",
                            aliases="",
                            embedding_text=p["_emb_text"],
                            ts=ts,
                            skip_embedding=(vec is None),
                            precomputed_vec=vec,
                        )
                        created_parts.append({
                            "category": "standing_rule",
                            "ok": True,
                            "object_id": obj_id,
                            "policy_name": p["_name"],
                            "verification_level": verification_level,
                        })

                    elif pcat == "operational_order":
                        wf_db_ids: List[Tuple[str, int]] = []
                        for wf_code in list(p.get("wf") or []):
                            wrow = conn.execute(
                                "SELECT id, wf_id FROM workflow_tasks WHERE wf_id = ?", (wf_code,)
                            ).fetchone()
                            if not wrow:
                                die(f"workflow_task '{wf_code}' not found", where="record-order", code=2)
                            wf_db_ids.append((str(wrow[1]), int(wrow[0])))
                        oid = insert_object(conn, "task", ts)
                        conn.execute(
                            """
                            INSERT INTO tasks(
                                object_id, title, summary, status, priority,
                                opened_at, due_at, created_at, updated_at
                            ) VALUES (?,?,?,'open',?,?,?,?,?)
                            """,
                            (oid, p["_title"], pverb, p["_priority"], ts, p.get("due_at"), ts, ts),
                        )
                        itot = int(p["items_total"]) if p.get("items_total") is not None else None
                        conn.execute(
                            """
                            INSERT INTO task_meta(
                                task_object_id, kind, executor, scope, expected_outcome,
                                items_total, items_done, items_obsolete, items_cancelled, updated_at
                            ) VALUES (?,'operational_order',?,?,?,?,0,0,0,?)
                            """,
                            (
                                oid,
                                str(p.get("executor") or "").strip(),
                                str(p.get("scope") or args.scope or "").strip(),
                                str(p.get("expected_outcome") or "").strip(),
                                itot,
                                ts,
                            ),
                        )
                        _record_provenance(
                            conn,
                            oid,
                            actor="owner",
                            source_session=(args.source_session or "").strip(),
                            source_ref=source_ref,
                            verbatim_text=pverb,
                            scope=str(p.get("scope") or args.scope or "").strip(),
                            delivered_by=(args.delivered_by or "").strip(),
                            origin_db=origin_db,
                            origin_id=origin_id_int,
                            origin_ref=origin_ref_canon,
                            session_log_ref=session_log_ref,
                            utterance_id=uid,
                            verification_level=verification_level,
                            verified_at=verified_at,
                            ts=ts,
                        )
                        for _wf_name, wf_id_int in wf_db_ids:
                            conn.execute(
                                "INSERT OR IGNORE INTO task_workflow_links(task_object_id, workflow_task_id, created_at) "
                                "VALUES (?,?,?)",
                                (oid, wf_id_int, ts),
                            )
                        vec = precomputed_vecs.get(idx)
                        exp_out = str(p.get("expected_outcome") or "").strip()
                        materialize(
                            conn,
                            oid,
                            "task",
                            title=p["_title"],
                            summary=pverb,
                            body=pverb + (f"\n\nExpected outcome: {exp_out}" if exp_out else ""),
                            tags=f"operational_order,status:open,priority:{p['_priority']}",
                            aliases="",
                            embedding_text=p["_emb_text"],
                            ts=ts,
                            skip_embedding=(vec is None),
                            precomputed_vec=vec,
                        )
                        created_parts.append({
                            "category": "operational_order",
                            "ok": True,
                            "object_id": oid,
                            "title": p["_title"],
                            "status": "open",
                            "verification_level": verification_level,
                        })

                    elif pcat == "temporary_hold":
                        hcur = conn.execute(
                            """
                            INSERT INTO holds(
                                source_object_id, project, operations_json, reason, verbatim_text,
                                release_condition, valid_until, status, actor, source_ref,
                                origin_db, origin_id, origin_ref, session_log_ref, owner_event_at,
                                utterance_id, verification_level, verified_at, started_at, created_at, updated_at
                            ) VALUES (?,?,?,?,?,?,?,'active','owner',?,?,?,?,?,?,?,?,?,?,?,?)
                            """,
                            (
                                p.get("source_object_id"),
                                pproj,
                                json.dumps(p["_ops"], ensure_ascii=False),
                                str(p.get("reason") or p.get("title") or "").strip(),
                                pverb,
                                str(p.get("release_condition") or "explicit_owner_release").strip(),
                                p.get("valid_until"),
                                source_ref,
                                origin_db,
                                origin_id_int,
                                origin_ref_canon,
                                session_log_ref,
                                owner_event_at,
                                uid,
                                verification_level,
                                verified_at,
                                ts,
                                ts,
                                ts,
                            ),
                        )
                        created_parts.append({
                            "category": "temporary_hold",
                            "ok": True,
                            "hold_id": int(hcur.lastrowid),
                            "project": pproj,
                            "operations": p["_ops"],
                            "status": "active",
                            "verification_level": verification_level,
                        })

                    elif pcat == "one_off_approval":
                        pact = str(p["action"]).strip()
                        pq = str(p["question"]).strip()
                        pans = pverb  # Single verbatim source of truth (Defect 4)
                        pop = p["_op"]
                        pparams = p["_params"]
                        _check_prior_consent(conn, session_log_event, p["_decision_json"], where="record-order")
                        ckey = _compute_consent_key(
                            origin_db=origin_db,
                            origin_ref=origin_ref_canon,
                            utterance_id=uid,
                            session_log_event=session_log_event,
                            session_log_ref=session_log_ref,
                            source_ref=source_ref,
                            answer=pans,
                            decision_json=p["_decision_json"],
                        )
                        acur = conn.execute(
                            """
                            INSERT INTO approvals(
                                source_object_id, project, action, operation, params_json, question_text,
                                owner_answer_verbatim, consent_key, source_ref, origin_db, origin_id, origin_ref,
                                session_log_ref, session_log_event, owner_event_at, question_verified,
                                matched_source_text, decision_json, utterance_id, verification_level, verified_at, max_amount,
                                currency, valid_until, status, created_at, updated_at
                            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'available',?,?)
                            """,
                            (
                                p.get("source_object_id"),
                                pproj,
                                pact,
                                pop,
                                json.dumps(pparams, ensure_ascii=False, sort_keys=True),
                                pq,
                                pans,
                                ckey,
                                source_ref,
                                origin_db,
                                origin_id_int,
                                origin_ref_canon,
                                session_log_ref,
                                session_log_event,
                                owner_event_at,
                                1 if p.get("_question_verified") else 0,
                                full_verbatim,
                                p["_decision_json"],
                                uid,
                                verification_level,
                                verified_at,
                                p.get("max_amount"),
                                str(p.get("currency") or "").strip(),
                                p.get("valid_until"),
                                ts,
                                ts,
                            ),
                        )
                        created_parts.append({
                            "category": "one_off_approval",
                            "ok": True,
                            "approval_id": int(acur.lastrowid),
                            "project": pproj,
                            "action": pact,
                            "operation": pop,
                            "status": "available",
                            "consent_key": ckey,
                            "verification_level": verification_level,
                        })

                conn.execute("COMMIT")
            except BaseException:
                conn.rollback()
                raise

            out_payload: Dict[str, Any] = {
                "ok": True,
                "already_recorded": False,
                "parse_status": "parsed_complete",
                "repaired_incomplete_parse": repaired_incomplete,
                "category": "mixed",
                "utterance_id": uid,
                "utterance_ref": f"utterance:{uid}",
                "verification_level": verification_level,
                "embedding_status": embedding_status,
                "parts": created_parts,
            }
            if embedding_warnings:
                out_payload["embedding_warnings"] = embedding_warnings
            json.dump(out_payload, sys.stdout, ensure_ascii=False)
            sys.stdout.write("\n")
            return
        finally:
            conn.close()

    if cat == "standing_rule":
        if not (args.permanence_reason or "").strip():
            die(
                "record-order --category standing_rule requires --permanence-reason explaining "
                "why the owner's words are a permanent rule rather than an operational order",
                where="record-order",
                code=2,
            )
        if not (args.verbatim or "").strip():
            die("record-order --category standing_rule requires --verbatim", where="record-order", code=2)
        name = (args.name or args.title or _clip(args.verbatim, 90)).strip()
        ns = argparse.Namespace(
            name=name,
            scope=args.scope or "orchestration",
            status="active",
            effective_from=args.effective_from,
            source_file=args.source_file or args.source_ref or f"owner:{today}",
            text=args.verbatim,
            retires=args.retires,
            retirement_reason=args.retirement_reason or "",
            actor="owner",
            source_session=args.source_session or "",
            source_ref=args.source_ref or args.source_file or f"owner:{today}",
            verbatim=args.verbatim,
            permanence_reason=args.permanence_reason,
            delivered_by=args.delivered_by or "",
            origin_db=args.origin_db or "",
            origin_id=args.origin_id,
            verify_origin=bool(args.verify_origin),
            verify_session_log=(getattr(args, "verify_session_log", "") or ""),
            allow_legacy_claim=bool(getattr(args, "allow_legacy_claim", False)),
            utterance_id=getattr(args, "utterance_id", None),
            no_embed=bool(args.no_embed),
            dry_run=bool(args.dry_run),
        )
        cmd_write_policy(ns)
        return

    if cat == "operational_order":
        ns = argparse.Namespace(
            title=args.title or args.name or "",
            verbatim=args.verbatim or "",
            summary=args.summary or "",
            priority=args.priority or "normal",
            kind="operational_order",
            executor=args.executor or "",
            scope=args.scope or "",
            expected_outcome=args.expected_outcome or "",
            items_total=args.items_total,
            due_at=args.due_at,
            wf=args.wf or [],
            actor="owner",
            source_session=args.source_session or "",
            source_ref=args.source_ref or "",
            delivered_by=args.delivered_by or "",
            origin_db=args.origin_db or "",
            origin_id=args.origin_id,
            verify_origin=bool(args.verify_origin),
            verify_session_log=(getattr(args, "verify_session_log", "") or ""),
            allow_legacy_claim=bool(getattr(args, "allow_legacy_claim", False)),
            utterance_id=getattr(args, "utterance_id", None),
            no_embed=bool(args.no_embed),
            dry_run=bool(args.dry_run),
        )
        cmd_open_order(ns)
        return

    if cat == "temporary_hold":
        ns = argparse.Namespace(
            reason=args.reason or args.title or "",
            verbatim=args.verbatim or "",
            project=args.project or "",
            operations=args.operations or "all",
            release_condition=args.release_condition or "explicit_owner_release",
            valid_until=args.valid_until,
            actor="owner",
            source_ref=args.source_ref or "",
            origin_db=args.origin_db or "",
            origin_id=args.origin_id,
            verify_origin=bool(args.verify_origin),
            verify_session_log=(getattr(args, "verify_session_log", "") or ""),
            allow_legacy_claim=bool(getattr(args, "allow_legacy_claim", False)),
            source_object_id=args.source_object_id,
            utterance_id=getattr(args, "utterance_id", None),
            dry_run=bool(args.dry_run),
        )
        cmd_set_hold(ns)
        return

    if cat == "one_off_approval":
        ns = argparse.Namespace(
            actor="owner",
            action=args.action or args.title or "",
            operation=getattr(args, "operation", "") or "",
            question=args.question or "",
            answer=args.answer or args.verbatim or "",
            project=args.project or "",
            params=args.params or "{}",
            max_amount=args.max_amount,
            currency=args.currency or "",
            valid_until=args.valid_until,
            source_ref=args.source_ref or f"owner:{today}",
            consent_slot=(getattr(args, "consent_slot", "") or ""),
            origin_db=args.origin_db or "",
            origin_id=args.origin_id,
            verify_origin=bool(args.verify_origin),
            verify_session_log=(getattr(args, "verify_session_log", "") or ""),
            allow_legacy_claim=bool(getattr(args, "allow_legacy_claim", False)),
            source_object_id=args.source_object_id,
            utterance_id=getattr(args, "utterance_id", None),
            dry_run=bool(args.dry_run),
        )
        cmd_create_approval(ns)
        return

    die(f"unknown category '{cat}'", where="record-order", code=2)


# ---------------------------------------------------------------------------
# ingest-docs: chunk committed markdown docs into sources/chunks + materialize
#
# Documents on disk stay the source of truth; chunks are a search projection
# (no claims/decisions are auto-created). Incremental: unchanged files are
# skipped by whole-file content_hash; changed files are diffed chunk-by-chunk
# so unchanged sections keep their object_id (evidence links stay valid).


@dataclass
class ChunkDraft:
    heading_path: str
    body: str
    content_hash: str


def _ingest_parse_sections(text: str, file_stem: str) -> List[Tuple[str, str]]:
    """Split markdown into (heading_path, body) sections by ATX headings.

    Fenced code blocks (``` / ~~~) are opaque: heading-like lines inside a
    fence are body text, never structural headings. Empty/whitespace-only
    sections are dropped (the heading breadcrumb still updates for children).
    Preamble before the first heading uses file_stem as its heading_path.
    """
    lines = text.split("\n")
    stack: List[Tuple[int, str]] = []
    sections: List[Tuple[str, str]] = []
    body_buf: List[str] = []
    in_fence = False
    fence_char = ""
    fence_len = 0

    def current_path() -> str:
        return " > ".join(t for _, t in stack) if stack else file_stem

    def flush() -> None:
        body = "\n".join(body_buf).strip("\n")
        if body.strip():
            sections.append((current_path(), body))
        body_buf.clear()

    for line in lines:
        lead = len(line) - len(line.lstrip(" "))
        fence_match = INGEST_FENCE_RE.match(line) if lead <= 3 else None

        if in_fence:
            body_buf.append(line)
            if (
                fence_match
                and fence_match.group(1)[0] == fence_char
                and len(fence_match.group(1)) >= fence_len
            ):
                in_fence = False
            continue

        if fence_match:
            in_fence = True
            fence_char = fence_match.group(1)[0]
            fence_len = len(fence_match.group(1))
            body_buf.append(line)
            continue

        heading_match = INGEST_ATX_RE.match(line) if lead <= 3 else None
        if heading_match:
            flush()
            level = len(heading_match.group(1))
            heading_text = (heading_match.group(2) or "").strip()
            heading_text = re.sub(r"\s+#+\s*$", "", heading_text).strip()
            while stack and stack[-1][0] >= level:
                stack.pop()
            stack.append((level, heading_text))
            continue

        body_buf.append(line)

    flush()
    return sections


def _ingest_split_section(body: str, max_chars: int) -> List[str]:
    """Split an over-cap section body at blank-line boundaries; hard-split a
    single over-cap paragraph at the cap."""
    if len(body) <= max_chars:
        return [body]
    paragraphs = re.split(r"\n{2,}", body)
    pieces: List[str] = []
    current = ""
    for para in paragraphs:
        candidate = f"{current}\n\n{para}" if current else para
        if len(candidate) <= max_chars:
            current = candidate
            continue
        if current:
            pieces.append(current)
            current = ""
        if len(para) <= max_chars:
            current = para
        else:
            start = 0
            while start < len(para):
                pieces.append(para[start : start + max_chars])
                start += max_chars
    if current:
        pieces.append(current)
    return pieces or [body[:max_chars]]


def _ingest_build_chunk_drafts(text: str, file_stem: str) -> List[ChunkDraft]:
    drafts: List[ChunkDraft] = []
    for heading_path, body in _ingest_parse_sections(text, file_stem):
        pieces = _ingest_split_section(body, MAX_CHUNK_CHARS)
        multi = len(pieces) > 1
        for i, piece in enumerate(pieces):
            hp = f"{heading_path} [part {i + 1}]" if multi else heading_path
            drafts.append(
                ChunkDraft(heading_path=hp, body=piece, content_hash=sha256_text(f"{hp}\n{piece}"))
            )
    return drafts


def _ingest_detect_date(filename: str) -> Optional[int]:
    m = INGEST_DATE_RE.search(filename)
    if not m:
        return None
    try:
        return calendar.timegm(time.strptime(m.group(0), "%Y-%m-%d"))
    except ValueError:
        return None


def _ingest_classify_source(rel_posix: str, *, external: bool = False) -> Tuple[str, str]:
    """Map a selected relpath to (source_role, source_category) per the ingest-docs spec table."""
    if external:
        return "external_memory_archive", "other"
    if rel_posix == "AGENTS.md":
        return "runtime_prompt", "policies"
    if rel_posix.startswith("docs/evidence/"):
        return "evidence", "project_doc"
    if rel_posix.startswith("docs/knowledge/"):
        return "thematic_doc", "project_doc"
    if rel_posix.startswith("docs/"):
        return "strategic_doc", "project_doc"
    if rel_posix.startswith(".agent/tasks/") and rel_posix.endswith("/spec.md"):
        return "task_spec", "task_packet"
    return "doc", "other"


def _ingest_file_hash(path: Path) -> str:
    return sha256_text(path.read_text(encoding="utf-8", errors="replace"))


# Every role that ingest-docs writes or wrote.
_INGEST_ROLES = frozenset({
    "runtime_prompt", "evidence", "thematic_doc", "strategic_doc", "task_spec",
    ARCHIVED_SPEC_ROLE, "doc", "external_memory_archive",
})


def _ingest_is_import(repo_root: Path, source_path: str, role: str, content_hash: str) -> bool:
    """A repo source that ingest-docs never wrote: a one-off import of an older
    memory layer, outside the managed corpus and with a role of its own.
    ingest-docs does not prune it and verify-doc-index only counts it, until a
    live file under its path says something else."""
    if role in _INGEST_ROLES or _ingest_source_in_default_scope(source_path):
        return False
    file = repo_root / source_path
    return not file.is_file() or _ingest_file_hash(file) == content_hash


def _ingest_chunk_embedding_text(rel_posix: str, heading_path: str, body: str) -> str:
    text = compose_embedding_text([("Doc", rel_posix), ("Section", heading_path), ("Text", body)])
    return text[:MAX_EMBED_CHARS] if len(text) > MAX_EMBED_CHARS else text


def _ingest_chunk_title(rel_posix: str, heading_path: str) -> str:
    return f"{rel_posix} § {heading_path}"[:200]


def _ingest_chunk_tags(rel_posix: str, source_category: str) -> str:
    return f"doc-chunk,{source_category},{rel_posix.split('/', 1)[0]}"


def _ingest_is_within_repo(path: Path, repo_root: Path) -> bool:
    try:
        path.relative_to(repo_root)
        return True
    except ValueError:
        return False


def _ingest_external_tracked_markdown(external_root: Path) -> List[Path]:
    """Return exactly the tracked Markdown files of an explicitly selected archive repo."""
    root = external_root.expanduser().resolve()
    if not root.is_dir():
        raise ValueError(f"external archive root does not exist: {root}")
    try:
        top = Path(
            subprocess.check_output(
                ["git", "-C", str(root), "rev-parse", "--show-toplevel"],
                stderr=subprocess.STDOUT,
            ).decode().strip()
        ).resolve()
        if top != root:
            raise ValueError(f"external archive root must be its git top-level: {root} != {top}")
        raw = subprocess.check_output(
            ["git", "-C", str(root), "ls-files", "-z", "--", "*.md"],
            stderr=subprocess.STDOUT,
        ).decode("utf-8")
    except (subprocess.CalledProcessError, UnicodeDecodeError) as exc:
        raise ValueError(f"cannot enumerate tracked Markdown in {root}: {exc}") from exc

    real_root = Path(os.path.realpath(root))
    selected: List[Path] = []
    for rel in sorted(item for item in raw.split("\0") if item):
        path = root / rel
        if Path(os.path.realpath(path)) != real_root / rel:
            # A tracked symlink commits the link, not the target bytes, so the
            # target content is not reproducible from the archive HEAD. Skip
            # it here and in verify (both use this selection), consistently.
            continue
        if not _ingest_is_within_repo(path.resolve(), root):
            raise ValueError(f"tracked Markdown escapes external archive root: {rel}")
        if path.suffix == ".md" and path.is_file():
            selected.append(path)
    return selected


def _ingest_external_revision(external_root: Path) -> str:
    """Require committed Markdown bytes and return the reproducible archive HEAD."""
    root = external_root.expanduser().resolve()
    try:
        top = Path(
            subprocess.check_output(
                ["git", "-C", str(root), "rev-parse", "--show-toplevel"],
                stderr=subprocess.STDOUT,
                text=True,
            ).strip()
        ).resolve()
        if top != root:
            raise ValueError(f"external archive root must be its git top-level: {root} != {top}")
        diff = subprocess.run(
            [
                "git",
                "-C",
                str(root),
                "diff",
                "--quiet",
                "HEAD",
                "--",
                ":(glob)**/*.md",
            ],
            check=False,
        )
        if diff.returncode == 1:
            raise ValueError(
                f"external archive has dirty tracked Markdown; commit it before ingestion: {root}"
            )
        if diff.returncode != 0:
            raise ValueError(f"cannot verify external archive cleanliness: {root}")
        return subprocess.check_output(
            ["git", "-C", str(root), "rev-parse", "HEAD"],
            stderr=subprocess.STDOUT,
            text=True,
        ).strip()
    except subprocess.CalledProcessError as exc:
        raise ValueError(f"cannot resolve external archive revision in {root}: {exc}") from exc


def _external_archive_revision_key(external_root: Path) -> str:
    root_hash = sha256_text(str(external_root.resolve()))[:24]
    return f"external_archive_revision:{root_hash}"


def _record_external_archive_revision(
    conn: sqlite3.Connection, external_root: Path, revision: str
) -> None:
    value = json.dumps(
        {"root": str(external_root.resolve()), "revision": revision},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            """
            INSERT INTO meta(key, value) VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            (_external_archive_revision_key(external_root), value),
        )
        conn.execute("COMMIT")
    except Exception:
        conn.rollback()
        raise


def _read_external_archive_revision(
    conn: sqlite3.Connection, external_root: Path
) -> Optional[str]:
    row = conn.execute(
        "SELECT value FROM meta WHERE key=?",
        (_external_archive_revision_key(external_root),),
    ).fetchone()
    if not row:
        return None
    try:
        payload = json.loads(str(row[0]))
    except json.JSONDecodeError:
        return None
    if payload.get("root") != str(external_root.resolve()):
        return None
    revision = payload.get("revision")
    return str(revision) if revision else None


def _ingest_source_key(path: Path, repo_root: Path, external_root: Optional[Path]) -> str:
    if external_root is not None:
        resolved = path.resolve()
        root = external_root.resolve()
        if not _ingest_is_within_repo(resolved, root):
            raise ValueError(f"external source escapes selected root: {resolved}")
        return str(resolved)
    # Lexical identity, deliberately NOT resolve(): a symlink must never be
    # renamed to its target. Selection has already rejected symlinked paths.
    return path.relative_to(repo_root).as_posix()


def _ingest_source_in_scope(
    source_path: str,
    repo_root: Path,
    external_root: Optional[Path],
) -> bool:
    """Keep pruning isolated to the selected repo or external archive namespace.

    Membership is LEXICAL: the stored key already names the namespace it was
    ingested into. Never consult the disk (resolve/realpath) here — a source
    whose file was later replaced by an outward symlink would "leave" its own
    namespace and dodge pruning and verification at exactly the moment it has
    to be cleaned up."""
    candidate = Path(source_path)
    if external_root is not None:
        if not candidate.is_absolute():
            return False
        normalized = Path(os.path.normpath(str(candidate)))
        # Both spellings of the root: keys are minted from the resolved root
        # at ingest time, but the root argument may arrive unresolved (e.g.
        # /tmp vs /private/tmp on macOS). Only the root — the caller's own
        # live argument — is ever resolved; stored keys never are.
        scope_roots = {external_root.resolve(), Path(os.path.normpath(str(external_root)))}
        return any(_ingest_is_within_repo(normalized, root) for root in scope_roots)
    if candidate.is_absolute():
        return False
    normalized = Path(os.path.normpath(source_path))
    return not normalized.is_absolute() and normalized.parts[:1] != ("..",)


def _ingest_source_in_default_scope(source_path: str) -> bool:
    """Return whether a stored relative source belongs to default managed docs."""
    candidate = Path(source_path)
    if candidate.is_absolute() or candidate.suffix != ".md":
        return False
    parts = candidate.parts
    if not parts or candidate.name == "CLAUDE.md" or "memgraph" in parts:
        return False
    if source_path == "AGENTS.md":
        return True
    if parts[0] == "docs":
        return True
    return (
        len(parts) >= 4
        and parts[0] == ".agent"
        and parts[1] == "tasks"
        and candidate.name == "spec.md"
    )


# Pathspecs limiting the git-state scan to the managed document corpus. The
# actual membership test is _ingest_source_in_default_scope; these only bound
# how much of the tree `git status` has to walk. `.agent/memory.db` is outside
# every pathspec by construction, so the ingest-then-commit-the-DB cadence
# never trips the gate.
_MANAGED_GIT_PATHSPECS = ("docs", "AGENTS.md", ".agent/tasks")


def _ingest_git_toplevel(repo_root: Path) -> Optional[Path]:
    try:
        out = subprocess.check_output(
            ["git", "-C", str(repo_root), "rev-parse", "--show-toplevel"],
            stderr=subprocess.DEVNULL,
        )
        return Path(out.decode("utf-8", errors="replace").strip()).resolve()
    except Exception:
        return None


def _ingest_managed_git_state(repo_root: Path) -> Dict[str, Any]:
    """Inspect the managed document corpus against Git for the commit boundary.

    The document lifecycle indexes only committed bytes: the committed
    memory.db must never reference document content other clones cannot
    reproduce from HEAD. Returns:
      git_available        — repo_root is the top level of a git work tree
      git_reason           — why Git is unavailable (None when available)
      dirty_managed_paths  — managed paths with uncommitted state relative to
                             HEAD: modified, added, deleted, renamed (both
                             sides checked), or untracked-and-not-ignored
      ignored_managed_paths— untracked managed paths matched by .gitignore;
                             they are outside the reproducible corpus and are
                             excluded from selection, never silently indexed
    Tracked files that merely match an ignore rule are reported by neither
    list: Git keeps tracking them, so they stay in the corpus.
    """
    root = repo_root.resolve()
    toplevel = _ingest_git_toplevel(root)
    if toplevel is None:
        return {
            "git_available": False,
            "git_reason": f"{root} is not inside a Git work tree",
            "dirty_managed_paths": [],
            "ignored_managed_paths": [],
        }
    if toplevel != root:
        return {
            "git_available": False,
            "git_reason": (
                f"target repo root {root} must be the Git top level "
                f"(found {toplevel})"
            ),
            "dirty_managed_paths": [],
            "ignored_managed_paths": [],
        }
    try:
        raw_status = subprocess.check_output(
            [
                "git",
                "-C",
                str(root),
                "status",
                "--porcelain",
                "-z",
                "--untracked-files=all",
                "--",
                *_MANAGED_GIT_PATHSPECS,
            ],
            stderr=subprocess.STDOUT,
        ).decode("utf-8", errors="replace")
        # Ignored files must be enumerated per FILE, never per directory: for
        # a directory-level ignore rule (`docs/knowledge/`, `.agent/`)
        # `git status` reports only the collapsed directory entry, and the
        # Markdown files inside would silently stay in the corpus. `ls-files
        # --others --ignored` expands every ignored untracked file; tracked
        # files never appear here, so a tracked file matched by a later
        # ignore rule stays indexed.
        raw_ignored = subprocess.check_output(
            [
                "git",
                "-C",
                str(root),
                "ls-files",
                "--others",
                "--ignored",
                "--exclude-standard",
                "-z",
                "--",
                *_MANAGED_GIT_PATHSPECS,
            ],
            stderr=subprocess.STDOUT,
        ).decode("utf-8", errors="replace")
    except (subprocess.CalledProcessError, UnicodeDecodeError) as exc:
        return {
            "git_available": False,
            "git_reason": f"cannot read git state in {root}: {exc}",
            "dirty_managed_paths": [],
            "ignored_managed_paths": [],
        }

    ignored: Set[str] = {
        candidate
        for candidate in raw_ignored.split("\0")
        if candidate and _ingest_source_in_default_scope(candidate)
    }
    dirty: Set[str] = set()
    fields = raw_status.split("\0")
    i = 0
    while i < len(fields):
        entry = fields[i]
        i += 1
        if len(entry) < 4:
            continue
        status_xy = entry[:2]
        paths = [entry[3:]]
        if status_xy[0] in ("R", "C") and i < len(fields) and fields[i]:
            paths.append(fields[i])
            i += 1
        if status_xy == "!!":
            continue
        for candidate in paths:
            if not _ingest_source_in_default_scope(candidate):
                continue
            dirty.add(candidate)
    return {
        "git_available": True,
        "git_reason": None,
        "dirty_managed_paths": sorted(dirty),
        "ignored_managed_paths": sorted(ignored),
    }


def _ingest_expand_paths_arg(raw_paths: Sequence[str], repo_root: Path) -> List[Path]:
    """Expand explicit --paths entries into lexical repo paths. Directories
    expand to their managed **/*.md content. Hard dies (guard #2): an entry
    outside the repo, a missing entry, an entry that is or crosses a symlink
    (Git commits the link, not the target bytes, so target content is not
    reproducible from HEAD), and an explicit file outside the managed corpus
    (--paths narrows the managed selection; it never widens it)."""
    real_root = Path(os.path.realpath(repo_root))
    expanded: List[Path] = []
    for raw in raw_paths:
        p = Path(raw)
        if not p.is_absolute():
            p = Path.cwd() / p
        lexical = Path(os.path.normpath(str(p)))
        rel: Optional[Path] = None
        for root in (repo_root, real_root):
            try:
                rel = lexical.relative_to(root)
                break
            except ValueError:
                continue
        if rel is None:
            die(
                f"--paths entry '{raw}' resolves outside the repo ({repo_root}); "
                "ingest-docs only ingests repo-local files",
                where="ingest-docs",
                code=2,
            )
        anchored = repo_root / rel
        if not anchored.exists():
            die(f"--paths entry '{raw}' does not exist (resolved to {anchored})", where="ingest-docs", code=2)
        if Path(os.path.realpath(anchored)) != real_root / rel:
            die(
                f"--paths entry '{raw}' is or crosses a symlink; the managed corpus "
                "indexes regular committed files only",
                where="ingest-docs",
                code=2,
            )
        if anchored.is_dir():
            expanded.extend(
                child
                for child in sorted(anchored.rglob("*.md"))
                if _ingest_source_in_default_scope(child.relative_to(repo_root).as_posix())
            )
        else:
            if not _ingest_source_in_default_scope(rel.as_posix()):
                die(
                    f"--paths entry '{raw}' is outside the managed document corpus "
                    "(docs/**/*.md, AGENTS.md, .agent/tasks/**/spec.md); the Git commit "
                    "boundary and verify-doc-index cover only that corpus",
                    where="ingest-docs",
                    code=2,
                )
            expanded.append(anchored)
    return expanded


def _ingest_paths_arg_prefixes(raw_paths: Sequence[str], repo_root: Path) -> List[str]:
    """Repo-relative keys of the --paths entries (already validated by the expansion)."""
    real_root = Path(os.path.realpath(repo_root))
    prefixes: List[str] = []
    for raw in raw_paths:
        p = Path(raw)
        lexical = Path(os.path.normpath(str(p if p.is_absolute() else Path.cwd() / p)))
        for root in (repo_root, real_root):
            try:
                prefixes.append(lexical.relative_to(root).as_posix())
                break
            except ValueError:
                continue
    return prefixes


def _ingest_default_selection(repo_root: Path) -> List[Path]:
    candidates: List[Path] = []
    docs_dir = repo_root / "docs"
    if docs_dir.is_dir():
        candidates.extend(docs_dir.rglob("*.md"))
    agents_md = repo_root / "AGENTS.md"
    if agents_md.is_file():
        candidates.append(agents_md)
    tasks_dir = repo_root / ".agent" / "tasks"
    if tasks_dir.is_dir():
        candidates.extend(tasks_dir.rglob("spec.md"))
    return candidates


def _ingest_symlinked_managed_dirs(repo_root: Path) -> List[str]:
    """Symlinked directories inside the managed roots. File selection never
    descends into them (and must not), so they produce no per-file candidates;
    report the directory itself to keep symlinked_managed_paths an honest
    inventory of every managed path excluded by the symlink rule."""
    found: Set[str] = set()
    for base in ("docs", ".agent/tasks"):
        base_dir = repo_root / base
        if base_dir.is_symlink():
            found.add(base)
            continue
        if not base_dir.is_dir():
            continue
        for dirpath, dirnames, _filenames in os.walk(base_dir, followlinks=False):
            for name in dirnames:
                child = Path(dirpath) / name
                if child.is_symlink():
                    found.add(child.relative_to(repo_root).as_posix())
    return sorted(found)


def _ingest_apply_excludes_sort_dedupe(
    paths: Iterable[Path], repo_root: Path
) -> Tuple[List[Path], List[str]]:
    """Always exclude CLAUDE.md, anything under memgraph/, and any non-.md file.
    Applies uniformly to default selection and to --paths expansion.

    Source identity is the LEXICAL repo-relative path — never the resolved
    target of a symlink: resolving would let a link inside the managed corpus
    smuggle non-corpus bytes in under the target's name. A candidate whose
    on-disk identity crosses a symlink anywhere inside the repo (the file
    itself or a directory component) is excluded from the corpus and returned
    in the second element for reporting, mirroring ignored_managed_paths."""
    real_root = Path(os.path.realpath(repo_root))
    seen: Dict[str, Path] = {}
    symlinked: Set[str] = set()
    for p in paths:
        try:
            rel = p.relative_to(repo_root)
        except ValueError:
            continue
        if rel.suffix != ".md" or rel.name == "CLAUDE.md":
            continue
        if "memgraph" in rel.parts:
            continue
        if Path(os.path.realpath(p)) != real_root / rel:
            symlinked.add(rel.as_posix())
            continue
        seen[rel.as_posix()] = repo_root / rel
    return [seen[k] for k in sorted(seen)], sorted(symlinked)


def _ingest_is_chunk_referenced(conn: sqlite3.Connection, object_id: int) -> bool:
    row = conn.execute(
        """
        SELECT 1 WHERE EXISTS (
            SELECT 1 FROM relations
            WHERE source_object_id = ? OR target_object_id = ? OR evidence_chunk_id = ?
        ) OR EXISTS (SELECT 1 FROM claims WHERE primary_evidence_chunk_id = ?)
          OR EXISTS (SELECT 1 FROM decisions WHERE primary_evidence_chunk_id = ?)
          OR EXISTS (SELECT 1 FROM tasks WHERE primary_evidence_chunk_id = ?)
          OR EXISTS (SELECT 1 FROM events WHERE primary_evidence_chunk_id = ?)
        """,
        (object_id,) * 7,
    ).fetchone()
    return row is not None


def _ingest_delete_or_deindex_chunk(conn: sqlite3.Connection, chunk_row_id: int, object_id: int) -> str:
    """Reference-safe deletion of one chunk object. Returns 'deleted' or 'deindexed_kept'.

    Unreferenced: DELETE FROM objects cascades chunks + index_docs (FTS
    trigger fires) + embedding_meta; memory_vec is not FK-covered so it is
    deleted explicitly.
    Referenced: keep objects + chunks (flipped to extraction_status=
    'ignored'); drop index_docs/memory_vec/embedding_meta so stale text
    leaves the search index while evidence links stay valid.
    """
    if _ingest_is_chunk_referenced(conn, object_id):
        conn.execute("UPDATE chunks SET extraction_status='ignored' WHERE id=?", (chunk_row_id,))
        conn.execute("DELETE FROM index_docs WHERE object_id=?", (object_id,))
        conn.execute("DELETE FROM memory_vec WHERE rowid=?", (object_id,))
        conn.execute("DELETE FROM embedding_meta WHERE object_id=?", (object_id,))
        return "deindexed_kept"
    # Delete index_docs explicitly, not via the objects FK cascade: the FTS
    # sync trigger must fire on every SQLite build, and trigger-on-cascade
    # behavior is not guaranteed across platforms this kit targets.
    conn.execute("DELETE FROM index_docs WHERE object_id=?", (object_id,))
    conn.execute("DELETE FROM memory_vec WHERE rowid=?", (object_id,))
    conn.execute("DELETE FROM objects WHERE id=?", (object_id,))
    return "deleted"


def _ingest_diff_chunk_rows(
    old_rows: Sequence[Tuple[int, int, str, str]],
    new_drafts: Sequence[ChunkDraft],
) -> Tuple[List[Tuple[int, int, int]], List[Tuple[int, ChunkDraft]], List[Tuple[int, int]]]:
    """Match new chunk drafts to old chunk rows by content_hash.

    Only old rows with extraction_status == 'parsed_structural' are eligible
    for reuse (an 'ignored' row stays retired even on a coincidental hash
    match, since it is pinned as evidence); each old row is consumed at most
    once. Returns:
      reused:    [(new_order_index, old_chunk_row_id, object_id), ...]
      to_insert: [(new_order_index, draft), ...]
      unmatched: [(old_chunk_row_id, object_id), ...]  (delete-with-reference-safety candidates)
    """
    available: Dict[str, List[Tuple[int, int]]] = {}
    for row_id, obj_id, c_hash, status in old_rows:
        if status == "parsed_structural":
            available.setdefault(c_hash, []).append((row_id, obj_id))

    reused: List[Tuple[int, int, int]] = []
    to_insert: List[Tuple[int, ChunkDraft]] = []
    consumed_row_ids: Set[int] = set()

    for idx, draft in enumerate(new_drafts):
        bucket = available.get(draft.content_hash)
        if bucket:
            row_id, obj_id = bucket.pop(0)
            consumed_row_ids.add(row_id)
            reused.append((idx, row_id, obj_id))
        else:
            to_insert.append((idx, draft))

    unmatched = [
        (row_id, obj_id)
        for row_id, obj_id, _c_hash, _status in old_rows
        if row_id not in consumed_row_ids
    ]
    return reused, to_insert, unmatched


def _ingest_insert_chunk(
    conn: sqlite3.Connection,
    *,
    source_id: int,
    rel_posix: str,
    source_category: str,
    draft: ChunkDraft,
    chunk_order: int,
    detected_date: Optional[int],
    vec: List[float],
    ts: int,
) -> int:
    obj_id = insert_object(conn, "chunk", ts)
    conn.execute(
        """
        INSERT INTO chunks(
            object_id, source_id, heading_path, body, chunk_order,
            detected_date, extraction_status, content_hash, imported_at
        ) VALUES (?,?,?,?,?,?,?,?,?)
        """,
        (
            obj_id,
            source_id,
            draft.heading_path,
            draft.body,
            chunk_order,
            detected_date,
            "parsed_structural",
            draft.content_hash,
            ts,
        ),
    )
    _ingest_materialize_chunk(
        conn, obj_id, rel_posix=rel_posix, source_category=source_category, draft=draft, vec=vec, ts=ts
    )
    return obj_id


def _ingest_materialize_chunk(
    conn: sqlite3.Connection,
    obj_id: int,
    *,
    rel_posix: str,
    source_category: str,
    draft: ChunkDraft,
    vec: List[float],
    ts: int,
) -> None:
    materialize(
        conn,
        obj_id,
        "chunk",
        title=_ingest_chunk_title(rel_posix, draft.heading_path),
        summary=draft.body[:300],
        body=draft.body,
        tags=_ingest_chunk_tags(rel_posix, source_category),
        aliases=rel_posix,
        embedding_text=_ingest_chunk_embedding_text(rel_posix, draft.heading_path, draft.body),
        ts=ts,
        precomputed_vec=vec,
    )


def _ingest_projection_gaps(conn: sqlite3.Connection, object_id: int) -> Dict[str, bool]:
    """Which search projections of an active chunk are absent."""
    def absent(sql: str) -> bool:
        return conn.execute(sql, (object_id,)).fetchone() is None

    return {
        "index_doc": absent("SELECT 1 FROM index_docs WHERE object_id=?"),
        "fts": not _verify_fts_entry_present(conn, object_id),
        "vector": absent("SELECT 1 FROM memory_vec WHERE rowid=?"),
        "embedding_meta": absent("SELECT 1 FROM embedding_meta WHERE object_id=?"),
    }


def _ingest_needs_embedding(gaps: Dict[str, bool]) -> bool:
    return gaps["index_doc"] or gaps["vector"] or gaps["embedding_meta"]


def _ingest_repair_chunk_projections(
    conn: sqlite3.Connection,
    obj_id: int,
    *,
    rel_posix: str,
    source_category: str,
    draft: ChunkDraft,
    gaps: Dict[str, bool],
    vec: Optional[List[float]],
    ts: int,
) -> bool:
    """Re-create the missing search rows of one active chunk; re-embed only
    when a vector, its metadata or the index document is missing. Returns True
    when a stale FTS entry (no index document behind it) needs an FTS rebuild."""
    if gaps["fts"] and not gaps["index_doc"]:
        # External-content FTS: re-add the row before any UPDATE trigger tries to delete it.
        conn.execute(
            """
            INSERT INTO memory_fts(rowid, object_type, title, summary, body, tags, aliases)
            SELECT object_id, object_type, title, summary, body, tags, aliases
            FROM index_docs WHERE object_id=?
            """,
            (obj_id,),
        )
    if vec is not None:
        _ingest_materialize_chunk(
            conn, obj_id, rel_posix=rel_posix, source_category=source_category, draft=draft, vec=vec, ts=ts
        )
    return gaps["index_doc"] and not gaps["fts"]


def _ingest_run_prune(
    conn: sqlite3.Connection,
    repo_root: Path,
    *,
    external_root: Optional[Path],
    selected_source_keys: Set[str],
    dry_run: bool,
    paths_scope: Optional[Sequence[str]] = None,
) -> Dict[str, Any]:
    """Prune only the active ingestion namespace.

    With paths_scope (an explicit --paths selection) a source is stale only
    when its file is missing on disk and it lies under a selected entry;
    every source outside the selection is kept as it is.

    A normal repo ingest never touches absolute external archive sources. An
    external archive ingest never touches repo-relative sources or a different
    archive root. An imported older memory layer (_ingest_is_import) stays as it
    is. Rows are stale when the source is no longer selected (for an
    external git archive this also catches files that became untracked) or is
    missing on disk.
    """
    rows = conn.execute("SELECT id, path, source_role, content_hash FROM sources").fetchall()
    missing: List[Tuple[int, str]] = []
    for sid, path, role, content_hash in rows:
        path_text = str(path)
        if not _ingest_source_in_scope(path_text, repo_root, external_root):
            continue
        if external_root is None and _ingest_is_import(repo_root, path_text, str(role), content_hash):
            continue
        disk_path = Path(path_text) if Path(path_text).is_absolute() else repo_root / path_text
        gone = not disk_path.exists()
        if paths_scope is None:
            stale = gone or path_text not in selected_source_keys
        else:
            stale = gone and any(
                prefix == "." or path_text == prefix or path_text.startswith(prefix + "/")
                for prefix in paths_scope
            )
        if stale:
            missing.append((int(sid), path_text))

    if not missing:
        return {"files_pruned": 0, "chunks_deleted": 0, "chunks_deindexed_kept": 0, "plan_pruned": []}

    files_pruned = 0
    chunks_deleted = 0
    chunks_deindexed_kept = 0
    plan_pruned: List[Dict[str, Any]] = []

    if not dry_run:
        conn.execute("BEGIN IMMEDIATE")
    try:
        for source_id, path in missing:
            chunk_rows = conn.execute(
                "SELECT id, object_id FROM chunks WHERE source_id=?", (source_id,)
            ).fetchall()
            n_deleted = 0
            n_kept = 0
            for row_id, obj_id in chunk_rows:
                referenced = _ingest_is_chunk_referenced(conn, obj_id)
                if referenced:
                    n_kept += 1
                else:
                    n_deleted += 1
                if not dry_run:
                    _ingest_delete_or_deindex_chunk(conn, row_id, obj_id)

            if not dry_run:
                remaining = conn.execute(
                    "SELECT COUNT(*) FROM chunks WHERE source_id=?", (source_id,)
                ).fetchone()[0]
                source_removed = False
                if remaining == 0:
                    conn.execute("DELETE FROM sources WHERE id=?", (source_id,))
                    source_removed = True
            else:
                source_removed = n_kept == 0

            files_pruned += 1
            chunks_deleted += n_deleted
            chunks_deindexed_kept += n_kept
            plan_pruned.append(
                {
                    "path": path,
                    "chunks_deleted": n_deleted,
                    "chunks_deindexed_kept": n_kept,
                    "source_removed": source_removed,
                }
            )
        if not dry_run:
            conn.execute("COMMIT")
    except Exception:
        if not dry_run:
            conn.rollback()
        raise

    return {
        "files_pruned": files_pruned,
        "chunks_deleted": chunks_deleted,
        "chunks_deindexed_kept": chunks_deindexed_kept,
        "plan_pruned": plan_pruned,
    }


def cmd_ingest_docs(args: argparse.Namespace) -> None:
    repo_root = target_repo_root()
    expected_db = (repo_root / ".agent" / "memory.db").resolve()
    actual_db = resolve_db_path().resolve()
    if actual_db != expected_db:
        die(
            f"ingest-docs requires the repo-local DB {expected_db}; MEMGRAPH_DB points elsewhere "
            f"(resolved to {actual_db})",
            where="ingest-docs",
            code=2,
        )

    external_root = (
        Path(args.external_root).expanduser().resolve() if args.external_root else None
    )
    if external_root is not None and args.paths:
        die(
            "--external-root already selects every tracked Markdown file; do not combine it with --paths",
            where="ingest-docs",
            code=2,
        )
    try:
        external_revision: Optional[str] = None
        symlinked_managed_paths: List[str] = []
        if external_root is not None:
            external_revision = _ingest_external_revision(external_root)
            selected = _ingest_external_tracked_markdown(external_root)
        else:
            if args.paths:
                raw_candidates = _ingest_expand_paths_arg(args.paths, repo_root)
            else:
                raw_candidates = _ingest_default_selection(repo_root)
            selected, symlinked_files = _ingest_apply_excludes_sort_dedupe(
                raw_candidates, repo_root
            )
            symlinked_managed_paths = sorted(
                set(symlinked_files) | set(_ingest_symlinked_managed_dirs(repo_root))
            )
            for key in symlinked_managed_paths:
                log(f"symlink, outside the reproducible corpus, not indexed: {key}")
    except ValueError as exc:
        die(str(exc), where="ingest-docs", code=2)

    dry_run = bool(args.dry_run)
    do_prune = not args.no_prune
    paths_scope: Optional[List[str]] = None
    if args.paths and external_root is None:
        paths_scope = _ingest_paths_arg_prefixes(args.paths, repo_root)

    git_gate: Optional[Dict[str, Any]] = None
    if external_root is None:
        git_gate = _ingest_managed_git_state(repo_root)
        if not git_gate["git_available"]:
            if not dry_run:
                die(
                    "ingest-docs indexes only committed documents and requires Git: "
                    f"{git_gate['git_reason']}. Infrastructure bootstrap and typed-memory "
                    "writes work without Git; use --dry-run for a non-committable preview.",
                    where="ingest-docs",
                    code=2,
                )
            log(f"warning: {git_gate['git_reason']}; dry-run preview only, committable=false")
        else:
            ignored_keys = set(git_gate["ignored_managed_paths"])
            if ignored_keys:
                kept: List[Path] = []
                for path in selected:
                    key = _ingest_source_key(path, repo_root, None)
                    if key in ignored_keys:
                        log(f"gitignored, outside the reproducible corpus, not indexed: {key}")
                    else:
                        kept.append(path)
                selected = kept
            if git_gate["dirty_managed_paths"] and not dry_run:
                listing = ", ".join(git_gate["dirty_managed_paths"][:20])
                if len(git_gate["dirty_managed_paths"]) > 20:
                    listing += ", ..."
                die(
                    "managed document corpus is dirty relative to HEAD; commit or revert "
                    f"before ingest-docs: {listing}",
                    where="ingest-docs",
                    code=2,
                )

    selected_source_keys = {
        _ingest_source_key(path, repo_root, external_root) for path in selected
    }

    conn = connect(expected_db, need_vec=True)

    counters: Dict[str, int] = {
        "files_scanned": len(selected),
        "files_new": 0,
        "files_changed": 0,
        "files_unchanged": 0,
        "files_archived": 0,
        "files_reclassified": 0,
        "files_pruned": 0,
        "chunks_added": 0,
        "chunks_reused": 0,
        "chunks_repaired": 0,
        "chunks_deleted": 0,
        "chunks_deindexed_kept": 0,
        "embedding_batches": 0,
        "embedded_chunks": 0,
    }
    plan_new: List[Dict[str, Any]] = []
    plan_changed: List[Dict[str, Any]] = []
    plan_pruned: List[Dict[str, Any]] = []
    plan_reclassified: List[Dict[str, Any]] = []

    for path in selected:
        rel_posix = _ingest_source_key(path, repo_root, external_root)
        text = path.read_text(encoding="utf-8", errors="replace")
        file_hash = sha256_text(text)
        source_role, source_category = _ingest_classify_source(
            rel_posix, external=external_root is not None
        )

        existing = conn.execute(
            "SELECT id, content_hash, source_role, source_category FROM sources WHERE path=?",
            (rel_posix,),
        ).fetchone()

        if (
            existing
            and existing[2] == ARCHIVED_SPEC_ROLE
            and source_role == "task_spec"
            and existing[1] == file_hash
            and _spec_is_closed(conn, rel_posix)
        ):
            # prune took it out of search; an edit or a reopened task brings it back
            counters["files_archived"] += 1
            continue

        if existing and (
            str(existing[2]) != source_role or str(existing[3]) != source_category
        ):
            # Classification is derived state: refresh role/category even when
            # the file bytes are unchanged, or a classifier upgrade strands old
            # rows that verify-doc-index can never reconcile. Category is
            # denormalized into index_docs.tags (FTS syncs via trigger);
            # embedding text contains neither, so vectors stay untouched.
            counters["files_reclassified"] += 1
            if dry_run:
                plan_reclassified.append(
                    {
                        "path": rel_posix,
                        "from_role": str(existing[2]),
                        "from_category": str(existing[3]),
                        "to_role": source_role,
                        "to_category": source_category,
                    }
                )
                log(
                    f"[dry-run] reclassify: {rel_posix} "
                    f"({existing[2]}/{existing[3]} -> {source_role}/{source_category})"
                )
            else:
                category_changed = str(existing[3]) != source_category
                try:
                    conn.execute("BEGIN IMMEDIATE")
                    conn.execute(
                        "UPDATE sources SET source_role=?, source_category=? WHERE id=?",
                        (source_role, source_category, int(existing[0])),
                    )
                    if category_changed:
                        conn.execute(
                            """
                            UPDATE index_docs SET tags=?
                            WHERE object_id IN (
                                SELECT object_id FROM chunks
                                WHERE source_id=? AND extraction_status='parsed_structural'
                            )
                            """,
                            (
                                _ingest_chunk_tags(rel_posix, source_category),
                                int(existing[0]),
                            ),
                        )
                    conn.execute("COMMIT")
                except Exception:
                    conn.rollback()
                    raise
                log(
                    f"reclassified: {rel_posix} "
                    f"({existing[2]}/{existing[3]} -> {source_role}/{source_category})"
                )

        drafts = _ingest_build_chunk_drafts(text, path.stem)
        old_rows: Optional[Sequence[Tuple[int, int, str, str]]] = None
        if existing:
            old_rows = conn.execute(
                """
                SELECT id, object_id, content_hash, extraction_status
                FROM chunks WHERE source_id=? ORDER BY chunk_order
                """,
                (int(existing[0]),),
            ).fetchall()
        if existing and existing[1] == file_hash:
            # Unchanged only when the active chunks are exactly what the file
            # produces now and each has all its search rows; otherwise the
            # file takes the changed path below and is repaired.
            assert old_rows is not None
            reused, to_insert, unmatched = _ingest_diff_chunk_rows(old_rows, drafts)
            active_rows = {row_id for row_id, _o, _h, status in old_rows if status == "parsed_structural"}
            complete = (
                not to_insert
                and not any(row_id in active_rows for row_id, _obj in unmatched)
                and not any(
                    any(_ingest_projection_gaps(conn, obj_id).values()) for _i, _r, obj_id in reused
                )
            )
            if complete:
                counters["files_unchanged"] += 1
                log(f"unchanged: {rel_posix}")
                continue
            log(f"incomplete index, repairing: {rel_posix}")
        detected_date = _ingest_detect_date(path.name)

        if not existing:
            embedding_texts = [
                _ingest_chunk_embedding_text(rel_posix, d.heading_path, d.body) for d in drafts
            ]
            if dry_run:
                plan_new.append({"path": rel_posix, "chunks": len(drafts)})
                counters["files_new"] += 1
                counters["chunks_added"] += len(drafts)
                log(f"[dry-run] new: {rel_posix} (+{len(drafts)} chunks)")
                continue

            n_batches = (len(embedding_texts) + MAX_EMBED_BATCH - 1) // MAX_EMBED_BATCH
            vecs = call_embed_batch(embedding_texts)
            ts = now_utc()
            try:
                conn.execute("BEGIN IMMEDIATE")
                cur = conn.execute(
                    """
                    INSERT INTO sources(path, source_role, source_category, content_hash, imported_at)
                    VALUES (?,?,?,?,?)
                    """,
                    (rel_posix, source_role, source_category, file_hash, ts),
                )
                source_id = int(cur.lastrowid)
                for idx, (draft, vec) in enumerate(zip(drafts, vecs)):
                    _ingest_insert_chunk(
                        conn,
                        source_id=source_id,
                        rel_posix=rel_posix,
                        source_category=source_category,
                        draft=draft,
                        chunk_order=idx,
                        detected_date=detected_date,
                        vec=vec,
                        ts=ts,
                    )
                conn.execute("COMMIT")
            except Exception:
                conn.rollback()
                raise
            counters["files_new"] += 1
            counters["chunks_added"] += len(drafts)
            counters["embedded_chunks"] += len(drafts)
            counters["embedding_batches"] += n_batches
            log(f"new: {rel_posix} (+{len(drafts)} chunks)")
        else:
            source_id = int(existing[0])
            assert old_rows is not None
            reused, to_insert, unmatched = _ingest_diff_chunk_rows(old_rows, drafts)
            repair = [
                (idx, obj_id, gaps)
                for idx, _row_id, obj_id in reused
                for gaps in [_ingest_projection_gaps(conn, obj_id)]
                if any(gaps.values())
            ]
            repair_embed = [r for r in repair if _ingest_needs_embedding(r[2])]

            unmatched_classified = [
                (row_id, obj_id, _ingest_is_chunk_referenced(conn, obj_id))
                for row_id, obj_id in unmatched
            ]
            n_deleted = sum(1 for *_ids, referenced in unmatched_classified if not referenced)
            n_kept = sum(1 for *_ids, referenced in unmatched_classified if referenced)

            if dry_run:
                plan_changed.append(
                    {
                        "path": rel_posix,
                        "chunks_reused": len(reused),
                        "chunks_added": len(to_insert),
                        "chunks_repaired": len(repair),
                        "chunks_deleted": n_deleted,
                        "chunks_deindexed_kept": n_kept,
                    }
                )
                counters["files_changed"] += 1
                counters["chunks_repaired"] += len(repair)
                counters["chunks_reused"] += len(reused)
                counters["chunks_added"] += len(to_insert)
                counters["chunks_deleted"] += n_deleted
                counters["chunks_deindexed_kept"] += n_kept
                log(
                    f"[dry-run] changed: {rel_posix} (+{len(to_insert)} -{n_deleted} "
                    f"reused={len(reused)} kept_ignored={n_kept})"
                )
                continue

            embedding_texts = [
                _ingest_chunk_embedding_text(rel_posix, d.heading_path, d.body)
                for d in [d for _idx, d in to_insert] + [drafts[idx] for idx, _o, _g in repair_embed]
            ]
            n_batches = (
                (len(embedding_texts) + MAX_EMBED_BATCH - 1) // MAX_EMBED_BATCH if embedding_texts else 0
            )
            all_vecs = call_embed_batch(embedding_texts) if embedding_texts else []
            vecs = all_vecs[: len(to_insert)]
            repair_vecs = iter(all_vecs[len(to_insert) :])
            ts = now_utc()
            try:
                conn.execute("BEGIN IMMEDIATE")
                was_kept = conn.execute(
                    "SELECT 1 FROM chunks k JOIN index_docs i ON i.object_id = k.object_id"
                    f" WHERE k.source_id=? AND {_KEPT_SQL} LIMIT 1", (source_id,)
                ).fetchone()
                for idx, row_id, _obj_id in reused:
                    conn.execute(
                        "UPDATE chunks SET chunk_order=?, imported_at=? WHERE id=?",
                        (idx, ts, row_id),
                    )
                for row_id, obj_id in unmatched:
                    _ingest_delete_or_deindex_chunk(conn, row_id, obj_id)
                need_fts_rebuild = False
                for idx, obj_id, gaps in repair:
                    need_fts_rebuild |= _ingest_repair_chunk_projections(
                        conn,
                        obj_id,
                        rel_posix=rel_posix,
                        source_category=source_category,
                        draft=drafts[idx],
                        gaps=gaps,
                        vec=next(repair_vecs) if _ingest_needs_embedding(gaps) else None,
                        ts=ts,
                    )
                if need_fts_rebuild:
                    conn.execute("INSERT INTO memory_fts(memory_fts) VALUES('rebuild')")
                for (idx, draft), vec in zip(to_insert, vecs):
                    _ingest_insert_chunk(
                        conn,
                        source_id=source_id,
                        rel_posix=rel_posix,
                        source_category=source_category,
                        draft=draft,
                        chunk_order=idx,
                        detected_date=detected_date,
                        vec=vec,
                        ts=ts,
                    )
                if was_kept:
                    # `keep` stands for the file as it was read: a repair holds it, an edit ends it.
                    conn.execute(
                        "UPDATE index_docs SET tags=? WHERE object_id IN (SELECT object_id FROM chunks"
                        " WHERE source_id=? AND extraction_status='parsed_structural')",
                        (_ingest_chunk_tags(rel_posix, source_category)
                         + (f",{KEEP_TAG}" if existing[1] == file_hash else ""), source_id),
                    )
                conn.execute(
                    "UPDATE sources SET content_hash=?, imported_at=? WHERE id=?",
                    (file_hash, ts, source_id),
                )
                conn.execute("COMMIT")
            except Exception:
                conn.rollback()
                raise
            counters["files_changed"] += 1
            counters["chunks_repaired"] += len(repair)
            counters["chunks_reused"] += len(reused)
            counters["chunks_added"] += len(to_insert)
            counters["chunks_deleted"] += n_deleted
            counters["chunks_deindexed_kept"] += n_kept
            counters["embedded_chunks"] += len(to_insert) + len(repair_embed)
            counters["embedding_batches"] += n_batches
            log(
                f"changed: {rel_posix} (+{len(to_insert)} -{n_deleted} "
                f"reused={len(reused)} kept_ignored={n_kept})"
            )

    if do_prune:
        pruned = _ingest_run_prune(
            conn,
            repo_root,
            external_root=external_root,
            selected_source_keys=selected_source_keys,
            dry_run=dry_run,
            paths_scope=paths_scope,
        )
        counters["files_pruned"] = pruned["files_pruned"]
        counters["chunks_deleted"] += pruned["chunks_deleted"]
        counters["chunks_deindexed_kept"] += pruned["chunks_deindexed_kept"]
        plan_pruned = pruned["plan_pruned"]

    if external_root is not None and external_revision is not None and not dry_run:
        _record_external_archive_revision(conn, external_root, external_revision)
    conn.close()

    result: Dict[str, Any] = {
        "ok": True,
        "db": str(expected_db),
        "external_root": str(external_root) if external_root is not None else None,
        "external_revision": external_revision,
        "git_available": git_gate["git_available"] if git_gate is not None else None,
        "committable": (
            bool(git_gate["git_available"] and not git_gate["dirty_managed_paths"])
            if git_gate is not None
            else None
        ),
        "dirty_managed_paths": (
            git_gate["dirty_managed_paths"] if git_gate is not None else []
        ),
        "ignored_managed_paths": (
            git_gate["ignored_managed_paths"] if git_gate is not None else []
        ),
        "symlinked_managed_paths": symlinked_managed_paths,
        **counters,
        "dry_run": dry_run,
    }
    if dry_run:
        result["plan_new"] = plan_new
        result["plan_changed"] = plan_changed
        result["plan_pruned"] = plan_pruned
        result["plan_reclassified"] = plan_reclassified
    json.dump(result, sys.stdout, ensure_ascii=False)
    sys.stdout.write("\n")


def _fts_docsize_available(conn: sqlite3.Connection) -> bool:
    """memory_fts is external-content FTS5 (content='index_docs'), so a rowid
    lookup on it is answered from index_docs and can never see a desynced FTS
    index entry. The docsize shadow table records exactly which rowids the
    FTS index itself holds; probe it when present (canonical schema), fall
    back to a plain rowid lookup for reduced stand-in schemas."""
    return (
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='memory_fts_docsize'"
        ).fetchone()
        is not None
    )


def _verify_fts_entry_present(conn: sqlite3.Connection, object_id: int) -> bool:
    if _fts_docsize_available(conn):
        return (
            conn.execute(
                "SELECT 1 FROM memory_fts_docsize WHERE id=?", (object_id,)
            ).fetchone()
            is not None
        )
    return (
        conn.execute(
            "SELECT 1 FROM memory_fts WHERE rowid=?", (object_id,)
        ).fetchone()
        is not None
    )


def _verify_evidence_tombstone_ok(conn: sqlite3.Connection, object_id: int) -> bool:
    """A de-indexed chunk may stay only as genuinely referenced evidence with
    zero search projections (index_docs, FTS, vector, embedding meta)."""
    return _ingest_is_chunk_referenced(conn, object_id) and _verify_deindexed(conn, object_id)


def _verify_deindexed(conn: sqlite3.Connection, object_id: int) -> bool:
    projected = conn.execute(
        """
        SELECT
          EXISTS(SELECT 1 FROM index_docs WHERE object_id=?),
          EXISTS(SELECT 1 FROM memory_vec WHERE rowid=?),
          EXISTS(SELECT 1 FROM embedding_meta WHERE object_id=?)
        """,
        (object_id, object_id, object_id),
    ).fetchone()
    if any(bool(flag) for flag in projected):
        return False
    return not _verify_fts_entry_present(conn, object_id)


def _verify_active_projections(
    conn: sqlite3.Connection,
    source_by_path: Dict[str, Dict[str, Any]],
    source_ids: Sequence[int],
) -> Dict[str, Any]:
    """Prove chunk/FTS/vector/embedding coverage for a non-empty source set."""
    source_ids = list(source_ids)
    source_placeholders = ",".join("?" * len(source_ids))
    active_rows = conn.execute(
        f"""
        SELECT c.object_id, c.source_id
        FROM chunks c
        WHERE c.source_id IN ({source_placeholders})
          AND c.extraction_status='parsed_structural'
        ORDER BY c.object_id
        """,
        source_ids,
    ).fetchall()
    active_ids = [int(object_id) for object_id, _source_id in active_rows]
    sources_with_chunks = {int(source_id) for _object_id, source_id in active_rows}
    sources_without_active_chunks = sorted(
        path
        for path, row in source_by_path.items()
        if int(row["id"]) not in sources_with_chunks
    )

    def missing_projection(table: str, key: str = "object_id") -> List[int]:
        rows = conn.execute(
            f"""
            SELECT c.object_id
            FROM chunks c
            WHERE c.source_id IN ({source_placeholders})
              AND c.extraction_status='parsed_structural'
              AND NOT EXISTS (
                SELECT 1 FROM {table} projected WHERE projected.{key}=c.object_id
              )
            ORDER BY c.object_id
            """,
            source_ids,
        ).fetchall()
        return [int(row[0]) for row in rows]

    missing_index_docs = missing_projection("index_docs")
    if _fts_docsize_available(conn):
        missing_fts = [
            int(row[0])
            for row in conn.execute(
                f"""
                SELECT c.object_id
                FROM chunks c
                WHERE c.source_id IN ({source_placeholders})
                  AND c.extraction_status='parsed_structural'
                  AND NOT EXISTS (
                    SELECT 1 FROM memory_fts_docsize d WHERE d.id=c.object_id
                  )
                ORDER BY c.object_id
                """,
                source_ids,
            ).fetchall()
        ]
    else:
        missing_fts = missing_projection("memory_fts", "rowid")
    missing_vectors = missing_projection("memory_vec", "rowid")
    missing_embedding_meta = missing_projection("embedding_meta")

    hash_rows = conn.execute(
        f"""
        SELECT c.object_id, s.path, c.heading_path, c.body, c.content_hash,
               i.embedding_text, i.embedding_text_hash,
               e.embedding_text_hash
        FROM chunks c
        JOIN sources s ON s.id=c.source_id
        JOIN index_docs i ON i.object_id=c.object_id
        JOIN embedding_meta e ON e.object_id=c.object_id
        WHERE c.source_id IN ({source_placeholders})
          AND c.extraction_status='parsed_structural'
        ORDER BY c.object_id
        """,
        source_ids,
    ).fetchall()
    chunk_hash_mismatches: List[int] = []
    embedding_hash_mismatches: List[int] = []
    for (
        object_id,
        source_path,
        heading_path,
        body,
        chunk_hash,
        embedding_text,
        index_embedding_hash,
        meta_embedding_hash,
    ) in hash_rows:
        object_id = int(object_id)
        expected_chunk_hash = sha256_text(f"{heading_path}\n{body}")
        if str(chunk_hash) != expected_chunk_hash:
            chunk_hash_mismatches.append(object_id)
        expected_embedding_text = _ingest_chunk_embedding_text(
            str(source_path), str(heading_path), str(body)
        )
        expected_embedding_hash = sha256_text(expected_embedding_text)
        if (
            str(embedding_text) != expected_embedding_text
            or str(index_embedding_hash) != expected_embedding_hash
            or str(meta_embedding_hash) != expected_embedding_hash
        ):
            embedding_hash_mismatches.append(object_id)
    embedding_contract_mismatches = [
        int(row[0])
        for row in conn.execute(
            f"""
            SELECT c.object_id
            FROM chunks c
            JOIN embedding_meta e ON e.object_id=c.object_id
            WHERE c.source_id IN ({source_placeholders})
              AND c.extraction_status='parsed_structural'
              AND (e.model <> ? OR e.dimensions <> ?)
            ORDER BY c.object_id
            """,
            [*source_ids, MODEL, DIMENSIONS],
        ).fetchall()
    ]
    return {
        "active_ids": active_ids,
        "sources_without_active_chunks": sources_without_active_chunks,
        "missing_index_docs": missing_index_docs,
        "missing_fts": missing_fts,
        "missing_vectors": missing_vectors,
        "missing_embedding_meta": missing_embedding_meta,
        "chunk_hash_mismatches": chunk_hash_mismatches,
        "embedding_hash_mismatches": embedding_hash_mismatches,
        "embedding_contract_mismatches": embedding_contract_mismatches,
    }


def _verify_doc_index(
    conn: sqlite3.Connection,
    expected_source_paths: Sequence[str],
    *,
    expected_source_hashes: Optional[Dict[str, str]] = None,
    external_root: Optional[Path] = None,
    repo_root: Optional[Path] = None,
    dirty_managed_paths: Optional[Sequence[str]] = None,
) -> Dict[str, Any]:
    """Verify document content and every active search projection end to end.

    An empty expected corpus is a healthy state, not a failure: zero expected
    documents with zero leftover in-scope sources returns ok=true with
    corpus_empty=true. A source whose file left the corpus but whose chunks
    are pinned as evidence is a legitimate tombstone only when every chunk is
    genuinely referenced, has extraction_status='ignored', and carries no
    index_docs/FTS/vector/embedding-meta projection; such sources are listed
    in retained_evidence_sources instead of failing the check, while any
    active, partially indexed, or unjustified leftover still fails it.
    Ignored chunks of sources still in the corpus (section tombstones left by
    removed-but-referenced sections) are audited by the same rule: valid ones
    land in retained_evidence_chunks, violations fail the check via
    invalid_evidence_tombstones.
    In repo scope, EVERY relative source path in the DB is audited, not only
    paths inside the managed corpus: a repo source outside that corpus was
    never legitimately ingested and fails as unexpected regardless of its
    chunk state — no tombstone leniency applies to it. The one exception is an
    import of an older memory layer (_ingest_is_import): imported_sources counts it.
    dirty_managed_paths (uncommitted managed files, supplied by the caller)
    is its own failure category, kept separate from stale-source reporting.
    """
    expected = sorted(set(str(path) for path in expected_source_paths))
    corpus_empty = not expected
    dirty = sorted(set(str(path) for path in (dirty_managed_paths or [])))

    source_by_path: Dict[str, Dict[str, Any]] = {}
    if expected:
        path_placeholders = ",".join("?" * len(expected))
        source_rows = conn.execute(
            f"""
            SELECT id, path, source_role, source_category, content_hash
            FROM sources
            WHERE path IN ({path_placeholders})
            ORDER BY path
            """,
            expected,
        ).fetchall()
        source_by_path = {
            str(path): {
                "id": int(source_id),
                "source_role": str(source_role),
                "source_category": str(source_category),
                "content_hash": str(content_hash),
            }
            for source_id, path, source_role, source_category, content_hash in source_rows
        }
    source_paths = sorted(source_by_path)
    missing_sources = sorted(set(expected) - set(source_by_path))
    archived_sources = sorted(
        path for path, row in source_by_path.items()
        if external_root is None
        and row["source_role"] == ARCHIVED_SPEC_ROLE
        and _ingest_classify_source(path)[0] == "task_spec"
        and _spec_is_closed(conn, path)
    )
    active_by_path = {p: row for p, row in source_by_path.items() if p not in archived_sources}
    source_ids = [int(row["id"]) for row in active_by_path.values()]

    scoped_paths: Set[str] = set()
    imported_sources = 0
    source_role_mismatches: List[str] = []
    source_category_mismatches: List[str] = []
    if external_root is not None:
        root = external_root.resolve()
        # Lexical membership, like _ingest_source_in_scope: resolving stored
        # keys against the current disk would hide a source whose file was
        # since replaced by an outward symlink — the exact stale source this
        # audit exists to catch. Only the live root argument is resolved, and
        # both its spellings (as given and resolved) count.
        scope_roots = {root, Path(os.path.normpath(str(external_root)))}
        scoped_paths = {
            str(path)
            for (path,) in conn.execute("SELECT path FROM sources").fetchall()
            if Path(str(path)).is_absolute()
            and any(
                _ingest_is_within_repo(Path(os.path.normpath(str(path))), scope_root)
                for scope_root in scope_roots
            )
        }
        source_role_mismatches = sorted(
            path
            for path, row in source_by_path.items()
            if row["source_role"] != "external_memory_archive"
        )
        source_category_mismatches = sorted(
            path
            for path, row in source_by_path.items()
            if row["source_category"] != "other"
        )
    elif repo_root is not None:
        # Every relative path is a repo source and must be accounted for —
        # scoping this to _ingest_source_in_default_scope would make sources
        # smuggled in from outside the managed corpus (e.g. via a permissive
        # --paths or a resolved symlink) invisible to verification.
        for path, role, content_hash in conn.execute(
            "SELECT path, source_role, content_hash FROM sources"
        ):
            if Path(str(path)).is_absolute():
                continue
            if _ingest_is_import(repo_root, str(path), str(role), content_hash):
                imported_sources += 1
            else:
                scoped_paths.add(str(path))
        expected_roles = {
            path: _ingest_classify_source(path)
            for path in expected
            if _ingest_source_in_default_scope(path) and path not in archived_sources
        }
        source_role_mismatches = sorted(
            path
            for path, (expected_role, _expected_category) in expected_roles.items()
            if path in source_by_path
            and source_by_path[path]["source_role"] != expected_role
        )
        source_category_mismatches = sorted(
            path
            for path, (_expected_role, expected_category) in expected_roles.items()
            if path in source_by_path
            and source_by_path[path]["source_category"] != expected_category
        )

    unexpected_sources: List[str] = []
    retained_evidence_sources: List[str] = []
    retained_evidence_chunks: List[int] = []
    invalid_evidence_tombstones: List[str] = []
    for leftover_path in sorted(scoped_paths - set(expected)):
        row = conn.execute(
            "SELECT id FROM sources WHERE path=?", (leftover_path,)
        ).fetchone()
        if row is None:
            continue
        if external_root is None and not _ingest_source_in_default_scope(leftover_path):
            # A repo source outside the managed corpus was never legitimately
            # ingested, so it gets no evidence-tombstone leniency: reject it
            # outright, whatever the state of its chunks.
            unexpected_sources.append(leftover_path)
            continue
        chunk_rows = conn.execute(
            """
            SELECT id, object_id, extraction_status
            FROM chunks WHERE source_id=? ORDER BY object_id
            """,
            (int(row[0]),),
        ).fetchall()
        if not chunk_rows or any(
            str(status) != "ignored" for _row_id, _object_id, status in chunk_rows
        ):
            unexpected_sources.append(leftover_path)
            continue
        object_ids = [int(object_id) for _row_id, object_id, _status in chunk_rows]
        if all(
            _verify_evidence_tombstone_ok(conn, object_id) for object_id in object_ids
        ):
            retained_evidence_sources.append(leftover_path)
            retained_evidence_chunks.extend(object_ids)
        else:
            invalid_evidence_tombstones.append(leftover_path)

    # Section tombstones: a source still in the corpus can carry ignored
    # chunks left by removed-but-referenced sections. Audit every ignored
    # chunk globally, not only chunks of fully removed sources — a stale
    # projection on any of them re-surfaces deleted text in search.
    for path in sorted(source_by_path):
        ignored_rows = conn.execute(
            """
            SELECT object_id FROM chunks
            WHERE source_id=? AND extraction_status='ignored'
            ORDER BY object_id
            """,
            (int(source_by_path[path]["id"]),),
        ).fetchall()
        for (object_id,) in ignored_rows:
            if path in archived_sources and _verify_deindexed(conn, int(object_id)):
                continue
            if _verify_evidence_tombstone_ok(conn, int(object_id)):
                retained_evidence_chunks.append(int(object_id))
            elif path not in invalid_evidence_tombstones:
                invalid_evidence_tombstones.append(path)
    retained_evidence_chunks.sort()
    invalid_evidence_tombstones.sort()

    source_hash_mismatches = sorted(
        path
        for path, expected_hash in (expected_source_hashes or {}).items()
        if path in source_by_path and source_by_path[path]["content_hash"] != expected_hash
    )

    projections: Dict[str, Any] = {
        "active_ids": [],
        "sources_without_active_chunks": [],
        "missing_index_docs": [],
        "missing_fts": [],
        "missing_vectors": [],
        "missing_embedding_meta": [],
        "chunk_hash_mismatches": [],
        "embedding_hash_mismatches": [],
        "embedding_contract_mismatches": [],
    }
    if source_ids:
        projections = _verify_active_projections(conn, active_by_path, source_ids)

    failures = (
        missing_sources
        or unexpected_sources
        or invalid_evidence_tombstones
        or source_role_mismatches
        or source_category_mismatches
        or source_hash_mismatches
        or projections["sources_without_active_chunks"]
        or projections["missing_index_docs"]
        or projections["missing_fts"]
        or projections["missing_vectors"]
        or projections["missing_embedding_meta"]
        or projections["chunk_hash_mismatches"]
        or projections["embedding_hash_mismatches"]
        or projections["embedding_contract_mismatches"]
        or dirty
    )
    return {
        "ok": not bool(failures),
        "corpus_empty": corpus_empty,
        "expected_sources": len(expected),
        "indexed_sources": len(source_paths),
        "active_chunks": len(projections["active_ids"]),
        "source_paths": source_paths,
        "missing_sources": missing_sources,
        "unexpected_sources": unexpected_sources,
        "archived_sources": archived_sources,
        "imported_sources": imported_sources,
        "retained_evidence_sources": retained_evidence_sources,
        "retained_evidence_chunks": retained_evidence_chunks,
        "invalid_evidence_tombstones": invalid_evidence_tombstones,
        "dirty_managed_paths": dirty,
        "source_role_mismatches": source_role_mismatches,
        "source_category_mismatches": source_category_mismatches,
        "source_hash_mismatches": source_hash_mismatches,
        "sources_without_active_chunks": projections["sources_without_active_chunks"],
        "missing_index_docs": projections["missing_index_docs"],
        "missing_fts": projections["missing_fts"],
        "missing_vectors": projections["missing_vectors"],
        "missing_embedding_meta": projections["missing_embedding_meta"],
        "chunk_hash_mismatches": projections["chunk_hash_mismatches"],
        "embedding_hash_mismatches": projections["embedding_hash_mismatches"],
        "embedding_contract_mismatches": projections["embedding_contract_mismatches"],
    }


def cmd_verify_doc_index(args: argparse.Namespace) -> None:
    repo_root = target_repo_root()
    db_path = resolve_db_path()
    external_root = (
        Path(args.external_root).expanduser().resolve() if args.external_root else None
    )
    git_gate: Optional[Dict[str, Any]] = None
    try:
        external_revision: Optional[str] = None
        symlinked_managed_paths: List[str] = []
        if external_root is not None:
            external_revision = _ingest_external_revision(external_root)
            selected = _ingest_external_tracked_markdown(external_root)
        else:
            git_gate = _ingest_managed_git_state(repo_root)
            if not git_gate["git_available"]:
                die(
                    "verify-doc-index proves the index against the committed corpus "
                    f"and requires Git: {git_gate['git_reason']}",
                    where="verify-doc-index",
                    code=2,
                )
            selected, symlinked_files = _ingest_apply_excludes_sort_dedupe(
                _ingest_default_selection(repo_root), repo_root
            )
            symlinked_managed_paths = sorted(
                set(symlinked_files) | set(_ingest_symlinked_managed_dirs(repo_root))
            )
            ignored_keys = set(git_gate["ignored_managed_paths"])
            if ignored_keys:
                selected = [
                    path
                    for path in selected
                    if _ingest_source_key(path, repo_root, None) not in ignored_keys
                ]
        expected_paths = [
            _ingest_source_key(path, repo_root, external_root) for path in selected
        ]
        expected_source_hashes = {
            _ingest_source_key(path, repo_root, external_root): _ingest_file_hash(path)
            for path in selected
        }
    except ValueError as exc:
        die(str(exc), where="verify-doc-index", code=2)

    conn = connect(db_path, need_vec=True)
    try:
        result = _verify_doc_index(
            conn,
            expected_paths,
            expected_source_hashes=expected_source_hashes,
            external_root=external_root,
            repo_root=repo_root if external_root is None else None,
            dirty_managed_paths=(
                git_gate["dirty_managed_paths"] if git_gate is not None else None
            ),
        )
        recorded_external_revision = (
            _read_external_archive_revision(conn, external_root)
            if external_root is not None
            else None
        )
    finally:
        conn.close()
    external_revision_matches = (
        recorded_external_revision == external_revision
        if external_root is not None
        else None
    )
    if external_root is not None and not external_revision_matches:
        result["ok"] = False
    result.update(
        {
            "db": str(db_path),
            "external_root": str(external_root) if external_root is not None else None,
            "external_revision": external_revision,
            "recorded_external_revision": recorded_external_revision,
            "external_revision_matches": external_revision_matches,
            "ignored_managed_paths": (
                git_gate["ignored_managed_paths"] if git_gate is not None else []
            ),
            "symlinked_managed_paths": symlinked_managed_paths,
        }
    )
    json.dump(result, sys.stdout, ensure_ascii=False)
    sys.stdout.write("\n")
    if not result["ok"]:
        raise SystemExit(1)


# ---------------------------------------------------------------------------
# Argparse wiring


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="memgraph", description=__doc__)
    sub = ap.add_subparsers(dest="command", required=True)

    # session-context
    sc = sub.add_parser("session-context", help="Print session startup context")
    sc.add_argument("--format", choices=["text", "json"], default="text",
                    help=f"text: digest up to {SLICE_MAX_CHARS} characters (default); json: complete dump")
    sc.add_argument("--only", metavar="BLOCK,BLOCK",
                    help="print only these blocks of the json dump")
    sc.set_defaults(func=cmd_session_context)

    # directives
    dr = sub.add_parser(
        "directives",
        help="Print paginated full-text standing policies and rules (pure SQL, read-only)",
    )
    dr.add_argument("--page", type=int, default=1, help="1-indexed page number (default 1)")
    dr.add_argument(
        "--byte-limit",
        type=int,
        default=DIRECTIVES_DEFAULT_BYTE_LIMIT,
        help=(
            f"strict UTF-8 byte ceiling per rendered text page "
            f"(default {DIRECTIVES_DEFAULT_BYTE_LIMIT}, minimum {DIRECTIVES_MIN_BYTE_LIMIT})"
        ),
    )
    dr.add_argument(
        "--format",
        choices=["text", "json"],
        default="text",
        help="text (default) or json",
    )
    dr.set_defaults(func=cmd_directives)

    # recall
    rc = sub.add_parser("recall", help="Hybrid FTS+vector recall")
    rc.add_argument("query")
    rc.add_argument("--k", type=int, default=DEFAULT_TOP_K,
                    help=(
                        f"cap on result count (default {DEFAULT_TOP_K}); "
                        f"clamped to {MAX_SQLITE_VEC_K} (sqlite-vec limit)"
                    ))
    rc.add_argument("--type", default=None, help="comma-separated object_type filter")
    rc.add_argument(
        "--include-invalidated",
        action="store_true",
        help="include replaced, retired and expired records",
    )
    rc.add_argument(
        "--archived",
        action="store_true",
        help="word search (no API call) over the records that prune moved out of the index",
    )
    rc.set_defaults(func=cmd_recall)

    # next-wf / next-run
    nw = sub.add_parser("next-wf", help="Next workflow_task sequence + WF-id")
    nw.set_defaults(func=cmd_next_wf)
    nr = sub.add_parser("next-run", help="Next run sequence + run-id")
    nr.set_defaults(func=cmd_next_run)

    # policy / entity / timeline
    pol = sub.add_parser("policy", help="Lookup policy by name fragment")
    pol.add_argument("fragment")
    pol.set_defaults(func=cmd_policy)

    en = sub.add_parser("entity", help="Lookup entity by canonical_name or alias")
    en.add_argument("name")
    en.set_defaults(func=cmd_entity)

    tl = sub.add_parser("timeline", help="Orchestration timeline filtered by run or WF")
    tl.add_argument("--run")
    tl.add_argument("--wf")
    tl.set_defaults(func=cmd_timeline)

    sh = sub.add_parser("show", help="Print the full text of one object, each text once: its typed row, its index entry (summary and body only where they say more than the row), primary evidence chunk, and every relation (incoming + outgoing).")
    sh.add_argument("object_id", help="objects.id of the target")
    sh.set_defaults(func=cmd_show)

    rv = sub.add_parser(
        "refresh-views",
        help=(
            "Re-render generated_views from their source_query and re-materialize "
            "(idempotent: unchanged rows report refreshed=0)."
        ),
    )
    rv.add_argument("--all", action="store_true", help="refresh every generated_view")
    rv.add_argument(
        "--view",
        action="append",
        help="refresh a specific view by name (repeatable)",
    )
    rv.add_argument("--dry-run", action="store_true")
    rv.set_defaults(func=cmd_refresh_views)

    # write-decision
    wd = sub.add_parser("write-decision", help="Insert an agent/megaorchestrator decision")
    wd.add_argument("--title", required=True)
    wd.add_argument("--summary", required=True)
    wd.add_argument("--decision", required=True)
    wd.add_argument("--rationale", default="")
    wd.add_argument("--consequences", default="")
    wd.add_argument("--tags", default="")
    wd.add_argument("--status", default="active")
    wd.add_argument("--valid-from", type=int, default=None)
    wd.add_argument("--valid-until", type=int, default=None)
    wd.add_argument("--evidence-chunk", type=int, default=None)
    wd.add_argument("--relates-to", action="append")
    wd.add_argument("--relation", default="relates_to")
    wd.add_argument("--actor", default="agent", choices=["agent", "megaorchestrator"])
    wd.add_argument("--source-session", default="")
    wd.add_argument("--source-ref", default="")
    wd.add_argument("--scope", default="")
    wd.add_argument("--order-id", type=int, default=None, help="Operational order object_id this decision serves")
    wd.add_argument("--durable", action="store_true", help="Mark as lasting architectural/technical decision")
    wd.add_argument("--dry-run", action="store_true")
    wd.set_defaults(func=cmd_write_decision)

    # write-claim
    wc = sub.add_parser("write-claim", help="Insert a claim (gotcha/fact/etc.)")
    wc.add_argument("--type", required=True)
    wc.add_argument("--statement", required=True)
    wc.add_argument("--entity", default=None)
    wc.add_argument("--confidence", type=float, default=0.8)
    wc.add_argument("--status", default="active")
    wc.add_argument("--valid-from", type=int, default=None)
    wc.add_argument("--valid-until", type=int, default=None)
    wc.add_argument("--evidence-chunk", type=int, default=None)
    wc.add_argument("--relates-to", action="append")
    wc.add_argument("--relation", default="about")
    wc.add_argument("--actor", default=None, choices=["owner", "megaorchestrator", "agent"])
    wc.add_argument("--source-session", default="")
    wc.add_argument("--source-ref", default="")
    wc.add_argument("--verbatim", default="")
    wc.add_argument("--scope", default="")
    wc.add_argument("--permanence-reason", default="")
    wc.add_argument("--delivered-by", default="")
    wc.add_argument("--origin-db", default="")
    wc.add_argument("--origin-id", default=None)
    wc.add_argument("--verify-origin", action="store_true")
    wc.add_argument("--verify-session-log", default="")
    wc.add_argument("--allow-legacy-claim", action="store_true")
    wc.add_argument("--utterance-id", type=int, default=None)
    wc.add_argument("--approval-id", type=int, default=None)
    wc.add_argument("--approval-token", default="")
    wc.add_argument("--dry-run", action="store_true")
    wc.set_defaults(func=cmd_write_claim)

    # write-entity / alias-entity
    we = sub.add_parser("write-entity", help="Insert a new entity")
    we.add_argument("--type", required=True)
    we.add_argument("--name", required=True, help="canonical_name")
    we.add_argument("--display", default=None)
    we.add_argument("--aliases", default="[]", help="JSON array")
    we.add_argument("--summary", default="")
    we.add_argument("--dry-run", action="store_true")
    we.set_defaults(func=cmd_write_entity)

    ae = sub.add_parser("alias-entity", help="Add aliases to an existing entity")
    ae.add_argument("--canonical", required=True)
    ae.add_argument("--add", required=True, help="JSON array of new aliases")
    ae.set_defaults(func=cmd_alias_entity)

    # open-wf / wf-status
    ow = sub.add_parser("open-wf", help="Open a new workflow_task")
    ow.add_argument("--title", required=True)
    ow.add_argument("--agent", required=True)
    ow.add_argument("--run", required=True, help="run_id or sequence_no")
    ow.add_argument("--packet", default="")
    ow.add_argument("--owned-files", default="[]", help="JSON array")
    ow.add_argument("--forbidden", default="[]", help="JSON array")
    ow.add_argument("--acceptance", default="")
    ow.add_argument("--validation", default="")
    ow.add_argument("--status", default="planned")
    ow.add_argument("--sha", default=None)
    ow.add_argument("--dry-run", action="store_true")
    ow.set_defaults(func=cmd_open_wf)

    ws = sub.add_parser("wf-status", help="Update workflow_task.status + emit event")
    ws.add_argument("--wf", required=True)
    ws.add_argument("--status", required=True)
    ws.add_argument("--sha", default=None)
    ws.add_argument("--note", default="")
    ws.add_argument("--next-action", default="")
    ws.set_defaults(func=cmd_wf_status)

    # open-run / close-run
    orun = sub.add_parser("open-run", help="Open a new run")
    orun.add_argument("--title", default="")
    orun.add_argument("--tranche", default=None)
    orun.add_argument("--boundary", default="")
    orun.add_argument("--dry-run", action="store_true")
    orun.set_defaults(func=cmd_open_run)

    cr = sub.add_parser("close-run", help="Close a run")
    cr.add_argument("--run", required=True)
    cr.add_argument("--status", required=True,
                    choices=["closed_accepted", "closed_rejected", "stopped", "paused"])
    cr.add_argument("--sha", default=None)
    cr.add_argument("--note", default="")
    cr.set_defaults(func=cmd_close_run)

    ut = sub.add_parser("update-tranche",
                        help="Patch tranche scope/milestone/phase/deferred_to_next + re-materialize")
    ut.add_argument("--tranche", required=True)
    ut.add_argument("--milestone", default=None)
    ut.add_argument("--phase", default=None)
    ut.add_argument("--scope", default=None)
    ut.add_argument("--deferred-to-next", default=None)
    ut.add_argument("--dry-run", action="store_true")
    ut.set_defaults(func=cmd_update_tranche)

    ot = sub.add_parser("open-tranche",
                        help="Open a new tranche + emit tranche_open event")
    ot.add_argument("--tranche", required=True, help="Unique tranche_name")
    ot.add_argument("--milestone", default="")
    ot.add_argument("--phase", default="")
    ot.add_argument("--scope", default="", help="Free-form scope/intent body")
    ot.add_argument("--deferred-to-next", default="")
    ot.add_argument("--dry-run", action="store_true")
    ot.set_defaults(func=cmd_open_tranche)

    ct = sub.add_parser("close-tranche",
                        help="Close a tranche + emit tranche_closed event")
    ct.add_argument("--tranche", required=True,
                    help="Exact tranche_name (UNIQUE)")
    ct.add_argument("--status", default="accepted",
                    choices=["closed", "accepted", "stopped"])
    ct.add_argument("--sha", default=None,
                    help="Previous pushed SHA at close time (optional)")
    ct.add_argument("--details", default="",
                    help="Explicit details body; falls back to last run_accept.details when empty")
    ct.add_argument("--next-action", default="")
    ct.add_argument("--force", action="store_true",
                    help="Rewrite even if tranche is already in a terminal status")
    ct.add_argument("--dry-run", action="store_true")
    ct.set_defaults(func=cmd_close_tranche)

    curt = sub.add_parser("current-tranches",
                          help="Non-terminal tranches (same query as session-context block)")
    curt.add_argument("--format", default="text", choices=["text", "json"])
    curt.set_defaults(func=cmd_current_tranches)

    # write-review / write-policy / write-relation
    wr = sub.add_parser("write-review", help="Insert a review_gate")
    wr.add_argument("--wf", required=True)
    wr.add_argument("--type", required=True,
                    choices=["claude_reviewer", "codex_code_review", "codex_logic_review",
                             "lead_review", "regression_gate", "application_logic_review"])
    wr.add_argument("--verdict", required=True,
                    choices=["pending", "pass", "fail", "findings", "accepted", "rejected"])
    wr.add_argument("--findings", type=int, default=0)
    wr.add_argument("--summary", default="")
    wr.add_argument("--reviewer", default="")
    wr.set_defaults(func=cmd_write_review)

    wp = sub.add_parser("write-policy", help="Insert a standing owner policy (requires explicit --actor owner and --permanence-reason)")
    wp.add_argument("--name", required=True)
    wp.add_argument("--scope", required=True,
                    choices=["repo", "orchestration", "execution", "review", "memory", "git", "other"])
    wp.add_argument("--status", default="active",
                    choices=["active", "locked", "retired", "superseded"])
    wp.add_argument("--effective-from", type=parse_effective_from, default=None,
                    help="Unix epoch seconds or YYYY-MM-DD (UTC midnight)")
    wp.add_argument("--source-file", required=True)
    wp.add_argument("--text", required=True)
    wp.add_argument("--retires", type=int, default=None, metavar="OBJECT_ID",
                    help="the policy that this one replaces: its object_id, as `policy` prints it")
    wp.add_argument("--retirement-reason", default="")
    wp.add_argument("--actor", default=None, choices=["owner", "megaorchestrator", "agent"])
    wp.add_argument("--source-session", default="")
    wp.add_argument("--source-ref", default="")
    wp.add_argument("--verbatim", default="")
    wp.add_argument("--permanence-reason", default="")
    wp.add_argument("--delivered-by", default="")
    wp.add_argument("--origin-db", default="")
    wp.add_argument("--origin-id", default=None)
    wp.add_argument("--verify-origin", action="store_true")
    wp.add_argument("--verify-session-log", default="")
    wp.add_argument("--allow-legacy-claim", action="store_true")
    wp.add_argument("--utterance-id", type=int, default=None)
    wp.add_argument("--approval-id", type=int, default=None)
    wp.add_argument("--approval-token", default="")
    wp.add_argument("--auth-id", default=None)
    wp.add_argument("--auth-verbatim", default="")
    wp.add_argument("--no-embed", action="store_true")
    wp.add_argument("--dry-run", action="store_true")
    wp.set_defaults(func=cmd_write_policy)

    wrel = sub.add_parser("write-relation", help="Insert a typed edge into relations")
    wrel.add_argument("--source", required=True)
    wrel.add_argument("--target", required=True)
    wrel.add_argument("--relation", required=True, choices=RELATION_TYPES)
    wrel.add_argument("--evidence-chunk", type=int, default=None)
    wrel.add_argument("--confidence", type=float, default=1.0)
    wrel.add_argument("--actor", default="agent", choices=["owner", "megaorchestrator", "agent"])
    wrel.add_argument("--reason", default="")
    wrel.add_argument("--approval-id", type=int, default=None)
    wrel.add_argument("--approval-token", default="")
    wrel.add_argument("--auth-id", default=None)
    wrel.add_argument("--auth-verbatim", default="")
    wrel.add_argument("--origin-db", default="")
    wrel.add_argument("--origin-id", default=None)
    wrel.add_argument("--verify-origin", action="store_true")
    wrel.add_argument("--verify-session-log", default="")
    wrel.set_defaults(func=cmd_write_relation)

    rrel = sub.add_parser("retract-relation", help="Retract one typed edge (status=retracted, never deleted)")
    rrel.add_argument("--source", required=True)
    rrel.add_argument("--target", required=True)
    rrel.add_argument("--relation", required=True, choices=RELATION_TYPES)
    rrel.add_argument("--actor", default="agent", choices=["owner", "megaorchestrator", "agent"])
    rrel.add_argument("--reason", default="")
    rrel.add_argument("--approval-id", type=int, default=None)
    rrel.add_argument("--approval-token", default="")
    rrel.add_argument("--auth-id", default=None)
    rrel.add_argument("--auth-verbatim", default="")
    rrel.add_argument("--origin-db", default="")
    rrel.add_argument("--origin-id", default=None)
    rrel.add_argument("--verify-origin", action="store_true")
    rrel.add_argument("--verify-session-log", default="")
    rrel.set_defaults(func=cmd_retract_relation)

    # migrate
    mg = sub.add_parser(
        "migrate",
        help="Explicit, idempotent additive migration creating governance tables/columns without overwriting existing backups",
    )
    mg.add_argument("--dry-run", action="store_true")
    mg.add_argument("--backup", default=None, metavar="FILE_OR_DIR",
                    help="Backup destination file (must not exist) or directory outside any git repository")
    mg.set_defaults(func=cmd_migrate)

    # verify-holds-audit (M1)
    vha = sub.add_parser(
        "verify-holds-audit",
        help="Scan unpromoted legacy stops across claims/decisions/tasks and mark holds_audit_status='verified' after migration",
    )
    vha.add_argument("--note", default="")
    vha.add_argument("--confirm-no-missing-holds", action="store_true")
    vha.add_argument("--dry-run", action="store_true")
    vha.set_defaults(func=cmd_verify_holds_audit)

    # verify-origin / verify-session-log
    vo = sub.add_parser(
        "verify-origin",
        help="Verify a stored record (object_id, hold:N, approval:N, or utterance:N) against its origin DB",
    )
    vo.add_argument("--id", required=True)
    vo.add_argument("--allow-legacy-claim", action="store_true")
    vo.set_defaults(func=cmd_verify_origin)

    vsl = sub.add_parser(
        "verify-session-log",
        help="Verify a stored record (approval:N, hold:N, utterance:N, or object_id) against a trusted owner session JSONL transcript",
    )
    vsl.add_argument("--id", required=True)
    vsl.add_argument("--session-log", required=True)
    vsl.set_defaults(func=cmd_verify_session_log)

    # record-utterance
    ru = sub.add_parser(
        "record-utterance",
        help="Store an intact original owner message (pure SQL, offline) for mixed-order attribution",
    )
    ru.add_argument("--actor", default=None, choices=["owner", "megaorchestrator", "agent"])
    ru.add_argument("--verbatim", required=True)
    ru.add_argument("--source-ref", required=True)
    ru.add_argument("--source-session", default="")
    ru.add_argument("--delivered-by", default="")
    ru.add_argument("--origin-db", default="")
    ru.add_argument("--origin-id", default=None)
    ru.add_argument("--verify-origin", action="store_true")
    ru.add_argument("--verify-session-log", default="")
    ru.add_argument("--allow-legacy-claim", action="store_true")
    ru.add_argument("--dry-run", action="store_true")
    ru.set_defaults(func=cmd_record_utterance)

    # reclassify-record
    rr = sub.add_parser(
        "reclassify-record",
        help="Controlled reclassification of a misclassified policy or claim(rule) into an operational order (requires verifiable owner auth)",
    )
    rr.add_argument("--id", type=int, required=True)
    rr.add_argument("--to", default="operational_order", choices=["operational_order"])
    rr.add_argument("--reason", required=True)
    rr.add_argument("--actor", default="agent", choices=["owner", "megaorchestrator", "agent"])
    rr.add_argument("--approval-id", type=int, default=None)
    rr.add_argument("--approval-token", default="")
    rr.add_argument("--auth-id", default=None)
    rr.add_argument("--auth-verbatim", default="")
    rr.add_argument("--origin-db", default="")
    rr.add_argument("--origin-id", default=None)
    rr.add_argument("--verify-origin", action="store_true")
    rr.add_argument("--verify-session-log", default="")
    rr.add_argument("--close-status", default=None, choices=["done", "cancelled"])
    rr.add_argument("--outcome", default="")
    rr.add_argument("--no-embed", action="store_true")
    rr.add_argument("--dry-run", action="store_true")
    rr.set_defaults(func=cmd_reclassify_record)

    # open-order / order-status / close-order
    oo = sub.add_parser("open-order", help="Open an operational order in tasks (never pollutes directives)")
    oo.add_argument("--title", default="")
    oo.add_argument("--verbatim", default="")
    oo.add_argument("--summary", default="")
    oo.add_argument("--priority", default="normal", choices=["low", "normal", "high", "critical"])
    oo.add_argument("--kind", default="operational_order",
                    choices=["operational_order", "follow_up", "maintenance", "other"])
    oo.add_argument("--executor", default="")
    oo.add_argument("--scope", default="")
    oo.add_argument("--expected-outcome", default="")
    oo.add_argument("--items-total", type=int, default=None)
    oo.add_argument("--due-at", type=parse_effective_from, default=None)
    oo.add_argument("--wf", action="append", default=[], help="Link to WF-N (repeatable, M:N)")
    oo.add_argument("--actor", default="agent", choices=["owner", "megaorchestrator", "agent"])
    oo.add_argument("--source-session", default="")
    oo.add_argument("--source-ref", default="")
    oo.add_argument("--delivered-by", default="")
    oo.add_argument("--origin-db", default="")
    oo.add_argument("--origin-id", default=None)
    oo.add_argument("--verify-origin", action="store_true")
    oo.add_argument("--verify-session-log", default="")
    oo.add_argument("--allow-legacy-claim", action="store_true")
    oo.add_argument("--utterance-id", type=int, default=None)
    oo.add_argument("--no-embed", action="store_true", help="Write FTS index only without OpenAI API call")
    oo.add_argument("--dry-run", action="store_true")
    oo.set_defaults(func=cmd_open_order)

    ost = sub.add_parser("order-status", help="List operational orders or update progress/partial counts")
    ost.add_argument("--id", type=int, default=None)
    ost.add_argument("--all", action="store_true", help="Include done/cancelled/archived orders")
    ost.add_argument("--status", default=None, choices=["open", "in_progress", "blocked"])
    ost.add_argument("--items-done", type=int, default=None)
    ost.add_argument("--items-obsolete", type=int, default=None)
    ost.add_argument("--items-cancelled", type=int, default=None)
    ost.add_argument("--done-items", default=None, help="JSON array of completed item ids/objects")
    ost.add_argument("--obsolete-items", default=None, help="JSON array of {id, reason} for objectively closed items")
    ost.add_argument("--cancelled-items", default=None, help="JSON array of {id, reason} for cancelled items")
    ost.add_argument("--obsolete-reason", default=None)
    ost.add_argument("--cancelled-reason", default=None)
    ost.add_argument("--items-total", type=int, default=None)
    ost.add_argument("--outcome", default=None)
    ost.add_argument("--executor", default=None)
    ost.add_argument("--actor", default="agent", choices=["owner", "megaorchestrator", "agent"])
    ost.add_argument("--approval-id", type=int, default=None)
    ost.add_argument("--approval-token", default="")
    ost.add_argument("--auth-id", default=None)
    ost.add_argument("--auth-verbatim", default="")
    ost.add_argument("--origin-db", default="")
    ost.add_argument("--origin-id", default=None)
    ost.add_argument("--verify-origin", action="store_true")
    ost.add_argument("--verify-session-log", default="")
    ost.add_argument("--link-wf", action="append", default=[])
    ost.add_argument("--unlink-wf", action="append", default=[])
    ost.add_argument("--no-embed", action="store_true")
    ost.set_defaults(func=cmd_order_status)

    co = sub.add_parser("close-order", help="Confirm completion/cancellation of an operational order, drop search projections, and archive temp linked decisions")
    co.add_argument("--id", type=int, required=True)
    co.add_argument("--status", default="done", choices=["done", "cancelled"])
    co.add_argument("--outcome", required=True)
    co.add_argument("--items-done", type=int, default=None)
    co.add_argument("--items-obsolete", type=int, default=None)
    co.add_argument("--items-cancelled", type=int, default=None)
    co.add_argument("--done-items", default=None)
    co.add_argument("--obsolete-items", default=None)
    co.add_argument("--cancelled-items", default=None)
    co.add_argument("--obsolete-reason", default=None)
    co.add_argument("--cancelled-reason", default=None)
    co.add_argument("--closed-by", default="agent")
    co.add_argument("--actor", default="agent", choices=["owner", "megaorchestrator", "agent"])
    co.add_argument("--approval-id", type=int, default=None)
    co.add_argument("--approval-token", default="")
    co.add_argument("--auth-id", default=None)
    co.add_argument("--auth-verbatim", default="")
    co.add_argument("--origin-db", default="")
    co.add_argument("--origin-id", default=None)
    co.add_argument("--verify-origin", action="store_true")
    co.add_argument("--verify-session-log", default="")
    co.set_defaults(func=cmd_close_order)

    # set-hold / promote-legacy-hold / check-hold / list-holds / lift-hold
    shd = sub.add_parser("set-hold", help="Record a local offline temporary hold/stop (no API call)")
    shd.add_argument("--reason", required=True)
    shd.add_argument("--verbatim", required=True)
    shd.add_argument("--project", default="")
    shd.add_argument("--operations", default="all", help="Comma-separated operations from allowlist or 'all'")
    shd.add_argument("--release-condition", default="explicit_owner_release")
    shd.add_argument("--valid-until", type=parse_effective_from, default=None)
    shd.add_argument("--actor", default="megaorchestrator", choices=["owner", "megaorchestrator"])
    shd.add_argument("--source-ref", default="")
    shd.add_argument("--origin-db", default="")
    shd.add_argument("--origin-id", default=None)
    shd.add_argument("--verify-origin", action="store_true")
    shd.add_argument("--verify-session-log", default="")
    shd.add_argument("--allow-legacy-claim", action="store_true")
    shd.add_argument("--source-object-id", type=int, default=None)
    shd.add_argument("--utterance-id", type=int, default=None)
    shd.add_argument("--dry-run", action="store_true")
    shd.set_defaults(func=cmd_set_hold)

    plh = sub.add_parser(
        "promote-legacy-hold",
        help="Explicitly promote a pre-governance owner stop (claim, decision, or task, e.g. #427, #603, #6823) into holds",
    )
    plh.add_argument("--source-id", type=int, default=None, help="object_id of legacy claim, decision, or task")
    plh.add_argument("--claim-id", type=int, default=None, help="legacy alias for --source-id")
    plh.add_argument("--reason", required=True)
    plh.add_argument("--verbatim", required=True)
    plh.add_argument("--project", default="")
    plh.add_argument("--operations", default="all")
    plh.add_argument("--release-condition", default="explicit_owner_release")
    plh.add_argument("--valid-until", type=parse_effective_from, default=None)
    plh.add_argument("--source-ref", default="")
    plh.add_argument("--origin-db", default="")
    plh.add_argument("--origin-id", default=None)
    plh.add_argument("--verify-origin", action="store_true")
    plh.add_argument("--allow-legacy-claim", action="store_true")
    plh.add_argument("--dry-run", action="store_true")
    plh.set_defaults(func=cmd_promote_legacy_hold)

    chd = sub.add_parser("check-hold", help="Fail-closed local offline check for active holds (exit 10 when blocked, pending audit, or unmigrated)")
    chd.add_argument("--operation", default="all")
    chd.add_argument("--project", default="")
    chd.add_argument("--all-projects", action="store_true")
    chd.add_argument("--no-exit-code", action="store_true", help="Exit 0 even when blocked (report in JSON only)")
    chd.set_defaults(func=cmd_check_hold)

    lhd = sub.add_parser("list-holds", help="List active (or all) holds")
    lhd.add_argument("--all", action="store_true")
    lhd.set_defaults(func=cmd_list_holds)

    lfh = sub.add_parser("lift-hold", help="Lift an active hold fully or partially (owner holds require explicit --actor owner and verified strictly newer release)")
    lfh.add_argument("--id", type=int, required=True)
    lfh.add_argument("--reason", required=True)
    lfh.add_argument("--verbatim", required=True)
    lfh.add_argument("--operations", default="", help="Optional comma-separated subset of operations for partial lift")
    lfh.add_argument("--actor", default="agent", choices=["owner", "megaorchestrator", "agent"])
    lfh.add_argument("--source-ref", default="")
    lfh.add_argument("--approval-id", type=int, default=None)
    lfh.add_argument("--approval-token", default="")
    lfh.add_argument("--release-record-id", default=None)
    lfh.add_argument("--auth-id", default=None)
    lfh.add_argument("--origin-db", default="")
    lfh.add_argument("--origin-id", default=None)
    lfh.add_argument("--verify-origin", action="store_true")
    lfh.add_argument("--verify-session-log", default="")
    lfh.add_argument("--dry-run", action="store_true")
    lfh.set_defaults(func=cmd_lift_hold)

    # create-approval / reserve-approval / resolve-approval / list-approvals
    ca = sub.add_parser("create-approval", help="Register a one-off owner approval (offline SQL, explicit --actor owner)")
    ca.add_argument("--actor", default=None, choices=["owner", "megaorchestrator", "agent"])
    ca.add_argument("--action", required=True)
    ca.add_argument("--operation", default="")
    ca.add_argument("--question", required=True)
    ca.add_argument("--answer", required=True)
    ca.add_argument("--project", default="")
    ca.add_argument("--params", default="{}", help="JSON object of essential parameters")
    ca.add_argument("--max-amount", type=float, default=None)
    ca.add_argument("--currency", default="")
    ca.add_argument("--valid-until", type=parse_effective_from, default=None)
    ca.add_argument("--source-ref", default="")
    ca.add_argument("--consent-slot", default="", help="Optional disambiguator for multiple distinct consents in one utterance")
    ca.add_argument("--origin-db", default="")
    ca.add_argument("--origin-id", default=None)
    ca.add_argument("--verify-origin", action="store_true")
    ca.add_argument("--verify-session-log", default="")
    ca.add_argument("--allow-legacy-claim", action="store_true")
    ca.add_argument("--source-object-id", type=int, default=None)
    ca.add_argument("--utterance-id", type=int, default=None)
    ca.add_argument("--dry-run", action="store_true")
    ca.set_defaults(func=cmd_create_approval)

    ra = sub.add_parser("reserve-approval", help="Atomically reserve an available verified approval with project, operation, and params checks")
    ra.add_argument("--id", type=int, required=True)
    ra.add_argument("--by", required=True, help="Session or agent identifier claiming this approval")
    ra.add_argument("--project", default="")
    ra.add_argument("--action", default="")
    ra.add_argument("--operation", default="")
    ra.add_argument("--amount", type=float, default=None)
    ra.add_argument("--currency", default="")
    ra.add_argument("--params", default=None, help="JSON object of essential parameters (required when approval defines params)")
    ra.set_defaults(func=cmd_reserve_approval)

    rsa = sub.add_parser("resolve-approval", help="Resolve a reserved approval as consumed, unknown, or cancelled")
    rsa.add_argument("--id", type=int, required=True)
    rsa.add_argument("--token", required=True)
    rsa.add_argument("--status", required=True, choices=["consumed", "unknown", "cancelled"])
    rsa.add_argument("--note", required=True)
    rsa.set_defaults(func=cmd_resolve_approval)

    rca = sub.add_parser("reconcile-approval", help="Reconcile a resolved approval whose upstream center was unreachable")
    rca.add_argument("--id", type=int, required=True)
    rca.set_defaults(func=cmd_reconcile_approval)

    la = sub.add_parser("list-approvals", help="List active (or all) one-off approvals")
    la.add_argument("--all", action="store_true")
    la.set_defaults(func=cmd_list_approvals)

    # record-order (unified owner-utterance router)
    ro = sub.add_parser(
        "record-order",
        help="Unified owner-utterance registration enforcing separation of standing rules, operational orders, holds, approvals, and mixed messages",
    )
    ro.add_argument("--actor", default=None, choices=["owner", "megaorchestrator", "agent"])
    ro.add_argument("--category", required=True,
                    choices=["standing_rule", "operational_order", "temporary_hold", "one_off_approval", "mixed"])
    ro.add_argument("--title", default="")
    ro.add_argument("--name", default="")
    ro.add_argument("--verbatim", default="")
    ro.add_argument("--summary", default="")
    ro.add_argument("--scope", default="")
    ro.add_argument("--permanence-reason", default="")
    ro.add_argument("--source-file", default="")
    ro.add_argument("--effective-from", type=parse_effective_from, default=None)
    ro.add_argument("--retires", type=int, default=None)
    ro.add_argument("--retirement-reason", default="")
    ro.add_argument("--priority", default="normal", choices=["low", "normal", "high", "critical"])
    ro.add_argument("--executor", default="")
    ro.add_argument("--expected-outcome", default="")
    ro.add_argument("--items-total", type=int, default=None)
    ro.add_argument("--due-at", type=parse_effective_from, default=None)
    ro.add_argument("--wf", action="append", default=[])
    ro.add_argument("--reason", default="")
    ro.add_argument("--project", default="")
    ro.add_argument("--operations", default="all")
    ro.add_argument("--operation", default="")
    ro.add_argument("--release-condition", default="explicit_owner_release")
    ro.add_argument("--valid-until", type=parse_effective_from, default=None)
    ro.add_argument("--action", default="")
    ro.add_argument("--question", default="")
    ro.add_argument("--answer", default="")
    ro.add_argument("--params", default="{}")
    ro.add_argument("--max-amount", type=float, default=None)
    ro.add_argument("--currency", default="")
    ro.add_argument("--consent-slot", default="")
    ro.add_argument("--source-session", default="")
    ro.add_argument("--source-ref", default="")
    ro.add_argument("--delivered-by", default="")
    ro.add_argument("--origin-db", default="")
    ro.add_argument("--origin-id", default=None)
    ro.add_argument("--verify-origin", action="store_true")
    ro.add_argument("--verify-session-log", default="")
    ro.add_argument("--allow-legacy-claim", action="store_true")
    ro.add_argument("--source-object-id", type=int, default=None)
    ro.add_argument("--utterance-id", type=int, default=None)
    ro.add_argument("--parts-json", default="[]", help="JSON array of extracted parts for --category mixed")
    ro.add_argument("--no-embed", action="store_true")
    ro.add_argument("--dry-run", action="store_true")
    ro.set_defaults(func=cmd_record_order)

    pr = sub.add_parser(
        "prune",
        help="Move records past their term out of the search index after reading them (rows are kept)",
    )
    pr.set_defaults(func=cmd_prune)
    pr = pr.add_mutually_exclusive_group()
    pr.add_argument("--keep-knowledge", choices=["on", "off"],
                    help="on (default): of the aged facts and observations only step logs are due;"
                         " off: all of them are; stored in this DB")
    pr.add_argument("--list", metavar="FILE",
                    help="write every record that is due, one full record per line, to a new FILE outside any repository")
    pr.add_argument("--apply", metavar="FILE", nargs="?", const="",
                    help="archive the records left in FILE after reading; lines starting with 'keep' never leave by age")
    pr.add_argument("--pairs", type=int, nargs="?", const=20, default=0, metavar="N",
                    help="list the N closest pairs of live decisions/rules to check for replaced ones")
    pr.add_argument("--restore", type=int, nargs="+", metavar="ID",
                    help="return claims, events and reviews that left search to it for good (age no longer takes them)")

    idoc = sub.add_parser(
        "ingest-docs",
        help=(
            "Chunk + incrementally sync committed markdown docs into "
            "sources/chunks/index_docs/memory_vec (requires Git and a clean "
            "managed corpus; --dry-run previews without either)"
        ),
    )
    idoc.add_argument(
        "--paths",
        nargs="+",
        default=None,
        help=(
            "Explicit managed files and/or directories to ingest (directories "
            "expand to their managed **/*.md); narrows the default selection, "
            "never widens it — entries outside the managed corpus or crossing "
            "a symlink are an error"
        ),
    )
    idoc.add_argument(
        "--external-root",
        default=None,
        help=(
            "Explicit owner-approved external git archive; ingests exactly its tracked Markdown "
            "files as low-authority source chunks into this repo's one memory DB"
        ),
    )
    idoc.add_argument("--dry-run", action="store_true", help="Print the plan and exit without writing")
    idoc.add_argument("--no-prune", action="store_true", help="Skip all pruning: sources that left the corpus or whose file is missing on disk stay indexed")
    idoc.set_defaults(func=cmd_ingest_docs)

    vdoc = sub.add_parser(
        "verify-doc-index",
        help=(
            "Verify document source/chunk/FTS/vector/embedding coverage against "
            "the committed corpus (requires Git; an empty corpus verifies ok "
            "with corpus_empty=true)"
        ),
    )
    vdoc.add_argument(
        "--external-root",
        default=None,
        help="Verify exactly the tracked Markdown files of this explicit external git archive",
    )
    vdoc.set_defaults(func=cmd_verify_doc_index)

    return ap


def main() -> None:
    ap = build_parser()
    args = ap.parse_args()
    args.func(args)


if __name__ == "__main__":
    try:
        main()
    except sqlite3.IntegrityError as e:
        die(f"integrity error: {e}", where="sqlite")
    except sqlite3.OperationalError as e:
        die(f"operational error: {e}", where="sqlite")
    except KeyboardInterrupt:
        die("interrupted", where="signal", code=130)
