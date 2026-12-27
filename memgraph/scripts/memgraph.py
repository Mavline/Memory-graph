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
import hashlib
import json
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

GOVERNANCE_SCHEMA_VERSION = "1"
GOVERNANCE_TABLES = (
    "record_provenance",
    "task_meta",
    "task_workflow_links",
    "holds",
    "approvals",
)
HOLD_BLOCKED_EXIT_CODE = 10
_STANDING_PROHIBITION_RE = re.compile(
    r"(?:"
    r"запрещ|никогда|всегда|впредь|не\s+трог|не\s+брат|не\s+отправля|остановит|остановка|"
    r"постоянн|без\s+вопрос|prohibit|forbid|never\b|always\b|standing\b|stop\s+project|do\s+not\b"
    r")",
    re.I,
)
GOVERNANCE_DDL = """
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
  actor TEXT NOT NULL DEFAULT 'owner' CHECK (actor IN ('owner', 'megaorchestrator')),
  source_ref TEXT NOT NULL DEFAULT '',
  origin_db TEXT NOT NULL DEFAULT '',
  origin_id INTEGER,
  verification_level TEXT NOT NULL DEFAULT 'declared' CHECK (
    verification_level IN ('verified', 'declared', 'legacy')
  ),
  verified_at INTEGER,
  started_at INTEGER NOT NULL,
  lifted_at INTEGER,
  lifted_reason TEXT NOT NULL DEFAULT '',
  lifted_verbatim TEXT NOT NULL DEFAULT '',
  lifted_source_ref TEXT NOT NULL DEFAULT '',
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_holds_status ON holds(status, valid_until);

CREATE TABLE IF NOT EXISTS approvals (
  id INTEGER PRIMARY KEY,
  source_object_id INTEGER REFERENCES objects(id) ON DELETE SET NULL,
  project TEXT NOT NULL DEFAULT '',
  action TEXT NOT NULL,
  params_json TEXT NOT NULL DEFAULT '{}'
    CHECK (json_valid(params_json) AND json_type(params_json) = 'object'),
  question_text TEXT NOT NULL,
  owner_answer_verbatim TEXT NOT NULL,
  source_ref TEXT NOT NULL DEFAULT '',
  origin_db TEXT NOT NULL DEFAULT '',
  origin_id INTEGER,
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
  resolved_at INTEGER,
  resolution_note TEXT NOT NULL DEFAULT '',
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_approvals_status ON approvals(status, valid_until);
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


def _missing_governance_tables(conn: sqlite3.Connection) -> List[str]:
    return [t for t in GOVERNANCE_TABLES if not _has_table(conn, t)]


def _ensure_governance_tables(conn: sqlite3.Connection, where: str) -> None:
    missing = _missing_governance_tables(conn)
    if missing:
        die(
            f"governance tables missing ({', '.join(missing)}); run `memgraph migrate` first",
            where=where,
            code=2,
        )


def _delete_search_projections(conn: sqlite3.Connection, object_id: int) -> None:
    """Drop index_docs (FTS trigger syncs), memory_vec, and embedding_meta while keeping typed rows."""
    conn.execute("DELETE FROM index_docs WHERE object_id=?", (object_id,))
    conn.execute("DELETE FROM memory_vec WHERE rowid=?", (object_id,))
    conn.execute("DELETE FROM embedding_meta WHERE object_id=?", (object_id,))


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
    verification_level: str = "declared",
    verified_at: Optional[int] = None,
    ts: Optional[int] = None,
) -> None:
    if not _has_table(conn, "record_provenance"):
        return
    stamp = ts if ts is not None else now_utc()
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
            origin_db,
            origin_id,
            verification_level,
            verified_at,
            stamp,
            stamp,
        ),
    )


def _normalize_verbatim(text: str) -> str:
    return " ".join(str(text or "").split())


def _verify_origin_record(
    origin_db: str,
    origin_id: int,
    expected_verbatim: str,
    *,
    expected_actor: str = "owner",
    expected_question: str = "",
    where: str = "verify-origin",
) -> Dict[str, Any]:
    """Read-only verification of a forwarded record against its claimed origin DB."""
    if not origin_db or origin_id is None:
        die("--verify-origin requires both --origin-db and --origin-id", where=where, code=2)
    origin_path = Path(origin_db).expanduser().resolve()
    if not origin_path.is_file():
        die(f"origin verification failed: origin DB not found at {origin_path}", where=where, code=3)
    expected_norm = _normalize_verbatim(expected_verbatim)
    if not expected_norm:
        die("origin verification failed: expected verbatim text is empty", where=where, code=3)

    uri = f"file:{origin_path}?mode=ro"
    try:
        oconn = sqlite3.connect(uri, uri=True, timeout=5.0)
    except sqlite3.Error as exc:
        die(f"origin verification failed: cannot open origin DB read-only: {exc}", where=where, code=3)

    try:
        row = oconn.execute(
            "SELECT object_type FROM objects WHERE id = ?", (int(origin_id),)
        ).fetchone()
        if not row:
            die(
                f"origin verification failed: object #{origin_id} does not exist in {origin_path}",
                where=where,
                code=3,
            )
        otype = str(row[0])
        prov_actor: Optional[str] = None
        prov_verbatim = ""
        if _has_table(oconn, "record_provenance"):
            prow = oconn.execute(
                "SELECT actor, verbatim_text FROM record_provenance WHERE object_id = ?",
                (int(origin_id),),
            ).fetchone()
            if prow:
                prov_actor = str(prow[0])
                prov_verbatim = str(prow[1] or "")

        origin_texts: List[str] = []
        inferred_actor = "agent"
        if otype == "policy":
            r = oconn.execute(
                "SELECT policy_name, policy_text FROM policies WHERE object_id = ?",
                (int(origin_id),),
            ).fetchone()
            if r:
                origin_texts.extend([str(r[1] or ""), str(r[0] or "")])
            inferred_actor = "owner"
        elif otype == "claim":
            r = oconn.execute(
                "SELECT claim_type, statement FROM claims WHERE object_id = ?",
                (int(origin_id),),
            ).fetchone()
            if r:
                origin_texts.append(str(r[1] or ""))
                inferred_actor = "owner" if str(r[0]) == "rule" else "agent"
        elif otype == "task":
            r = oconn.execute(
                "SELECT title, summary FROM tasks WHERE object_id = ?",
                (int(origin_id),),
            ).fetchone()
            if r:
                origin_texts.extend([str(r[1] or ""), str(r[0] or "")])
            inferred_actor = prov_actor or "owner"
        elif otype == "decision":
            r = oconn.execute(
                "SELECT title, summary, decision_text FROM decisions WHERE object_id = ?",
                (int(origin_id),),
            ).fetchone()
            if r:
                origin_texts.extend([str(x or "") for x in r])
            inferred_actor = "agent"
        else:
            r = oconn.execute(
                "SELECT summary, body FROM index_docs WHERE object_id = ?",
                (int(origin_id),),
            ).fetchone()
            if r:
                origin_texts.extend([str(x or "") for x in r])

        if prov_verbatim:
            origin_texts.insert(0, prov_verbatim)

        origin_actor = prov_actor or inferred_actor
        if expected_actor == "owner" and (otype == "decision" or origin_actor != "owner"):
            die(
                f"origin verification failed: origin #{origin_id} in {origin_path} is "
                f"{otype} (actor={origin_actor}), not an owner record",
                where=where,
                code=3,
            )

        combined_norm = _normalize_verbatim("\n".join(t for t in origin_texts if t))
        if expected_norm not in combined_norm:
            die(
                f"origin verification failed: claimed verbatim text does not match origin "
                f"#{origin_id} ({otype}) in {origin_path}",
                where=where,
                code=3,
            )
        if expected_question:
            q_norm = _normalize_verbatim(expected_question)
            if q_norm and q_norm not in combined_norm:
                die(
                    f"origin verification failed: claimed question does not match origin "
                    f"#{origin_id} ({otype}) in {origin_path}",
                    where=where,
                    code=3,
                )

        return {
            "verified": True,
            "origin_db": str(origin_path),
            "origin_id": int(origin_id),
            "origin_type": otype,
            "origin_actor": origin_actor,
        }
    finally:
        oconn.close()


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
        default_actor = "owner"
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
    rows = conn.execute(
        """
        SELECT id, source_object_id, project, operations_json, reason, verbatim_text,
               release_condition, valid_until, status, actor, source_ref,
               origin_db, origin_id, verification_level, verified_at,
               started_at, lifted_at, lifted_reason, lifted_verbatim, lifted_source_ref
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
                "verification_level": str(r[13] or "declared"),
                "verified_at": r[14],
                "started_at": int(r[15]),
                "lifted_at": r[16],
                "lifted_reason": str(r[17] or ""),
                "lifted_verbatim": str(r[18] or ""),
                "lifted_source_ref": str(r[19] or ""),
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
    where = []
    params: List[Any] = []
    if task_object_id is not None:
        where.append("t.object_id = ?")
        params.append(int(task_object_id))
    elif not include_closed:
        where.append("t.status IN ('open', 'in_progress', 'blocked')")
    where_sql = ("WHERE " + " AND ".join(where)) if where else ""
    if has_meta:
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
                   COALESCE(m.closed_reason, ''),
                   COALESCE(m.closed_by, '')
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
                   'operational_order', '', '', '', '', NULL, 0, 0, '', ''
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
        items_remaining = (
            max(0, int(items_total) - items_done - items_obsolete)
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
            prow = conn.execute(
                "SELECT actor, source_ref, verbatim_text, delivered_by, origin_db, origin_id, verification_level "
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
                    "verification_level": str(prow[6] or "declared"),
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
                "items_remaining": items_remaining,
                "closed_reason": str(r[16]),
                "closed_by": str(r[17]),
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
    rows = conn.execute(
        """
        SELECT id, source_object_id, project, action, params_json, question_text,
               owner_answer_verbatim, source_ref, origin_db, origin_id,
               verification_level, verified_at, max_amount, currency, valid_until,
               status, reserved_by, reserved_at, resolved_at, resolution_note, created_at
        FROM approvals
        ORDER BY created_at DESC, id DESC
        """
    ).fetchall()
    out: List[Dict[str, Any]] = []
    for r in rows:
        status = str(r[15])
        valid_until = r[14]
        eff_status = (
            "expired"
            if status == "available" and valid_until is not None and int(valid_until) <= now
            else status
        )
        if not include_all and eff_status not in ("available", "reserved", "unknown"):
            continue
        out.append(
            {
                "approval_id": int(r[0]),
                "source_object_id": r[1],
                "project": str(r[2] or ""),
                "action": str(r[3]),
                "params": json.loads(r[4] or "{}"),
                "question_text": str(r[5]),
                "owner_answer_verbatim": str(r[6]),
                "source_ref": str(r[7] or ""),
                "origin_db": str(r[8] or ""),
                "origin_id": r[9],
                "verification_level": str(r[10] or "declared"),
                "verified_at": r[11],
                "max_amount": r[12],
                "currency": str(r[13] or ""),
                "valid_until": valid_until,
                "status": eff_status,
                "reserved_by": str(r[16] or ""),
                "reserved_at": r[17],
                "resolved_at": r[18],
                "resolution_note": str(r[19] or ""),
                "created_at": int(r[20]),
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
) -> None:
    if relation in ("supersedes", "invalidates") and not allow_owner_override:
        if _is_owner_authority_target(conn, target_id) and not _can_supersede_owner_target(conn, source_id):
            src_type, src_sub, src_actor = _object_authority_info(conn, source_id)
            tgt_type, tgt_sub, tgt_actor = _object_authority_info(conn, target_id)
            src_label = f"{src_type}:{src_sub}" if src_sub else src_type
            tgt_label = f"{tgt_type}:{tgt_sub}" if tgt_sub else tgt_type
            die(
                f"authority violation: #{source_id} ({src_label}, actor={src_actor}) cannot "
                f"{relation} owner-authority record #{target_id} ({tgt_label}, actor={tgt_actor}); "
                "only a newer owner policy/rule or authorized reclassify-record may replace an owner directive",
                where="authority",
                code=3,
            )
    ts = now_utc()
    conn.execute(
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
    records = collect_live_directives(conn)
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
    holds = _active_holds(conn)
    if holds:
        hold_rows = []
        for h in holds:
            ops_str = ",".join(h["operations"])
            until = f" until {day(h['valid_until'])}" if h["valid_until"] else ""
            hold_rows.append(
                f"- hold:{h['hold_id']} [{ops_str}{until}] {_clip(h['reason'], 110)} | "
                f"release: {_clip(h['release_condition'], 60)}"
            )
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

    # 4. Active one-off approvals (available / reserved / unknown)
    approvals = _active_approvals(conn)
    if approvals:
        app_rows = []
        for a in approvals:
            extra = ""
            if a["status"] == "unknown":
                extra = " [RESULT UNKNOWN: verify before retry]"
            elif a["status"] == "reserved":
                extra = f" [reserved by {a['reserved_by']}]"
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
        print(render_startup_slice(connect(db_path), db_path.stat().st_size))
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

    try:
        obj_id = int(raw_id)
    except (TypeError, ValueError):
        die(f"object_id must be an integer (or hold:N / approval:N), got '{args.object_id}'", where="show", code=2)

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
    raw_actor = getattr(args, "actor", None)
    actor = raw_actor if raw_actor else ("owner" if claim_type == "rule" else "agent")
    if claim_type == "rule" and actor != "owner":
        die(
            "authority violation: claim --type rule is reserved for standing owner directives "
            "(--actor owner only); use open-order for operational tasks or write-decision for agent choices",
            where="write-claim",
            code=3,
        )
    origin_db = (getattr(args, "origin_db", "") or "").strip()
    origin_id = getattr(args, "origin_id", None)
    verification_level = "declared"
    verified_at: Optional[int] = None
    if getattr(args, "verify_origin", False):
        _verify_origin_record(
            origin_db,
            origin_id,
            (getattr(args, "verbatim", "") or statement),
            expected_actor=actor,
            where="write-claim",
        )
        verification_level = "verified"
        verified_at = ts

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
                "actor": actor,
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
            source_ref=(getattr(args, "source_ref", "") or "").strip(),
            verbatim_text=(getattr(args, "verbatim", "") or statement).strip(),
            scope=(getattr(args, "scope", "") or "").strip(),
            permanence_reason=(getattr(args, "permanence_reason", "") or "").strip(),
            delivered_by=(getattr(args, "delivered_by", "") or "").strip(),
            origin_db=origin_db,
            origin_id=origin_id,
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
            add_relation(conn, obj_id, args.relation or "about", int(rel_target))
        conn.execute("COMMIT")
    except BaseException:
        conn.rollback()
        raise
    json.dump({"ok": True, "object_id": obj_id, "type": "claim", "actor": actor}, sys.stdout)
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


def cmd_write_policy(args: argparse.Namespace) -> None:
    ts = now_utc()
    text = args.text.strip()
    name = args.name.strip()
    if not (text and name):
        die("write-policy requires --name and --text", where="write-policy", code=2)
    actor = getattr(args, "actor", "owner") or "owner"
    if actor != "owner":
        die(
            "authority violation: policies are standing owner directives only (--actor owner); "
            "agents must not create policies",
            where="write-policy",
            code=3,
        )
    origin_db = (getattr(args, "origin_db", "") or "").strip()
    origin_id = getattr(args, "origin_id", None)
    verification_level = "declared"
    verified_at: Optional[int] = None
    if getattr(args, "verify_origin", False):
        _verify_origin_record(
            origin_db,
            origin_id,
            (getattr(args, "verbatim", "") or text),
            expected_actor="owner",
            where="write-policy",
        )
        verification_level = "verified"
        verified_at = ts

    embedding_text = compose_embedding_text(
        [
            ("Policy", name),
            ("Scope", args.scope),
            ("Status", args.status),
            ("Text", text),
        ]
    )

    conn = connect(resolve_db_path(), need_vec=True)
    old = (None, None)
    if args.retires:
        old = conn.execute(
            "SELECT id, policy_name FROM policies WHERE object_id=?", (args.retires,)).fetchone()
        if old is None:
            die(f"--retires: no policy has object_id {args.retires}; `policy <fragment>` prints it",
                where="write-policy", code=2)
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
                args.effective_from or ts,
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
            source_ref=(getattr(args, "source_ref", "") or args.source_file).strip(),
            verbatim_text=(getattr(args, "verbatim", "") or text).strip(),
            scope=args.scope,
            permanence_reason=(getattr(args, "permanence_reason", "") or "").strip(),
            delivered_by=(getattr(args, "delivered_by", "") or "").strip(),
            origin_db=origin_db,
            origin_id=origin_id,
            verification_level=verification_level,
            verified_at=verified_at,
            ts=ts,
        )
        if args.retires:
            conn.execute(
                "UPDATE policies SET status='superseded', retired_at=?, retirement_reason=? WHERE id=?",
                (ts, args.retirement_reason or f"superseded by '{name}'", old[0]),
            )
            add_relation(conn, obj_id, "supersedes", int(args.retires))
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
            "verification_level": verification_level,
        },
        sys.stdout,
        ensure_ascii=False,
    )
    sys.stdout.write("\n")


def cmd_write_relation(args: argparse.Namespace) -> None:
    conn = connect(resolve_db_path())
    add_relation(
        conn,
        int(args.source),
        args.relation,
        int(args.target),
        evidence_chunk_id=args.evidence_chunk,
        confidence=args.confidence,
    )
    json.dump(
        {"ok": True, "source": args.source, "relation": args.relation, "target": args.target},
        sys.stdout,
    )
    sys.stdout.write("\n")


def cmd_retract_relation(args: argparse.Namespace) -> None:
    """Mark one typed edge retracted (never deleted): recall then stops treating
    its target as invalidated/superseded while the edge stays as history.

    Retracting a supersedes/invalidates edge on an owner-authority record requires
    --actor owner and --reason so agents cannot arbitrarily revive superseded directives."""
    conn = connect(resolve_db_path())
    source_id = int(args.source)
    target_id = int(args.target)
    if args.relation in ("supersedes", "invalidates") and _is_owner_authority_target(conn, target_id):
        actor = getattr(args, "actor", "agent") or "agent"
        reason = (getattr(args, "reason", "") or "").strip()
        if actor != "owner" or not reason:
            die(
                f"authority violation: retracting '{args.relation}' on owner-authority record "
                f"#{target_id} requires --actor owner and a non-empty --reason",
                where="retract-relation",
                code=3,
            )
    cur = conn.execute(
        """
        UPDATE relations SET status='retracted', retracted_at=?
        WHERE source_object_id=? AND relation=? AND target_object_id=? AND status='active'
        """,
        (now_utc(), source_id, args.relation, target_id),
    )
    json.dump(
        {"ok": cur.rowcount == 1, "retracted": cur.rowcount, "source": args.source,
         "relation": args.relation, "target": args.target},
        sys.stdout,
    )
    sys.stdout.write("\n")


# ---------------------------------------------------------------------------
# Governance commands: migrate, operational orders, holds, approvals,
# origin verification, and controlled reclassification


def cmd_migrate(args: argparse.Namespace) -> None:
    """Explicit, idempotent, strictly additive migration for governance tables.

    Inspects actual sqlite_master tables (works identically on schema_version 1,
    schema_version 2 with custom project tables like candidate_records, or v3).
    Never alters or drops existing tables or rows."""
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
        already_current = (not missing) and (not needs_meta_bump)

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
                    "preserved_extra_tables": extra_tables,
                },
                sys.stdout,
                ensure_ascii=False,
            )
            sys.stdout.write("\n")
            return

        backup_path: Optional[Path] = None
        if args.backup:
            bp = Path(args.backup).expanduser().resolve()
            root = target_repo_root()
            folder = bp.parent
            if any(_same_file(parent, root) for parent in (folder, *folder.parents)) or _ingest_git_toplevel(folder):
                die(
                    f"--backup path {bp} is inside a repository; choose a path outside any repo",
                    where="migrate",
                    code=2,
                )
            bp.parent.mkdir(parents=True, exist_ok=True)
            bconn = sqlite3.connect(str(bp))
            try:
                conn.backup(bconn)
            finally:
                bconn.close()
            backup_path = bp

        ts = now_utc()
        try:
            conn.execute("BEGIN IMMEDIATE")
            for stmt in GOVERNANCE_DDL.split(";"):
                s = stmt.strip()
                if s:
                    conn.execute(s)
            conn.execute(
                "INSERT INTO meta(key, value) VALUES ('governance_schema_version', ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (GOVERNANCE_SCHEMA_VERSION,),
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
                VALUES ('governance_v1', 'done', ?, ?, ?, ?)
                """,
                (
                    ts,
                    ts,
                    json.dumps(
                        {
                            "tables_created": missing,
                            "preserved_extra_tables": extra_tables,
                            "prior_schema_version": cur_schema,
                            "new_schema_version": new_schema,
                        },
                        ensure_ascii=False,
                    ),
                    f"Additive governance migration from schema_version={cur_schema}",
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
                "tables_created": missing,
                "preserved_extra_tables": extra_tables,
                "backup": str(backup_path) if backup_path else None,
            },
            sys.stdout,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
    finally:
        conn.close()


def cmd_verify_origin(args: argparse.Namespace) -> None:
    """Verify a stored record (object ID, hold:N, or approval:N) against its origin DB."""
    conn = connect(resolve_db_path(), need_vec=False)
    _ensure_governance_tables(conn, "verify-origin")
    raw_id = str(args.id).strip()
    ts = now_utc()

    if raw_id.lower().startswith("hold:"):
        hid = int(raw_id.split(":", 1)[1])
        row = conn.execute(
            "SELECT origin_db, origin_id, verbatim_text, actor FROM holds WHERE id = ?", (hid,)
        ).fetchone()
        if not row:
            die(f"hold {hid} not found", where="verify-origin", code=2)
        ver = _verify_origin_record(
            str(row[0] or ""), row[1], str(row[2] or ""),
            expected_actor=str(row[3] or "owner"), where="verify-origin",
        )
        conn.execute(
            "UPDATE holds SET verification_level='verified', verified_at=?, updated_at=? WHERE id=?",
            (ts, ts, hid),
        )
        json.dump({"ok": True, "target": f"hold:{hid}", **ver}, sys.stdout, ensure_ascii=False)
        sys.stdout.write("\n")
        return

    if raw_id.lower().startswith("approval:"):
        aid = int(raw_id.split(":", 1)[1])
        row = conn.execute(
            "SELECT origin_db, origin_id, owner_answer_verbatim, question_text FROM approvals WHERE id = ?",
            (aid,),
        ).fetchone()
        if not row:
            die(f"approval {aid} not found", where="verify-origin", code=2)
        ver = _verify_origin_record(
            str(row[0] or ""), row[1], str(row[2] or ""),
            expected_actor="owner", expected_question=str(row[3] or ""), where="verify-origin",
        )
        conn.execute(
            "UPDATE approvals SET verification_level='verified', verified_at=?, updated_at=? WHERE id=?",
            (ts, ts, aid),
        )
        json.dump({"ok": True, "target": f"approval:{aid}", **ver}, sys.stdout, ensure_ascii=False)
        sys.stdout.write("\n")
        return

    oid = int(raw_id)
    prow = conn.execute(
        "SELECT actor, origin_db, origin_id, verbatim_text FROM record_provenance WHERE object_id = ?",
        (oid,),
    ).fetchone()
    if not prow:
        die(f"object #{oid} has no record_provenance row", where="verify-origin", code=2)
    ver = _verify_origin_record(
        str(prow[1] or ""), prow[2], str(prow[3] or ""),
        expected_actor=str(prow[0] or "owner"), where="verify-origin",
    )
    conn.execute(
        "UPDATE record_provenance SET verification_level='verified', verified_at=?, updated_at=? WHERE object_id=?",
        (ts, ts, oid),
    )
    json.dump({"ok": True, "object_id": oid, **ver}, sys.stdout, ensure_ascii=False)
    sys.stdout.write("\n")


def cmd_reclassify_record(args: argparse.Namespace) -> None:
    """Controlled reclassification of a misclassified policy or claim(rule) into an operational order.

    Rejects unauthorized attempts to downgrade locked policies or standing prohibitions/stops
    unless explicit --owner-ref authorization is supplied (and verified if origin given)."""
    reason = (args.reason or "").strip()
    if not reason:
        die("reclassify-record requires a non-empty --reason", where="reclassify-record", code=2)
    target_oid = int(args.id)
    owner_ref = (args.owner_ref or "").strip()

    conn = connect(resolve_db_path(), need_vec=not args.dry_run)
    _ensure_governance_tables(conn, "reclassify-record")
    obj = conn.execute("SELECT object_type FROM objects WHERE id = ?", (target_oid,)).fetchone()
    if not obj:
        die(f"object #{target_oid} not found", where="reclassify-record", code=2)
    otype = str(obj[0])

    title = ""
    original_text = ""
    current_status = ""
    if otype == "policy":
        r = conn.execute(
            "SELECT policy_name, policy_text, status FROM policies WHERE object_id = ?",
            (target_oid,),
        ).fetchone()
        if not r:
            die(f"policy row missing for #{target_oid}", where="reclassify-record", code=2)
        title, original_text, current_status = str(r[0]), str(r[1]), str(r[2])
        if current_status == "locked" and not owner_ref:
            die(
                f"reclassification rejected: policy #{target_oid} is locked and requires --owner-ref",
                where="reclassify-record",
                code=3,
            )
    elif otype == "claim":
        r = conn.execute(
            "SELECT claim_type, statement, status FROM claims WHERE object_id = ?",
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
    else:
        die(
            f"reclassify-record only reclassifies policy or claim:rule (got {otype})",
            where="reclassify-record",
            code=2,
        )

    if _STANDING_PROHIBITION_RE.search(f"{title}\n{original_text}") and not owner_ref:
        die(
            f"reclassification rejected: #{target_oid} contains standing rule / prohibition language "
            "and cannot be silently downgraded without explicit owner authorization (--owner-ref)",
            where="reclassify-record",
            code=3,
        )

    origin_db = (args.origin_db or "").strip()
    origin_id = args.origin_id
    if args.verify_origin:
        _verify_origin_record(
            origin_db,
            origin_id,
            owner_ref,
            expected_actor="owner",
            where="reclassify-record",
        )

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
                "owner_ref": owner_ref,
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
            source_ref=owner_ref or f"reclassified:#{target_oid}",
            verbatim_text=original_text,
            origin_db=origin_db or str(resolve_db_path()),
            origin_id=origin_id if origin_id is not None else target_oid,
            verification_level="verified" if args.verify_origin else "declared",
            verified_at=ts if args.verify_origin else None,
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

    actor = args.actor or "owner"
    origin_db = (args.origin_db or "").strip()
    origin_id = args.origin_id
    verification_level = "declared"
    verified_at: Optional[int] = None
    if args.verify_origin:
        _verify_origin_record(
            origin_db, origin_id, verbatim, expected_actor=actor, where="open-order"
        )
        verification_level = "verified"
        verified_at = ts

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
                items_total, items_done, items_obsolete, updated_at
            ) VALUES (?,?,?,?,?,?,0,0,?)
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
            origin_id=origin_id,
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

    json.dump(
        {
            "ok": True,
            "object_id": oid,
            "type": "task",
            "status": "open",
            "title": title,
            "items_total": items_total,
            "linked_wfs": [w for w, _ in wf_db_ids],
            "verification_level": verification_level,
        },
        sys.stdout,
        ensure_ascii=False,
    )
    sys.stdout.write("\n")


def cmd_order_status(args: argparse.Namespace) -> None:
    """List operational orders (pure SQL read) or update progress/partial counts on one order."""
    conn = connect(resolve_db_path(), need_vec=False)
    mutating = any(
        [
            args.status is not None,
            args.items_done is not None,
            args.items_obsolete is not None,
            args.items_total is not None,
            args.outcome is not None,
            args.executor is not None,
            bool(args.link_wf),
            bool(args.unlink_wf),
        ]
    )
    if not mutating:
        orders = _open_orders(
            conn,
            include_closed=bool(args.all),
            task_object_id=int(args.id) if args.id is not None else None,
        )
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
    _ensure_governance_tables(conn, "order-status")
    oid = int(args.id)
    found = _open_orders(conn, include_closed=True, task_object_id=oid)
    if not found:
        die(f"operational order #{oid} not found", where="order-status", code=2)
    cur = found[0]
    if cur["status"] in ("done", "cancelled", "archived") and args.status is None:
        die(
            f"operational order #{oid} is already {cur['status']}; pass --status open|in_progress|blocked to reopen",
            where="order-status",
            code=2,
        )

    new_status = args.status or cur["status"]
    new_total = args.items_total if args.items_total is not None else cur["items_total"]
    new_done = args.items_done if args.items_done is not None else cur["items_done"]
    new_obs = args.items_obsolete if args.items_obsolete is not None else cur["items_obsolete"]
    if new_done < 0 or new_obs < 0:
        die("--items-done and --items-obsolete must be >= 0", where="order-status", code=2)
    if new_total is not None and new_done + new_obs > new_total:
        die(
            f"items_done ({new_done}) + items_obsolete ({new_obs}) exceeds items_total ({new_total})",
            where="order-status",
            code=2,
        )
    new_outcome = args.outcome.strip() if args.outcome is not None else cur["outcome_summary"]
    new_exec = args.executor.strip() if args.executor is not None else cur["executor"]
    ts = now_utc()

    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "UPDATE tasks SET status=?, updated_at=? WHERE object_id=?",
            (new_status, ts, oid),
        )
        conn.execute(
            """
            INSERT INTO task_meta(
                task_object_id, kind, executor, scope, expected_outcome,
                outcome_summary, items_total, items_done, items_obsolete, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(task_object_id) DO UPDATE SET
                executor = excluded.executor,
                outcome_summary = excluded.outcome_summary,
                items_total = excluded.items_total,
                items_done = excluded.items_done,
                items_obsolete = excluded.items_obsolete,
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
                ts,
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
        conn.execute(
            "UPDATE index_docs SET tags=? WHERE object_id=?",
            (f"{cur['kind']},status:{new_status},priority:{cur['priority']}", oid),
        )
        conn.execute("COMMIT")
    except BaseException:
        conn.rollback()
        raise

    updated = _open_orders(conn, include_closed=True, task_object_id=oid)[0]
    json.dump({"ok": True, "order": updated}, sys.stdout, ensure_ascii=False)
    sys.stdout.write("\n")


def cmd_close_order(args: argparse.Namespace) -> None:
    """Close or cancel an operational order and drop its search projections.

    Refuses to close as 'done' when tracked items remain unfinished unless --force-partial
    is supplied. The full row remains in `tasks` and is discoverable via `show` and
    `recall --archived`, while leaving `session-context` and ordinary `recall`."""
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
    final_done = args.items_done if args.items_done is not None else cur["items_done"]
    final_obs = args.items_obsolete if args.items_obsolete is not None else cur["items_obsolete"]
    total = cur["items_total"]
    if total is not None:
        if final_done + final_obs > total:
            die(
                f"items_done ({final_done}) + items_obsolete ({final_obs}) exceeds items_total ({total})",
                where="close-order",
                code=2,
            )
        remaining = total - final_done - final_obs
        if args.status == "done" and remaining > 0 and not args.force_partial:
            die(
                f"cannot close order #{oid} as 'done': {remaining} of {total} item(s) still open "
                f"({final_done} done, {final_obs} obsolete); record progress with `order-status` "
                "or pass --force-partial with explicit justification",
                where="close-order",
                code=3,
            )
    ts = now_utc()
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "UPDATE tasks SET status=?, closed_at=?, updated_at=? WHERE object_id=?",
            (args.status, ts, ts, oid),
        )
        conn.execute(
            """
            INSERT INTO task_meta(
                task_object_id, kind, executor, scope, expected_outcome,
                outcome_summary, items_total, items_done, items_obsolete,
                closed_reason, closed_by, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(task_object_id) DO UPDATE SET
                outcome_summary = excluded.outcome_summary,
                items_done = excluded.items_done,
                items_obsolete = excluded.items_obsolete,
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
                outcome,
                (args.closed_by or "agent").strip(),
                ts,
            ),
        )
        _delete_search_projections(conn, oid)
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
            "removed_from_active_search": True,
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
    ops = [op.strip().lower() for op in (args.operations or "all").split(",") if op.strip()]
    if not ops:
        ops = ["all"]
    ts = now_utc()
    origin_db = (args.origin_db or "").strip()
    origin_id = args.origin_id
    verification_level = "declared"
    verified_at: Optional[int] = None
    if args.verify_origin:
        _verify_origin_record(
            origin_db, origin_id, verbatim, expected_actor=args.actor, where="set-hold"
        )
        verification_level = "verified"
        verified_at = ts

    conn = connect(resolve_db_path(), need_vec=False)
    _ensure_governance_tables(conn, "set-hold")
    project = (args.project or target_repo_root().name).strip()
    try:
        conn.execute("BEGIN IMMEDIATE")
        cur = conn.execute(
            """
            INSERT INTO holds(
                source_object_id, project, operations_json, reason, verbatim_text,
                release_condition, valid_until, status, actor, source_ref,
                origin_db, origin_id, verification_level, verified_at,
                started_at, created_at, updated_at
            ) VALUES (?,?,?,?,?,?,?,'active',?,?,?,?,?,?,?,?,?)
            """,
            (
                args.source_object_id,
                project,
                json.dumps(ops, ensure_ascii=False),
                reason,
                verbatim,
                (args.release_condition or "explicit_owner_release").strip(),
                args.valid_until,
                args.actor,
                (args.source_ref or "").strip(),
                origin_db,
                origin_id,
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
            "release_condition": (args.release_condition or "explicit_owner_release").strip(),
            "valid_until": args.valid_until,
            "verification_level": verification_level,
        },
        sys.stdout,
        ensure_ascii=False,
    )
    sys.stdout.write("\n")


def cmd_check_hold(args: argparse.Namespace) -> None:
    """Fail-closed local offline check for active holds (pure SQL, zero API calls).

    Exits 0 if allowed (blocked=false), exits 10 if blocked (unless --no-exit-code),
    exits 2 on DB error/missing DB (fail-closed)."""
    conn = connect(resolve_db_path(), need_vec=False)
    migrated = _has_table(conn, "holds")
    holds = _active_holds(conn, operation=args.operation, project=args.project)
    blocked = bool(holds)
    json.dump(
        {
            "ok": True,
            "blocked": blocked,
            "migrated": migrated,
            "operation": args.operation,
            "project": args.project or "",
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
    holds = _active_holds(conn, include_all=bool(args.all))
    json.dump(
        {"ok": True, "count": len(holds), "holds": holds},
        sys.stdout,
        ensure_ascii=False,
        indent=2,
    )
    sys.stdout.write("\n")


def cmd_lift_hold(args: argparse.Namespace) -> None:
    reason = (args.reason or "").strip()
    verbatim = (args.verbatim or "").strip()
    if not (reason and verbatim):
        die("lift-hold requires --reason and --verbatim", where="lift-hold", code=2)
    conn = connect(resolve_db_path(), need_vec=False)
    _ensure_governance_tables(conn, "lift-hold")
    hid = int(args.id)
    row = conn.execute("SELECT status, actor FROM holds WHERE id = ?", (hid,)).fetchone()
    if not row:
        die(f"hold #{hid} not found", where="lift-hold", code=2)
    if str(row[1]) == "owner" and args.actor != "owner":
        die(
            f"authority violation: hold #{hid} was set by owner and can only be lifted with --actor owner",
            where="lift-hold",
            code=3,
        )
    if args.verify_origin:
        _verify_origin_record(
            (args.origin_db or "").strip(),
            args.origin_id,
            verbatim,
            expected_actor="owner",
            where="lift-hold",
        )
    ts = now_utc()
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            """
            UPDATE holds
            SET status='lifted', lifted_at=?, lifted_reason=?, lifted_verbatim=?,
                lifted_source_ref=?, updated_at=?
            WHERE id=?
            """,
            (ts, reason, verbatim, (args.source_ref or "").strip(), ts, hid),
        )
        conn.execute("COMMIT")
    except BaseException:
        conn.rollback()
        raise
    json.dump({"ok": True, "hold_id": hid, "status": "lifted", "lifted_at": ts}, sys.stdout)
    sys.stdout.write("\n")


def cmd_create_approval(args: argparse.Namespace) -> None:
    """Register a one-off owner approval with question, verbatim answer, and parameters (offline SQL)."""
    action = (args.action or "").strip()
    question = (args.question or "").strip()
    answer = (args.answer or "").strip()
    if not (action and question and answer):
        die("create-approval requires --action, --question, and --answer", where="create-approval", code=2)
    try:
        params_obj = json.loads(args.params or "{}")
        if not isinstance(params_obj, dict):
            raise ValueError("must be JSON object")
    except Exception as exc:
        die(f"--params must be a valid JSON object: {exc}", where="create-approval", code=2)

    ts = now_utc()
    origin_db = (args.origin_db or "").strip()
    origin_id = args.origin_id
    verification_level = "declared"
    verified_at: Optional[int] = None
    if args.verify_origin:
        _verify_origin_record(
            origin_db,
            origin_id,
            answer,
            expected_actor="owner",
            expected_question=question,
            where="create-approval",
        )
        verification_level = "verified"
        verified_at = ts

    conn = connect(resolve_db_path(), need_vec=False)
    _ensure_governance_tables(conn, "create-approval")
    project = (args.project or target_repo_root().name).strip()
    try:
        conn.execute("BEGIN IMMEDIATE")
        cur = conn.execute(
            """
            INSERT INTO approvals(
                source_object_id, project, action, params_json, question_text,
                owner_answer_verbatim, source_ref, origin_db, origin_id,
                verification_level, verified_at, max_amount, currency, valid_until,
                status, created_at, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,'available',?,?)
            """,
            (
                args.source_object_id,
                project,
                action,
                json.dumps(params_obj, ensure_ascii=False, sort_keys=True),
                question,
                answer,
                (args.source_ref or "").strip(),
                origin_db,
                origin_id,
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
    except BaseException:
        conn.rollback()
        raise

    json.dump(
        {
            "ok": True,
            "approval_id": aid,
            "action": action,
            "status": "available",
            "max_amount": args.max_amount,
            "currency": (args.currency or "").strip(),
            "verification_level": verification_level,
        },
        sys.stdout,
        ensure_ascii=False,
    )
    sys.stdout.write("\n")


def cmd_reserve_approval(args: argparse.Namespace) -> None:
    """Atomically reserve an available one-off approval using BEGIN IMMEDIATE.

    Prevents concurrent windows/sessions from reusing a single approval."""
    aid = int(args.id)
    by = (args.by or "").strip()
    if not by:
        die("reserve-approval requires --by <session_or_agent>", where="reserve-approval", code=2)
    conn = connect(resolve_db_path(), need_vec=False)
    _ensure_governance_tables(conn, "reserve-approval")
    ts = now_utc()
    token = secrets.token_hex(12)

    try:
        conn.execute("BEGIN IMMEDIATE")
        active_holds = _active_holds(conn, operation=args.operation or "spend")
        if active_holds:
            conn.rollback()
            die(
                f"blocked by active hold #{active_holds[0]['hold_id']}: {active_holds[0]['reason']}",
                where="reserve-approval",
                code=HOLD_BLOCKED_EXIT_CODE,
            )
        row = conn.execute(
            "SELECT action, max_amount, valid_until, status, reserved_by FROM approvals WHERE id = ?",
            (aid,),
        ).fetchone()
        if not row:
            conn.rollback()
            die(f"approval #{aid} not found", where="reserve-approval", code=2)
        action, max_amount, valid_until, status, reserved_by = row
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
        if args.amount is not None and max_amount is not None and float(args.amount) > float(max_amount):
            conn.rollback()
            die(
                f"requested amount {args.amount} exceeds approved max_amount {max_amount} on approval #{aid}",
                where="reserve-approval",
                code=3,
            )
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
            die(f"approval #{aid} could not be reserved (concurrent claim)", where="reserve-approval", code=3)
        conn.execute("COMMIT")
    except SystemExit:
        raise
    except BaseException:
        conn.rollback()
        raise

    json.dump(
        {
            "ok": True,
            "approval_id": aid,
            "action": str(action),
            "status": "reserved",
            "reserved_by": by,
            "reservation_token": token,
        },
        sys.stdout,
        ensure_ascii=False,
    )
    sys.stdout.write("\n")


def cmd_resolve_approval(args: argparse.Namespace) -> None:
    aid = int(args.id)
    token = (args.token or "").strip()
    note = (args.note or "").strip()
    if not (token and note):
        die("resolve-approval requires --token and --note", where="resolve-approval", code=2)
    conn = connect(resolve_db_path(), need_vec=False)
    _ensure_governance_tables(conn, "resolve-approval")
    ts = now_utc()
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT status, reservation_token FROM approvals WHERE id = ?", (aid,)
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
        conn.execute(
            "UPDATE approvals SET status=?, resolved_at=?, resolution_note=?, updated_at=? WHERE id=?",
            (args.status, ts, note, ts, aid),
        )
        conn.execute("COMMIT")
    except SystemExit:
        raise
    except BaseException:
        conn.rollback()
        raise

    out = {
        "ok": True,
        "approval_id": aid,
        "status": args.status,
        "resolved_at": ts,
        "note": note,
    }
    if args.status == "unknown":
        out["retry_allowed"] = False
    json.dump(out, sys.stdout, ensure_ascii=False)
    sys.stdout.write("\n")


def cmd_list_approvals(args: argparse.Namespace) -> None:
    conn = connect(resolve_db_path(), need_vec=False)
    apps = _active_approvals(conn, include_all=bool(args.all))
    json.dump(
        {"ok": True, "count": len(apps), "approvals": apps},
        sys.stdout,
        ensure_ascii=False,
        indent=2,
    )
    sys.stdout.write("\n")


def cmd_record_order(args: argparse.Namespace) -> None:
    """Unified owner-input registration router enforcing strict category separation."""
    cat = args.category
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
        today = time.strftime("%Y-%m-%d", time.gmtime())
        ns = argparse.Namespace(
            name=name,
            scope=args.scope or "orchestration",
            status="active",
            effective_from=args.effective_from,
            source_file=args.source_file or f"owner:{today}",
            text=args.verbatim,
            retires=args.retires,
            retirement_reason=args.retirement_reason or "",
            actor="owner",
            source_session=args.source_session or "",
            source_ref=args.source_ref or f"owner:{today}",
            verbatim=args.verbatim,
            permanence_reason=args.permanence_reason,
            delivered_by=args.delivered_by or "",
            origin_db=args.origin_db or "",
            origin_id=args.origin_id,
            verify_origin=bool(args.verify_origin),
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
            source_object_id=args.source_object_id,
        )
        cmd_set_hold(ns)
        return

    if cat == "one_off_approval":
        ns = argparse.Namespace(
            action=args.action or args.title or "",
            question=args.question or "",
            answer=args.answer or args.verbatim or "",
            project=args.project or "",
            params=args.params or "{}",
            max_amount=args.max_amount,
            currency=args.currency or "",
            valid_until=args.valid_until,
            source_ref=args.source_ref or "",
            origin_db=args.origin_db or "",
            origin_id=args.origin_id,
            verify_origin=bool(args.verify_origin),
            source_object_id=args.source_object_id,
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
    wc.add_argument("--origin-id", type=int, default=None)
    wc.add_argument("--verify-origin", action="store_true")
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

    wp = sub.add_parser("write-policy", help="Insert a standing owner policy (retires old one if --retires)")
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
    wp.add_argument("--actor", default="owner", choices=["owner", "megaorchestrator", "agent"])
    wp.add_argument("--source-session", default="")
    wp.add_argument("--source-ref", default="")
    wp.add_argument("--verbatim", default="")
    wp.add_argument("--permanence-reason", default="")
    wp.add_argument("--delivered-by", default="")
    wp.add_argument("--origin-db", default="")
    wp.add_argument("--origin-id", type=int, default=None)
    wp.add_argument("--verify-origin", action="store_true")
    wp.set_defaults(func=cmd_write_policy)

    wrel = sub.add_parser("write-relation", help="Insert a typed edge into relations")
    wrel.add_argument("--source", required=True)
    wrel.add_argument("--target", required=True)
    wrel.add_argument("--relation", required=True, choices=RELATION_TYPES)
    wrel.add_argument("--evidence-chunk", type=int, default=None)
    wrel.add_argument("--confidence", type=float, default=1.0)
    wrel.set_defaults(func=cmd_write_relation)

    rrel = sub.add_parser("retract-relation", help="Retract one typed edge (status=retracted, never deleted)")
    rrel.add_argument("--source", required=True)
    rrel.add_argument("--target", required=True)
    rrel.add_argument("--relation", required=True, choices=RELATION_TYPES)
    rrel.add_argument("--actor", default="agent", choices=["owner", "megaorchestrator", "agent"])
    rrel.add_argument("--reason", default="")
    rrel.set_defaults(func=cmd_retract_relation)

    # migrate
    mg = sub.add_parser(
        "migrate",
        help="Explicit, idempotent additive migration creating governance tables without touching existing data",
    )
    mg.add_argument("--dry-run", action="store_true")
    mg.add_argument("--backup", default=None, metavar="FILE",
                    help="Optional backup destination path outside any git repository")
    mg.set_defaults(func=cmd_migrate)

    # verify-origin
    vo = sub.add_parser(
        "verify-origin",
        help="Verify a stored record (object_id, hold:N, or approval:N) against its origin DB",
    )
    vo.add_argument("--id", required=True)
    vo.set_defaults(func=cmd_verify_origin)

    # reclassify-record
    rr = sub.add_parser(
        "reclassify-record",
        help="Controlled reclassification of a misclassified policy or claim(rule) into an operational order",
    )
    rr.add_argument("--id", type=int, required=True)
    rr.add_argument("--to", default="operational_order", choices=["operational_order"])
    rr.add_argument("--reason", required=True)
    rr.add_argument("--owner-ref", default="", help="Owner authorization reference (required for locked/prohibition rules)")
    rr.add_argument("--origin-db", default="")
    rr.add_argument("--origin-id", type=int, default=None)
    rr.add_argument("--verify-origin", action="store_true")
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
    oo.add_argument("--actor", default="owner", choices=["owner", "megaorchestrator", "agent"])
    oo.add_argument("--source-session", default="")
    oo.add_argument("--source-ref", default="")
    oo.add_argument("--delivered-by", default="")
    oo.add_argument("--origin-db", default="")
    oo.add_argument("--origin-id", type=int, default=None)
    oo.add_argument("--verify-origin", action="store_true")
    oo.add_argument("--no-embed", action="store_true", help="Write FTS index only without OpenAI API call")
    oo.add_argument("--dry-run", action="store_true")
    oo.set_defaults(func=cmd_open_order)

    ost = sub.add_parser("order-status", help="List operational orders or update progress/partial counts")
    ost.add_argument("--id", type=int, default=None)
    ost.add_argument("--all", action="store_true", help="Include done/cancelled/archived orders")
    ost.add_argument("--status", default=None, choices=["open", "in_progress", "blocked"])
    ost.add_argument("--items-done", type=int, default=None)
    ost.add_argument("--items-obsolete", type=int, default=None)
    ost.add_argument("--items-total", type=int, default=None)
    ost.add_argument("--outcome", default=None)
    ost.add_argument("--executor", default=None)
    ost.add_argument("--link-wf", action="append", default=[])
    ost.add_argument("--unlink-wf", action="append", default=[])
    ost.set_defaults(func=cmd_order_status)

    co = sub.add_parser("close-order", help="Confirm completion/cancellation of an operational order and drop search projections")
    co.add_argument("--id", type=int, required=True)
    co.add_argument("--status", default="done", choices=["done", "cancelled"])
    co.add_argument("--outcome", required=True)
    co.add_argument("--items-done", type=int, default=None)
    co.add_argument("--items-obsolete", type=int, default=None)
    co.add_argument("--closed-by", default="agent")
    co.add_argument("--force-partial", action="store_true")
    co.set_defaults(func=cmd_close_order)

    # set-hold / check-hold / list-holds / lift-hold
    shd = sub.add_parser("set-hold", help="Record a local offline temporary hold/stop (no API call)")
    shd.add_argument("--reason", required=True)
    shd.add_argument("--verbatim", required=True)
    shd.add_argument("--project", default="")
    shd.add_argument("--operations", default="all", help="Comma-separated operations, e.g. search,prepare,send,spend or all")
    shd.add_argument("--release-condition", default="explicit_owner_release")
    shd.add_argument("--valid-until", type=parse_effective_from, default=None)
    shd.add_argument("--actor", default="owner", choices=["owner", "megaorchestrator"])
    shd.add_argument("--source-ref", default="")
    shd.add_argument("--origin-db", default="")
    shd.add_argument("--origin-id", type=int, default=None)
    shd.add_argument("--verify-origin", action="store_true")
    shd.add_argument("--source-object-id", type=int, default=None)
    shd.set_defaults(func=cmd_set_hold)

    chd = sub.add_parser("check-hold", help="Fail-closed local offline check for active holds (exit 10 when blocked)")
    chd.add_argument("--operation", default="all")
    chd.add_argument("--project", default="")
    chd.add_argument("--no-exit-code", action="store_true", help="Exit 0 even when blocked (report in JSON only)")
    chd.set_defaults(func=cmd_check_hold)

    lhd = sub.add_parser("list-holds", help="List active (or all) holds")
    lhd.add_argument("--all", action="store_true")
    lhd.set_defaults(func=cmd_list_holds)

    lfh = sub.add_parser("lift-hold", help="Lift an active hold with owner verbatim release")
    lfh.add_argument("--id", type=int, required=True)
    lfh.add_argument("--reason", required=True)
    lfh.add_argument("--verbatim", required=True)
    lfh.add_argument("--actor", default="owner", choices=["owner", "megaorchestrator", "agent"])
    lfh.add_argument("--source-ref", default="")
    lfh.add_argument("--origin-db", default="")
    lfh.add_argument("--origin-id", type=int, default=None)
    lfh.add_argument("--verify-origin", action="store_true")
    lfh.set_defaults(func=cmd_lift_hold)

    # create-approval / reserve-approval / resolve-approval / list-approvals
    ca = sub.add_parser("create-approval", help="Register a one-off owner approval (offline SQL)")
    ca.add_argument("--action", required=True)
    ca.add_argument("--question", required=True)
    ca.add_argument("--answer", required=True)
    ca.add_argument("--project", default="")
    ca.add_argument("--params", default="{}", help="JSON object of essential parameters")
    ca.add_argument("--max-amount", type=float, default=None)
    ca.add_argument("--currency", default="")
    ca.add_argument("--valid-until", type=parse_effective_from, default=None)
    ca.add_argument("--source-ref", default="")
    ca.add_argument("--origin-db", default="")
    ca.add_argument("--origin-id", type=int, default=None)
    ca.add_argument("--verify-origin", action="store_true")
    ca.add_argument("--source-object-id", type=int, default=None)
    ca.set_defaults(func=cmd_create_approval)

    ra = sub.add_parser("reserve-approval", help="Atomically reserve an available approval (BEGIN IMMEDIATE)")
    ra.add_argument("--id", type=int, required=True)
    ra.add_argument("--by", required=True, help="Session or agent identifier claiming this approval")
    ra.add_argument("--action", default="")
    ra.add_argument("--amount", type=float, default=None)
    ra.add_argument("--operation", default="spend")
    ra.set_defaults(func=cmd_reserve_approval)

    rsa = sub.add_parser("resolve-approval", help="Resolve a reserved approval as consumed, unknown, or cancelled")
    rsa.add_argument("--id", type=int, required=True)
    rsa.add_argument("--token", required=True)
    rsa.add_argument("--status", required=True, choices=["consumed", "unknown", "cancelled"])
    rsa.add_argument("--note", required=True)
    rsa.set_defaults(func=cmd_resolve_approval)

    la = sub.add_parser("list-approvals", help="List active (or all) one-off approvals")
    la.add_argument("--all", action="store_true")
    la.set_defaults(func=cmd_list_approvals)

    # record-order (unified owner-utterance router)
    ro = sub.add_parser(
        "record-order",
        help="Unified owner-utterance registration enforcing separation of standing rules, operational orders, holds, and approvals",
    )
    ro.add_argument("--category", required=True,
                    choices=["standing_rule", "operational_order", "temporary_hold", "one_off_approval"])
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
    ro.add_argument("--release-condition", default="explicit_owner_release")
    ro.add_argument("--valid-until", type=parse_effective_from, default=None)
    ro.add_argument("--action", default="")
    ro.add_argument("--question", default="")
    ro.add_argument("--answer", default="")
    ro.add_argument("--params", default="{}")
    ro.add_argument("--max-amount", type=float, default=None)
    ro.add_argument("--currency", default="")
    ro.add_argument("--source-session", default="")
    ro.add_argument("--source-ref", default="")
    ro.add_argument("--delivered-by", default="")
    ro.add_argument("--origin-db", default="")
    ro.add_argument("--origin-id", type=int, default=None)
    ro.add_argument("--verify-origin", action="store_true")
    ro.add_argument("--source-object-id", type=int, default=None)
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
