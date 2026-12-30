"""Canonical-repository doctrine test (WF-17 Scenario 18).

Lives at the canonical Memgraph repository root (`tests/`) rather than inside the
portable installable kit (`memgraph/tests/`) so that copying `memgraph/` into any
ordinary project keeps `memgraph/tests` 100% self-contained and portable.
"""
from __future__ import annotations

import io
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "memgraph" / "tests"))

from test_document_lifecycle import MEMGRAPH, SCHEMA, _VEC_STANZA, _git  # noqa: E402


class CanonicalDoctrineTemplateTests(unittest.TestCase):
    def _run_cli(self, *argv: str):
        args = MEMGRAPH.build_parser().parse_args(list(argv))
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            args.func(args)
        return json.loads(out.getvalue())

    def _run_cli_text(self, *argv: str) -> str:
        args = MEMGRAPH.build_parser().parse_args(list(argv))
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            args.func(args)
        return out.getvalue()

    def test_new_project_from_canonical_doctrine_and_schema(self) -> None:
        doctrine = (REPO_ROOT / "project-memory-structure-instruction.md").read_text(
            encoding="utf-8"
        )
        marker = "```markdown\n# Agent Operating Instructions"
        self.assertIn(marker, doctrine)
        start = doctrine.index(marker) + len("```markdown\n")
        end_line = "Конец AGENTS.md (шаблон 2026-12-29)."
        end = doctrine.index(end_line + "\n```", start) + len(end_line)
        agents_template = doctrine[start:end] + "\n"
        self.assertIn("ACTIVE HOLDS", agents_template)
        self.assertIn("open-order", agents_template)
        self.assertIn("set-hold", agents_template)
        self.assertIn("create-approval", agents_template)
        self.assertIn("Reversibility never", agents_template)

        proj_dir = tempfile.TemporaryDirectory()
        self.addCleanup(proj_dir.cleanup)
        proj = Path(proj_dir.name)
        (proj / "AGENTS.md").write_text(agents_template, encoding="utf-8")
        (proj / "CLAUDE.md").write_text("@AGENTS.md\n", encoding="utf-8")
        (proj / ".agent").mkdir()
        proj_db = proj / ".agent" / "memory.db"

        schema_sql = _VEC_STANZA.sub(
            "CREATE TABLE memory_vec(rowid INTEGER PRIMARY KEY, embedding TEXT);",
            SCHEMA.read_text(encoding="utf-8"),
        )
        pconn = sqlite3.connect(str(proj_db))
        pconn.executescript(schema_sql)
        pconn.close()
        _git(proj, "init", "-q")
        _git(proj, "add", "AGENTS.md", "CLAUDE.md", ".agent/memory.db")
        _git(proj, "commit", "-q", "-m", "bootstrap project")

        orig_repo = os.environ.get("MEMGRAPH_REPO_ROOT")
        orig_db = os.environ.get("MEMGRAPH_DB")
        try:
            os.environ["MEMGRAPH_REPO_ROOT"] = str(proj)
            os.environ["MEMGRAPH_DB"] = str(proj_db)
            with (
            mock.patch.object(MEMGRAPH, "call_embed", return_value=[0.0] * 512),
            mock.patch.object(
                MEMGRAPH, "call_embed_batch", side_effect=lambda texts: [[0.0] * 512 for _ in texts]
            ),
            mock.patch.object(
                MEMGRAPH,
                "write_vector_and_meta",
                side_effect=lambda conn, oid, vec, etext_hash, ts: (
                    conn.execute("DELETE FROM memory_vec WHERE rowid=?", (oid,)),
                    conn.execute(
                        "INSERT INTO memory_vec(rowid, embedding) VALUES (?, ?)",
                        (oid, json.dumps(vec)),
                    ),
                    conn.execute(
                        "INSERT INTO embedding_meta(object_id, embedding_text_hash, model, dimensions, embedded_at) "
                        "VALUES (?,?,?,?,?) ON CONFLICT(object_id) DO UPDATE SET "
                        "embedding_text_hash=excluded.embedding_text_hash, embedded_at=excluded.embedded_at",
                        (oid, etext_hash, MEMGRAPH.MODEL, MEMGRAPH.DIMENSIONS, ts),
                    ),
                ),
            ),
        ):
                self.assertTrue(self._run_cli("migrate", "--dry-run")["already_current"])
                self.assertEqual(
                    self._run_cli("directives", "--format", "json")["total_directives"], 0
                )
                self.assertIn("=== memgraph startup slice ===", self._run_cli_text("session-context"))
                ing = self._run_cli("ingest-docs")
                self.assertEqual(ing["files_new"], 1)
                ver = self._run_cli("verify-doc-index")
                self.assertTrue(ver["ok"])
                self.assertEqual(ver["indexed_sources"], 1)
                self._run_cli(
                    "open-order",
                    "--actor", "owner",
                    "--source-session", "test-session",
                    "--source-ref", "owner:2026-12-27",
                    "--title", "Первичная проверка",
                    "--verbatim", "Проверь окружение",
                    "--no-embed",
                )
                self.assertEqual(
                    self._run_cli("directives", "--format", "json")["total_directives"], 0
                )
                self.assertEqual(self._run_cli("order-status")["count"], 1)
        finally:
            if orig_repo is None:
                os.environ.pop("MEMGRAPH_REPO_ROOT", None)
            else:
                os.environ["MEMGRAPH_REPO_ROOT"] = orig_repo
            if orig_db is None:
                os.environ.pop("MEMGRAPH_DB", None)
            else:
                os.environ["MEMGRAPH_DB"] = orig_db


if __name__ == "__main__":
    unittest.main()
