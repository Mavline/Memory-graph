"""Orders, lessons, sessions, projects, holds, approvals, owner authorship and migration.

Checks exit codes and database state; command JSON is read only for `ok` and for
keys that are part of the contract. No network: embeddings are stubbed.
"""
from __future__ import annotations

import argparse
import io
import json
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any, List, Tuple
from unittest import mock

# The module, not the class: an imported TestCase would be collected and run again here.
import test_document_lifecycle as lifecycle

MEMGRAPH = lifecycle.MEMGRAPH
ROOT = Path(__file__).resolve().parents[1]
OLD_SCHEMA = Path(__file__).resolve().parent / "fixtures" / "schema_v3_gov5.sql"

QUOTE = "Никогда не публиковать без моего разрешения"
OWNER = ("--actor", "owner", "--verbatim", QUOTE, "--source-session", "sess-owner-1")
PAST = 1_000_000


class Stand(unittest.TestCase):
    """Temporary repository and database, borrowed from the lifecycle stand."""

    _connect = lifecycle.EndToEndLifecycleTests._connect
    _create_db = lifecycle.EndToEndLifecycleTests._create_db

    def setUp(self) -> None:
        lifecycle.EndToEndLifecycleTests.setUp(self)
        mock.patch.object(MEMGRAPH, "call_embed", return_value=[0.0] * 512).start()

    def _db(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.repo / ".agent" / "memory.db", isolation_level=None)
        self.addCleanup(conn.close)
        return conn

    def sql(self, query: str, *params: Any) -> List[Tuple]:
        return self._db().execute(query, params).fetchall()

    def one(self, query: str, *params: Any) -> Any:
        row = self._db().execute(query, params).fetchone()
        return row[0] if row else None

    def invoke(self, *argv: str) -> Tuple[int, str]:
        """(exit code, stdout); argparse rejections are exit 2 like any other."""
        out, err = io.StringIO(), io.StringIO()
        code = 0
        with redirect_stdout(out), redirect_stderr(err):
            try:
                args = MEMGRAPH.build_parser().parse_args([str(a) for a in argv])
                args.func(args)
            except SystemExit as exc:
                code = int(exc.code or 0)
        self.last_stderr = err.getvalue()
        return code, out.getvalue()

    def ok(self, *argv: Any) -> Any:
        code, out = self.invoke(*argv)
        self.assertEqual(code, 0, f"{argv}\n{out}{self.last_stderr}")
        data = json.loads(out)
        self.assertIs(data["ok"], True, out)
        return data

    def fails(self, expected: Any, *argv: Any) -> str:
        code, out = self.invoke(*argv)
        allowed = expected if isinstance(expected, tuple) else (expected,)
        self.assertIn(code, allowed, f"{argv}\n{out}{self.last_stderr}")
        return out + self.last_stderr

    def text(self, *argv: str) -> str:
        code, out = self.invoke(*argv)
        self.assertEqual(code, 0, f"{argv}\n{out}{self.last_stderr}")
        return out

    def recall_ids(self, query: str) -> List[int]:
        return [h["object_id"] for h in self.ok("recall", query, "--k", "50")["hits"]]

    def order(self, title: str, *extra: Any) -> int:
        self.ok("open-order", "--title", title, "--summary", f"{title}: выполнить", *extra)
        return self.one("SELECT object_id FROM tasks ORDER BY id DESC LIMIT 1")

    def claim(self, claim_type: str, statement: str, *extra: Any) -> int:
        self.ok("write-claim", "--type", claim_type, "--statement", statement, *extra)
        return self.one("SELECT object_id FROM claims ORDER BY id DESC LIMIT 1")

    def policy_argv(self, name: str, text: str, *extra: Any) -> List[Any]:
        return ["write-policy", "--name", name, "--scope", "memory", "--source-file", "AGENTS.md",
                "--text", text, "--permanence-reason", "постоянное правило", *extra]

    def owner_policy(self, name: str, text: str = QUOTE) -> int:
        self.ok(*self.policy_argv(name, text, "--actor", "owner", "--verbatim", text,
                                  "--source-session", "sess-owner-1"))
        return self.one("SELECT object_id FROM policies ORDER BY id DESC LIMIT 1")

    def status(self, table: str, oid: int) -> str:
        return self.one(f"SELECT status FROM {table} WHERE object_id=?", oid)


class BootstrapTests(Stand):
    def assert_new_schema(self, db: Path) -> None:
        conn = sqlite3.connect(db)
        self.addCleanup(conn.close)
        meta = dict(conn.execute("SELECT key, value FROM meta"))
        self.assertEqual((meta["schema_version"], meta["governance_schema_version"]), ("4", "6"))
        self.assertNotIn("holds_audit_status", meta)
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertLessEqual({"sessions", "projects", "holds", "approvals", "task_meta"}, tables)
        self.assertFalse({"owner_utterances", "task_workflow_links"} & tables)

    def test_schema_has_new_versions_and_tables(self) -> None:
        self.assert_new_schema(self.repo / ".agent" / "memory.db")

    def test_bootstrap_script_creates_new_schema(self) -> None:
        with tempfile.TemporaryDirectory() as target:
            proc = subprocess.run(
                [sys.executable, str(ROOT / "scripts" / "bootstrap.py"), "--target", target],
                capture_output=True, text=True,
            )
            if proc.returncode == 6:
                self.skipTest("sqlite-vec is not installed for this interpreter")
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assert_new_schema(Path(target) / ".agent" / "memory.db")


class OrderTests(Stand):
    def test_inbox_to_done_with_item_arithmetic(self) -> None:
        oid = self.order("Карточка альфа", "--status", "inbox", "--items-total", 3)
        self.assertEqual(self.status("tasks", oid), "inbox")
        for step in ("open", "in_progress"):
            self.ok("order-status", "--id", oid, "--status", step)
            self.assertEqual(self.status("tasks", oid), step)
        self.fails((2, 3), "order-status", "--id", oid, "--items-total", 2)
        self.assertEqual(self.one("SELECT items_total FROM task_meta WHERE task_object_id=?", oid), 3)
        self.ok("order-status", "--id", oid, "--items-done", 2)
        self.fails(3, "close-order", "--id", oid, "--outcome", "не всё")
        self.assertEqual(self.status("tasks", oid), "in_progress")
        self.ok("close-order", "--id", oid, "--items-done", 3, "--outcome", "всё сделано")
        self.assertEqual(self.status("tasks", oid), "done")

    def test_owner_order_is_cancelled_only_by_owner(self) -> None:
        oid = self.order("Поручение владельца", *OWNER, "--items-total", 2)
        self.fails(3, "close-order", "--id", oid, "--status", "cancelled", "--outcome", "не нужно")
        self.fails(3, "order-status", "--id", oid, "--items-cancelled", 1)
        self.assertEqual(self.status("tasks", oid), "open")
        self.assertEqual(self.one("SELECT items_cancelled FROM task_meta WHERE task_object_id=?", oid), 0)
        self.ok("close-order", "--id", oid, "--status", "cancelled", "--outcome", "отменил", *OWNER)
        self.assertEqual(self.status("tasks", oid), "cancelled")
        self.ok("order-status", "--id", oid, "--status", "open", "--actor", "owner",
                "--verbatim", "возобновляем", "--source-session", "sess-owner-2")
        shown = self.ok("order-status", "--id", oid, "--all")["orders"][0]
        for part in (QUOTE, "sess-owner-1", "возобновляем", "sess-owner-2"):
            self.assertIn(part, shown["cancelled_reason"])
        self.assertEqual(shown["closed_reason"], "")

        self.ok("close-order", "--id", oid, "--items-done", 2, "--outcome", "сделано", *OWNER)
        closed, outcome = self.sql(
            "SELECT closed_reason, outcome_summary FROM task_meta WHERE task_object_id=?", oid)[0]
        for part in ("сделано", QUOTE, "sess-owner-1"):
            self.assertIn(part, closed)
        self.assertNotIn(QUOTE, outcome)

    def test_closed_orders_stay_in_search_and_leave_open_list(self) -> None:
        done = self.order("Задача квазар")
        cancelled = self.order("Задача пульсар")
        still_open = self.order("Задача туманность")
        self.ok("close-order", "--id", done, "--outcome", "итог-квазара")
        self.ok("close-order", "--id", cancelled, "--status", "cancelled", "--outcome", "итог-пульсара")
        for oid, word, state in ((done, "квазар", "done"), (cancelled, "пульсар", "cancelled")):
            for table, column in (("index_docs", "object_id"), ("embedding_meta", "object_id"),
                                  ("memory_vec", "rowid"), ("memory_fts", "rowid")):
                self.assertEqual(
                    self.one(f"SELECT COUNT(*) FROM {table} WHERE {column}=?", oid), 1, (state, table))
            indexed = "\n".join(map(str, self.sql("SELECT * FROM index_docs WHERE object_id=?", oid)[0]))
            self.assertIn(f"Status: {state}", indexed)
            hits = self.ok("recall", word)["hits"]
            hit = [h for h in hits if h["object_id"] == oid]
            self.assertTrue(hit, (state, hits))
            self.assertIn(state, json.dumps(hit[0], ensure_ascii=False))
        context = self.text("session-context")
        self.assertIn("туманность", context)
        self.assertNotIn("квазар", context)
        self.assertNotIn("пульсар", context)
        blocks = self.ok_json_blocks("open_orders")
        listed = json.dumps(blocks["open_orders"], ensure_ascii=False)
        self.assertIn(str(still_open), listed)
        self.assertNotIn("квазар", listed)

    def ok_json_blocks(self, names: str) -> Any:
        return json.loads(self.text("session-context", "--format", "json", "--only", names))["context"]

    def test_closing_archives_only_temporary_linked_decisions(self) -> None:
        oid = self.order("Задача с решениями")
        for title, extra in (("временное", ()), ("долгое", ("--durable",))):
            self.ok("write-decision", "--title", title, "--summary", title, "--decision", title,
                    "--relates-to", oid, *extra)
        self.ok("close-order", "--id", oid, "--outcome", "готово")
        states = dict(self.sql("SELECT title, status FROM decisions"))
        self.assertEqual(states, {"временное": "archived", "долгое": "active"})

    def test_reindex_restores_lost_closed_orders(self) -> None:
        done = self.order("Потерянная комета")
        cancelled = self.order("Потерянный астероид")
        self.ok("close-order", "--id", done, "--outcome", "готово")
        self.ok("close-order", "--id", cancelled, "--status", "cancelled", "--outcome", "снято")
        conn = self._db()
        for table, column in (("index_docs", "object_id"), ("embedding_meta", "object_id"),
                              ("memory_vec", "rowid")):
            conn.execute(f"DELETE FROM {table} WHERE {column} IN (?,?)", (done, cancelled))
        self.assertNotIn(done, self.recall_ids("комета"))

        def indexed() -> int:
            return self.one("SELECT COUNT(*) FROM index_docs WHERE object_id IN (?,?)", done, cancelled)

        self.ok("reindex-orders", "--dry-run")
        self.assertEqual(indexed(), 0)
        self.ok("reindex-orders")
        self.assertEqual(indexed(), 2)
        self.assertEqual(
            self.one("SELECT COUNT(*) FROM embedding_meta WHERE object_id IN (?,?)", done, cancelled), 2)
        self.assertIn(done, self.recall_ids("комета"))
        self.assertIn(cancelled, self.recall_ids("астероид"))


class LessonTests(Stand):
    def test_lesson_is_found_by_trigger_shown_and_never_ages(self) -> None:
        lesson = self.claim("lesson", "Сначала читать журнал", "--trigger", "при отладке дирижабля")
        fact = self.claim("fact", "Обычный старый факт")
        self.assertEqual(self.one("SELECT trigger_when FROM claims WHERE object_id=?", lesson),
                         "при отладке дирижабля")
        self.assertIn("дирижабля", self.one("SELECT embedding_text FROM index_docs WHERE object_id=?", lesson))
        self.assertIn(lesson, self.recall_ids("дирижабля"))
        self.assertIn("при отладке дирижабля",
                      json.dumps(self.ok("show", lesson), ensure_ascii=False))
        self.ok("prune", "--keep-knowledge", "off")
        conn = self._db()
        conn.execute("UPDATE claims SET recorded_at=? WHERE object_id IN (?,?)", (PAST, lesson, fact))
        due = {oid for ids in MEMGRAPH.prune_candidates(conn).values() for oid in ids}
        self.assertIn(fact, due)
        self.assertNotIn(lesson, due)


class SessionAndProjectTests(Stand):
    def test_upsert_list_and_session_context(self) -> None:
        self.ok("project-upsert", "--slug", "proj-orion", "--path", "/x/orion", "--summary", "первый")
        self.ok("project-upsert", "--slug", "proj-vega", "--status", "paused")
        self.ok("session-upsert", "--session-id", "sess-lyra", "--project", "proj-orion",
                "--env", "any-env", "--role", "executor", "--window-name", "win-lyra")
        self.ok("session-upsert", "--session-id", "sess-cygnus", "--status", "closed")
        self.ok("session-upsert", "--session-id", "sess-lyra", "--status", "idle")
        self.ok("project-upsert", "--slug", "proj-orion", "--summary", "второй")
        self.assertEqual(self.one("SELECT COUNT(*) FROM sessions"), 2)
        self.assertEqual(self.sql("SELECT status, closed_at FROM sessions WHERE session_id='sess-lyra'"),
                         [("idle", None)])
        self.assertIsNotNone(self.one("SELECT closed_at FROM sessions WHERE session_id='sess-cygnus'"))
        self.assertEqual(self.one("SELECT summary FROM projects WHERE slug='proj-orion'"), "второй")

        def listed(*argv: str) -> str:
            return json.dumps(self.ok(*argv), ensure_ascii=False)

        live, every = listed("session-list"), listed("session-list", "--all")
        self.assertIn("sess-lyra", live)
        self.assertNotIn("sess-cygnus", live)
        self.assertIn("sess-cygnus", every)
        active, every = listed("project-list"), listed("project-list", "--all")
        self.assertIn("proj-orion", active)
        self.assertNotIn("proj-vega", active)
        self.assertIn("proj-vega", every)

        context = self.text("session-context")
        self.assertIn("proj-orion", context)
        self.assertNotIn("proj-vega", context)
        self.assertNotIn("sess-cygnus", context)
        self.assertTrue("sess-lyra" in context or "win-lyra" in context, context)
        blocks = json.loads(self.text("session-context", "--format", "json", "--only",
                                      "active_projects,active_sessions,lessons"))["context"]
        self.assertIn("proj-orion", json.dumps(blocks["active_projects"]))
        self.assertIn("sess-lyra", json.dumps(blocks["active_sessions"]))
        self.assertEqual(blocks["lessons"], [])


class HoldTests(Stand):
    def hold(self, *extra: Any) -> int:
        self.ok("set-hold", "--project", "p1", "--reason", "стоп-причина", "--verbatim", QUOTE, *extra)
        return self.one("SELECT max(id) FROM holds")

    def check(self, *extra: str) -> int:
        return self.invoke("check-hold", *extra)[0]

    def test_check_and_list_by_arbitrary_operation_tokens(self) -> None:
        self.assertEqual(self.check("--project", "p1", "--operation", "spend"), 0)
        hid = self.hold("--operations", "spend,custom_op_7")
        self.assertEqual(self.check("--project", "p1", "--operation", "spend"), 10)
        self.assertEqual(self.check("--project", "p1", "--operation", "custom_op_7"), 10)
        self.assertEqual(self.check("--project", "p1", "--operation", "other_op"), 0)
        self.assertEqual(self.check("--project", "p2", "--operation", "spend"), 0)
        self.assertEqual(self.check("--all-projects", "--operation", "spend"), 10)
        self.assertEqual(self.check("--project", "p1", "--operation", "spend", "--no-exit-code"), 0)
        self.assertIn("стоп-причина", json.dumps(self.ok("list-holds"), ensure_ascii=False))
        self._db().execute("UPDATE holds SET valid_until=? WHERE id=?", (PAST, hid))
        self.assertEqual(self.check("--project", "p1", "--operation", "spend"), 0)
        self.hold()  # default is "all"
        self.assertEqual(self.check("--project", "p1", "--operation", "anything"), 10)
        self.fails(2, "set-hold", "--project", "p1", "--reason", "r", "--verbatim", "v",
                   "--operations", "Bad-Op")

    def test_check_without_operation_sees_any_hold_of_the_project(self) -> None:
        self.hold("--operations", "spend")
        self.assertEqual(self.check("--project", "p1"), 10)
        self.assertEqual(self.check("--project", "p2"), 0)

    def test_missing_holds_table_blocks(self) -> None:
        self._db().execute("DROP TABLE holds")
        self.assertEqual(self.check("--project", "p1"), 10)

    def test_lift_is_whole_and_owner_holds_need_owner(self) -> None:
        owner_hold = self.hold("--operations", "spend,deploy", *OWNER[:2], *OWNER[4:])
        default_hold = self.hold()
        soft_hold = self.hold("--release-condition", "review_done")
        lift = ("--reason", "снять", "--verbatim", "Снимаю остановку")
        for hid in (owner_hold, default_hold):
            for actor in ("agent", "megaorchestrator"):
                self.fails(3, "lift-hold", "--id", hid, "--actor", actor, *lift)
        self.ok("lift-hold", "--id", soft_hold, "--actor", "megaorchestrator", *lift)
        self.fails(2, "lift-hold", "--id", owner_hold, "--actor", "owner", *lift)  # no session
        for hid in (owner_hold, default_hold):
            self.ok("lift-hold", "--id", hid, "--actor", "owner", "--source-session", "s",
                    "--source-ref", "msg-7", *lift)
            self.assertEqual(self.one("SELECT lifted_source_ref FROM holds WHERE id=?", hid),
                             "msg-7; session:s")
        self.assertEqual({r[0] for r in self.sql("SELECT status FROM holds")}, {"lifted"})
        self.assertEqual(self.check("--project", "p1", "--operation", "deploy"), 0)


class ApprovalTests(Stand):
    CREATE = ("create-approval", "--action", "spend", "--question", "Потратить?", "--answer", "Да",
              "--source-session", "sess-owner-1", "--project", "p1")

    def approval(self, *extra: Any) -> int:
        self.ok(*self.CREATE, "--actor", "owner", *extra)
        return self.one("SELECT max(id) FROM approvals")

    def state(self, aid: int) -> str:
        return self.one("SELECT status FROM approvals WHERE id=?", aid)

    def test_create_needs_owner_and_full_answer(self) -> None:
        self.fails(3, *self.CREATE)
        for actor in ("agent", "megaorchestrator"):
            self.fails(3, *self.CREATE, "--actor", actor)
        for flag in ("--question", "--answer", "--source-session"):
            argv = list(self.CREATE) + ["--actor", "owner"]
            argv[argv.index(flag) + 1] = ""
            self.fails(2, *argv)
        self.assertEqual(self.one("SELECT COUNT(*) FROM approvals"), 0)

    def test_use_is_single_and_matches_every_parameter(self) -> None:
        aid = self.approval("--params", '{"a": 1, "b": "x"}', "--max-amount", 100, "--currency", "USD")
        good = {"--project": "p1", "--action": "spend", "--params": '{"b":"x","a":1}', "--amount": "100"}

        def use(expected: int, **change: Any) -> None:
            flags = dict(good)
            for key, value in change.items():
                flags[f"--{key}"] = value
            argv = ["use-approval", "--id", aid, "--by", "me"]
            for key, value in flags.items():
                if value is not None:
                    argv += [key, value]
            self.fails(expected, *argv)

        use(3, project="p2")
        use(3, action="deploy")
        use(3, params='{"a": 2, "b": "x"}')
        use(3, params=None)
        use(3, amount="101")
        use(3, amount=None)
        self.assertEqual(self.state(aid), "open")
        use(0)
        self.assertEqual(self.sql("SELECT status, used_by FROM approvals WHERE id=?", aid), [("used", "me")])
        self.assertIsNotNone(self.one("SELECT used_at FROM approvals WHERE id=?", aid))
        use(3)
        self.fails(3, "cancel-approval", "--id", aid, "--reason", "поздно")
        self.fails(3, "use-approval", "--id", 999, "--by", "me")

    def test_expired_or_held_approval_is_refused(self) -> None:
        expired = self.approval()
        self._db().execute("UPDATE approvals SET valid_until=? WHERE id=?", (PAST, expired))
        self.fails(3, "use-approval", "--id", expired, "--by", "me")
        self.assertNotEqual(self.state(expired), "used")
        held = self.approval()
        for operations in ("spend", "all"):
            self.ok("set-hold", "--project", "p1", "--reason", "стоп", "--verbatim", "стоп",
                    "--operations", operations)
            self.fails(3, "use-approval", "--id", held, "--by", "me")
            self.assertEqual(self.state(held), "open")
            self._db().execute("UPDATE holds SET status='lifted'")
        self.ok("use-approval", "--id", held, "--by", "me")

    def test_project_defaults_to_repo_folder(self) -> None:
        argv = list(self.CREATE[:-2])  # without --project
        self.ok(*argv, "--actor", "owner")
        aid, project = self.sql("SELECT id, project FROM approvals")[0]
        self.assertEqual(project, self.repo.name)
        self.ok("set-hold", "--project", "other-project", "--reason", "стоп", "--verbatim", "стоп")
        self.ok("use-approval", "--id", aid, "--by", "me")

    def test_cancel_and_list(self) -> None:
        kept = self.approval("--question", "вопрос-открытый")
        gone = self.approval("--question", "вопрос-отменённый")
        old = self.approval("--question", "вопрос-просроченный")
        self.ok("cancel-approval", "--id", gone, "--reason", "передумал")
        self._db().execute("UPDATE approvals SET valid_until=? WHERE id=?", (PAST, old))
        self.assertEqual(self.state(gone), "cancelled")
        self.fails(3, "use-approval", "--id", gone, "--by", "me")

        def listed(*extra: str) -> str:
            return json.dumps(self.ok("list-approvals", *extra), ensure_ascii=False)

        default, every = listed(), listed("--all")
        self.assertIn("вопрос-открытый", default)
        self.assertNotIn("вопрос-отменённый", default)
        self.assertNotIn("вопрос-просроченный", default)
        self.assertIn("вопрос-отменённый", every)
        self.assertIn("вопрос-просроченный", every)
        self.assertNotIn("вопрос-открытый", listed("--project", "p2"))
        self.assertEqual(self.state(kept), "open")

    def test_race_of_two_processes_has_one_winner(self) -> None:
        aid = self.approval()
        env = {k: v for k, v in os.environ.items() if k != "MEMGRAPH_DB"}
        env["MEMGRAPH_REPO_ROOT"] = str(self.repo)
        for _ in range(3):
            self._db().execute("UPDATE approvals SET status='open', used_by='', used_at=NULL")
            gate = self._db()
            gate.execute("BEGIN IMMEDIATE")  # both processes pile up behind one write lock
            procs = [
                subprocess.Popen(
                    [sys.executable, str(lifecycle.SCRIPT), "use-approval", "--id", str(aid), "--by", who],
                    env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                )
                for who in ("first", "second")
            ]
            time.sleep(1.0)
            gate.execute("COMMIT")
            outputs = [p.communicate(timeout=30) for p in procs]
            self.assertEqual(sorted(p.returncode for p in procs), [0, 3], outputs)
            winner = "first" if procs[0].returncode == 0 else "second"
            self.assertEqual(self.one("SELECT used_by FROM approvals WHERE id=?", aid), winner)


class AuthorshipTests(Stand):
    def test_owner_rules_require_exact_quote_and_session(self) -> None:
        owner = ("--actor", "owner", "--source-session", "s1")
        rule = ["write-claim", "--type", "rule", "--statement", f"Правило: {QUOTE}.",
                "--permanence-reason", "всегда"]
        for base in (self.policy_argv("p", f"Правило: {QUOTE}."), rule):
            self.fails(2, *base, *owner)
            self.fails(2, *base, "--actor", "owner", "--verbatim", QUOTE)
            self.fails(2, *base, *owner, "--verbatim", "Совсем другие слова")
            self.fails((2, 3), *base, "--verbatim", QUOTE, "--source-session", "s1")
        self.assertEqual(self.one("SELECT COUNT(*) FROM policies"), 0)
        self.assertEqual(self.one("SELECT COUNT(*) FROM claims"), 0)
        spaced = QUOTE.replace(" ", "  \n ")
        self.ok(*self.policy_argv("p", f"Правило: {QUOTE}.", *owner, "--verbatim", spaced))
        self.ok(*rule, *owner, "--verbatim", spaced)
        self.assertEqual({r[0] for r in self.sql("SELECT actor FROM record_provenance")}, {"owner"})

    def test_any_owner_write_needs_quote_and_session(self) -> None:
        for base in (
            ["open-order", "--title", "t", "--summary", "s"],
            ["set-hold", "--reason", "r", "--verbatim", "v"],
            ["write-claim", "--type", "fact", "--statement", "s"],
        ):
            self.fails(2, *base, "--actor", "owner")
        for table in ("tasks", "holds", "claims"):
            self.assertEqual(self.one(f"SELECT COUNT(*) FROM {table}"), 0, table)

    def test_agent_cannot_replace_owner_records(self) -> None:
        old = self.owner_policy("old", "Старое правило владельца")
        new = self.owner_policy("new", "Новое правило владельца")
        rule = self.claim("rule", QUOTE, "--permanence-reason", "всегда", *OWNER)
        note = self.claim("fact", "заметка агента")
        for relation in ("supersedes", "invalidates"):
            self.fails(3, "write-relation", "--source", note, "--target", old, "--relation", relation,
                       "--reason", "агент")
            self.fails(3, "write-claim", "--type", "fact", "--statement", f"замена {relation}",
                       "--relates-to", rule, "--relation", relation)
        self.fails(3, *self.policy_argv("agent", "Правило агента", "--retires", old,
                                        "--retirement-reason", "агент", "--actor", "agent"))
        self.assertEqual(self.status("policies", old), "active")
        self.assertEqual(self.status("claims", rule), "active")
        self.assertEqual(self.one("SELECT COUNT(*) FROM relations WHERE relation!='relates_to'"), 0)

        edge = ("--source", new, "--target", old, "--relation", "supersedes")
        self.ok("write-relation", *edge, "--reason", "владелец заменил", *OWNER)
        self.fails(3, "retract-relation", *edge, "--reason", "агент")
        self.assertEqual(self.one("SELECT status FROM relations WHERE relation='supersedes'"), "active")
        self.ok("retract-relation", *edge, "--reason", "владелец вернул", *OWNER)
        self.assertNotEqual(self.one("SELECT status FROM relations WHERE relation='supersedes'"), "active")

    def test_decision_is_never_authored_by_owner(self) -> None:
        self.fails((2, 3), "write-decision", "--title", "t", "--summary", "s", "--decision", "d", *OWNER)
        self.assertEqual(self.one("SELECT COUNT(*) FROM decisions"), 0)


class OutputTests(Stand):
    COMMANDS = ("recall|show|directives|session-context|list-holds|list-approvals|order-status|prune|"
                "check-hold|snapshot|policy|timeline|next-wf|project-list|session-list|migrate|reindex-orders")

    def test_session_context_fits_and_hints_use_the_wrapper(self) -> None:
        self.assertEqual(MEMGRAPH.SLICE_MAX_BYTES, 9000)
        filler = " очень длинное пояснение" * 25
        for i in range(25):
            self.owner_policy(f"pol-{i}", f"Правило номер {i}:{filler}")
            self.order(f"Поручение {i}{filler[:150]}")
            self.claim("lesson", f"Урок {i}{filler}", "--trigger", f"случай {i}")
            self.claim("risk", f"Риск {i}{filler}")
            self.ok("write-decision", "--title", f"решение {i}", "--summary", filler, "--decision", filler)
            self.ok("set-hold", "--project", f"p{i}", "--reason", filler, "--verbatim", filler)
            self.ok("create-approval", "--actor", "owner", "--action", "spend", "--question", filler,
                    "--answer", "да", "--source-session", "s")
            self.ok("project-upsert", "--slug", f"proj-{i}", "--summary", filler)
            self.ok("session-upsert", "--session-id", f"sess-{i}", "--summary", filler)
        context = self.text("session-context").rstrip("\n")
        self.assertLessEqual(len(context.encode("utf-8")), 9000)
        self.assertIn("memgraph/memgraph directives --page 1", context)
        self.assertEqual(re.findall(rf"(?<![/\w-])memgraph (?:{self.COMMANDS})\b", context), [])
        self.assertNotIn("pending_audit", context)
        self.assertNotIn("reconciliation", context)

    def test_directives_default_page_is_64000_bytes(self) -> None:
        self.assertEqual(MEMGRAPH.DIRECTIVES_DEFAULT_BYTE_LIMIT, 64000)
        for i in range(20):
            self.owner_policy(f"pol-{i}", f"Правило {i}: " + "соблюдать порядок. " * 50)
        data = self.ok("directives", "--format", "json")
        self.assertEqual((data["total_pages"], data["total_directives"]), (1, 20))


class SnapshotTests(Stand):
    POINTS = ("owner-tasks", "sessions", "owner-decisions", "promises", "failed", "loose-ends", "start-here")

    def argv(self, *extra: str, **override: str) -> List[str]:
        out = ["snapshot", "--reason", "конец дня"]
        for name in self.POINTS:
            out += [f"--{name}", override.get(name.replace("-", "_"), f"пункт {name}")]
        return out + list(extra)

    def test_empty_point_and_owner_actor_are_refused(self) -> None:
        self.fails(2, *self.argv(failed="  "))
        self.fails(3, *self.argv("--actor", "owner"))
        self.assertEqual(self.one("SELECT COUNT(*) FROM claims"), 0)

    def test_slice_points_to_the_latest_snapshot_and_show_returns_all_points(self) -> None:
        self.assertNotIn("Last manager snapshot", self.text("session-context"))
        self.ok(*self.argv(start_here="старый шаг"))
        oid = self.ok(*self.argv("--session-id", "s-1", start_here="взять задачу\nпроверить ветку"))["object_id"]
        context = self.text("session-context")
        self.assertIn(f"- #{oid} ", context)
        self.assertIn("конец дня | start here: взять задачу проверить ветку | full: memgraph/memgraph show", context)
        self.assertIn("memgraph/memgraph snapshot --reason", context)
        self.assertNotIn("старый шаг", context)
        shown = self.text("show", str(oid))
        for n in range(1, 8):
            self.assertIn(f"\\n{n}. ", shown)
        for name in self.POINTS[:-1]:
            self.assertIn(f"пункт {name}", shown)
        block = json.loads(self.text("session-context", "--format", "json", "--only", "last_snapshot"))
        self.assertEqual(block["context"]["last_snapshot"]["object_id"], oid)

    def test_long_cyrillic_everywhere_keeps_the_must_have_blocks(self) -> None:
        filler = " очень длинное пояснение" * 25
        for i in range(8):
            self.ok("set-hold", "--project", f"p{i}", "--reason", filler, "--verbatim", filler)
            self.owner_policy(f"pol-{i}", f"Правило {i}:{filler}")
            self.order(f"Поручение {i}{filler[:150]}")
            self.claim("lesson", f"Урок {i}{filler}", "--trigger", filler)
            self.claim("risk", f"Риск {i}{filler}")
            self.ok("write-decision", "--title", filler, "--summary", filler, "--decision", filler)
            self.ok("project-upsert", "--slug", f"proj-{i}", "--summary", filler)
            self.ok("session-upsert", "--session-id", f"sess-{i}", "--summary", filler)
        self.ok(*self.argv(start_here=filler * 3))
        context = self.text("session-context").rstrip("\n")
        self.assertLessEqual(len(context.encode("utf-8")), 9000)
        for i in range(8):
            self.assertIn(f" p{i} [", context)
        self.assertIn("memgraph/memgraph directives --page 1", context)
        self.assertIn("Open operational orders", context)
        self.assertIn("| start here: ", context)


class RemovedInterfaceTests(unittest.TestCase):
    def setUp(self) -> None:
        parser = MEMGRAPH.build_parser()
        action = next(a for a in parser._actions if isinstance(a, argparse._SubParsersAction))
        self.commands = action.choices

    def test_removed_commands_are_unknown(self) -> None:
        removed = {
            "verify-origin", "verify-session-log", "reconcile-approval", "reserve-approval",
            "resolve-approval", "record-utterance", "reclassify-record", "verify-holds-audit",
            "promote-legacy-hold", "record-order", "session-close", "project-status",
        }
        self.assertEqual(removed & set(self.commands), set())
        self.assertLessEqual(
            {"use-approval", "cancel-approval", "create-approval", "list-approvals", "reindex-orders",
             "session-upsert", "session-list", "project-upsert", "project-list"},
            set(self.commands),
        )

    def test_removed_flags_are_unknown(self) -> None:
        removed = {
            "--origin-db", "--origin-id", "--verify-origin", "--verify-session-log", "--decision-json",
            "--consent-slot", "--auth-id", "--auth-verbatim", "--allow-legacy-claim", "--utterance-id",
            "--approval-id", "--approval-token", "--done-items", "--obsolete-items", "--cancelled-items",
            "--link-wf", "--unlink-wf", "--parts-json", "--release-record-id", "--reindex-orders",
        }
        found = {
            (name, flag)
            for name, parser in self.commands.items()
            for flag in parser._option_string_actions
            if flag in removed
        }
        found |= {
            (name, flag)
            for name, flag in (("open-order", "--wf"), ("lift-hold", "--operations"))
            if flag in self.commands[name]._option_string_actions
        }
        self.assertEqual(found, set())


class MigrationTests(Stand):
    OLD_APPROVALS = {"available": "open", "reserved": "used", "consumed": "used",
                     "unknown": "used", "cancelled": "cancelled", "expired": "cancelled"}

    def _create_db(self) -> None:
        schema, n = lifecycle._VEC_STANZA.subn(
            "CREATE TABLE memory_vec(embedding TEXT);", OLD_SCHEMA.read_text(encoding="utf-8"))
        assert n == 1
        (self.repo / ".agent").mkdir()
        conn = sqlite3.connect(self.repo / ".agent" / "memory.db", isolation_level=None)
        conn.executescript(schema)
        ts = int(time.time()) - 86400

        def obj(kind: str, title: str = "", body: str = "") -> int:
            oid = MEMGRAPH.insert_object(conn, kind, ts)
            if title:
                MEMGRAPH.upsert_index_doc(conn, oid, kind, title, body, body, kind, "", body, ts)
            return oid

        def add(table: str, **row: Any) -> None:
            conn.execute(f"INSERT INTO {table}({','.join(row)}) VALUES ({','.join('?' * len(row))})",
                         tuple(row.values()))

        stamps = {"created_at": ts, "updated_at": ts}
        policy = obj("policy", "старая политика", "Старое правило владельца")
        add("policies", object_id=policy, policy_name="старая политика", effective_from=ts,
            source_file="AGENTS.md", status="locked", policy_text="Старое правило владельца",
            scope="memory", **stamps)
        add("record_provenance", object_id=policy, actor="owner",
            verbatim_text="Старое правило владельца", **stamps)
        claims = []
        for kind, text in (("rule", "старое постоянное правило"), ("gotcha", "старая ловушка болота")):
            oid = obj("claim", text, text)
            claims.append(oid)
            add("claims", object_id=oid, claim_type=kind, statement=text, status="active",
                recorded_at=ts, **stamps)
        add("relations", source_object_id=claims[0], target_object_id=claims[1], relation="relates_to",
            status="active", created_at=ts)
        for title, state in (("древний якорь", "done"), ("текущий парус", "open")):
            add("tasks", object_id=obj("task"), title=title, summary=title, status=state, **stamps)
        for project in ("old-a", "old-b"):
            add("holds", project=project, reason="старый стоп", verbatim_text="стоп", actor="owner",
                started_at=ts, **stamps)
        for state in self.OLD_APPROVALS:
            add("approvals", project="old-a", action="spend", question_text=f"вопрос {state}",
                owner_answer_verbatim="да", status=state, **stamps)
        add("owner_utterances", full_verbatim="слова", recorded_at=ts, **stamps)
        wf = obj("workflow_task")
        add("workflow_tasks", object_id=wf, wf_id="WF-1", sequence_no=1, agent_role="coder", status="done")
        add("task_workflow_links", task_object_id=claims[0], workflow_task_id=1, created_at=ts)
        conn.execute("CREATE TABLE candidate_records(id INTEGER PRIMARY KEY, name TEXT)")
        conn.execute("INSERT INTO candidate_records(name) VALUES ('кандидат')")
        conn.close()

    KEPT = ("objects", "policies", "claims", "tasks", "relations", "record_provenance", "holds",
            "approvals", "owner_utterances", "task_workflow_links", "workflow_tasks",
            "candidate_records", "index_docs")

    def counts(self) -> dict:
        return {t: self.one(f"SELECT COUNT(*) FROM {t}") for t in self.KEPT}

    def version(self) -> str:
        return self.one("SELECT value FROM meta WHERE key='schema_version'")

    def test_read_commands_work_before_migration(self) -> None:
        before = self.counts()
        self.assertEqual(self.invoke("check-hold", "--project", "old-a")[0], 10)
        self.assertEqual(self.invoke("check-hold", "--project", "free")[0], 0)
        self.assertIn("старый стоп", json.dumps(self.ok("list-holds"), ensure_ascii=False))
        self.assertIn("Старое правило владельца", self.text("directives"))
        self.assertIn("болота", self.text("recall", "ловушка"))
        self.assertIn("текущий парус", self.text("session-context"))
        blocks = json.loads(self.text("session-context", "--format", "json", "--only",
                                      "active_projects,active_sessions,lessons"))["context"]
        self.assertEqual((blocks["active_projects"], blocks["active_sessions"]), ([], []))
        self.assertIsInstance(blocks["lessons"], list)
        self.assertEqual((self.counts(), self.version()), (before, "3"))

    def test_old_database_takes_plain_writes_and_names_migrate_for_lessons(self) -> None:
        for extra in (("--type", "lesson"), ("--type", "fact", "--trigger", "когда-то")):
            code, out = self.invoke("write-claim", "--statement", "урок", *extra)
            self.assertNotEqual(code, 0)
            self.assertIn("memgraph/memgraph migrate", out + self.last_stderr)
        self.claim("fact", "обычная запись на старой базе")

    def test_migrate_keeps_data_and_is_idempotent(self) -> None:
        before = self.counts()
        obsolete = "SELECT COUNT(*) FROM meta WHERE key IN ('extraction_model','holds_audit_status')"
        self.assertEqual(self.one(obsolete), 2)
        holds = self.sql("SELECT id, project, reason, status, actor FROM holds ORDER BY id")
        claims = self.sql("SELECT object_id, claim_type, statement, status FROM claims ORDER BY id")
        tasks = self.sql("SELECT object_id, title, status FROM tasks ORDER BY id")
        self.ok("migrate", "--dry-run")
        self.assertEqual((self.version(), self.counts()), ("3", before))
        self.fails((2, 3), "migrate", "--backup", self.repo / "inside")
        self.assertEqual(self.version(), "3")

        backups = tempfile.TemporaryDirectory()
        self.addCleanup(backups.cleanup)
        report = self.ok("migrate", "--backup", backups.name)
        self.assertEqual(report["orders_missing_from_search"], 2)
        self.assertIn("memgraph/memgraph reindex-orders", json.dumps(report, ensure_ascii=False))
        files = [p for p in Path(backups.name).iterdir() if p.is_file()]
        self.assertTrue(files)
        saved = {p: p.read_bytes() for p in files}

        self.assertEqual(self.version(), "4")
        self.assertEqual(self.one(obsolete), 0)
        self.assertEqual(self.one("SELECT value FROM meta WHERE key='governance_schema_version'"), "6")
        self.assertEqual(self.counts(), before)
        self.assertEqual(self.sql("PRAGMA foreign_key_check"), [])
        self.assertEqual(self.sql("SELECT id, project, reason, status, actor FROM holds ORDER BY id"), holds)
        self.assertEqual(
            self.sql("SELECT object_id, claim_type, statement, status FROM claims ORDER BY id"), claims)
        self.assertEqual(self.sql("SELECT object_id, title, status FROM tasks ORDER BY id"), tasks)
        triggers = {r[0] for r in self.sql("SELECT name FROM sqlite_master WHERE type='trigger'")}
        self.assertLessEqual({"trg_tasks_updated_at", "trg_claims_updated_at"}, triggers)
        for question, state, note in self.sql(
                "SELECT question_text, status, resolution_note FROM approvals"):
            old = question.split()[-1]
            self.assertEqual(state, self.OLD_APPROVALS[old], old)
            if old in ("reserved", "consumed", "unknown"):
                self.assertIn(f"перенесено из {old}", note)

        self.assertIs(self.ok("migrate", "--backup", backups.name)["already_current"], True)
        self.assertEqual(self.counts(), before)
        self.assertEqual({p: p.read_bytes() for p in saved}, saved)

        self.ok("reindex-orders")
        self.assertIn(tasks[0][0], self.recall_ids("якорь"))
        self.order("новая карточка", "--status", "inbox")
        lesson = self.claim("lesson", "новый урок", "--trigger", "после миграции")
        self.assertIn(lesson, self.recall_ids("миграции"))
        self.ok("session-upsert", "--session-id", "after")
        self.ok("project-upsert", "--slug", "after")
        aid = self.one("SELECT id FROM approvals WHERE status='open'")
        self.fails(3, "use-approval", "--id", aid, "--by", "me")  # project old-a is on hold
        self._db().execute("UPDATE holds SET status='lifted'")
        self.ok("use-approval", "--id", aid, "--by", "me")
        self.assertEqual(self.sql("PRAGMA foreign_key_check"), [])


if __name__ == "__main__":
    unittest.main()
