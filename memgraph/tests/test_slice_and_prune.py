"""Startup slice, pruning and retired-record rules on the canonical schema."""
from __future__ import annotations

import sqlite3
import time

from test_document_lifecycle import MEMGRAPH, EndToEndLifecycleTests, _git

DAY = 86400


class SliceAndPruneTests(EndToEndLifecycleTests):
    def setUp(self) -> None:
        super().setUp()
        self.now = int(time.time())
        self.db = self._db()
        self.db.isolation_level = None
        # Like vec0, the stand-in must keep its rowids across VACUUM.
        self.db.execute("DROP TABLE memory_vec")
        self.db.execute("CREATE TABLE memory_vec(rowid INTEGER PRIMARY KEY, embedding TEXT)")

    def _object(self, kind: str, text: str, ts: int) -> int:
        oid = MEMGRAPH.insert_object(self.db, kind, ts)
        MEMGRAPH.upsert_index_doc(self.db, oid, kind, text[:80], text, text, "", "", text, ts)
        self.db.execute("INSERT INTO memory_vec(rowid, embedding) VALUES (?, 'v')", (oid,))
        self.db.execute("INSERT INTO embedding_meta VALUES (?, 'h', 'm', 512, ?)", (oid, ts))
        return oid

    def _claim(self, kind: str, text: str, age_days: int, valid_until=None) -> int:
        ts = self.now - age_days * DAY
        oid = self._object("claim", text, ts)
        self.db.execute(
            "INSERT INTO claims(object_id, claim_type, statement, recorded_at, valid_until,"
            " created_at, updated_at) VALUES (?,?,?,?,?,?,?)",
            (oid, kind, text, ts, valid_until, ts, ts),
        )
        return oid

    def _decision(self, title: str, status: str = "active") -> int:
        oid = self._object("decision", title, self.now)
        self.db.execute(
            "INSERT INTO decisions(object_id, title, summary, decision_text, status, decided_at,"
            " created_at, updated_at) VALUES (?,?,?,?,?,?,?,?)",
            (oid, title, title, title, status, self.now, self.now, self.now),
        )
        return oid

    def _in_search(self, oid: int) -> bool:
        return bool(
            self.db.execute("SELECT 1 FROM index_docs WHERE object_id=?", (oid,)).fetchone()
        )

    def test_slice_never_exceeds_the_limit_and_reports_what_did_not_fit(self) -> None:
        for i in range(60):
            self._claim("rule", f"Правило {i} " + "длинный текст " * 40, i)
            self._claim("risk", f"Риск {i} " + "текст " * 80, 1)
            self._decision(f"Решение {i} " + "заголовок " * 40)
            self._decision(f"Предложение {i} " + "заголовок " * 40, "proposed")
            ts = self.now - i
            wf = self._object("workflow_task", f"wf {i}", ts)
            self.db.execute(
                "INSERT INTO workflow_tasks(object_id, wf_id, sequence_no, agent_role, title, status)"
                " VALUES (?,?,?,?,?,'in_progress')", (wf, f"WF-{i}", i, "lead", "задача " * 60))
            ev = self._object("orchestration_event", f"ev {i}", ts)
            self.db.execute(
                "INSERT INTO orchestration_events(object_id, event_type, happened_at, details,"
                " next_action, source_file, source_line) VALUES (?,'checkpoint',?,?,?,'x',1)",
                (ev, ts, "сделано " * 90, "дальше " * 90))
        for i in range(300):
            self._claim("status", f"old {i}", 60)

        text = MEMGRAPH.render_startup_slice(self.db, 90 * 1024 * 1024)

        self.assertLessEqual(len(text), MEMGRAPH.SLICE_MAX_CHARS)
        self.assertIn("Правило 0", text)
        self.assertIn("more:", text)
        self.assertIn("Maintenance: 300 records", text)
        self.assertIn("next: дальше", text)

    def test_slice_hides_replaced_and_expired_rules(self) -> None:
        old = self._claim("rule", "Старое правило", 5)
        new = self._claim("rule", "Новое правило", 1)
        self._claim("rule", "Просроченное правило", 3, valid_until=self.now - 10)
        MEMGRAPH.add_relation(self.db, new, "supersedes", old)

        text = MEMGRAPH.render_startup_slice(self.db)

        self.assertIn("Новое правило", text)
        self.assertNotIn("Старое правило", text)
        self.assertNotIn("Просроченное правило", text)

    def test_session_context_writes_nothing(self) -> None:
        self._claim("rule", "Правило", 1)
        before = "\n".join(self.db.iterdump())
        args = MEMGRAPH.build_parser().parse_args(["session-context", "--format", "json"])
        import contextlib, io
        with contextlib.redirect_stdout(io.StringIO()):
            args.func(args)
        self.assertEqual("\n".join(self.db.iterdump()), before)

    def test_prune_moves_only_aged_unprotected_records(self) -> None:
        self._run_cli("prune", "--keep-knowledge", "off")
        gone = [self._claim("observation", "старое наблюдение про датчик", 31),
                self._claim("status", "status", 31), self._claim("fact", "fact", 91)]
        linked = self._claim("observation", "linked", 200)
        MEMGRAPH.add_relation(self.db, self._decision("d"), "relates_to", linked)
        kept = [linked, self._claim("observation", "fresh", 29), self._claim("fact", "fact", 89),
                self._claim("rule", "rule", 400), self._claim("gotcha", "gotcha", 400),
                self._claim("risk", "risk", 400),
                self._claim("fact", "Owner instruction, quoted verbatim: x", 400),
                self._claim("observation", "Распоряжение владельца: не трогать", 400),
                self._claim("observation", "2026-11-12. Владелец уточнил: «так не надо»", 400),
                self._claim("status", "Owner ratification on 2026-07-19: approved", 400)]
        rows = self.db.execute("SELECT COUNT(*) FROM claims").fetchone()[0]

        preview = self._run_cli("prune")
        self.assertEqual((preview["applied"], preview["total"]), (False, 3))
        self.assertTrue(all(self._in_search(oid) for oid in gone))

        applied = self._run_cli("prune", "--apply")

        self.assertEqual((applied["applied"], applied["total"]), (True, 3))
        self.assertFalse(any(self._in_search(oid) for oid in gone))
        self.assertTrue(all(self._in_search(oid) for oid in kept))
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM claims").fetchone()[0], rows)
        vec = {r[0] for r in self.db.execute("SELECT rowid FROM memory_vec")}
        self.assertEqual(vec, {r[0] for r in self.db.execute("SELECT object_id FROM index_docs")})
        self.assertEqual(self._run_cli("prune")["total"], 0)

        found = self._run_cli("recall", "ДАТЧИК наблюдение", "--archived")
        self.assertEqual([h["object_id"] for h in found["hits"]], gone[:1])

    def test_by_default_only_step_logs_leave_by_age(self) -> None:
        log = [self._claim("fact", "Observed result: push done. Next safe action: verify", 200),
               self._claim("observation", "Наблюдаемый результат: готово. Следующее действие: пуш", 60),
               self._claim("status", "queue", 60)]
        kept = [self._claim("fact", "Камера робота отдаёт застывшие координаты", 400),
                self._claim("observation", "Павел вёл наружную рекламу 1999-2005", 400)]

        self.assertEqual(self._run_cli("prune")["total"], 3)
        self.assertTrue(self._run_cli("prune", "--apply")["keep_knowledge"])
        self.assertFalse(any(self._in_search(oid) for oid in log))
        self.assertTrue(all(self._in_search(oid) for oid in kept))
        self.assertEqual(self._run_cli("prune", "--keep-knowledge", "off")["total"], 2)

    def test_restored_claims_stay_in_search_and_a_bad_id_restores_nothing(self) -> None:
        back = self._claim("status", "Датчик давления: 6 бар на входе", 60)
        gone = self._claim("status", "queue", 60)
        live = self._claim("rule", "live", 1)
        self._run_cli("prune", "--apply")

        self._run_cli_expect_exit("prune", "--restore", str(back), str(live))
        self.assertFalse(self._in_search(back))
        self.assertEqual(self._run_cli("prune", "--restore", str(back))["restored"], 1)

        self.assertTrue(self._in_search(back))
        self.assertFalse(self._in_search(gone))
        self.assertEqual(self._run_cli("prune")["total"], 0)
        self.assertEqual(self.db.execute(
            "SELECT status FROM claims WHERE object_id=?", (back,)).fetchone()[0], "active")
        self.assertEqual(self.db.execute(
            "SELECT COUNT(*) FROM memory_vec WHERE rowid=?", (back,)).fetchone()[0], 1)

    def test_recall_points_to_matching_archived_facts(self) -> None:
        self._claim("fact", "Датчик давления установлен на входе", 200)
        self._run_cli("prune", "--keep-knowledge", "off")
        self._run_cli("prune", "--apply")
        self.assertEqual(MEMGRAPH.archived_fact_matches(self.db, "датчик давления"), 1)
        self.assertEqual(MEMGRAPH.archived_fact_matches(self.db, "совсем другая тема"), 0)

    def test_failed_prune_changes_nothing(self) -> None:
        oid = self._claim("observation", "old", 60)
        with self.assertRaises(sqlite3.OperationalError):
            # a broken plan item makes the transaction fail midway
            self.db.execute("DROP TABLE embedding_meta")
            MEMGRAPH.apply_prune(self.db, {"x": [oid]})
        self.assertTrue(self._in_search(oid))
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM memory_vec").fetchone()[0], 1)
        self.assertEqual(
            self.db.execute("SELECT status FROM claims WHERE object_id=?", (oid,)).fetchone()[0], "active")

    def test_retired_status_and_expiry_are_known_to_recall(self) -> None:
        live = self._decision("live")
        dead = self._decision("dead", "superseded")
        expired = self._claim("fact", "expired", 1, valid_until=self.now - 1)
        self.assertEqual(
            MEMGRAPH._recall_retired_ids(self.db, [live, dead, expired]), {dead, expired})

    def test_archived_task_spec_verifies_and_returns_after_an_edit(self) -> None:
        _git(self.repo, "init", "-q")
        spec = ".agent/tasks/T1/spec.md"
        self._write(spec, "# Task\n\nBody.\n")
        self._commit_all()
        self._run_cli("ingest-docs")
        self.db.execute("UPDATE sources SET imported_at = imported_at - ?", (40 * DAY,))

        self.assertEqual(self._run_cli("prune", "--apply")["total"], 1)
        verify = self._run_cli("verify-doc-index")
        self.assertTrue(verify["ok"])
        self.assertEqual(verify["archived_sources"], [spec])
        self.embed.reset_mock()
        self.assertEqual(self._run_cli("ingest-docs")["files_archived"], 1)
        self.assertEqual(self.embed.call_count, 0)

        self._write(spec, "# Task\n\nBody changed.\n")
        self._commit_all()
        self.assertEqual(self._run_cli("ingest-docs")["files_changed"], 1)
        verify = self._run_cli("verify-doc-index")
        self.assertTrue(verify["ok"])
        self.assertEqual((verify["archived_sources"], verify["active_chunks"]), ([], 1))


# Inherit the fixtures only, not the parent's test cases.
for _name in [n for n in dir(EndToEndLifecycleTests) if n.startswith("test_")]:
    setattr(SliceAndPruneTests, _name, None)
del EndToEndLifecycleTests
