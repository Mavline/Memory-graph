"""Startup slice, pruning and retired-record rules on the canonical schema."""
from __future__ import annotations

import sqlite3
import time
from pathlib import Path
from unittest import mock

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

    def _empty_db(self) -> sqlite3.Connection:
        conn = sqlite3.connect(":memory:")
        self.addCleanup(conn.close)
        conn.executescript("".join(
            f"{row[0]};" for row in self.db.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND sql NOT LIKE '%VIRTUAL%'"
                " AND name NOT LIKE 'memory_fts%' AND name NOT LIKE 'sqlite_%'")))
        return conn

    def _task(self, wf_id: str, status: str, packet: str = "") -> int:
        oid = self._object("workflow_task", wf_id, self.now)
        return self.db.execute(
            "INSERT INTO workflow_tasks(object_id, wf_id, sequence_no, agent_role, packet_path, status)"
            " VALUES (?,?,?,'lead',?,?)", (oid, wf_id, oid, packet, status)).lastrowid

    def _run(self, run_id: str, status: str) -> int:
        oid = self._object("run", run_id, self.now)
        return self.db.execute(
            "INSERT INTO runs(object_id, run_id, sequence_no, run_date, opened_at, status)"
            " VALUES (?,?,?,'2026-01-01',?,?)", (oid, run_id, oid, self.now, status)).lastrowid

    def _event(self, details: str, step: str, age_days: int, task=None, run=None) -> int:
        ts = self.now - age_days * DAY
        oid = self._object("orchestration_event", details, ts)
        self.db.execute(
            "INSERT INTO orchestration_events(object_id, event_type, happened_at, task_id, run_id,"
            " details, next_action, source_file, source_line) VALUES (?,'checkpoint',?,?,?,?,?,'x',1)",
            (oid, ts, task, run, details, step))
        return oid

    def _review(self, summary: str, age_days: int, task: int) -> int:
        ts = self.now - age_days * DAY
        oid = self._object("review_gate", summary, ts)
        self.db.execute(
            "INSERT INTO review_gates(object_id, task_id, review_type, verdict, findings_summary,"
            " created_at) VALUES (?,?,'lead_review','pass',?,?)", (oid, task, summary, ts))
        return oid

    def _prune_all(self, edit=lambda text: text):
        """The whole flow: write the list, 'read' it (edit), apply it."""
        path = self.repo / f"due-{len(list(self.repo.glob('due-*')))}.txt"
        self._run_cli("prune", "--list", str(path))
        path.write_text(edit(path.read_text(encoding="utf-8")), encoding="utf-8")
        return self._run_cli("prune", "--apply", str(path))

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
        self.assertNotIn("Maintenance", MEMGRAPH.render_startup_slice(self._empty_db(), 60 * 1024 * 1024))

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

        applied = self._prune_all()

        self.assertEqual((applied["applied"], applied["left_search"]), (True, 3))
        self.assertFalse(any(self._in_search(oid) for oid in gone))
        self.assertTrue(all(self._in_search(oid) for oid in kept))
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM claims").fetchone()[0], rows)
        vec = {r[0] for r in self.db.execute("SELECT rowid FROM memory_vec")}
        self.assertEqual(vec, {r[0] for r in self.db.execute("SELECT object_id FROM index_docs")})
        self.assertEqual(self._run_cli("prune")["total"], 0)

        found = self._run_cli("recall", "ДАТЧИК наблюдение", "--archived")
        self.assertEqual([h["object_id"] for h in found["hits"]], gone[:1])
        self.assertEqual(self._run_cli("recall", "ct", "--archived")["count"], 0)  # fact: not a word's start
        self.assertEqual(self._run_cli("recall", "fa", "--archived")["count"], 1)
        self.assertEqual(self._run_cli("recall", "act", "--archived")["count"], 1)

    def test_by_default_only_step_logs_leave_by_age(self) -> None:
        log = [self._claim("fact", "Observed result: push done. Next safe action: verify", 200),
               self._claim("observation", "Наблюдаемый результат: готово. Следующее действие: пуш", 60),
               self._claim("status", "queue", 60)]
        kept = [self._claim("fact", "Камера робота отдаёт застывшие координаты", 400),
                self._claim("observation", "Компания вела наружную рекламу 1999-2005", 400)]

        self.assertEqual(self._run_cli("prune")["total"], 3)
        self.assertTrue(self._prune_all()["keep_knowledge"])
        self.assertFalse(any(self._in_search(oid) for oid in log))
        self.assertTrue(all(self._in_search(oid) for oid in kept))
        self.assertEqual(self._run_cli("prune", "--keep-knowledge", "off")["total"], 2)

    def test_restored_claims_stay_in_search_and_a_bad_id_restores_nothing(self) -> None:
        back = self._claim("status", "Датчик давления: 6 бар на входе", 60)
        gone = self._claim("status", "queue", 60)
        live = self._claim("rule", "live", 1)
        self._prune_all()

        self._run_cli_expect_exit("prune", "--restore", str(back), str(live))
        self.assertFalse(self._in_search(back))
        self.assertEqual(self._run_cli("prune", "--restore", str(back))["restored"], 1)

        self.assertTrue(self._in_search(back))
        self.assertFalse(self._in_search(gone))
        self.assertEqual(self._run_cli("prune")["total"], 0)
        self.db.execute(
            "UPDATE index_docs SET tags='status,restored' WHERE object_id=?", (back,))  # as first written
        self.assertEqual(self._run_cli("prune")["total"], 0)
        self.assertEqual(self.db.execute(
            "SELECT status FROM claims WHERE object_id=?", (back,)).fetchone()[0], "active")
        self.assertEqual(self.db.execute(
            "SELECT COUNT(*) FROM memory_vec WHERE rowid=?", (back,)).fetchone()[0], 1)

    def test_recall_points_to_matching_archived_facts(self) -> None:
        for status in ("active", "uncertain", "superseded"):
            oid = self._claim("fact", "Датчик давления установлен на входе", 200)
            self.db.execute("UPDATE claims SET status=? WHERE object_id=?", (status, oid))
        self._run_cli("prune", "--keep-knowledge", "off")
        self._prune_all()
        self.assertEqual(MEMGRAPH.archived_fact_matches(self.db, "датчик давления"), 2)
        self.assertEqual(MEMGRAPH.archived_fact_matches(self.db, "совсем другая тема"), 0)

    def test_failed_prune_changes_nothing(self) -> None:
        oid = self._claim("observation", "old", 60)
        with self.assertRaises(sqlite3.OperationalError):
            # a broken plan item makes the transaction fail midway
            self.db.execute("DROP TABLE embedding_meta")
            MEMGRAPH.apply_prune(self.db, [oid])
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
        self._task("WF-1", "accepted", f"см. {spec}#plan")

        self.assertEqual(self._prune_all()["left_search"], 1)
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


    def test_apply_takes_only_the_lines_left_in_the_file(self) -> None:
        gone = self._claim("status", "очередь\nпуста", 60)
        keep = self._claim("status", "Номер +1 307 идёт через Telnyx", 60)
        unread = self._claim("status", "не прочитано", 60)

        self.assertIn("--list FILE", self._run_cli_expect_exit("prune", "--apply")[0]["error"])
        path = self.repo / "due.txt"
        self._run_cli("prune", "--list", str(path))
        lines = path.read_text(encoding="utf-8").splitlines()
        self.assertEqual([line.split()[0] for line in lines], [f"#{i}" for i in (gone, keep, unread)])
        self.assertTrue(lines[0].endswith("status: очередь пуста"))
        self._run_cli_expect_exit("prune", "--list", str(path))  # never over the reader's marks

        path.write_text(f"{lines[0]}\nзаметка читателя\n", encoding="utf-8")
        self._run_cli_expect_exit("prune", "--apply", str(path))
        self.assertTrue(self._in_search(gone))

        path.write_text(f"{lines[0]}\n{lines[1].replace('Telnyx', 'Twilio')}\n", encoding="utf-8")
        error = self._run_cli_expect_exit("prune", "--apply", str(path))[0]["error"]
        self.assertIn("not written from this database", error)  # another project's list
        self.assertTrue(self._in_search(gone))

        path.write_text(f"\ufeff{lines[0]}\r\nkeep {lines[1]}\r\n", encoding="utf-8")
        done = self._run_cli("prune", "--apply", str(path))
        self.assertEqual((done["left_search"], done["kept"], done["untouched"]), (1, 1, 0))
        self.assertEqual([self._in_search(i) for i in (gone, keep, unread)], [False, True, True])
        # Read once, kept for good; the unread one is due again.
        self.assertEqual(self._run_cli("prune")["total"], 1)

        path.write_text(f"keep {lines[0]}\n", encoding="utf-8")  # too late: only --restore returns it
        done = self._run_cli("prune", "--apply", str(path))
        self.assertEqual((done["kept"], done["untouched"]), (0, 1))

    def test_a_record_that_mentions_the_owner_never_leaves(self) -> None:
        task = self._task("WF-1", "accepted")
        kept = [self._claim("observation", "Следующее действие: пуш. Пользователь: только чтение", 90),
                self._claim("fact", "Observed result: the user refused. Next action: stop", 400),
                self._claim("status", "Заказчик ответил", 90), self._claim("status", "ВЛАДЕЛЕЦ: стоп", 90),
                self._event("Владелец принял", "", 90, task), self._event("done", "ask the owner", 90, task),
                self._review("Оператор вернул на доработку", 90, task), self._review("ok", 90, task),
                self._event("принято", "", 90, task), self._event("связано", "", 90, task)]
        self.db.execute("UPDATE review_gates SET reviewer_agent='owner' WHERE object_id=?", (kept[-3],))
        self.db.execute("UPDATE orchestration_events SET agent_role='owner' WHERE object_id=?", (kept[-2],))
        MEMGRAPH.add_relation(self.db, self._decision("d"), "relates_to", kept[-1])
        gone = [self._claim("status", "лог в /Users/x/log.txt и C:\\Users\\x, GET /rest/user 200", 90),
                self._event("готово", "", 90, task), self._review("ok", 90, task)]

        self.assertEqual(self._prune_all()["left_search"], len(gone))
        self.assertTrue(all(self._in_search(oid) for oid in kept))
        self.assertFalse(any(self._in_search(oid) for oid in gone))

    def test_records_of_unfinished_work_never_leave(self) -> None:
        blocked, closed = self._task("WF-1", "blocked"), self._task("WF-2", "closed")
        open_run, closed_run = self._run("run-1", "paused"), self._run("run-2", "closed_accepted")
        kept = [self._event("a", "", 90, blocked, closed_run), self._review("b", 90, blocked),
                self._event("c", "", 90, None, open_run)]
        gone = [self._event("d", "", 90, closed, open_run), self._review("e", 90, closed),
                self._event("f", "", 90, None, closed_run)]

        self.assertEqual(self._prune_all()["left_search"], 3)
        self.assertTrue(all(self._in_search(oid) for oid in kept))
        self.assertFalse(any(self._in_search(oid) for oid in gone))

    def test_only_the_spec_of_a_closed_task_leaves_and_reopening_returns_it(self) -> None:
        _git(self.repo, "init", "-q")
        specs = {name: f".agent/tasks/{name}/spec.md"
                 for name in ("WF-1", "WF-2", "both", "folder", "loose")}
        for path in specs.values():
            self._write(path, "# Task\n\nBody.\n\n# More\n\nBody.\n")
        self._commit_all()
        self._run_cli("ingest-docs")
        self.db.execute("UPDATE sources SET imported_at = imported_at - ?", (40 * DAY,))
        self._task("WF-1", "blocked")
        self._task("WF-2", "accepted")
        self._task("WF-3", "done", ".agent\\tasks\\folder")  # the folder stands for its spec
        self._task("WF-4", "done", specs["both"])
        self._task("WF-5", "paused", ".agent/tasks/both/")

        self.assertEqual(self._prune_all()["left_search"], 2)  # a line per spec, all its chunks
        verify = self._run_cli("verify-doc-index")
        self.assertEqual((verify["ok"], verify["archived_sources"]),
                         (True, [specs["WF-2"], specs["folder"]]))
        self.assertEqual(verify["active_chunks"], 6)

        self.db.execute("UPDATE workflow_tasks SET status='findings' WHERE wf_id='WF-2'")
        self.assertFalse(self._run_cli_expect_exit("verify-doc-index")[0]["ok"])
        self._run_cli("ingest-docs")
        verify = self._run_cli("verify-doc-index")
        self.assertEqual((verify["ok"], verify["active_chunks"]), (True, 8))

    def test_a_kept_spec_stays_whole(self) -> None:
        _git(self.repo, "init", "-q")
        self._write(".agent/tasks/WF-1/spec.md", "# A\n\nBody.\n\n# B\n\nBody.\n")
        self._commit_all()
        self._run_cli("ingest-docs")
        self.db.execute("UPDATE sources SET imported_at = imported_at - ?", (40 * DAY,))
        self._task("WF-1", "done")

        done = self._prune_all(lambda text: "keep " + text)

        self.assertEqual((done["left_search"], done["kept"]), (0, 1))
        self.assertEqual(self._run_cli("prune")["total"], 0)
        self.assertEqual(self._run_cli("verify-doc-index")["active_chunks"], 2)

    def test_restore_never_revives_a_replaced_record(self) -> None:
        old = {status: self._claim("status", f"{status} запись", 60)
               for status in ("active", "superseded", "invalidated", "uncertain")}
        for status, oid in old.items():
            self.db.execute("UPDATE claims SET status=? WHERE object_id=?", (status, oid))
        expired = self._claim("status", "истёкшая запись", 60, valid_until=self.now - 10)
        self._prune_all()
        edge = self._claim("status", "заменена позже", 60)
        self._prune_all()
        MEMGRAPH.add_relation(self.db, self._decision("новое"), "supersedes", edge)

        hits = self._run_cli("recall", "запись заменена", "--archived", "--k", "9")["hits"]
        marks = {h["object_id"]: h.get("status") or bool(h.get("invalidated_by")) for h in hits}
        self.assertEqual(marks, {old["active"]: False, old["superseded"]: "superseded",
                                 old["invalidated"]: "invalidated", old["uncertain"]: "uncertain",
                                 edge: True, expired: "expired"})

        back = self._run_cli("prune", "--restore", *map(str, [*old.values(), edge]))

        self.assertEqual(back["restored"], 5)
        self.assertEqual(back["no_longer_in_force"], [old["superseded"], old["invalidated"], edge])
        self.assertEqual(
            {status: self.db.execute("SELECT status FROM claims WHERE object_id=?", (oid,)).fetchone()[0]
             for status, oid in old.items()}, {status: status for status in old})

    def test_a_retracted_edge_written_again_holds_again(self) -> None:
        old, new = self._claim("rule", "Старое правило", 5), self._claim("rule", "Новое правило", 1)
        edge = ("--source", str(new), "--relation", "supersedes", "--target", str(old))
        self._run_cli("write-relation", *edge)
        self.assertEqual(self._run_cli("retract-relation", *edge)["retracted"], 1)
        self.assertIn("Старое правило", MEMGRAPH.render_startup_slice(self.db))

        self._run_cli("write-relation", *edge)

        self.assertNotIn("Старое правило", MEMGRAPH.render_startup_slice(self.db))
        self.assertEqual(self.db.execute("SELECT status, retracted_at FROM relations").fetchall(),
                         [("active", None)])
        with self.assertRaises(sqlite3.IntegrityError):  # was reported as written
            self._run_cli("write-relation", "--source", str(old), "--relation", "supersedes",
                          "--target", str(old))

    def test_every_reader_hides_a_policy_replaced_through_an_edge(self) -> None:
        ids = []
        for name in ("запись каждого действия", "запись по этапам"):
            oid = self._object("policy", name, self.now)
            self.db.execute(
                "INSERT INTO policies(object_id, policy_name, effective_from, source_file, status,"
                " policy_text, scope, created_at, updated_at) VALUES (?,?,1,'x','active',?,'memory',1,1)",
                (oid, name, name))
            ids.append(oid)
        for name, query in (
                ("current_state", "SELECT policy_name AS run_id FROM policies WHERE status='active'"),
                ("active_policies", "SELECT policy_name FROM policies WHERE status='active'"),
                ("stale_or_conflicting_items", "SELECT title FROM decisions WHERE status='superseded'")):
            self.db.execute(
                "INSERT INTO generated_views(object_id, view_name, title, body, generated_at, source_query)"
                " VALUES (?,?,?,'',1,?)", (self._object("view", name, self.now), name, name, query))
        MEMGRAPH.add_relation(self.db, self._decision("новое"), "supersedes",
                              self._decision("заменённое", "superseded"))
        MEMGRAPH.add_relation(self.db, ids[1], "supersedes", ids[0])

        hits = self._run_cli("policy", "запись")["hits"]
        self.assertEqual([(h["object_id"], h["status"], h.get("invalidated_by")) for h in hits],
                         [(ids[1], "active", None), (ids[0], "superseded", [ids[1]])])
        self.assertEqual(self._run_cli("show", str(ids[0]))["object"]["invalidated_by"], [ids[1]])
        dump = self._run_cli("session-context", "--format", "json")["context"]
        self.assertEqual([p["policy_name"] for p in dump["active_policies"]], ["запись по этапам"])
        self.assertNotIn("каждого", dump["views"]["current_state"]["body"])
        views = {item["view_name"]: item["new_body"]  # what refresh-views would store
                 for item in MEMGRAPH.collect_generated_view_refresh_plan(self._db())}
        self.assertIn("запись по этапам", views["active_policies"])
        self.assertNotIn("каждого", views["active_policies"])
        self.assertIn("заменённое", views["stale_or_conflicting_items"])

        pair = [self._claim("risk", text, 1) for text in ("старый риск", "новый риск")]
        MEMGRAPH.add_relation(self.db, pair[1], "supersedes", pair[0])
        self._claim("risk", "просроченный риск", 1, valid_until=self.now - 10)
        for name, params, expected in (("active_policies", {}, "запись по этапам"),
                                       ("known_gotchas", {"entity_name": ""}, "новый риск")):
            sql = Path(MEMGRAPH.__file__).with_name(f"{name}.sql").read_text(encoding="utf-8")
            rows = [str(row) for row in self.db.execute(sql, params)]
            self.assertEqual((len(rows), expected in rows[0]), (1, True), name)

    def test_a_policy_is_retired_by_the_number_that_policy_prints(self) -> None:
        self._claim("fact", "so that object ids and policy row ids differ", 1)
        text = ("--scope", "memory", "--source-file", "x", "--text", "запись")
        with mock.patch.object(MEMGRAPH, "call_embed", return_value=[0.0]):
            old = self._run_cli("write-policy", "--name", "каждый шаг", *text)["object_id"]
            self._run_cli_expect_exit("write-policy", "--name", "этапы", "--retires", "1", *text)
            new = self._run_cli("write-policy", "--name", "этапы", "--retires", str(old), *text)
        self.assertEqual(new["retired"], "каждый шаг")
        self.assertEqual([(h["policy_name"], h["status"]) for h in self._run_cli("policy", "запись")["hits"]],
                         [("этапы", "active"), ("каждый шаг", "superseded")])

    def test_dump_prints_only_the_named_blocks(self) -> None:
        self._task("WF-7", "checkpoint")
        dump = self._run_cli("session-context", "--only", "top_open_wf,open_runs")
        self.assertEqual(list(dump["context"]), ["top_open_wf", "open_runs"])
        self.assertEqual([t["wf_id"] for t in dump["context"]["top_open_wf"]], ["WF-7"])
        self._run_cli_expect_exit("session-context", "--format", "json", "--only", "nope")

    def test_next_steps_are_the_last_word_of_work_that_still_matters(self) -> None:
        closed, stale, live = (self._task(*t) for t in
                               (("WF-1", "accepted"), ("WF-2", "closed"), ("WF-3", "blocked")))
        self._event("начата", "сделать первое", 60, live)
        self._event("встала", "дождаться ключа", 50, live)
        self._event("закрыта давно", "старый шаг", 20, stale)
        self._event("отменена", "ничего", 3, self._task("WF-5", "cancelled"))
        self._event("принято", "передать тестировщице", 2, closed)

        text = MEMGRAPH.render_startup_slice(self.db)

        self.assertIn("WF-1 [accepted] принято | next: передать тестировщице", text)
        self.assertIn("WF-3 [blocked] встала | next: дождаться ключа", text)
        self.assertEqual(text.count("| next:"), 2)

        self._event("открыта", "await kickoff", 1, self._task("WF-4", "planned"))  # work has moved on
        text = MEMGRAPH.render_startup_slice(self.db)
        self.assertIn("next: дождаться ключа", text)
        self.assertEqual(text.count("| next:"), 1)

    def test_an_imported_memory_layer_is_neither_pruned_nor_a_failure(self) -> None:
        _git(self.repo, "init", "-q")
        self._write("docs/spec.md", "# S\n\nBody.\n")
        self._write("cv/same.md", "text")
        self._write("cv/changed.md", "new text")
        self._commit_all()
        for sid, (path, role) in enumerate((
                ("run-001.md", "run-001"), ("private/old.md", "doc"), ("docs/gone.md", "v3"),
                ("cv/same.md", "v3"), ("cv/changed.md", "v3")), start=1):
            self.db.execute("INSERT INTO sources VALUES (?,?,?,'run_index',?,1)",
                            (sid, path, role, MEMGRAPH.sha256_text("text")))
        # Outside the corpus or not, a copy that its live file contradicts must go.
        self.assertEqual(
            self._run_cli_expect_exit("verify-doc-index")[0]["unexpected_sources"],
            ["cv/changed.md", "docs/gone.md", "private/old.md"])

        self.assertEqual(self._run_cli("ingest-docs")["files_pruned"], 3)

        verify = self._run_cli("verify-doc-index")
        self.assertEqual((verify["ok"], verify["imported_sources"]), (True, 2))
        self.assertLessEqual({"run-001.md", "cv/same.md"}, set(self._sources()))


# Inherit the fixtures only, not the parent's test cases.
for _name in [n for n in dir(EndToEndLifecycleTests) if n.startswith("test_")]:
    setattr(SliceAndPruneTests, _name, None)
del EndToEndLifecycleTests
