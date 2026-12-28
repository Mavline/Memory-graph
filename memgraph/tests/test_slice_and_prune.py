"""Startup slice, pruning and retired-record rules on the canonical schema."""
from __future__ import annotations

import json
import os
import sqlite3
import tempfile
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
        outside = tempfile.TemporaryDirectory()
        self.addCleanup(outside.cleanup)
        self.lists = Path(outside.name).resolve()

    def _object(self, kind: str, text: str, ts: int) -> int:
        oid = MEMGRAPH.insert_object(self.db, kind, ts)
        MEMGRAPH.upsert_index_doc(self.db, oid, kind, text[:80], text, text, "", "", text, ts)
        self.db.execute("INSERT INTO memory_vec(rowid, embedding) VALUES (?, 'v')", (oid,))
        self.db.execute("INSERT INTO embedding_meta VALUES (?, 'h', 'm', 512, ?)", (oid, ts))
        return oid

    def _claim(self, kind: str, text: str, age_days: int, valid_until=None, *, actor="agent", scope="") -> int:
        ts = self.now - age_days * DAY
        oid = self._object("claim", text, ts)
        self.db.execute(
            "INSERT INTO claims(object_id, claim_type, statement, recorded_at, valid_until,"
            " created_at, updated_at) VALUES (?,?,?,?,?,?,?)",
            (oid, kind, text, ts, valid_until, ts, ts),
        )
        if kind in ("fact", "observation", "status") and actor:
            MEMGRAPH._record_provenance(self.db, oid, actor=actor, scope=scope, verbatim_text=text, ts=ts)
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

    def _list(self) -> Path:
        path = self.lists / f"due-{len(list(self.lists.glob('due-*')))}.txt"
        self._run_cli("prune", "--list", str(path))
        return path

    def _prune_all(self, edit=lambda text: text):
        """The whole flow: write the list, 'read' it (edit), apply it."""
        path = self._list()
        path.write_text(edit(path.read_text(encoding="utf-8")), encoding="utf-8")
        return self._run_cli("prune", "--apply", str(path))

    def _closed_spec(self, text: str) -> str:
        """A committed, indexed spec of a closed task, 40 days without an edit."""
        _git(self.repo, "init", "-q")
        spec = ".agent/tasks/WF-1/spec.md"
        self._write(spec, text)
        self._commit_all()
        self._run_cli("ingest-docs")
        self._task("WF-1", "done")
        self._age_sources()
        return spec

    def _age_sources(self) -> None:
        self.db.execute("UPDATE sources SET imported_at = ?", (self.now - 40 * DAY,))

    def _said(self, oid: int) -> str:
        """What recall and show say about a record found by "насос", besides its row."""
        hit = next(h for h in self._run_cli("recall", "насос")["hits"] if h["object_id"] == oid)
        doc = self._run_cli("show", str(oid))["object"]["index_doc"]
        return "\n".join([hit.get("summary") or hit["body"], hit["tags"], *map(str, doc.values())])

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
        MEMGRAPH.add_relation(self.db, new, "supersedes", old, allow_owner_override=True)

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
                self._claim("fact", "Owner instruction, quoted verbatim: x", 400, actor="owner"),
                self._claim("observation", "Распоряжение владельца: не трогать", 400, actor="owner"),
                self._claim("observation", "2026-11-12. Владелец уточнил: «так не надо»", 400, actor="owner"),
                self._claim("status", "Owner ratification on 2026-07-19: approved", 400, actor="owner")]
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
        log = [self._claim("fact", "Observed result: push done. Next safe action: verify", 200, scope="step_log"),
               self._claim("observation", "Наблюдаемый результат: готово. Следующее действие: пуш", 60, scope="step_log"),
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

    def test_a_text_shown_in_part_says_so_and_show_prints_it_whole(self) -> None:
        long, short = "насос " + "я" * 1900, "насос стоит\nна входе"
        whole, part = self._claim("fact", short, 1), self._claim("fact", long, 1)
        _git(self.repo, "init", "-q")
        self._write("docs/pump.md", "# Насос\n\nКоротко.\n\n## Подробно\n\n" + "насос " * 100)
        self._commit_all()
        self._run_cli("ingest-docs")

        def recall(*flags):
            return {h["object_id"]: h for h in self._run_cli("recall", "насос", *flags)["hits"]}

        no_api = mock.patch.object(MEMGRAPH, "call_embed", return_value=[0.0])
        no_api.start()
        self.addCleanup(no_api.stop)
        own = self._run_cli("write-decision", "--title", "насос", "--summary", "Меняем.",
                            "--decision", "Ставим другой, с запасом.")["object_id"]
        hits = recall()
        self.assertEqual((hits[whole]["summary"], "truncated" in hits[whole]), (short, False))
        self.assertEqual((hits[own]["summary"], "truncated" in hits[own]), ("Меняем.", False))
        self.assertIn("summary_only", hits[own])
        self.assertIn(f"show {own}", hits[own]["summary_only"])
        self.assertEqual((hits[part]["summary"], hits[part]["truncated"]),
                         (long[:1500] + "…", f"1500 of 1906 characters, whole text: show {part}"))
        self.assertEqual(self._run_cli("show", str(part))["object"]["typed"]["statement"], long)
        sections = [hits[row[0]] for row in self.db.execute("SELECT object_id FROM chunks ORDER BY chunk_order")]
        self.assertNotIn("truncated", sections[0])
        section = self._run_cli("show", str(sections[1]["object_id"]))["object"]["typed"]["body"]
        self.assertEqual((sections[1]["summary"], sections[1]["truncated"]),
                         (section[:300] + "…", f"300 of {len(section)} characters,"
                                               f" whole text: show {sections[1]['object_id']}"))

        MEMGRAPH.apply_prune(self.db, [whole, part])
        hits = recall("--archived")
        self.assertEqual((hits[whole]["text"], "truncated" in hits[whole]), (short, False))
        self.assertEqual((hits[part]["text"], hits[part]["truncated"]),
                         (long[:1500] + "…", f"1500 of 1906 characters, whole text: show {part}"))

    def test_a_record_without_a_summary_is_shown_by_its_text(self) -> None:
        with mock.patch.object(MEMGRAPH, "call_embed", return_value=[0.0]):
            long = self._run_cli("open-run", "--boundary", "насос " + "я" * 1900)["object_id"]
            short = self._run_cli("open-run", "--boundary", "насос стоит")["object_id"]
            hits = {h["object_id"]: h for h in self._run_cli("recall", "насос")["hits"]}
        self.assertEqual((hits[long]["summary"], hits[long]["truncated"]),
                         ("насос " + "я" * 1494 + "…", f"1500 of 1906 characters, whole text: show {long}"))
        self.assertEqual((hits[short]["summary"], "truncated" in hits[short]), ("насос стоит", False))

    def test_show_prints_each_text_once_and_keeps_what_only_the_index_says(self) -> None:
        start = "Насос " * 20
        with mock.patch.object(MEMGRAPH, "call_embed", return_value=[0.0]):
            claim = self._run_cli("write-claim", "--type", "fact", "--statement", start + "КОНЕЦ Факта")["object_id"]
            decision = self._run_cli(
                "write-decision", "--title", "Насос", "--summary", start + "КОНЕЦ Сводки",
                "--decision", start + "КОНЕЦ Решения", "--rationale", start + "КОНЕЦ Причины",
                "--consequences", start + "КОНЕЦ Следствия", "--relates-to", str(claim))["object_id"]
        _git(self.repo, "init", "-q")
        self._write("docs/pump.md", "# Насос\n\n" + start + "КОНЕЦ Раздела\n")
        self._commit_all()
        self._run_cli("ingest-docs")
        section = self.db.execute("SELECT object_id FROM chunks").fetchone()[0]
        for oid, texts in ((claim, ["факта"]), (section, ["раздела"]),
                           (decision, ["сводки", "решения", "причины", "следствия"])):
            shown = json.dumps(self._run_cli("show", str(oid)), ensure_ascii=False).casefold()
            self.assertEqual([shown.count("конец " + text) for text in texts], [1] * len(texts))

        # Scripts read the typed row and the edges, so all of both stays.
        shown = self._run_cli("show", str(claim))["object"]
        columns = {row[1] for row in self.db.execute("PRAGMA table_info(claims)")}
        self.assertEqual(set(shown["typed"]), columns - {"normalized_statement"})
        self.assertEqual([edge["source_object_id"] for edge in shown["relations"]["incoming"]], [decision])
        self.assertEqual(set(shown["index_doc"]), {"title", "tags", "aliases", "indexed_at"})

        self.db.execute("UPDATE index_docs SET body = 'Заменено решением 54. ' || body WHERE object_id = ?", (decision,))
        index_doc = self._run_cli("show", str(decision))["object"]["index_doc"]
        self.assertTrue(index_doc["body"].startswith("Заменено решением 54. "))
        self.assertNotIn("summary", index_doc)

    def test_a_task_is_shown_and_found_by_the_status_of_its_row(self) -> None:
        with mock.patch.object(MEMGRAPH, "call_embed", return_value=[0.0]):
            run = self._run_cli("open-run")["run_id"]
            new = self._run_cli(
                "open-wf", "--run", run, "--title", "насос", "--agent", "lead; coder",
                "--packet", "сбой при status=success", "--acceptance", "agent:lead; coder status:queued",
            )["object_id"]
            # An entry of an old import whose task has moved on since.
            self._task("WF-2", "accepted")
            old = self.db.execute("SELECT object_id FROM workflow_tasks WHERE wf_id='WF-2'").fetchone()[0]
            self.db.execute(
                "UPDATE index_docs SET title='насос', summary='planned | lead', tags='workflow_task planned lead',"
                " body='agent:lead status:planned\nacceptance:\nплан' WHERE object_id=?", (old,))
            self.assertIn("accepted | lead\nworkflow_task accepted lead", self._said(old))
            self.assertNotIn("planned", self._said(old))

            self.db.execute("UPDATE index_docs SET summary='Заменено WF-9. ' || summary, tags=tags || ',noprune'"
                            " WHERE object_id=?", (new,))
            for status in ("in_progress", "blocked", "accepted"):
                self._run_cli("wf-status", "--wf", "WF-1", "--status", status)
                self.assertIn(f"Заменено WF-9. agent=lead; coder status={status} packet=сбой при status=success\n"
                              f"agent:lead; coder,status:{status},noprune", self._said(new))
                self.assertNotIn("planned", self._said(new))

        # Search reads the stored words, so a transition brings all of them up to date, and only them.
        self.assertEqual(self.db.execute("SELECT rowid FROM memory_fts WHERE memory_fts MATCH 'planned'").fetchall(), [])
        self.assertLess({old, new}, {row[0] for row in self.db.execute(
            "SELECT rowid FROM memory_fts WHERE memory_fts MATCH 'accepted'")})
        self.assertIn("status:queued", self.db.execute("SELECT body FROM index_docs WHERE object_id=?", (new,)).fetchone()[0])
        self.assertEqual([event["details"] for event in self._run_cli("timeline", "--wf", "WF-1")["events"]],
                         ["opened WF-1: насос", "WF-1 -> in_progress", "WF-1 -> blocked", "WF-1 -> accepted"])

    def test_a_run_and_a_tranche_are_shown_and_found_by_the_status_of_their_rows(self) -> None:
        with mock.patch.object(MEMGRAPH, "call_embed", return_value=[0.0]):
            self._run_cli("open-tranche", "--tranche", "насос", "--milestone", "M1", "--scope", "git status:clean")
            new = self.db.execute("SELECT object_id FROM tranches").fetchone()[0]
            self.db.execute("UPDATE index_docs SET tags=tags || ',noprune' WHERE object_id=?", (new,))
            words = self._run_cli("open-run", "--title", "", "--tranche", "насос", "--boundary", "status:green насос")["object_id"]
            # Entries of an old import whose records have moved on since, and one of an open-run
            # that did not write the status.
            self._run("run-1", "stopped")
            self._run("run-2", "closed_accepted")
            self._run("run-3", "closed_accepted")
            stopped, accepted, silent = (row[0] for row in self.db.execute(
                "SELECT object_id FROM runs WHERE run_id IN ('run-1','run-2','run-3') ORDER BY run_id"))
            closed = self._object("tranche", "M1.R1", self.now)
            self.db.execute("INSERT INTO tranches(object_id, tranche_name, milestone, phase, opened_at, status)"
                            " VALUES (?,'M1.R1','M1','Step 5',?,'closed')", (closed, self.now))
            for oid, body, tags in (
                (stopped, "status:open\n[SCOPE]\ngit status:clean", "run open"),
                (accepted, "status:paused", "status:paused,tranche:насос"),
                (silent, "граница", "tranche:,noprune"),
                (closed, "milestone:M1 phase:Step 5 status:open\nscope:план", "status:open"),
            ):
                self.db.execute("UPDATE index_docs SET title='насос', summary='', body=?, tags=? WHERE object_id=?",
                                (body, tags, oid))
            now = {
                stopped: "status:stopped\n[SCOPE]\ngit status:clean\nrun stopped",
                accepted: "status:closed_accepted\nstatus:closed_accepted,tranche:насос",
                silent: "граница\nstatus:closed_accepted,tranche:,noprune",
                closed: "milestone:M1 phase:Step 5 status:closed\nscope:план\nstatus:closed",
                new: "M1\ntranche,status:open,noprune",
                words: "status:green насос\nstatus:open,tranche:насос",
            }
            for oid, text in now.items():
                self.assertTrue(self._said(oid).startswith(text), self._said(oid))
                self.assertNotRegex(self._said(oid), "paused" if oid in (new, words) else "open|paused")

            self._run_cli("close-tranche", "--tranche", "насос", "--status", "accepted")
            self._run_cli("close-run", "--run", "run-2", "--status", "closed_rejected")
            run_id = self.db.execute("SELECT run_id FROM runs WHERE object_id=?", (words,)).fetchone()[0]
            for status in ("paused", "closed_accepted"):
                self._run_cli("close-run", "--run", run_id, "--status", status)
                now[words] = f"status:green насос\nstatus:{status},tranche:насос"
                self.assertTrue(self._said(words).startswith(now[words]), self._said(words))
            now[new] = now[new].replace("open", "accepted")
            now[accepted] = now[accepted].replace("closed_accepted", "closed_rejected")
            for oid, text in now.items():
                self.assertTrue(self._said(oid).startswith(text), self._said(oid))

        # Closing brings the stored texts, which word search reads, up to date.
        for oid, text in now.items():
            summary, body, tags = self.db.execute(
                "SELECT summary, body, tags FROM index_docs WHERE object_id=?", (oid,)).fetchone()
            self.assertEqual(f"{summary or body}\n{tags}", text)
        for word, those in (("paused", set()), ("stopped", {stopped}), ("closed_accepted", {silent, words})):
            found = {row[0] for row in self.db.execute("SELECT rowid FROM memory_fts WHERE memory_fts MATCH ?", (word,))}
            self.assertEqual(found & now.keys(), those)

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
        path = self._list()
        head, *lines = path.read_text(encoding="utf-8").splitlines()
        self.assertEqual([line.split()[0] for line in lines], [f"#{i}" for i in (gone, keep, unread)])
        self.assertTrue(lines[0].endswith("status: очередь пуста"))
        self._run_cli_expect_exit("prune", "--list", str(path))  # never over the reader's marks

        path.write_text(f"{head}\n{lines[0]}\nзаметка читателя\n", encoding="utf-8")
        self.assertIn("line 3 is neither", self._run_cli_expect_exit("prune", "--apply", str(path))[0]["error"])
        self.assertTrue(self._in_search(gone))

        path.write_text(f"{head}\n{lines[0]}\n{lines[1].replace('Telnyx', 'Twilio')}\n", encoding="utf-8")
        error = self._run_cli_expect_exit("prune", "--apply", str(path))[0]["error"]
        self.assertIn(f"as written there: [{keep}]", error)  # not the text that was read
        self.assertTrue(self._in_search(gone))

        path.write_text(f"\ufeff{head}\r\n{lines[0]}\r\nkeep {lines[1]}\r\n", encoding="utf-8")
        done = self._run_cli("prune", "--apply", str(path))
        self.assertEqual((done["left_search"], done["kept"], done["untouched"]), (1, 1, 0))
        self.assertEqual([self._in_search(i) for i in (gone, keep, unread)], [False, True, True])
        # Read once, kept for good; the unread one is due again.
        self.assertEqual(self._run_cli("prune")["total"], 1)

        path.write_text(f"{head}\nkeep {lines[0]}\n", encoding="utf-8")  # too late: only --restore returns it
        done = self._run_cli("prune", "--apply", str(path))
        self.assertEqual((done["kept"], done["untouched"]), (0, 1))

    def test_what_is_no_longer_due_stays_and_keep_wins(self) -> None:
        linked, doubted, gone = (self._claim("status", text, 60) for text in ("a", "b", "c"))
        path = self._list()
        lines = path.read_text(encoding="utf-8").splitlines()
        path.write_text("\n".join([*lines, f"keep {lines[2]}"]), encoding="utf-8")
        MEMGRAPH.add_relation(self.db, self._decision("d"), "relates_to", linked)  # after the list

        done = self._run_cli("prune", "--apply", str(path))

        self.assertEqual((done["left_search"], done["kept"], done["untouched"]), (1, 1, 1))
        self.assertEqual([self._in_search(i) for i in (linked, doubted, gone)], [True, True, False])

    def test_a_list_of_another_database_is_refused(self) -> None:
        old = self._claim("status", "очередь пуста", 60)
        # a second worktree: the same records under the same numbers
        copy = self.lists / "worktree" / ".agent" / "memory.db"
        copy.parent.mkdir(parents=True)
        self.db.execute("VACUUM INTO ?", (str(copy),))
        with mock.patch.dict(os.environ, {"MEMGRAPH_REPO_ROOT": str(self.lists / "worktree")}):
            theirs = self._list()
        mine = self._list()
        head, line = mine.read_text(encoding="utf-8").splitlines()
        self.assertEqual(line, theirs.read_text(encoding="utf-8").splitlines()[1])

        for text in (theirs.read_text(encoding="utf-8"), f"{line}\n",
                     mine.read_text(encoding="utf-8") + theirs.read_text(encoding="utf-8")):
            theirs.write_text(text, encoding="utf-8")
            error = self._run_cli_expect_exit("prune", "--apply", str(theirs))[0]["error"]
            self.assertIn("write the list again", error)
            self.assertTrue(self._in_search(old))

        mine.write_text(f"{head}\n{line}\n{head}\n", encoding="utf-8")  # two parts joined again
        self.assertEqual(self._run_cli("prune", "--apply", str(mine))["left_search"], 1)

    def _list_refused(self, path: Path) -> None:
        error = self._run_cli_expect_exit("prune", "--list", str(path))[0]["error"]
        self.assertIn("inside a repository", error)
        self.assertFalse(path.exists())

    def test_the_list_is_never_written_into_the_repository(self) -> None:
        for folder in (self.repo, self.repo / ".agent", self.lists / ".." / self.repo.name):
            self._list_refused(folder / "due.txt")
        other_case = Path(str(self.repo).swapcase())
        if other_case.exists():  # the same folder on macOS and Windows
            self._list_refused(other_case / "due.txt")
        self._symlink_at(self.lists / "link", str(self.repo / ".agent"), target_is_directory=True)
        self._list_refused(self.lists / "link" / "due.txt")

    def test_a_worktree_inside_the_main_repository_writes_no_list_there(self) -> None:
        _git(self.repo, "init", "-q")
        worktree = self.repo / ".claude" / "worktrees" / "w1"
        (worktree / ".agent").mkdir(parents=True)
        self.db.execute("VACUUM INTO ?", (str(worktree / ".agent" / "memory.db"),))
        with mock.patch.dict(os.environ, {"MEMGRAPH_REPO_ROOT": str(worktree)}):
            self._list_refused(self.repo / "due.txt")

    def test_prune_respects_provenance_and_manual_retention(self) -> None:
        task = self._task("WF-1", "accepted")
        kept = [self._claim("observation", "Следующее действие: пуш. Пользователь: только чтение", 90),
                self._claim("fact", "Observed result: the user refused. Next action: stop", 400),
                self._claim("status", "Заказчик ответил", 90, actor=None), self._claim("status", "ВЛАДЕЛЕЦ: стоп", 90, actor="owner"),
                self._event("Владелец принял", "", 90, task), self._event("done", "ask the owner", 90, task),
                self._review("Оператор вернул на доработку", 90, task), self._review("ok", 90, task),
                self._event("принято", "", 90, task), self._event("связано", "", 90, task)]
        # A reviewer explicitly retained the historical references to the owner.
        self.db.executemany("UPDATE index_docs SET tags='noprune' WHERE object_id=?", [(i,) for i in kept[4:7]])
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
            self._write(path, "# Task\n\nBody.\n\n# More\u2028words\n\nBody.\n")
        self._commit_all()
        self._run_cli("ingest-docs")
        self.db.execute("UPDATE sources SET imported_at = imported_at - ?", (40 * DAY,))
        self._task("WF-1", "blocked")
        self._task("WF-2", "accepted")
        self._task("WF-3", "done", ".agent\\tasks\\folder")  # the folder stands for its spec
        self._task("WF-4", "done", specs["both"])
        self._task("WF-5", "paused", ".agent/tasks/both/")

        self.assertEqual(self._prune_all()["left_search"], 4)  # two specs of two sections
        verify = self._run_cli("verify-doc-index")
        self.assertEqual((verify["ok"], verify["archived_sources"]),
                         (True, [specs["WF-2"], specs["folder"]]))
        self.assertEqual(verify["active_chunks"], 6)

        self.db.execute("UPDATE workflow_tasks SET status='findings' WHERE wf_id='WF-2'")
        self.assertFalse(self._run_cli_expect_exit("verify-doc-index")[0]["ok"])
        self._run_cli("ingest-docs")
        verify = self._run_cli("verify-doc-index")
        self.assertEqual((verify["ok"], verify["active_chunks"]), (True, 8))

    def test_a_spec_is_listed_in_full_and_leaves_only_when_all_of_it_was_read(self) -> None:
        spec = self._closed_spec("# A\n\nПервый абзац.\n\n- второй\n\n# B\n\nТретий.\n")
        self._write(spec, "# A\n\nПервый абзац изменён.\n\n- второй\n\n# B\n\nТретий.\n")
        self._commit_all()
        self._run_cli("ingest-docs")  # section A now has the higher number
        self._age_sources()

        section = self.db.execute("SELECT object_id FROM chunks WHERE heading_path='B'").fetchone()[0]
        MEMGRAPH.add_relation(self.db, self._decision("d"), "relates_to", section)
        self.assertEqual(self._run_cli("prune")["total"], 0)  # a section in use holds the whole file
        self.db.execute("UPDATE relations SET status='retracted'")

        path = self._list()
        head, *lines = path.read_text(encoding="utf-8").splitlines()
        self.assertEqual([line.split(": ", 1)[1] for line in lines],
                         ["Первый абзац изменён. - второй", "Третий."])
        self.assertTrue(all(f" spec {spec} § " in line for line in lines))
        self.assertEqual(self._run_cli("prune")["total"], len(lines))

        path.write_text(f"{head}\n{lines[1]}\n", encoding="utf-8")  # section A was not read
        done = self._run_cli("prune", "--apply", str(path))
        self.assertEqual((done["left_search"], done["untouched"]), (0, 1))
        self.assertEqual(self._run_cli("verify-doc-index")["active_chunks"], 2)

        path.write_text("\n".join([head, *lines]), encoding="utf-8")
        self.assertEqual(self._run_cli("prune", "--apply", str(path))["left_search"], 2)

    def test_a_spec_with_a_hole_in_its_index_waits_for_the_repair(self) -> None:
        spec = self._closed_spec("# A\n\nBody.\n\n# B\n\nBody.\n\n# C\n\nBody.\n")
        section = dict(self.db.execute("SELECT heading_path, object_id FROM chunks"))
        MEMGRAPH.add_relation(self.db, self._decision("d"), "relates_to", section["C"])
        self.db.execute("UPDATE relations SET status='retracted'")
        self._write(spec, "# A\n\nBody.\n\n# B\n\nBody.\n")
        self._commit_all()
        self._run_cli("ingest-docs")  # C is out of the file and of search, only its evidence row stays
        self._age_sources()
        self.assertEqual(self._run_cli("prune")["total"], 2)

        self.db.execute("DELETE FROM index_docs WHERE object_id=?", (section["B"],))
        self.assertEqual(self._run_cli("prune")["total"], 0)  # B would leave unread
        self.assertEqual(self._run_cli("ingest-docs")["chunks_repaired"], 1)
        self._age_sources()
        self.assertEqual(self._run_cli("prune")["total"], 2)

    def test_a_kept_spec_stays_whole_until_its_file_changes(self) -> None:
        spec = self._closed_spec("# A\n\nBody.\n\n# B\n\nBody.\n")

        done = self._prune_all(lambda text: text.replace("\n#", "\nkeep #", 1))

        self.assertEqual((done["left_search"], done["kept"]), (0, 1))
        self.assertEqual(self._run_cli("prune")["total"], 0)
        self.assertEqual(self._run_cli("verify-doc-index")["active_chunks"], 2)

        self.db.execute("UPDATE index_docs SET tags='' WHERE object_id=(SELECT MAX(object_id) FROM chunks)")
        self.assertEqual(self._run_cli("prune")["total"], 0)  # the mark on one section holds the file

        # a repair of the index is no edit: the mark holds
        self.db.execute("DELETE FROM embedding_meta WHERE object_id IN (SELECT object_id FROM chunks)")
        self.assertEqual(self._run_cli("ingest-docs")["chunks_repaired"], 2)
        self._age_sources()
        self.assertEqual(self._run_cli("prune")["total"], 0)

        # an edit of one section makes the file a text that nobody has read
        self._write(spec, "# A\n\nBody.\n\n# B\n\nOther body.\n")
        self._commit_all()
        self._run_cli("ingest-docs")
        self.assertEqual(self._run_cli("prune")["total"], 0)  # its term starts again
        self._age_sources()
        self.assertEqual(self._run_cli("prune")["total"], 2)

    def test_restore_returns_events_and_reviews_as_well(self) -> None:
        task, run = self._task("WF-7", "accepted"), self._run("run-3", "closed_accepted")
        back = [self._claim("status", "Датчик показывает шесть бар", 60),
                self._event("WF-7 -> accepted :: тур открывает встречу", "открыть её по названию", 60, task),
                self._event("closed run-3", "", 60, run=run),
                self._review("Камера проверяется только на телефоне", 60, task)]
        spec = self._closed_spec("# A\n\nBody.\n")
        self.assertEqual(self._prune_all()["left_search"], 5)
        chunk = self.db.execute("SELECT object_id FROM chunks").fetchone()[0]

        error = self._run_cli_expect_exit("prune", "--restore", str(back[1]), str(chunk))[0]["error"]
        self.assertIn(f"[{chunk}]", error)
        self.assertIn("ingest-docs", error)
        self.assertFalse(self._in_search(back[1]))

        self.assertEqual(self._run_cli("prune", "--restore", *map(str, back))["restored"], 4)

        rows = dict(self.db.execute("SELECT object_id, title || ' / ' || body || ' / ' || tags FROM index_docs"))
        self.assertEqual(
            [rows[oid] for oid in back[1:]],
            ["checkpoint WF-7 / WF-7 -> accepted :: тур открывает встречу | next: открыть её по названию"
             " / checkpoint,noprune",
             "checkpoint run-3 / closed run-3 / checkpoint,noprune",
             "review lead_review WF-7 pass / Камера проверяется только на телефоне"
             " / verdict:pass,type:lead_review,noprune"])
        found = {row[0] for row in self.db.execute(
            "SELECT rowid FROM memory_fts WHERE memory_fts MATCH 'названию OR телефоне'")}
        self.assertEqual(found, {back[1], back[3]})
        for table, key in (("memory_vec", "rowid"), ("embedding_meta", "object_id")):
            have = {row[0] for row in self.db.execute(f"SELECT {key} FROM {table}")}
            self.assertLessEqual(set(back), have)
        self.assertEqual(self._run_cli("prune")["total"], 0)  # age no longer takes them
        self.assertEqual(self._run_cli("verify-doc-index")["archived_sources"], [spec])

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
        old = self._claim("rule", "Старое правило", 5)
        rule_text = f"Новое правило взамен #{old}"
        new = self._claim("rule", rule_text, 1)
        MEMGRAPH._record_provenance(self.db, new, actor="owner", verbatim_text=rule_text,
                                    verification_level="verified", verified_at=self.now)
        edge = ("--source", str(new), "--relation", "supersedes", "--target", str(old))
        log_dir = tempfile.TemporaryDirectory()
        self.addCleanup(log_dir.cleanup)
        log_file = Path(log_dir.name) / "owner-session.jsonl"
        ts_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(self.now + 60))
        sup_text = f"Замени правило #{old}: новое правило взамен #{old}"
        ret_text = f"Восстанови правило #{old}, замена была ошибочной."
        sup_text2 = f"Повторно замени правило #{old} новым правилом."
        log_file.write_text(
            json.dumps({
                "type": "USER_INPUT",
                "source": "USER_EXPLICIT",
                "created_at": ts_iso,
                "content": f"<USER_REQUEST>\n{sup_text}\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nLocal time\n</ADDITIONAL_METADATA>",
            }, ensure_ascii=False)
            + "\n"
            + json.dumps({
                "type": "USER_INPUT",
                "source": "USER_EXPLICIT",
                "created_at": ts_iso,
                "content": f"<USER_REQUEST>\n{ret_text}\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nLocal time\n</ADDITIONAL_METADATA>",
            }, ensure_ascii=False)
            + "\n"
            + json.dumps({
                "type": "USER_INPUT",
                "source": "USER_EXPLICIT",
                "created_at": ts_iso,
                "content": f"<USER_REQUEST>\n{sup_text2}\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nLocal time\n</ADDITIONAL_METADATA>",
            }, ensure_ascii=False)
            + "\n",
            encoding="utf-8",
        )
        log_file.write_text(json.dumps({"type":"session_meta", "payload":{"cwd":str(self.repo)}}) + "\n" + log_file.read_text())
        p_roots = mock.patch.object(MEMGRAPH, "_trusted_transcript", side_effect=lambda path: path.parent == Path(log_dir.name).resolve())
        p_roots.start()
        self.addCleanup(p_roots.stop)

        # Agent cannot link supersedes onto an owner rule
        _, code_wr = self._run_cli_expect_exit("write-relation", *edge)
        self.assertEqual(code_wr, 3)
        # Bare --verify-session-log shortcut on write-relation is rejected (requires scoped approval!)
        _, code_bare = self._run_cli_expect_exit(
            "write-relation", *edge, "--actor", "owner", "--reason", "bare log",
            "--verify-session-log", str(log_file), "--auth-verbatim", sup_text,
        )
        self.assertEqual(code_bare, 3)

        # Targeted verified approval authorizes write-relation
        app_sup = self._run_cli(
            "create-approval", "--actor", "owner", "--action", "supersede_directive",
            "--question", sup_text, "--answer", sup_text,
            "--decision-json", json.dumps({"kind": "replace", "project": self.repo.name, "target_id": old}),
            "--params", json.dumps({"target_id": old}),
            "--verify-session-log", str(log_file),
        )
        self._run_cli(
            "write-relation", *edge, "--actor", "owner",
            "--reason", "newer owner rule replaces old",
            "--approval-id", str(app_sup["approval_id"]),
        )
        # Agent retraction of a supersedes edge on an owner rule must be rejected.
        err, code = self._run_cli_expect_exit("retract-relation", *edge)
        self.assertEqual(code, 3)
        self.assertIn("authority violation", err["error"])
        # Owner-authorized retraction requires targeted verified approval.
        app_ret = self._run_cli(
            "create-approval", "--actor", "owner", "--action", "retract_relation",
            "--question", ret_text, "--answer", ret_text,
            "--decision-json", json.dumps({"kind": "restore", "project": self.repo.name, "target_id": old}),
            "--params", json.dumps({"target_id": old}),
            "--verify-session-log", str(log_file),
        )
        self.assertEqual(
            self._run_cli(
                "retract-relation",
                *edge,
                "--actor", "owner",
                "--reason", "mistaken supersede edge",
                "--approval-id", str(app_ret["approval_id"]),
            )["retracted"],
            1,
        )
        self.assertIn("Старое правило", MEMGRAPH.render_startup_slice(self.db))

        app_sup2 = self._run_cli(
            "create-approval", "--actor", "owner", "--action", "supersede_directive",
            "--question", sup_text2, "--answer", sup_text2,
            "--decision-json", json.dumps({"kind": "replace", "project": self.repo.name, "target_id": old}),
            "--params", json.dumps({"target_id": old}),
            "--verify-session-log", str(log_file),
        )
        self._run_cli(
            "write-relation", *edge, "--actor", "owner",
            "--reason", "newer owner rule replaces old again",
            "--approval-id", str(app_sup2["approval_id"]),
        )

        self.assertNotIn("Старое правило", MEMGRAPH.render_startup_slice(self.db))
        self.assertEqual(self.db.execute("SELECT status, retracted_at FROM relations").fetchall(),
                         [("active", None)])
        # Older/self record cannot supersede itself (rejected by authority freshness check)
        _, self_code = self._run_cli_expect_exit(
            "write-relation",
            "--source", str(old),
            "--relation", "supersedes",
            "--target", str(old),
            "--actor", "owner",
            "--reason", "invalid self supersede",
        )
        self.assertEqual(self_code, 3)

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
        MEMGRAPH.add_relation(self.db, ids[1], "supersedes", ids[0], allow_owner_override=True)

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
        text = (
            "--scope", "memory",
            "--source-file", "owner:2026-12-27",
            "--text", "запись",
            "--actor", "owner",
            "--permanence-reason", "постоянное правило владельца",
        )
        with mock.patch.object(MEMGRAPH, "call_embed", return_value=[0.0]):
            old = self._run_cli("write-policy", "--name", "каждый шаг", *text)["object_id"]
            self._run_cli_expect_exit(
                "write-policy", "--name", "этапы", "--retires", "1",
                "--retirement-reason", "неверный id", *text,
            )
            answer = f"Замени правило #{old}."
            with tempfile.TemporaryDirectory() as temp:
                log = Path(temp) / "owner.jsonl"
                log.write_text(json.dumps({"type":"USER_INPUT", "source":"USER_EXPLICIT", "cwd":str(self.repo),
                    "created_at":time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(self.now + 60)),
                    "content":answer}), encoding="utf-8")
                with mock.patch.object(MEMGRAPH, "_trusted_transcript", side_effect=lambda path: path == log.resolve()):
                    app = self._run_cli(
                        "create-approval", "--actor", "owner", "--action", "retire_policy",
                        "--question", answer, "--answer", answer,
                        "--decision-json", json.dumps({"project":self.repo.name, "kind":"replace", "target_id":old}),
                        "--params", json.dumps({"target_id":old}), "--verify-session-log", str(log))
                    with log.open("a", encoding="utf-8") as stream:
                        stream.write("\n" + json.dumps({"type":"USER_INPUT", "source":"USER_EXPLICIT",
                            "cwd":str(self.repo), "content":"запись"}) + "\n")
                    new = self._run_cli(
                        "write-policy", "--name", "этапы", "--retires", str(old),
                        "--approval-id", str(app["approval_id"]), "--verify-session-log", str(log),
                        "--retirement-reason", "владелец заменил правило", *text,
                    )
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
