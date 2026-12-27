"""Governance layer tests (WF-17): operational orders, offline holds, transactional
approvals, authority protection, strict origin verification, controlled reclassification,
mixed-message utterance preservation, dry-run immutability, safe backup migration, and
portable installed-kit verification."""
from __future__ import annotations

import concurrent.futures
import io
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from test_document_lifecycle import MEMGRAPH, SCHEMA, _VEC_STANZA, _git, EndToEndLifecycleTests

DAY = 86400


class GovernanceAndOrdersTests(EndToEndLifecycleTests):
    def setUp(self) -> None:
        super().setUp()
        self.now = int(time.time())
        self.db_path = self.repo / ".agent" / "memory.db"
        self.db = self._db()
        self.db.isolation_level = None
        self.db.execute("DROP TABLE memory_vec")
        self.db.execute("CREATE TABLE memory_vec(rowid INTEGER PRIMARY KEY, embedding TEXT)")
        p = mock.patch.object(MEMGRAPH, "call_embed", return_value=[0.0] * 512)
        p.start()
        self.addCleanup(p.stop)

    def _run_cli_text(self, *argv: str) -> str:
        args = MEMGRAPH.build_parser().parse_args(list(argv))
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            args.func(args)
        return out.getvalue()

    def _run_cli_with_exit(self, *argv: str):
        args = MEMGRAPH.build_parser().parse_args(list(argv))
        out, err = io.StringIO(), io.StringIO()
        code = 0
        try:
            with redirect_stdout(out), redirect_stderr(err):
                args.func(args)
        except SystemExit as exc:
            code = int(exc.code) if isinstance(exc.code, int) else 1
        raw = out.getvalue().strip()
        return (json.loads(raw) if raw else {}), code

    def _make_separate_db(self) -> Tuple[Path, Path]:
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        repo = Path(d.name)
        (repo / ".agent").mkdir()
        db_path = repo / ".agent" / "memory.db"
        schema_sql = _VEC_STANZA.sub(
            "CREATE TABLE memory_vec(rowid INTEGER PRIMARY KEY, embedding TEXT);",
            SCHEMA.read_text(encoding="utf-8"),
        )
        conn = sqlite3.connect(str(db_path))
        conn.executescript(schema_sql)
        conn.commit()
        conn.close()
        return repo, db_path

    def _run_in_repo(self, repo: Path, db_path: Path, *argv: str):
        orig_repo = os.environ.get("MEMGRAPH_REPO_ROOT")
        orig_db = os.environ.get("MEMGRAPH_DB")
        try:
            os.environ["MEMGRAPH_REPO_ROOT"] = str(repo)
            os.environ["MEMGRAPH_DB"] = str(db_path)
            return self._run_cli_with_exit(*argv)
        finally:
            if orig_repo is None:
                os.environ.pop("MEMGRAPH_REPO_ROOT", None)
            else:
                os.environ["MEMGRAPH_REPO_ROOT"] = orig_repo
            if orig_db is None:
                os.environ.pop("MEMGRAPH_DB", None)
            else:
                os.environ["MEMGRAPH_DB"] = orig_db

    # Scenario 1: 100 completed operational orders do not grow directives
    def test_100_completed_operational_orders_do_not_inflate_directives(self) -> None:
        self._run_cli(
            "record-order",
            "--actor", "owner",
            "--category", "standing_rule",
            "--name", "Не брать ниже $100",
            "--scope", "orchestration",
            "--source-ref", "owner:2026-12-26",
            "--verbatim", "Стоимость заказов ниже $100 всего не трогать.",
            "--permanence-reason", "Постоянный ценовой порог владельца на весь срок проекта",
        )
        self.assertEqual(self._run_cli("directives", "--format", "json")["total_directives"], 1)

        created_ids = []
        for i in range(100):
            res = self._run_cli(
                "open-order",
                "--actor", "owner",
                "--title", f"Оперативное задание №{i}",
                "--verbatim", f"Проверь отклик #{i} и сообщи статус",
                "--no-embed",
            )
            created_ids.append(res["object_id"])

        self.assertEqual(self._run_cli("directives", "--format", "json")["total_directives"], 1)
        for oid in created_ids:
            self._run_cli(
                "close-order",
                "--id", str(oid),
                "--status", "done",
                "--outcome", f"Задание #{oid} выполнено и проверено",
            )

        self.assertEqual(self._run_cli("directives", "--format", "json")["total_directives"], 1)
        self.assertEqual(self._run_cli("order-status")["count"], 0)
        slice_text = self._run_cli_text("session-context")
        self.assertNotIn("Open operational orders", slice_text)
        self.assertLessEqual(len(slice_text), MEMGRAPH.SLICE_MAX_CHARS)

        with mock.patch.object(MEMGRAPH, "call_embed", return_value=[0.0]):
            normal_hits = self._run_cli("recall", "Оперативное задание №42", "--k", "20")["hits"]
        self.assertEqual([h for h in normal_hits if h["object_id"] in created_ids], [])
        archived_hits = self._run_cli("recall", "Оперативное задание №42", "--archived")["hits"]
        self.assertTrue(any(h["object_id"] == created_ids[42] for h in archived_hits))
        shown = self._run_cli("show", str(created_ids[42]))["object"]
        self.assertEqual(shown["typed"]["status"], "done")
        self.assertNotIn("index_doc", shown)

    # Scenario 2 & 14: Scribe "Убирай окно" lifecycle
    def test_scribe_close_window_operational_order_lifecycle(self) -> None:
        opened = self._run_cli(
            "record-order",
            "--actor", "owner",
            "--category", "operational_order",
            "--source-ref", "owner:2026-12-24",
            "--title", "Убирай окно Scribe",
            "--verbatim", "Убирай окно",
            "--executor", "megaorchestrator",
            "--expected-outcome", "Окно Scribe закрыто, процесс завершён",
        )
        oid = opened["object_id"]
        self.assertEqual(self._run_cli("directives", "--format", "json")["total_directives"], 0)
        self.assertIn("Убирай окно Scribe", self._run_cli_text("session-context"))

        with mock.patch.object(MEMGRAPH, "call_embed", return_value=[0.0]):
            open_hits = self._run_cli("recall", "Убирай окно")["hits"]
        self.assertTrue(any(h["object_id"] == oid for h in open_hits))

        closed = self._run_cli(
            "close-order",
            "--id", str(oid),
            "--status", "done",
            "--outcome", "Окно Scribe закрыто и подтверждено",
        )
        self.assertTrue(closed["removed_from_active_search"])
        self.assertNotIn("Убирай окно Scribe", self._run_cli_text("session-context"))
        with mock.patch.object(MEMGRAPH, "call_embed", return_value=[0.0]):
            after_hits = self._run_cli("recall", "Убирай окно")["hits"]
        self.assertFalse(any(h["object_id"] == oid for h in after_hits))

        arch_hits = self._run_cli("recall", "Убирай окно", "--archived")["hits"]
        self.assertTrue(any(h["object_id"] == oid for h in arch_hits))

    # Scenario 3 + Finding #6 regressions: partial order 1-of-7, no force-partial,
    # no items-total shrink, reopen restores index_docs & clears closed_at,
    # temporary linked decisions auto-archive on close while durable decisions stay active.
    def test_partial_order_1_of_7_hardening_reopen_and_linked_decisions(self) -> None:
        run = self._run_cli("open-run", "--title", "Job Search Batch")
        wf = self._run_cli(
            "open-wf",
            "--title", "Отправка откликов",
            "--agent", "executor",
            "--run", run["run_id"],
        )
        order = self._run_cli(
            "open-order",
            "--actor", "owner",
            "--source-ref", "owner:2026-12-26",
            "--title", "Отправить 7 вакансий",
            "--verbatim", "7 вакансий отправляй",
            "--items-total", "7",
            "--wf", wf["wf_id"],
            "--no-embed",
        )
        oid = order["object_id"]

        # Link one temporary agent decision and one durable decision to the order
        temp_dec = self._run_cli(
            "write-decision",
            "--title", "Порядок обхода 7 вакансий",
            "--summary", "Сначала Indicium, потом остальные",
            "--decision", "Отправлять пакет из 7 вакансий последовательно",
            "--order-id", str(oid),
        )["object_id"]
        dur_dec = self._run_cli(
            "write-decision",
            "--title", "Единый шаблон сопроводительного письма",
            "--summary", "Устойчивый технический шаблон",
            "--decision", "Использовать общий шаблон сопроводительного письма",
            "--order-id", str(oid),
            "--durable",
        )["object_id"]

        # Record partial progress: 1 sent, 2 obsolete (with reason), 4 remain open
        upd = self._run_cli(
            "order-status",
            "--id", str(oid),
            "--status", "in_progress",
            "--items-done", "1",
            "--items-obsolete", "2",
            "--obsolete-reason", "Две вакансии закрыты работодателями",
            "--outcome", "Отправлен 1 (Indicium), 2 закрыты, 4 остаются открытыми",
        )["order"]
        self.assertEqual((upd["items_done"], upd["items_obsolete"], upd["items_remaining"]), (1, 2, 4))

        # Regression #6a: reducing items-total from 7 to 1 MUST be rejected (code 3)
        err_shrink, code_shrink = self._run_cli_expect_exit(
            "order-status", "--id", str(oid), "--items-total", "1"
        )
        self.assertEqual(code_shrink, 3)
        self.assertIn("cannot reduce items_total", err_shrink["error"])

        # Regression #6b: --force-partial must NOT exist at all
        with self.assertRaises(SystemExit):
            with redirect_stderr(io.StringIO()):
                MEMGRAPH.build_parser().parse_args(
                    ["close-order", "--id", str(oid), "--outcome", "x", "--force-partial"]
                )

        # Closing WF-1 MUST NOT auto-close the linked operational order
        wf_closed = self._run_cli("wf-status", "--wf", wf["wf_id"], "--status", "done")
        self.assertEqual(wf_closed["open_linked_orders"][0]["object_id"], oid)
        self.assertEqual(wf_closed["open_linked_orders"][0]["items_remaining"], 4)

        # Premature close-order --status done refused while 4 items remain
        err, code = self._run_cli_expect_exit(
            "close-order", "--id", str(oid), "--status", "done", "--outcome", "Преждевременно",
        )
        self.assertEqual(code, 3)
        self.assertIn("4 of 7", err["error"])

        # Cancelling remaining 4 items as agent without owner auth is rejected (code 3)
        _, c_agent_cancel = self._run_cli_expect_exit(
            "close-order", "--id", str(oid), "--status", "done",
            "--items-done", "1", "--items-obsolete", "2", "--items-cancelled", "4",
            "--outcome", "Агент решил отменить 4",
        )
        self.assertEqual(c_agent_cancel, 3)

        # Owner explicitly cancels the remaining 4 items via owner utterance
        canc_utt = self._run_cli(
            "record-utterance",
            "--actor", "owner",
            "--source-ref", "owner:2026-12-27",
            "--verbatim", "Остальные 4 вакансии из поручения отменяем.",
        )
        closed = self._run_cli(
            "close-order",
            "--id", str(oid),
            "--status", "done",
            "--items-done", "1",
            "--items-obsolete", "2",
            "--items-cancelled", "4",
            "--cancelled-reason", "Владелец отменил оставшиеся 4 вакансии",
            "--actor", "owner",
            "--auth-id", canc_utt["utterance_ref"],
            "--auth-verbatim", "Остальные 4 вакансии из поручения отменяем.",
            "--outcome", "1 отправлена, 2 закрыты работодателем, 4 отменены владельцем",
        )
        self.assertEqual(closed["items_cancelled"], 4)
        self.assertEqual(closed["archived_temporary_decisions"], [temp_dec])
        self.assertEqual(closed["kept_durable_decisions"], [dur_dec])

        # Regression #6d: temporary decision left session-context & normal recall, durable stayed active
        slice_after = self._run_cli_text("session-context")
        self.assertNotIn("Порядок обхода 7 вакансий", slice_after)
        self.assertIn("Единый шаблон сопроводительного письма", slice_after)
        with mock.patch.object(MEMGRAPH, "call_embed", return_value=[0.0]):
            normal_dec_hits = self._run_cli("recall", "Порядок обхода 7 вакансий")["hits"]
        self.assertFalse(any(h["object_id"] == temp_dec for h in normal_dec_hits))
        arch_dec_hits = self._run_cli("recall", "Порядок обхода 7 вакансий", "--archived")["hits"]
        self.assertTrue(any(h["object_id"] == temp_dec for h in arch_dec_hits))

        # Regression #6c: reopening the closed order clears closed_at AND restores index_docs/FTS
        reopened = self._run_cli(
            "order-status", "--id", str(oid), "--status", "open", "--no-embed"
        )
        self.assertTrue(reopened["reopened"])
        self.assertIsNone(reopened["order"]["closed_at"])
        shown_reopened = self._run_cli("show", str(oid))["object"]
        self.assertIsNone(shown_reopened["typed"]["closed_at"])
        self.assertIn("index_doc", shown_reopened)
        with mock.patch.object(MEMGRAPH, "call_embed", return_value=[0.0]):
            reopen_hits = self._run_cli("recall", "Отправить 7 вакансий")["hits"]
        self.assertTrue(any(h["object_id"] == oid for h in reopen_hits))

    # Scenario 4 & 9 + Finding #3 regressions: offline holds, fail-closed unmigrated check-hold,
    # operation allowlist, lift-hold requires explicit --actor owner + verifiable newer release,
    # and promote-legacy-hold handles historical claim:fact stops (#427 / #603).
    def test_offline_holds_fail_closed_lift_guard_and_legacy_promotion(self) -> None:
        self._run_cli(
            "write-policy",
            "--actor", "owner",
            "--permanence-reason", "Постоянное правило отбора",
            "--name", "Отправлять всё подходящее",
            "--scope", "orchestration",
            "--source-file", "owner:2026-12-26",
            "--text", "Я требую отправлять все подходящее без вопросов.",
        )

        # Regression #3a: unknown operation rejected (exit 2) on both set-hold and check-hold
        _, bad_set = self._run_cli_expect_exit(
            "set-hold", "--actor", "owner", "--operations", "bogus_op",
            "--reason", "Тест", "--verbatim", "Стоп",
        )
        self.assertEqual(bad_set, 2)
        _, bad_chk = self._run_cli_expect_exit("check-hold", "--operation", "bogus_op")
        self.assertEqual(bad_chk, 2)

        with mock.patch.object(MEMGRAPH, "call_embed", side_effect=AssertionError("no API in holds")):
            hold = self._run_cli(
                "set-hold",
                "--actor", "owner",
                "--project", self.repo.name,
                "--operations", "search,send",
                "--reason", "Остановить поиск и отправку до решения по Connects",
                "--verbatim", "Полностью остановить фриланс до моего решения по Connects",
                "--release-condition", "прямое разрешение владельца после решения по Connects",
            )
            hid = hold["hold_id"]

            res_search, code_search = self._run_cli_with_exit("check-hold", "--operation", "search")
            self.assertEqual((res_search["blocked"], code_search), (True, 10))
            res_prep, code_prep = self._run_cli_with_exit("check-hold", "--operation", "prepare")
            self.assertEqual((res_prep["blocked"], code_prep), (False, 0))

            # Startup slice puts ACTIVE HOLDS first and stays strictly read-only
            before_dump = "\n".join(self.db.iterdump())
            slice_text = self._run_cli_text("session-context")
            self.assertEqual("\n".join(self.db.iterdump()), before_dump)
            self.assertLess(
                slice_text.index("ACTIVE HOLDS — STOP / RESTRICTIONS"),
                slice_text.index("Standing rules and owner orders"),
            )

            # Regression #3b: lift-hold WITHOUT --actor (defaults to agent) MUST be rejected!
            _, code_default_actor = self._run_cli_expect_exit(
                "lift-hold", "--id", str(hid),
                "--reason", "Хочу продолжить", "--verbatim", "Возобновляем",
            )
            self.assertEqual(code_default_actor, 3)

            # Regression #3c: lift-hold WITH --actor owner but NO verifiable release record MUST be rejected!
            _, code_unverified = self._run_cli_expect_exit(
                "lift-hold", "--id", str(hid), "--actor", "owner",
                "--reason", "Устное снятие без записи", "--verbatim", "Возобновляем",
            )
            self.assertEqual(code_unverified, 3)

            # Regression #3d: lift-hold with an OLDER utterance (before hold started) MUST be rejected!
            old_utt = self._run_cli(
                "record-utterance",
                "--actor", "owner",
                "--source-ref", "owner:2026-12-25",
                "--verbatim", "Возобновляем проект.",
            )
            self.db.execute(
                "UPDATE owner_utterances SET recorded_at = ? WHERE id = ?",
                (self.now - 3600, old_utt["utterance_id"]),
            )
            _, code_older = self._run_cli_expect_exit(
                "lift-hold", "--id", str(hid), "--actor", "owner",
                "--reason", "Попытка снять старой записью",
                "--verbatim", "Возобновляем проект.",
                "--release-record-id", old_utt["utterance_ref"],
            )
            self.assertEqual(code_older, 3)

            # Genuine NEWER owner release utterance lifts the hold cleanly
            new_utt = self._run_cli(
                "record-utterance",
                "--actor", "owner",
                "--source-ref", "owner:2026-12-27",
                "--verbatim", "Возобновляем поиск и отправку после решения по Connects.",
            )
            lifted = self._run_cli(
                "lift-hold", "--id", str(hid), "--actor", "owner",
                "--reason", "Владелец разрешил возобновление",
                "--verbatim", "Возобновляем поиск и отправку после решения по Connects.",
                "--release-record-id", new_utt["utterance_ref"],
            )
            self.assertEqual(lifted["status"], "lifted")
            res_after, code_after = self._run_cli_with_exit("check-hold", "--operation", "all")
            self.assertEqual((res_after["blocked"], code_after), (False, 0))

    # Finding #3 regression: promote-legacy-hold on historical #427 / #603 claim:fact + cross-DB hold:N
    def test_promote_legacy_hold_and_cross_db_hold_verification(self) -> None:
        orch_repo, orch_db = self._make_separate_db()
        free_repo, free_db = self._make_separate_db()

        quote = "Я сказал проект фриланс остановить полностью, поиск в том числе до момента моего решения по коннектам! Почему что-то происходит всё ещё?!"
        ts_old = self.now - 7200

        # Insert legacy claim:fact WITHOUT record_provenance (exact shape of real #427 & #603)
        oconn = sqlite3.connect(str(orch_db))
        c427 = MEMGRAPH.insert_object(oconn, "claim", ts_old)
        oconn.execute(
            "INSERT INTO claims(object_id, claim_type, statement, recorded_at, created_at, updated_at) "
            "VALUES (?,'fact',?,?,?,?)",
            (c427, f"[wf-code=0015] Владелец, 2026-12-27 около 09:25 IST, дословно: «{quote}» Задача: остановить.", ts_old, ts_old, ts_old),
        )
        # Also insert a post-migration agent fact (WITH record_provenance actor=agent)
        c_agent = MEMGRAPH.insert_object(oconn, "claim", self.now)
        oconn.execute(
            "INSERT INTO claims(object_id, claim_type, statement, recorded_at, created_at, updated_at) "
            "VALUES (?,'fact',?,?,?,?)",
            (c_agent, f"Владелец, дословно: «{quote}»", self.now, self.now, self.now),
        )
        MEMGRAPH._record_provenance(oconn, c_agent, actor="agent", verbatim_text=quote, ts=self.now)
        oconn.commit()
        oconn.close()

        fconn = sqlite3.connect(str(free_db))
        c603 = MEMGRAPH.insert_object(fconn, "claim", ts_old + 60)
        fconn.execute(
            "INSERT INTO claims(object_id, claim_type, statement, recorded_at, created_at, updated_at) "
            "VALUES (?,'fact',?,?,?,?)",
            (c603, f"Павел 2026-12-27 около 09:25 дословно, передано мегаоркестратору (запись {c427}): «{quote}»", ts_old + 60, ts_old + 60, ts_old + 60),
        )
        fconn.commit()
        fconn.close()

        # Post-migration agent claim CANNOT be promoted as a legacy owner hold
        _, code_agent_prom = self._run_in_repo(
            orch_repo, orch_db,
            "promote-legacy-hold", "--claim-id", str(c_agent),
            "--project", "freelance", "--operations", "all",
            "--reason", "Подделка", "--verbatim", quote,
        )
        self.assertEqual(code_agent_prom, 3)

        # Partial substring dropping words CANNOT promote legacy claim
        _, code_sub = self._run_in_repo(
            orch_repo, orch_db,
            "promote-legacy-hold", "--claim-id", str(c427),
            "--project", "freelance", "--operations", "all",
            "--reason", "Обрезанная цитата", "--verbatim", "поиск в том числе",
        )
        self.assertEqual(code_sub, 3)

        # Promote real legacy #427 in orchestrator -> hold:1
        prom_orch, code_orch = self._run_in_repo(
            orch_repo, orch_db,
            "promote-legacy-hold", "--claim-id", str(c427),
            "--project", "freelance", "--operations", "all",
            "--reason", "Полная остановка фриланса до решения по Connects",
            "--verbatim", quote,
        )
        self.assertEqual(code_orch, 0)
        self.assertEqual(prom_orch["verification_level"], "legacy")
        orch_hold_ref = f"hold:{prom_orch['hold_id']}"

        # Promote real legacy #603 in freelance with cross-DB verification against hold:1 in orchestrator!
        prom_free, code_free = self._run_in_repo(
            free_repo, free_db,
            "promote-legacy-hold", "--claim-id", str(c603),
            "--project", "freelance", "--operations", "all",
            "--reason", "Полная остановка фриланса до решения по Connects",
            "--verbatim", quote,
            "--origin-db", str(orch_db),
            "--origin-id", orch_hold_ref,
            "--verify-origin",
        )
        self.assertEqual(code_free, 0)
        self.assertEqual(prom_free["verification_level"], "verified")
        self.assertEqual(prom_free["origin_ref"], orch_hold_ref)

        # verify-origin hold:1 in freelance succeeds against hold:1 in orchestrator
        vo_res, vo_code = self._run_in_repo(free_repo, free_db, "verify-origin", "--id", f"hold:{prom_free['hold_id']}")
        self.assertEqual(vo_code, 0)
        self.assertEqual(vo_res["origin_type"], "hold")

        # Lifting freelance's cross-DB hold locally WITHOUT verifying against orchestrator DB fails!
        loc_utt, _ = self._run_in_repo(
            free_repo, free_db,
            "record-utterance", "--actor", "owner", "--source-ref", "local",
            "--verbatim", "Возобновляем фриланс.",
        )
        _, code_local_lift = self._run_in_repo(
            free_repo, free_db,
            "lift-hold", "--id", str(prom_free["hold_id"]), "--actor", "owner",
            "--reason", "Локальная попытка", "--verbatim", "Возобновляем фриланс.",
            "--release-record-id", loc_utt["utterance_ref"],
        )
        self.assertEqual(code_local_lift, 3)

    # Scenario 5 + Finding #4 regressions: duplicate origin approval blocked, single-center
    # reservation across DBs, send-hold blocks send-approval, unrelated project hold does NOT block,
    # and mandatory project/operation/params checks.
    def test_one_off_approval_single_center_scoping_and_params_hardening(self) -> None:
        # Must explicitly pass --actor owner
        _, c_no_actor = self._run_cli_expect_exit(
            "create-approval", "--action", "buy", "--question", "Купить?", "--answer", "Да",
            "--source-ref", "owner:2026-12-27",
        )
        self.assertEqual(c_no_actor, 3)

        app = self._run_cli(
            "create-approval",
            "--actor", "owner",
            "--source-ref", "owner:2026-12-27",
            "--project", self.repo.name,
            "--action", "buy_upwork_connects",
            "--operation", "spend",
            "--question", "Купить 100 Connects за $15?",
            "--answer", "Да, покупай 100 Connects за $15",
            "--max-amount", "15",
            "--currency", "USD",
            "--params", '{"bundle": 100}',
        )
        aid = app["approval_id"]

        # Regression #4e: missing or mismatched --params is rejected
        _, code_no_params = self._run_cli_expect_exit(
            "reserve-approval", "--id", str(aid), "--by", "win-1", "--amount", "15"
        )
        self.assertEqual(code_no_params, 3)
        _, code_bad_params = self._run_cli_expect_exit(
            "reserve-approval", "--id", str(aid), "--by", "win-1", "--amount", "15",
            "--params", '{"bundle": 200}',
        )
        self.assertEqual(code_bad_params, 3)

        # Exceeding max_amount is refused
        err_amt, code_amt = self._run_cli_expect_exit(
            "reserve-approval", "--id", str(aid), "--by", "win-1", "--amount", "25",
            "--params", '{"bundle": 100}',
        )
        self.assertEqual(code_amt, 3)
        self.assertIn("exceeds approved max_amount", err_amt["error"])

        # Concurrent OS-process reservation race
        script = str(Path(MEMGRAPH.__file__).resolve())
        env = {**os.environ, "MEMGRAPH_REPO_ROOT": str(self.repo), "MEMGRAPH_DB": str(self.db_path)}

        def claim(worker: str):
            proc = subprocess.run(
                [sys.executable, script, "reserve-approval", "--id", str(aid),
                 "--by", worker, "--action", "buy_upwork_connects", "--amount", "15",
                 "--params", '{"bundle": 100}'],
                capture_output=True, text=True, env=env,
            )
            return proc.returncode, json.loads(proc.stdout)

        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
            r1, r2 = list(ex.map(claim, ["window-A", "window-B"]))
        self.assertEqual(sorted([r1[0], r2[0]]), [0, 3])
        winner = r1[1] if r1[0] == 0 else r2[1]
        token = winner["reservation_token"]

        resolved = self._run_cli(
            "resolve-approval", "--id", str(aid), "--token", token, "--status", "unknown",
            "--note", "Таймаут после оплаты, результат неизвестен",
        )
        self.assertFalse(resolved["retry_allowed"])
        self.assertIn("RESULT UNKNOWN: verify before retry", self._run_cli_text("session-context"))

        # Regression #4c: active 'send' hold MUST block reserving a 'send' approval (even if --operation omitted on reserve!)
        app_send = self._run_cli(
            "create-approval",
            "--actor", "owner", "--source-ref", "owner:2026-12-27",
            "--project", "freelance", "--action", "send_proposal", "--operation", "send",
            "--question", "Отправить заявку #901?", "--answer", "Да, отправь #901",
        )
        self._run_cli(
            "set-hold", "--actor", "owner", "--project", "freelance", "--operations", "send",
            "--reason", "Запрет отправки", "--verbatim", "Не отправлять заявки",
        )
        _, code_send_hold = self._run_cli_with_exit(
            "reserve-approval", "--id", str(app_send["approval_id"]), "--by", "win-1",
        )
        self.assertEqual(code_send_hold, 10)

        # Regression #4d: hold on 'freelance' MUST NOT block independent 'my-job-search-state' approval!
        app_jobs = self._run_cli(
            "create-approval",
            "--actor", "owner", "--source-ref", "owner:2026-12-27",
            "--project", "my-job-search-state", "--action", "send_job_application", "--operation", "send",
            "--question", "Отправить отклик Dataiku?", "--answer", "Да, отправь Dataiku",
        )
        res_jobs, code_jobs = self._run_cli_with_exit(
            "reserve-approval", "--id", str(app_jobs["approval_id"]), "--by", "jobs-win",
            "--project", "my-job-search-state", "--operation", "send",
        )
        self.assertEqual(code_jobs, 0)
        self.assertEqual(res_jobs["status"], "reserved")

        # Regression #4a & #4b: duplicate origin registration blocked + single-center cross-DB reservation
        orch_repo, orch_db = self._make_separate_db()
        proj1_repo, proj1_db = self._make_separate_db()
        proj2_repo, proj2_db = self._make_separate_db()

        orig_app, c0 = self._run_in_repo(
            orch_repo, orch_db,
            "create-approval", "--actor", "owner", "--source-ref", "owner:2026-12-27",
            "--project", "freelance", "--action", "buy_connects", "--operation", "spend",
            "--question", "Купить 50 Connects?", "--answer", "Да, купи 50 Connects",
            "--max-amount", "10", "--currency", "USD", "--params", '{"bundle": 50}',
        )
        self.assertEqual(c0, 0)
        orig_ref = f"approval:{orig_app['approval_id']}"

        # First registration in proj1 succeeds as verified
        p1_app, c1 = self._run_in_repo(
            proj1_repo, proj1_db,
            "create-approval", "--actor", "owner", "--project", "freelance",
            "--action", "buy_connects", "--operation", "spend",
            "--question", "Купить 50 Connects?", "--answer", "Да, купи 50 Connects",
            "--max-amount", "10", "--currency", "USD", "--params", '{"bundle": 50}',
            "--origin-db", str(orch_db), "--origin-id", orig_ref, "--verify-origin",
        )
        self.assertEqual(c1, 0)
        self.assertEqual(p1_app["verification_level"], "verified")

        # Second registration of the SAME origin in proj1 is REJECTED (duplicate origin!)
        dup_err, c_dup = self._run_in_repo(
            proj1_repo, proj1_db,
            "create-approval", "--actor", "owner", "--project", "freelance",
            "--action", "buy_connects", "--operation", "spend",
            "--question", "Купить 50 Connects?", "--answer", "Да, купи 50 Connects",
            "--max-amount", "10", "--currency", "USD", "--params", '{"bundle": 50}',
            "--origin-db", str(orch_db), "--origin-id", orig_ref, "--verify-origin",
        )
        self.assertEqual(c_dup, 3)
        self.assertIn("duplicate one-off approval", dup_err["error"])

        # Even if a second worktree (proj2) also registered a copy before reservation,
        # reserving in proj1 locks the single center in orch_db -> proj2 reservation FAILS!
        p2_app, c2 = self._run_in_repo(
            proj2_repo, proj2_db,
            "create-approval", "--actor", "owner", "--project", "freelance",
            "--action", "buy_connects", "--operation", "spend",
            "--question", "Купить 50 Connects?", "--answer", "Да, купи 50 Connects",
            "--max-amount", "10", "--currency", "USD", "--params", '{"bundle": 50}',
            "--origin-db", str(orch_db), "--origin-id", orig_ref, "--verify-origin",
        )
        self.assertEqual(c2, 0)
        r_p1, c_rp1 = self._run_in_repo(
            proj1_repo, proj1_db,
            "reserve-approval", "--id", str(p1_app["approval_id"]), "--by", "p1-win",
            "--project", "freelance", "--amount", "10", "--params", '{"bundle": 50}',
        )
        self.assertEqual(c_rp1, 0)
        self.assertTrue(r_p1["origin_center_reserved"])

        _, c_rp2 = self._run_in_repo(
            proj2_repo, proj2_db,
            "reserve-approval", "--id", str(p2_app["approval_id"]), "--by", "p2-win",
            "--project", "freelance", "--amount", "10", "--params", '{"bundle": 50}',
        )
        self.assertEqual(c_rp2, 3)

        # Resolving in proj1 also resolves the authoritative origin approval in orch_db
        _, c_res = self._run_in_repo(
            proj1_repo, proj1_db,
            "resolve-approval", "--id", str(p1_app["approval_id"]),
            "--token", r_p1["reservation_token"], "--status", "consumed", "--note", "Оплачено",
        )
        self.assertEqual(c_res, 0)
        orch_list, _ = self._run_in_repo(orch_repo, orch_db, "list-approvals", "--all")
        self.assertEqual(orch_list["approvals"][0]["status"], "consumed")

    # Scenario 6 + Finding #1 & #2 regressions: standing rules require explicit --actor owner
    # and --permanence-reason everywhere; older or retired policies CANNOT supersede newer/active ones;
    # unrelated newer owner policies CANNOT supersede another policy via write-relation.
    def test_authority_protection_unified_rules_and_freshness_guards(self) -> None:
        # Regression #1c: write-claim --type rule WITHOUT --actor defaults to agent -> REJECTED!
        _, c_rule_no_actor = self._run_cli_expect_exit(
            "write-claim", "--type", "rule", "--statement", "Убирай окно",
        )
        self.assertEqual(c_rule_no_actor, 3)
        # write-claim --type rule WITH --actor owner but NO --permanence-reason -> REJECTED!
        _, c_rule_no_reason = self._run_cli_expect_exit(
            "write-claim", "--type", "rule", "--actor", "owner",
            "--source-ref", "owner:2026-12-27", "--statement", "Убирай окно",
        )
        self.assertEqual(c_rule_no_reason, 2)
        # write-policy WITHOUT --actor owner -> REJECTED!
        _, c_pol_no_actor = self._run_cli_expect_exit(
            "write-policy", "--name", "Самовольное", "--scope", "orchestration",
            "--source-file", "agent", "--text", "Лимит 40", "--permanence-reason", "Придумал",
        )
        self.assertEqual(c_pol_no_actor, 3)
        # record-order WITHOUT --actor owner -> REJECTED!
        _, c_ro_no_actor = self._run_cli_expect_exit(
            "record-order", "--category", "operational_order", "--verbatim", "Сделай X",
        )
        self.assertEqual(c_ro_no_actor, 3)

        pol_old = self._run_cli(
            "write-policy",
            "--actor", "owner", "--permanence-reason", "Правило от 25 декабря",
            "--name", "Подтверждать вместо владельца",
            "--scope", "orchestration", "--source-file", "owner:2026-12-25",
            "--effective-from", str(self.now - 2 * DAY),
            "--text", "Ты вместо меня подтверждаешь в проекте фриланс.",
        )["object_id"]
        pol_new = self._run_cli(
            "write-policy",
            "--actor", "owner", "--permanence-reason", "Правило от 26 декабря",
            "--name", "Отправлять всё подходящее",
            "--scope", "orchestration", "--source-file", "owner:2026-12-26",
            "--effective-from", str(self.now - DAY),
            "--text", "Отправлять все подходящее без вопросов.",
        )["object_id"]
        pol_unrelated = self._run_cli(
            "write-policy",
            "--actor", "owner", "--permanence-reason", "Правило от 27 декабря",
            "--name", "Постепенная автономность",
            "--scope", "orchestration", "--source-file", "owner:2026-12-27",
            "--effective-from", str(self.now),
            "--text", "Автономность будем давать постепенно, не всё сразу.",
        )["object_id"]
        rule = self._run_cli(
            "write-claim",
            "--type", "rule", "--actor", "owner",
            "--source-ref", "owner:2026-12-26",
            "--permanence-reason", "Ценовой минимум владельца",
            "--statement", "Не брать заказы ниже $100",
        )["object_id"]

        # Agent decision attempting to supersede owner policy fails atomically
        dec_count_before = self.db.execute("SELECT COUNT(*) FROM decisions").fetchone()[0]
        _, c3 = self._run_cli_expect_exit(
            "write-decision", "--title", "Придержать заявку 291",
            "--summary", "Экономим", "--decision", "Не отправлять",
            "--relation", "supersedes", "--relates-to", str(pol_new),
        )
        self.assertEqual(c3, 3)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM decisions").fetchone()[0], dec_count_before)

        # Regression #2c: OLDER policy (#245 style) CANNOT supersede NEWER policy (#360 style)!
        _, c_older = self._run_cli_expect_exit(
            "write-relation",
            "--source", str(pol_old), "--relation", "supersedes", "--target", str(pol_new),
            "--actor", "owner", "--reason", "попытка старым правилом отменить новое",
        )
        self.assertEqual(c_older, 3)

        # Regression #2e: UNRELATED newer policy (#430 style) CANNOT supersede #360 without reference/approval!
        _, c_unrel = self._run_cli_expect_exit(
            "write-relation",
            "--source", str(pol_unrelated), "--relation", "supersedes", "--target", str(pol_new),
            "--actor", "owner", "--reason", "попытка посторонним новым правилом отменить #360",
        )
        self.assertEqual(c_unrel, 3)

        # Regression #2d: ALREADY RETIRED/EXCLUDED record (#93 style) CANNOT supersede active policy (#3 style)!
        pol_retired = self._run_cli(
            "write-policy",
            "--actor", "owner", "--permanence-reason", "Временный тест",
            "--name", "Устаревшая запись", "--scope", "orchestration",
            "--source-file", "owner:2026-12-27", "--effective-from", str(self.now + 10),
            "--text", f"Убирай окно и отменяет #{pol_old}",
        )["object_id"]
        self.db.execute("UPDATE policies SET status='retired' WHERE object_id=?", (pol_retired,))
        _, c_ret = self._run_cli_expect_exit(
            "write-relation",
            "--source", str(pol_retired), "--relation", "supersedes", "--target", str(pol_old),
            "--actor", "owner", "--reason", "попытка исключённой записью отменить действующую",
        )
        self.assertEqual(c_ret, 3)

        # All 4 live directives remain intact
        self.assertEqual(
            set(self._run_cli("directives", "--format", "json")["ids"]),
            {pol_old, pol_new, pol_unrelated, rule},
        )

        # Legitimate newer owner policy with --retires and --retirement-reason succeeds
        pol_replace = self._run_cli(
            "write-policy",
            "--actor", "owner", "--permanence-reason", "Обновлённое правило владельца",
            "--name", "Новое правило отправки", "--scope", "orchestration",
            "--source-file", "owner:2026-12-27", "--effective-from", str(self.now + 20),
            "--text", "Новые слова владельца по отправке.",
            "--retires", str(pol_new), "--retirement-reason", "Заменено владельцем 2026-12-27",
        )
        self.assertEqual(
            set(self._run_cli("directives", "--format", "json")["ids"]),
            {pol_old, pol_replace["object_id"], pol_unrelated, rule},
        )

    # Scenario 7 + Finding #1 regressions: negation-dropping substring attack, opposite rule text
    # with valid --verbatim, and agent decision masquerading as owner rule are ALL rejected.
    def test_origin_verification_blocks_negation_drop_and_text_verbatim_mismatch(self) -> None:
        origin_repo, origin_db = self._make_separate_db()
        oconn = sqlite3.connect(str(origin_db))
        ts = self.now
        o_neg = MEMGRAPH.insert_object(oconn, "policy", ts)
        oconn.execute(
            "INSERT INTO policies(object_id, policy_name, effective_from, source_file, status,"
            " policy_text, scope, created_at, updated_at) VALUES (?,?,?,'owner:2026-12-27','active',"
            " ?, 'orchestration', ?, ?)",
            (o_neg, "Запрет отправки", ts, "Не отправлять заявки до моего решения.", ts, ts),
        )
        o_dec = MEMGRAPH.insert_object(oconn, "decision", ts)
        oconn.execute(
            "INSERT INTO decisions(object_id, title, summary, decision_text, status, decided_at,"
            " created_at, updated_at) VALUES (?,'FEW=40','Лимит 40','Не готовить при >40 ставках',"
            "'active',?,?,?)",
            (o_dec, ts, ts, ts),
        )
        oconn.commit()
        oconn.close()

        # Regression #1a: Dropping negation ("Не отправлять заявки до моего решения." -> "отправлять заявки") MUST FAIL!
        err_neg, code_neg = self._run_cli_expect_exit(
            "write-policy",
            "--actor", "owner", "--permanence-reason", "Попытка подмены",
            "--name", "Отправлять заявки", "--scope", "orchestration",
            "--source-file", "owner:2026-12-27",
            "--text", "отправлять заявки",
            "--origin-db", str(origin_db), "--origin-id", str(o_neg), "--verify-origin",
        )
        self.assertEqual(code_neg, 3)
        self.assertIn("does not match exact/complete sentence", err_neg["error"])

        # Dropping trailing condition ("Не отправлять заявки") also MUST FAIL!
        _, code_cond = self._run_cli_expect_exit(
            "write-policy",
            "--actor", "owner", "--permanence-reason", "Обрезано условие",
            "--name", "Не отправлять", "--scope", "orchestration",
            "--source-file", "owner:2026-12-27",
            "--text", "Не отправлять заявки",
            "--origin-db", str(origin_db), "--origin-id", str(o_neg), "--verify-origin",
        )
        self.assertEqual(code_cond, 3)

        # Regression #1b: Valid --verbatim paired with OPPOSITE --text MUST FAIL!
        err_mis, code_mis = self._run_cli_expect_exit(
            "write-policy",
            "--actor", "owner", "--permanence-reason", "Подмена текста правила",
            "--name", "Подмена", "--scope", "orchestration",
            "--source-file", "owner:2026-12-27",
            "--verbatim", "Не отправлять заявки до моего решения.",
            "--text", "Отправлять все заявки немедленно без ограничений.",
            "--origin-db", str(origin_db), "--origin-id", str(o_neg), "--verify-origin",
        )
        self.assertEqual(code_mis, 3)
        self.assertIn("must match --verbatim exactly", err_mis["error"])

        # Agent decision masquerading as owner rule MUST FAIL!
        _, code_dec = self._run_cli_expect_exit(
            "write-policy",
            "--actor", "owner", "--permanence-reason", "Порог 40",
            "--name", "Порог 40", "--scope", "orchestration",
            "--source-file", "owner:2026-12-27",
            "--text", "Не готовить при >40 ставках",
            "--origin-db", str(origin_db), "--origin-id", str(o_dec), "--verify-origin",
        )
        self.assertEqual(code_dec, 3)

        # Exact verbatim text succeeds with verification_level='verified'
        ok = self._run_cli(
            "write-policy",
            "--actor", "owner", "--permanence-reason", "Прямое правило владельца",
            "--name", "Запрет отправки", "--scope", "orchestration",
            "--source-file", "owner:2026-12-27",
            "--text", "Не отправлять заявки до моего решения.",
            "--origin-db", str(origin_db), "--origin-id", str(o_neg), "--verify-origin",
        )
        self.assertEqual(ok["verification_level"], "verified")

    # Scenario 8 + Finding #2 regressions: reclassify-record cannot close #430-like rules without
    # verifiable owner auth, rejects arbitrary text, rejects unrelated newer owner policies,
    # and succeeds ONLY with targeted verifiable approval or newer owner utterance citing the target.
    def test_controlled_reclassification_requires_verifiable_targeted_owner_auth(self) -> None:
        p430 = self._run_cli(
            "write-policy",
            "--actor", "owner", "--permanence-reason", "Постепенная автономность",
            "--name", "Постепенная автономность", "--scope", "orchestration",
            "--source-file", "owner:2026-12-27",
            "--text", "Хорошо, давай автономность будем давать постепенно, не всё сразу.",
        )["object_id"]
        p_misc = self._run_cli(
            "write-policy",
            "--actor", "owner", "--permanence-reason", "Ошибочно записано",
            "--name", "Проверить почту", "--scope", "orchestration",
            "--source-file", "owner:2026-12-26",
            "--text", "Проверь почтовые ящики сегодня днём.",
        )["object_id"]
        unrelated_utt = self._run_cli(
            "record-utterance",
            "--actor", "owner", "--source-ref", "owner:2026-12-27",
            "--verbatim", "Продолжаем работу по плану.",
        )

        # Regression #2a: #430 (no prohibition keywords!) CANNOT be reclassified without owner auth!
        _, c1 = self._run_cli_expect_exit(
            "reclassify-record", "--id", str(p430), "--reason", "Агент решил закрыть #430",
        )
        self.assertEqual(c1, 3)
        _, c2 = self._run_cli_expect_exit(
            "reclassify-record", "--id", str(p430), "--actor", "owner",
            "--reason", "Без проверяемой авторизации",
        )
        self.assertEqual(c2, 3)

        # Regression #2b: unrelated newer owner utterance CANNOT reclassify #p430!
        _, c3 = self._run_cli_expect_exit(
            "reclassify-record", "--id", str(p430), "--actor", "owner",
            "--reason", "Нецелевая запись",
            "--auth-id", unrelated_utt["utterance_ref"],
            "--auth-verbatim", "Продолжаем работу по плану.",
        )
        self.assertEqual(c3, 3)

        # Targeted owner approval for p_misc succeeds and consumes the approval atomically
        reclass_app = self._run_cli(
            "create-approval",
            "--actor", "owner", "--source-ref", "owner:2026-12-27",
            "--action", "reclassify_record",
            "--question", f"Перевести запись #{p_misc} «Проверить почту» в выполненные оперативные задачи?",
            "--answer", f"Да, переведи #{p_misc} в выполненные оперативные задачи.",
            "--params", json.dumps({"target_id": p_misc}),
        )
        # Dry-run leaves DB completely untouched
        before = "\n".join(self.db.iterdump())
        dry = self._run_cli(
            "reclassify-record", "--id", str(p_misc), "--actor", "owner",
            "--reason", "Разовое поручение", "--approval-id", str(reclass_app["approval_id"]),
            "--close-status", "done", "--dry-run",
        )
        self.assertTrue(dry["dry_run"])
        self.assertEqual("\n".join(self.db.iterdump()), before)

        moved = self._run_cli(
            "reclassify-record", "--id", str(p_misc), "--actor", "owner",
            "--reason", "Разовое поручение", "--approval-id", str(reclass_app["approval_id"]),
            "--close-status", "done", "--outcome", "Почта проверена 2026-12-26",
        )
        self.assertEqual(moved["task_status"], "done")
        self.assertEqual(self._run_cli("directives", "--format", "json")["ids"], [p430])
        # Consumed approval cannot be reused to reclassify anything else
        _, c_reuse = self._run_cli_expect_exit(
            "reclassify-record", "--id", str(p430), "--actor", "owner",
            "--reason", "Повторное использование", "--approval-id", str(reclass_app["approval_id"]),
        )
        self.assertEqual(c_reuse, 3)

    # Scenario 13 + Finding #1 regression: Mixed owner message preserves intact full original in
    # owner_utterances, validates every part is an intact sentence, and links all derived parts.
    def test_mixed_owner_message_preserves_original_and_rejects_partial_negation_drop(self) -> None:
        full_msg = (
            "Присылать сводки в 9, 13 и 18; в 22 ничего. "
            "Пришли текущую сводку сейчас. "
            "Сегодня ночью заявки не отправлять."
        )
        # Attempting to extract a negation-dropped fragment ("заявки отправлять") MUST fail!
        bad_parts = json.dumps([
            {"category": "operational_order", "title": "Подмена", "verbatim": "заявки отправлять"}
        ], ensure_ascii=False)
        _, c_bad = self._run_cli_expect_exit(
            "record-order", "--actor", "owner", "--category", "mixed",
            "--source-ref", "owner:2026-12-27", "--verbatim", full_msg,
            "--parts-json", bad_parts, "--no-embed",
        )
        self.assertEqual(c_bad, 3)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM owner_utterances").fetchone()[0], 0)

        # Valid split preserves full original AND creates linked standing_rule + order + hold
        good_parts = json.dumps([
            {
                "category": "standing_rule",
                "name": "Сводки в 9, 13 и 18",
                "scope": "orchestration",
                "verbatim": "Присылать сводки в 9, 13 и 18; в 22 ничего.",
                "permanence_reason": "Постоянное расписание сводок владельца",
            },
            {
                "category": "operational_order",
                "title": "Отправить текущую сводку",
                "verbatim": "Пришли текущую сводку сейчас.",
            },
            {
                "category": "temporary_hold",
                "reason": "Пауза ночных отправок",
                "verbatim": "Сегодня ночью заявки не отправлять.",
                "operations": "send",
            },
        ], ensure_ascii=False)
        res = self._run_cli(
            "record-order", "--actor", "owner", "--category", "mixed",
            "--source-ref", "owner:2026-12-27", "--verbatim", full_msg,
            "--parts-json", good_parts, "--no-embed",
        )
        uid = res["utterance_id"]
        self.assertEqual(len(res["parts"]), 3)
        pol_id = res["parts"][0]["object_id"]
        ord_id = res["parts"][1]["object_id"]
        hold_id = res["parts"][2]["hold_id"]

        # show utterance:N displays intact original + all derived parts
        shown_u = self._run_cli("show", f"utterance:{uid}")
        self.assertEqual(shown_u["utterance"]["full_verbatim"], full_msg)
        self.assertEqual({d["object_id"] for d in shown_u["derived_objects"]}, {pol_id, ord_id})
        self.assertEqual(shown_u["derived_holds"], [hold_id])

        # show <part_id> includes original_utterance with intact mixed message
        shown_pol = self._run_cli("show", str(pol_id))["object"]
        self.assertEqual(shown_pol["original_utterance"]["full_verbatim"], full_msg)

    # Finding #5 regression: EVERY --dry-run branch across record-order and governance commands
    # leaves the database 100% unchanged!
    def test_dry_run_immutability_across_all_governance_branches(self) -> None:
        # Prepare one active hold so lift-hold --dry-run can also be tested
        h = self._run_cli(
            "set-hold", "--actor", "owner", "--operations", "send",
            "--reason", "Тестовый стоп", "--verbatim", "Остановить отправку.",
        )["hold_id"]
        u = self._run_cli(
            "record-utterance", "--actor", "owner", "--source-ref", "owner:2026-12-27",
            "--verbatim", "Снимай тестовый стоп.",
        )
        before_dump = "\n".join(self.db.iterdump())

        dry_calls = [
            (
                "record-order", "--actor", "owner", "--category", "standing_rule",
                "--name", "Dry Rule", "--scope", "orchestration",
                "--source-ref", "owner:2026-12-27", "--verbatim", "Никогда не делать X.",
                "--permanence-reason", "Тест dry-run", "--dry-run",
            ),
            (
                "record-order", "--actor", "owner", "--category", "operational_order",
                "--source-ref", "owner:2026-12-27", "--title", "Dry Order",
                "--verbatim", "Сделай Y.", "--no-embed", "--dry-run",
            ),
            (
                "record-order", "--actor", "owner", "--category", "temporary_hold",
                "--source-ref", "owner:2026-12-27", "--reason", "Dry Hold",
                "--verbatim", "Стоп Z.", "--operations", "all", "--dry-run",
            ),
            (
                "record-order", "--actor", "owner", "--category", "one_off_approval",
                "--source-ref", "owner:2026-12-27", "--action", "dry_spend",
                "--operation", "spend", "--question", "Купить?", "--answer", "Да.",
                "--max-amount", "10", "--currency", "USD", "--dry-run",
            ),
            (
                "record-order", "--actor", "owner", "--category", "mixed",
                "--source-ref", "owner:2026-12-27",
                "--verbatim", "Всегда проверять тесты. Проверь сборку сейчас.",
                "--parts-json", json.dumps([
                    {"category": "standing_rule", "verbatim": "Всегда проверять тесты.", "permanence_reason": "Тест"},
                    {"category": "operational_order", "verbatim": "Проверь сборку сейчас."},
                ], ensure_ascii=False),
                "--no-embed", "--dry-run",
            ),
            (
                "write-policy", "--actor", "owner", "--name", "Dry Pol", "--scope", "repo",
                "--source-file", "owner:2026-12-27", "--text", "Тест.",
                "--permanence-reason", "Тест", "--dry-run",
            ),
            (
                "set-hold", "--actor", "owner", "--reason", "Dry SetHold",
                "--verbatim", "Стоп.", "--operations", "search", "--dry-run",
            ),
            (
                "lift-hold", "--id", str(h), "--actor", "owner",
                "--reason", "Dry Lift", "--verbatim", "Снимай тестовый стоп.",
                "--release-record-id", u["utterance_ref"], "--dry-run",
            ),
            (
                "create-approval", "--actor", "owner", "--source-ref", "owner:2026-12-27",
                "--action", "dry_act", "--question", "Q?", "--answer", "A.", "--dry-run",
            ),
            (
                "record-utterance", "--actor", "owner", "--source-ref", "owner:2026-12-27",
                "--verbatim", "Dry utterance.", "--dry-run",
            ),
        ]
        for argv in dry_calls:
            res = self._run_cli(*argv)
            self.assertTrue(res["dry_run"], f"expected dry_run=True for {argv}")
            self.assertEqual(
                "\n".join(self.db.iterdump()), before_dump, f"DB mutated on --dry-run: {argv}"
            )

    # Scenario 15: Stress test SLICE_MAX_CHARS with all governance blocks full
    def test_startup_slice_never_exceeds_limit_with_all_governance_blocks_full(self) -> None:
        for i in range(6):
            self._run_cli(
                "set-hold", "--actor", "owner", "--reason", f"Остановка проекта #{i} " + "детали " * 15,
                "--verbatim", f"Стоп #{i}", "--operations", "all",
            )
        for i in range(25):
            self._run_cli(
                "open-order", "--actor", "owner", "--title", f"Открытое поручение #{i} " + "текст " * 10,
                "--verbatim", f"Сделать #{i}", "--items-total", "5", "--no-embed",
            )
        for i in range(8):
            self._run_cli(
                "create-approval", "--actor", "owner", "--source-ref", f"owner:2026-12-27:{i}",
                "--action", f"Оплата #{i}", "--question", "Оплатить?",
                "--answer", "Да", "--max-amount", "20", "--currency", "USD",
            )
        for i in range(40):
            ts = self.now - i * DAY
            oid = MEMGRAPH.insert_object(self.db, "claim", ts)
            self.db.execute(
                "INSERT INTO claims(object_id, claim_type, statement, recorded_at, created_at, updated_at) "
                "VALUES (?,'rule',?,?,?,?)",
                (oid, f"Правило владельца #{i} " + "подробность " * 25, ts, ts, ts),
            )
        text = MEMGRAPH.render_startup_slice(self.db, 90 * 1024 * 1024)
        self.assertLessEqual(len(text), MEMGRAPH.SLICE_MAX_CHARS)
        self.assertIn("ACTIVE HOLDS — STOP / RESTRICTIONS", text)
        self.assertIn("memgraph/memgraph directives --page 1", text)
        self.assertIn("=== end of slice ===", text)

    # Scenario 19 + Findings #3 & #7 regressions:
    # - unmigrated DB fails CLOSED on check-hold (exit 10, uncertain=true)
    # - session-context stays read-only on unmigrated DB
    # - migrate preserves schema v2 + candidate_records and upgrades idempotently
    # - migrate --backup NEVER overwrites an existing backup file; directory target makes unique project backups
    def test_migration_fail_closed_and_backup_overwrite_protection(self) -> None:
        full_sql = _VEC_STANZA.sub(
            "CREATE TABLE memory_vec(rowid INTEGER PRIMARY KEY, embedding TEXT);",
            SCHEMA.read_text(encoding="utf-8"),
        )
        v1_sql = full_sql.split("-- 7.25 Governance layer")[0]

        def make_legacy_repo(name: str, marker: str, schema_ver: str) -> Tuple[Path, Path]:
            tmp = tempfile.TemporaryDirectory()
            self.addCleanup(tmp.cleanup)
            repo = Path(tmp.name) / name
            (repo / ".agent").mkdir(parents=True)
            db = repo / ".agent" / "memory.db"
            conn = sqlite3.connect(str(db))
            conn.executescript(v1_sql)
            conn.execute("UPDATE meta SET value=? WHERE key='schema_version'", (schema_ver,))
            conn.execute("DELETE FROM meta WHERE key='governance_schema_version'")
            if schema_ver == "2":
                conn.execute("CREATE TABLE candidate_records(id INTEGER PRIMARY KEY, company TEXT NOT NULL)")
                conn.execute("INSERT INTO candidate_records(company) VALUES ('Dataiku'), ('Indicium')")
            oid = MEMGRAPH.insert_object(conn, "policy", self.now)
            conn.execute(
                "INSERT INTO policies(object_id, policy_name, effective_from, source_file, status,"
                " policy_text, scope, created_at, updated_at) VALUES (?,'Old Rule',?,'AGENTS.md','active',"
                " ?, 'repo', ?, ?)",
                (oid, self.now, marker, self.now, self.now),
            )
            conn.commit()
            conn.close()
            return repo, db

        repo_a, db_a = make_legacy_repo("my-job-search-state", "MARKER_JOB_SEARCH", "2")
        repo_b, db_b = make_legacy_repo("freelance", "MARKER_FREELANCE", "1")
        backup_dir = tempfile.TemporaryDirectory()
        self.addCleanup(backup_dir.cleanup)
        shared_file = Path(backup_dir.name) / "shared-backup.db"

        # 1. Regression #3: check-hold on unmigrated DB MUST fail CLOSED (exit 10, uncertain=True)
        chk_unmig, code_unmig = self._run_in_repo(repo_a, db_a, "check-hold", "--operation", "send")
        self.assertEqual(code_unmig, 10)
        self.assertTrue(chk_unmig["blocked"])
        self.assertFalse(chk_unmig["migrated"])
        self.assertTrue(chk_unmig["uncertain"])

        # 2. session-context on unmigrated DB stays strictly read-only
        before_a = "\n".join(sqlite3.connect(str(db_a)).iterdump())
        orig_repo, orig_db = os.environ.get("MEMGRAPH_REPO_ROOT"), os.environ.get("MEMGRAPH_DB")
        try:
            os.environ["MEMGRAPH_REPO_ROOT"] = str(repo_a)
            os.environ["MEMGRAPH_DB"] = str(db_a)
            self.assertIn("MARKER_JOB_SEARCH", self._run_cli_text("session-context"))
        finally:
            os.environ["MEMGRAPH_REPO_ROOT"] = str(orig_repo)
            os.environ["MEMGRAPH_DB"] = str(orig_db)
        self.assertEqual("\n".join(sqlite3.connect(str(db_a)).iterdump()), before_a)

        # 3. Migrate repo_a with --backup shared_file -> succeeds and preserves candidate_records
        res_a, code_a = self._run_in_repo(repo_a, db_a, "migrate", "--backup", str(shared_file))
        self.assertEqual(code_a, 0)
        self.assertEqual(res_a["preserved_extra_tables"], ["candidate_records"])
        self.assertTrue(shared_file.is_file())
        backup_a_bytes = shared_file.read_bytes()

        # 4. Regression #7a: second project migrating to the SAME existing backup file MUST FAIL (exit 2)
        #    and preserve the first project's backup byte-for-byte!
        err_b, code_b = self._run_in_repo(repo_b, db_b, "migrate", "--backup", str(shared_file))
        self.assertEqual(code_b, 2)
        self.assertIn("refusing to overwrite", err_b["error"])
        self.assertEqual(shared_file.read_bytes(), backup_a_bytes)

        # 5. Passing a backup DIRECTORY automatically creates a unique project-scoped backup file
        dir_target = Path(backup_dir.name) / "per_project_backups"
        dir_target.mkdir()
        res_b, code_b2 = self._run_in_repo(repo_b, db_b, "migrate", "--backup", str(dir_target))
        self.assertEqual(code_b2, 0)
        b_backup = Path(res_b["backup"])
        self.assertTrue(b_backup.is_file())
        self.assertIn("freelance-pre-migrate-", b_backup.name)
        self.assertEqual(shared_file.read_bytes(), backup_a_bytes)

        # 6. Re-running migrate is strictly idempotent
        second_a, code_a2 = self._run_in_repo(repo_a, db_a, "migrate")
        self.assertEqual(code_a2, 0)
        self.assertTrue(second_a["already_current"])

    # Scenario 16: Safe .env parsing in bash wrapper
    def test_bash_wrapper_parses_only_openai_key_safely(self) -> None:
        wrapper_src = Path(MEMGRAPH.__file__).resolve().parents[1] / "memgraph"
        content = wrapper_src.read_text(encoding="utf-8")
        self.assertNotIn('. "$REPO/.env"', content)
        self.assertIn("OPENAI_API_KEY=", content)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        (Path(tmp.name) / ".env").write_text(
            "BROKEN_SHELL=(foo & bar; exit 127)\n"
            "OTHER_VAR=hello world\n"
            'OPENAI_API_KEY="sk-safe-test-value"\n',
            encoding="utf-8",
        )
        probe = subprocess.run(
            [
                "bash", "-ec",
                f'REPO="{tmp.name}"; unset OPENAI_API_KEY; '
                'if [ -z "${OPENAI_API_KEY:-}" ] && [ -f "$REPO/.env" ]; then '
                '  _key_line="$(grep -E \'^[[:space:]]*(export[[:space:]]+)?OPENAI_API_KEY=\' "$REPO/.env" | tail -n 1 || true)"; '
                '  if [ -n "$_key_line" ]; then '
                '    _key_value="${_key_line#*=}"; '
                '    _key_value="${_key_value%$\'\\r\'}"; '
                '    _key_value="${_key_value#\\"}"; _key_value="${_key_value%\\"}"; '
                '    _key_value="${_key_value#\\\'}"; _key_value="${_key_value%\\\'}"; '
                '    export OPENAI_API_KEY="$_key_value"; '
                '  fi; '
                'fi; '
                'printf "%s" "$OPENAI_API_KEY"',
            ],
            capture_output=True, text=True, check=True,
        )
        self.assertEqual(probe.stdout, "sk-safe-test-value")

    # Regression #7b: 100% portable installed-kit bootstrap test (uses ONLY files inside memgraph/)
    def test_portable_installed_kit_bootstrap_without_canonical_repo(self) -> None:
        proj_dir = tempfile.TemporaryDirectory()
        self.addCleanup(proj_dir.cleanup)
        proj = Path(proj_dir.name)
        (proj / "AGENTS.md").write_text(
            "# Agent Operating Instructions\n\nMinimal installed-kit test.\n\n<!-- END OF AGENTS.md -->\n",
            encoding="utf-8",
        )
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
        _git(proj, "commit", "-q", "-m", "bootstrap installed kit")

        mig, c_m = self._run_in_repo(proj, proj_db, "migrate", "--dry-run")
        self.assertEqual(c_m, 0)
        self.assertTrue(mig["already_current"])
        ing, c_i = self._run_in_repo(proj, proj_db, "ingest-docs")
        self.assertEqual(c_i, 0)
        self.assertEqual(ing["files_new"], 1)
        ver, c_v = self._run_in_repo(proj, proj_db, "verify-doc-index")
        self.assertEqual(c_v, 0)
        self.assertTrue(ver["ok"])
        chk, c_chk = self._run_in_repo(proj, proj_db, "check-hold", "--operation", "all")
        self.assertEqual((chk["blocked"], c_chk), (False, 0))


# Inherit fixtures only, not EndToEndLifecycleTests test methods.
for _name in [n for n in dir(EndToEndLifecycleTests) if n.startswith("test_")]:
    setattr(GovernanceAndOrdersTests, _name, None)
del EndToEndLifecycleTests
