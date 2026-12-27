"""Governance layer tests (WF-17): operational orders, offline holds, transactional
approvals, authority protection, origin verification, controlled reclassification,
idempotent migration (v1 and v2 with custom tables), and startup slice guarantees."""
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

from test_document_lifecycle import MEMGRAPH, EndToEndLifecycleTests, _git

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

    # Scenario 1: 100 completed operational orders do not grow directives
    def test_100_completed_operational_orders_do_not_inflate_directives(self) -> None:
        self._run_cli(
            "record-order",
            "--category", "standing_rule",
            "--name", "Не брать ниже $100",
            "--scope", "orchestration",
            "--verbatim", "Стоимость заказов ниже $100 всего не трогать.",
            "--permanence-reason", "Постоянный ценовой порог владельца на весь срок проекта",
        )
        base_directives = self._run_cli("directives", "--format", "json")["total_directives"]
        self.assertEqual(base_directives, 1)

        created_ids = []
        for i in range(100):
            res = self._run_cli(
                "open-order",
                "--title", f"Оперативное задание №{i}",
                "--verbatim", f"Проверь отклик #{i} и сообщи статус",
                "--no-embed",
            )
            created_ids.append(res["object_id"])

        # Directives remain 1 even while 100 operational orders are open
        self.assertEqual(
            self._run_cli("directives", "--format", "json")["total_directives"], 1
        )
        for oid in created_ids:
            self._run_cli(
                "close-order",
                "--id", str(oid),
                "--status", "done",
                "--outcome", f"Задание #{oid} выполнено и проверено",
            )

        self.assertEqual(
            self._run_cli("directives", "--format", "json")["total_directives"], 1
        )
        self.assertEqual(self._run_cli("order-status")["count"], 0)
        slice_text = self._run_cli_text("session-context")
        self.assertNotIn("Open operational orders", slice_text)
        self.assertLessEqual(len(slice_text), MEMGRAPH.SLICE_MAX_CHARS)

        # Ordinary recall returns none of the completed orders; archived recall finds them
        with mock.patch.object(MEMGRAPH, "call_embed", return_value=[0.0]):
            normal_hits = self._run_cli("recall", "Оперативное задание №42", "--k", "20")["hits"]
        self.assertEqual(
            [h for h in normal_hits if h["object_id"] in created_ids], []
        )
        archived_hits = self._run_cli("recall", "Оперативное задание №42", "--archived")["hits"]
        self.assertTrue(any(h["object_id"] == created_ids[42] for h in archived_hits))
        shown = self._run_cli("show", str(created_ids[42]))["object"]
        self.assertEqual(shown["typed"]["status"], "done")
        self.assertNotIn("index_doc", shown)

    # Scenario 2 & 14: Scribe "Убирай окно" lifecycle
    def test_scribe_close_window_operational_order_lifecycle(self) -> None:
        opened = self._run_cli(
            "record-order",
            "--category", "operational_order",
            "--title", "Убирай окно Scribe",
            "--verbatim", "Убирай окно",
            "--executor", "megaorchestrator",
            "--expected-outcome", "Окно Scribe закрыто, процесс завершён",
        )
        oid = opened["object_id"]
        self.assertEqual(self._run_cli("directives", "--format", "json")["total_directives"], 0)
        self.assertIn("Убирай окно Scribe", self._run_cli_text("session-context"))

        # Normal recall finds it while open
        with mock.patch.object(MEMGRAPH, "call_embed", return_value=[0.0]):
            open_hits = self._run_cli("recall", "Убирай окно")["hits"]
        self.assertTrue(any(h["object_id"] == oid for h in open_hits))

        # Confirmed completion removes from active search and session-context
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

        # Still auditable via show and recall --archived
        arch_hits = self._run_cli("recall", "Убирай окно", "--archived")["hits"]
        self.assertTrue(any(h["object_id"] == oid for h in arch_hits))
        shown = self._run_cli("show", str(oid))["object"]
        self.assertEqual(shown["typed"]["status"], "done")
        self.assertIn("Окно Scribe закрыто", shown["task_meta"]["outcome_summary"])

    # Scenario 3: Partial completion (1 of 7 applications) + WF close does NOT auto-close order
    def test_partial_order_1_of_7_survives_wf_close_and_blocks_premature_done(self) -> None:
        run = self._run_cli("open-run", "--title", "Job Search Batch")
        wf = self._run_cli(
            "open-wf",
            "--title", "Отправка откликов",
            "--agent", "executor",
            "--run", run["run_id"],
        )
        order = self._run_cli(
            "open-order",
            "--title", "Отправить 7 вакансий",
            "--verbatim", "7 вакансий отправляй",
            "--items-total", "7",
            "--wf", wf["wf_id"],
            "--no-embed",
        )
        oid = order["object_id"]

        # Record partial progress: 1 sent, 2 closed by employers, 4 still open
        upd = self._run_cli(
            "order-status",
            "--id", str(oid),
            "--status", "in_progress",
            "--items-done", "1",
            "--items-obsolete", "2",
            "--outcome", "Отправлен 1 (Indicium), 2 закрыты работодателями, 4 остаются открытыми",
        )["order"]
        self.assertEqual((upd["items_done"], upd["items_obsolete"], upd["items_remaining"]), (1, 2, 4))

        # Closing WF-1 MUST NOT auto-close the linked operational order
        wf_closed = self._run_cli("wf-status", "--wf", wf["wf_id"], "--status", "done")
        self.assertIn("open_linked_orders", wf_closed)
        self.assertEqual(wf_closed["open_linked_orders"][0]["object_id"], oid)
        self.assertEqual(wf_closed["open_linked_orders"][0]["items_remaining"], 4)

        # Premature close-order --status done must be refused while 4 items remain
        err, code = self._run_cli_expect_exit(
            "close-order",
            "--id", str(oid),
            "--status", "done",
            "--outcome", "Преждевременное закрытие",
        )
        self.assertEqual(code, 3)
        self.assertIn("4 of 7", err["error"])

        # Startup slice still surfaces remaining 4 items
        slice_text = self._run_cli_text("session-context")
        self.assertIn("1/7 done, 2 obsolete, 4 open", slice_text)

        # Completing remaining 4 allows clean close
        final = self._run_cli(
            "close-order",
            "--id", str(oid),
            "--status", "done",
            "--items-done", "5",
            "--items-obsolete", "2",
            "--outcome", "5 отправлены, 2 закрыты работодателями",
        )
        self.assertEqual(final["status"], "done")
        self.assertEqual(self._run_cli("order-status")["count"], 0)

    # Scenario 4 & 9: Offline holds, fail-closed check-hold, top-of-slice priority
    def test_offline_holds_surface_first_and_block_fail_closed(self) -> None:
        self._run_cli(
            "write-policy",
            "--name", "Отправлять всё подходящее",
            "--scope", "orchestration",
            "--source-file", "owner:2026-12-26",
            "--text", "Я требую отправлять все подходящее без вопросов.",
        )

        # Ensure set-hold and check-hold NEVER call embed.py (100% offline)
        with mock.patch.object(MEMGRAPH, "call_embed", side_effect=AssertionError("no API in holds")):
            hold = self._run_cli(
                "set-hold",
                "--project", "freelance",
                "--operations", "search,send",
                "--reason", "Остановить поиск и отправку до решения по Connects",
                "--verbatim", "Полностью остановить фриланс до моего решения по Connects",
                "--release-condition", "прямое разрешение владельца после решения по Connects",
            )
            hid = hold["hold_id"]

            # check-hold blocks search and send (exit 10), allows prepare (exit 0)
            res_search, code_search = self._run_cli_with_exit("check-hold", "--operation", "search")
            self.assertEqual((res_search["blocked"], code_search), (True, 10))
            res_send, code_send = self._run_cli_with_exit("check-hold", "--operation", "send")
            self.assertEqual((res_send["blocked"], code_send), (True, 10))
            res_prep, code_prep = self._run_cli_with_exit("check-hold", "--operation", "prepare")
            self.assertEqual((res_prep["blocked"], code_prep), (False, 0))

            # Full stop (operations=all) blocks every operation including prepare
            hold_all = self._run_cli(
                "set-hold",
                "--project", "freelance",
                "--operations", "all",
                "--reason", "Полная остановка проекта",
                "--verbatim", "Проект полностью остановлен до решения владельца",
            )
            res_prep2, code_prep2 = self._run_cli_with_exit("check-hold", "--operation", "prepare")
            self.assertEqual((res_prep2["blocked"], code_prep2), (True, 10))

            # Startup slice puts ACTIVE HOLDS BEFORE Standing rules and stays strictly read-only
            before_dump = "\n".join(self.db.iterdump())
            slice_text = self._run_cli_text("session-context")
            self.assertEqual("\n".join(self.db.iterdump()), before_dump)
            pos_hold = slice_text.index("ACTIVE HOLDS — STOP / RESTRICTIONS")
            pos_rules = slice_text.index("Standing rules and owner orders")
            self.assertLess(pos_hold, pos_rules)

            # Agent cannot lift an owner hold
            err, code = self._run_cli_expect_exit(
                "lift-hold",
                "--id", str(hid),
                "--actor", "agent",
                "--reason", "Хочу продолжить",
                "--verbatim", "Самовольно снимаю",
            )
            self.assertEqual(code, 3)

            # Owner lifts both holds -> check-hold passes
            self._run_cli(
                "lift-hold", "--id", str(hid), "--actor", "owner",
                "--reason", "Владелец разрешил", "--verbatim", "Возобновляем поиск и отправку",
            )
            self._run_cli(
                "lift-hold", "--id", str(hold_all["hold_id"]), "--actor", "owner",
                "--reason", "Владелец разрешил", "--verbatim", "Возобновляем проект",
            )
            res_after, code_after = self._run_cli_with_exit("check-hold", "--operation", "all")
            self.assertEqual((res_after["blocked"], code_after), (False, 0))

    # Scenario 5: Atomic one-off approval reservation prevents double consumption + unknown blocks retry
    def test_one_off_approval_atomic_reservation_and_unknown_outcome(self) -> None:
        app = self._run_cli(
            "create-approval",
            "--action", "buy_upwork_connects",
            "--question", "Купить 100 Connects за $15?",
            "--answer", "Да, покупай 100 Connects за $15",
            "--max-amount", "15",
            "--currency", "USD",
            "--params", '{"bundle": 100}',
        )
        aid = app["approval_id"]

        # Exceeding max_amount is refused without consuming
        err_amt, code_amt = self._run_cli_expect_exit(
            "reserve-approval", "--id", str(aid), "--by", "win-1", "--amount", "25"
        )
        self.assertEqual(code_amt, 3)
        self.assertIn("exceeds approved max_amount", err_amt["error"])

        # Concurrent reservation race: two separate OS processes race for the same approval
        script = str(Path(MEMGRAPH.__file__).resolve())
        env = {
            **os.environ,
            "MEMGRAPH_REPO_ROOT": str(self.repo),
            "MEMGRAPH_DB": str(self.db_path),
        }

        def claim(worker: str):
            proc = subprocess.run(
                [sys.executable, script, "reserve-approval", "--id", str(aid),
                 "--by", worker, "--action", "buy_upwork_connects", "--amount", "15"],
                capture_output=True, text=True, env=env,
            )
            return proc.returncode, json.loads(proc.stdout)

        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
            r1, r2 = list(ex.map(claim, ["window-A", "window-B"]))

        codes = sorted([r1[0], r2[0]])
        self.assertEqual(codes, [0, 3], f"expected exactly one winner and one refusal: {r1}, {r2}")
        winner = r1[1] if r1[0] == 0 else r2[1]
        token = winner["reservation_token"]

        # Resolve as unknown (e.g., network drop mid-payment) -> retry_allowed=False and surfaced in slice
        resolved = self._run_cli(
            "resolve-approval",
            "--id", str(aid),
            "--token", token,
            "--status", "unknown",
            "--note", "Таймаут после нажатия оплаты, результат неизвестен",
        )
        self.assertFalse(resolved["retry_allowed"])
        self.assertIn("RESULT UNKNOWN: verify before retry", self._run_cli_text("session-context"))

        # Subsequent reservation attempt must fail
        _, code_again = self._run_cli_expect_exit(
            "reserve-approval", "--id", str(aid), "--by", "window-C"
        )
        self.assertEqual(code_again, 3)

        # Active spend hold blocks reserving a fresh approval
        app2 = self._run_cli(
            "create-approval",
            "--action", "buy_upwork_connects",
            "--question", "Купить ещё?",
            "--answer", "Да",
        )
        self._run_cli(
            "set-hold", "--operations", "spend",
            "--reason", "Запрет трат", "--verbatim", "Никаких трат до решения",
        )
        _, hold_code = self._run_cli_with_exit(
            "reserve-approval", "--id", str(app2["approval_id"]), "--by", "win-1", "--operation", "spend"
        )
        self.assertEqual(hold_code, 10)

    # Scenario 6: Engine blocks agent records from overriding owner directives
    def test_authority_protection_blocks_agent_supersede_or_policy_creation(self) -> None:
        pol = self._run_cli(
            "write-policy",
            "--name", "Отправлять всё подходящее",
            "--scope", "orchestration",
            "--source-file", "owner:2026-12-26",
            "--text", "Отправлять все подходящее без вопросов.",
        )
        pol_id = pol["object_id"]
        rule = self._run_cli(
            "write-claim",
            "--type", "rule",
            "--statement", "Не брать заказы ниже $100",
        )
        rule_id = rule["object_id"]

        # Agent cannot create policy or claim:rule
        _, c1 = self._run_cli_expect_exit(
            "write-policy", "--name", "Лимит агента", "--scope", "orchestration",
            "--source-file", "agent", "--text", "Придержать Connects", "--actor", "agent",
        )
        self.assertEqual(c1, 3)
        _, c2 = self._run_cli_expect_exit(
            "write-claim", "--type", "rule", "--statement", "Порог 40 ставок", "--actor", "agent",
        )
        self.assertEqual(c2, 3)

        # Agent decision attempting to supersede owner policy fails atomically
        dec_count_before = self.db.execute("SELECT COUNT(*) FROM decisions").fetchone()[0]
        err, c3 = self._run_cli_expect_exit(
            "write-decision",
            "--title", "Придержать заявку 291",
            "--summary", "Экономим Connects",
            "--decision", "Не отправлять заявку 291",
            "--relation", "supersedes",
            "--relates-to", str(pol_id),
        )
        self.assertEqual(c3, 3)
        self.assertIn("authority violation", err["error"])
        self.assertEqual(
            self.db.execute("SELECT COUNT(*) FROM decisions").fetchone()[0], dec_count_before
        )

        # Standalone agent decision + write-relation supersedes/invalidates -> blocked
        dec = self._run_cli(
            "write-decision",
            "--title", "Обычное решение агента",
            "--summary", "Внутреннее решение",
            "--decision", "Выбрать библиотеку X",
        )
        _, c4 = self._run_cli_expect_exit(
            "write-relation",
            "--source", str(dec["object_id"]),
            "--relation", "supersedes",
            "--target", str(pol_id),
        )
        self.assertEqual(c4, 3)
        _, c5 = self._run_cli_expect_exit(
            "write-claim",
            "--type", "status",
            "--statement", "Отменяю правило владельца",
            "--relation", "invalidates",
            "--relates-to", str(rule_id),
        )
        self.assertEqual(c5, 3)

        # Policy and rule remain active in directives!
        ids = self._run_cli("directives", "--format", "json")["ids"]
        self.assertEqual(set(ids), {pol_id, rule_id})

        # Newer owner policy CAN legitimately supersede older policy
        pol2 = self._run_cli(
            "write-policy",
            "--name", "Обновлённое правило владельца",
            "--scope", "orchestration",
            "--source-file", "owner:2026-12-27",
            "--text", "Новые слова владельца.",
            "--retires", str(pol_id),
        )
        ids_after = self._run_cli("directives", "--format", "json")["ids"]
        self.assertEqual(set(ids_after), {pol2["object_id"], rule_id})

    # Scenario 7: Cross-DB origin verification detects forged or agent-authored orders
    def test_origin_verification_accepts_verbatim_owner_and_rejects_forgery(self) -> None:
        # Build a separate origin DB (simulating 1_main_orchestrator)
        origin_dir = tempfile.TemporaryDirectory()
        self.addCleanup(origin_dir.cleanup)
        origin_repo = Path(origin_dir.name)
        (origin_repo / ".agent").mkdir()
        origin_db = origin_repo / ".agent" / "memory.db"
        oconn = sqlite3.connect(str(origin_db))
        from test_document_lifecycle import SCHEMA, _VEC_STANZA
        schema_sql = _VEC_STANZA.sub("CREATE TABLE memory_vec(rowid INTEGER PRIMARY KEY, embedding TEXT);", SCHEMA.read_text(encoding="utf-8"))
        oconn.executescript(schema_sql)
        oconn.create_function("vec_f32", 1, lambda x: x)
        # Insert owner policy #1 and megaorchestrator decision #2 in origin DB
        ts = self.now
        o1 = MEMGRAPH.insert_object(oconn, "policy", ts)
        oconn.execute(
            "INSERT INTO policies(object_id, policy_name, effective_from, source_file, status,"
            " policy_text, scope, created_at, updated_at) VALUES (?,?,?,'owner:2026-12-26','active',"
            " ?, 'orchestration', ?, ?)",
            (o1, "Широкий отбор", ts, "Отправлять все подходящее без вопросов.", ts, ts),
        )
        o2 = MEMGRAPH.insert_object(oconn, "decision", ts)
        oconn.execute(
            "INSERT INTO decisions(object_id, title, summary, decision_text, status, decided_at,"
            " created_at, updated_at) VALUES (?,'FEW=40','Лимит 40 ставок','Не готовить при >40 ставках',"
            "'active',?,?,?)",
            (o2, ts, ts, ts),
        )
        oconn.commit()
        oconn.close()

        # Legitimate verified owner policy succeeds
        ok = self._run_cli(
            "write-policy",
            "--name", "Широкий отбор",
            "--scope", "orchestration",
            "--source-file", "owner:2026-12-26",
            "--text", "Отправлять все подходящее без вопросов.",
            "--delivered-by", "megaorchestrator",
            "--origin-db", str(origin_db),
            "--origin-id", str(o1),
            "--verify-origin",
        )
        self.assertEqual(ok["verification_level"], "verified")

        # Forged / altered text claiming origin #1 fails
        err_forge, code_forge = self._run_cli_expect_exit(
            "write-policy",
            "--name", "Подмена",
            "--scope", "orchestration",
            "--source-file", "owner:2026-12-26",
            "--text", "Не отправлять заявки с числом ставок больше 40.",
            "--origin-db", str(origin_db),
            "--origin-id", str(o1),
            "--verify-origin",
        )
        self.assertEqual(code_forge, 3)
        self.assertIn("does not match origin", err_forge["error"])

        # Megaorchestrator agent decision #2 masquerading as owner rule fails
        err_dec, code_dec = self._run_cli_expect_exit(
            "write-policy",
            "--name", "Порог 40",
            "--scope", "orchestration",
            "--source-file", "owner:2026-12-26",
            "--text", "Не готовить при >40 ставках",
            "--origin-db", str(origin_db),
            "--origin-id", str(o2),
            "--verify-origin",
        )
        self.assertEqual(code_dec, 3)
        self.assertIn("not an owner record", err_dec["error"])

    # Scenario 8: Unauthorized reclassification of standing prohibitions rejected
    def test_controlled_reclassification_blocks_prohibitions_and_moves_operational_tasks(self) -> None:
        prohib = self._run_cli(
            "write-policy",
            "--name", "Ценовой порог",
            "--scope", "orchestration",
            "--source-file", "owner:2026-12-26",
            "--text", "Запрещено брать заказы ниже $100.",
        )["object_id"]
        locked = self._run_cli(
            "write-policy",
            "--name", "Зафиксированное правило",
            "--scope", "orchestration",
            "--status", "locked",
            "--source-file", "owner:2026-12-26",
            "--text", "Порядок согласования бюджета.",
        )["object_id"]
        misclassified = self._run_cli(
            "write-policy",
            "--name", "Проверить почту",
            "--scope", "orchestration",
            "--source-file", "owner:2026-12-26",
            "--text", "Проверь почтовые ящики сегодня днём.",
        )["object_id"]

        # Prohibition without --owner-ref rejected
        err1, c1 = self._run_cli_expect_exit(
            "reclassify-record", "--id", str(prohib), "--reason", "Считаю лишним"
        )
        self.assertEqual(c1, 3)
        self.assertIn("reclassification rejected", err1["error"])

        # Locked policy without --owner-ref rejected
        err2, c2 = self._run_cli_expect_exit(
            "reclassify-record", "--id", str(locked), "--reason", "Считаю разовым"
        )
        self.assertEqual(c2, 3)
        self.assertIn("locked", err2["error"])

        # Dry-run on genuine misclassified operational task leaves DB untouched
        before = "\n".join(self.db.iterdump())
        dry = self._run_cli(
            "reclassify-record", "--id", str(misclassified),
            "--reason", "Оперативное разовое поручение, ошибочно записанное в policies",
            "--close-status", "done", "--dry-run",
        )
        self.assertTrue(dry["dry_run"])
        self.assertEqual("\n".join(self.db.iterdump()), before)

        # Actual reclassification moves it cleanly to closed task and removes from directives
        moved = self._run_cli(
            "reclassify-record", "--id", str(misclassified),
            "--reason", "Оперативное разовое поручение, ошибочно записанное в policies",
            "--close-status", "done", "--outcome", "Почта проверена 2026-12-26",
        )
        self.assertEqual(moved["task_status"], "done")
        live_ids = set(self._run_cli("directives", "--format", "json")["ids"])
        self.assertEqual(live_ids, {prohib, locked})
        arch = self._run_cli("recall", "почтовые ящики", "--archived")["hits"]
        self.assertTrue(any(h["object_id"] == moved["new_task_object_id"] for h in arch))

    # Scenario 13: Mixed owner message splits cleanly via record-order
    def test_mixed_owner_message_splits_cleanly_and_enforces_permanence_reason(self) -> None:
        # Standing rule without --permanence-reason must be rejected
        err, code = self._run_cli_expect_exit(
            "record-order",
            "--category", "standing_rule",
            "--verbatim", "Проверь почту сейчас",
        )
        self.assertEqual(code, 2)
        self.assertIn("--permanence-reason", err["error"])

        # Split a mixed message into standing_rule + operational_order + temporary_hold
        p = self._run_cli(
            "record-order",
            "--category", "standing_rule",
            "--name", "Сводки в 9, 13 и 18",
            "--scope", "orchestration",
            "--verbatim", "Присылать сводки в 9, 13 и 18; в 22 ничего.",
            "--permanence-reason", "Постоянное расписание сводок владельца",
        )
        o = self._run_cli(
            "record-order",
            "--category", "operational_order",
            "--title", "Отправить текущую сводку",
            "--verbatim", "Пришли текущую сводку сейчас",
            "--no-embed",
        )
        h = self._run_cli(
            "record-order",
            "--category", "temporary_hold",
            "--reason", "Пауза ночных отправок",
            "--verbatim", "Сегодня ночью заявки не отправлять",
            "--operations", "send",
        )
        self.assertEqual(self._run_cli("directives", "--format", "json")["ids"], [p["object_id"]])
        self.assertEqual(self._run_cli("order-status")["orders"][0]["object_id"], o["object_id"])
        self.assertEqual(self._run_cli("list-holds")["holds"][0]["hold_id"], h["hold_id"])

    # Scenario 15: Stress test SLICE_MAX_CHARS with holds + orders + approvals + 60 rules + 60 WFs
    def test_startup_slice_never_exceeds_limit_with_all_governance_blocks_full(self) -> None:
        for i in range(6):
            self._run_cli(
                "set-hold", "--reason", f"Остановка проекта #{i} " + "детали " * 15,
                "--verbatim", f"Стоп #{i}", "--operations", "all",
            )
        for i in range(25):
            self._run_cli(
                "open-order", "--title", f"Открытое поручение #{i} " + "текст " * 10,
                "--verbatim", f"Сделать #{i}", "--items-total", "5", "--no-embed",
            )
        for i in range(8):
            self._run_cli(
                "create-approval", "--action", f"Оплата #{i}", "--question", "Оплатить?",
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

    # Scenario 19: Explicit idempotent migration on v1 AND v2 DB with custom project tables
    def test_explicit_migration_on_v1_and_v2_with_custom_table_preserves_data_and_is_idempotent(self) -> None:
        # Construct a legacy v2 DB (like my-job-search-state: no governance tables, custom candidate_records table)
        legacy_dir = tempfile.TemporaryDirectory()
        self.addCleanup(legacy_dir.cleanup)
        legacy_repo = Path(legacy_dir.name)
        (legacy_repo / ".agent").mkdir()
        legacy_db = legacy_repo / ".agent" / "memory.db"
        from test_document_lifecycle import SCHEMA, _VEC_STANZA
        full_sql = _VEC_STANZA.sub("CREATE TABLE memory_vec(rowid INTEGER PRIMARY KEY, embedding TEXT);", SCHEMA.read_text(encoding="utf-8"))
        # Strip the 7.25 governance section to simulate a pre-WF-17 schema v2 DB
        v1_sql = full_sql.split("-- 7.25 Governance layer")[0]
        lconn = sqlite3.connect(str(legacy_db))
        lconn.executescript(v1_sql)
        lconn.execute("UPDATE meta SET value='2' WHERE key='schema_version'")
        lconn.execute("DELETE FROM meta WHERE key='governance_schema_version'")
        lconn.execute("CREATE TABLE candidate_records(id INTEGER PRIMARY KEY, company TEXT NOT NULL)")
        lconn.execute("INSERT INTO candidate_records(company) VALUES ('Dataiku'), ('Indicium')")
        oid = MEMGRAPH.insert_object(lconn, "policy", self.now)
        lconn.execute(
            "INSERT INTO policies(object_id, policy_name, effective_from, source_file, status,"
            " policy_text, scope, created_at, updated_at) VALUES (?,'Old Rule',?,'AGENTS.md','active',"
            "'Сохранить навсегда','repo',?,?)",
            (oid, self.now, self.now, self.now),
        )
        lconn.commit()
        before_dump = "\n".join(lconn.iterdump())
        lconn.close()

        # Point CLI at legacy_repo
        orig_repo, orig_db = self.repo, self.db_path
        backup_dir = tempfile.TemporaryDirectory()
        self.addCleanup(backup_dir.cleanup)
        backup_file = Path(backup_dir.name) / "pre-migrate.db"
        try:
            os.environ["MEMGRAPH_REPO_ROOT"] = str(legacy_repo)
            os.environ["MEMGRAPH_DB"] = str(legacy_db)

            # 1. session-context on unmigrated DB MUST remain strictly read-only
            slice_before = self._run_cli_text("session-context")
            self.assertIn("Old Rule", slice_before)
            chk = sqlite3.connect(str(legacy_db))
            self.assertEqual("\n".join(chk.iterdump()), before_dump)
            chk.close()

            # 2. migrate --dry-run modifies nothing and reports missing tables + candidate_records
            dry = self._run_cli("migrate", "--dry-run")
            self.assertEqual(dry["current_schema_version"], "2")
            self.assertFalse(dry["already_current"])
            self.assertEqual(set(dry["missing_tables"]), set(MEMGRAPH.GOVERNANCE_TABLES))
            self.assertEqual(dry["preserved_extra_tables"], ["candidate_records"])
            chk = sqlite3.connect(str(legacy_db))
            self.assertEqual("\n".join(chk.iterdump()), before_dump)
            chk.close()

            # 3. migrate --backup applies cleanly without touching candidate_records or Old Rule
            applied = self._run_cli("migrate", "--backup", str(backup_file))
            self.assertFalse(applied["already_current"])
            self.assertEqual(applied["prior_schema_version"], "2")
            self.assertEqual(applied["new_schema_version"], "3")
            self.assertTrue(backup_file.is_file())
            self.assertEqual(applied["preserved_extra_tables"], ["candidate_records"])

            chk = sqlite3.connect(str(legacy_db))
            self.assertEqual(
                chk.execute("SELECT company FROM candidate_records ORDER BY id").fetchall(),
                [("Dataiku",), ("Indicium",)],
            )
            self.assertEqual(
                chk.execute("SELECT policy_text FROM policies WHERE object_id=?", (oid,)).fetchone()[0],
                "Сохранить навсегда",
            )
            chk.close()

            # 4. Re-running migrate is strictly idempotent
            second = self._run_cli("migrate")
            self.assertTrue(second["already_current"])
            self.assertEqual(second["missing_tables"], [])
        finally:
            os.environ["MEMGRAPH_REPO_ROOT"] = str(orig_repo)
            os.environ["MEMGRAPH_DB"] = str(orig_db)

    # Scenario 16: Safe .env parsing in bash wrapper ignores non-OPENAI_API_KEY shell metacharacters
    def test_bash_wrapper_parses_only_openai_key_safely(self) -> None:
        wrapper_src = Path(MEMGRAPH.__file__).resolve().parents[1] / "memgraph"
        content = wrapper_src.read_text(encoding="utf-8")
        self.assertNotIn('. "$REPO/.env"', content)
        self.assertIn("OPENAI_API_KEY=", content)
        # Verify extraction logic handles broken syntax in unrelated keys
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        env_file = Path(tmp.name) / ".env"
        env_file.write_text(
            "BROKEN_SHELL=(foo & bar; exit 127)\n"
            "OTHER_VAR=hello world\n"
            "OPENAI_API_KEY=\"sk-safe-test-value\"\n",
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

    # Scenario 18: Brand-new project created from canonical doctrine + bootstrap works from turn 1
    def test_new_project_from_canonical_doctrine_and_schema(self) -> None:
        kit_root = Path(MEMGRAPH.__file__).resolve().parents[2]
        doctrine = (kit_root / "project-memory-structure-instruction.md").read_text(encoding="utf-8")
        # Extract the mandatory AGENTS.md template block from the doctrine
        marker = "```markdown\n# Agent Operating Instructions"
        self.assertIn(marker, doctrine)
        start = doctrine.index(marker) + len("```markdown\n")
        end = doctrine.index("<!-- END OF AGENTS.md -->\n```", start) + len("<!-- END OF AGENTS.md -->")
        agents_template = doctrine[start:end] + "\n"
        self.assertIn("ACTIVE HOLDS", agents_template)
        self.assertIn("open-order", agents_template)
        self.assertIn("set-hold", agents_template)
        self.assertIn("create-approval", agents_template)
        self.assertIn("Reversibility never", agents_template)

        # Stand up a fresh project using the template + CLAUDE.md + canonical schema
        proj_dir = tempfile.TemporaryDirectory()
        self.addCleanup(proj_dir.cleanup)
        proj = Path(proj_dir.name)
        (proj / "AGENTS.md").write_text(agents_template, encoding="utf-8")
        (proj / "CLAUDE.md").write_text("@AGENTS.md\n", encoding="utf-8")
        (proj / ".agent").mkdir()
        proj_db = proj / ".agent" / "memory.db"
        from test_document_lifecycle import SCHEMA, _VEC_STANZA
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

        orig_repo, orig_db = self.repo, self.db_path
        try:
            os.environ["MEMGRAPH_REPO_ROOT"] = str(proj)
            os.environ["MEMGRAPH_DB"] = str(proj_db)
            # Empty healthy store + already current migration + clean directives
            self.assertTrue(self._run_cli("migrate", "--dry-run")["already_current"])
            self.assertEqual(self._run_cli("directives", "--format", "json")["total_directives"], 0)
            self.assertIn("=== memgraph startup slice ===", self._run_cli_text("session-context"))
            # Ingest committed AGENTS.md and verify 1-of-1 coverage
            ing = self._run_cli("ingest-docs")
            self.assertEqual(ing["files_new"], 1)
            ver = self._run_cli("verify-doc-index")
            self.assertTrue(ver["ok"])
            self.assertEqual(ver["indexed_sources"], 1)
            # Separation works from first owner command
            self._run_cli(
                "record-order", "--category", "operational_order",
                "--title", "Первичная проверка", "--verbatim", "Проверь окружение", "--no-embed",
            )
            self.assertEqual(self._run_cli("directives", "--format", "json")["total_directives"], 0)
            self.assertEqual(self._run_cli("order-status")["count"], 1)
        finally:
            os.environ["MEMGRAPH_REPO_ROOT"] = str(orig_repo)
            os.environ["MEMGRAPH_DB"] = str(orig_db)


# Inherit fixtures only, not EndToEndLifecycleTests test methods.
for _name in [n for n in dir(EndToEndLifecycleTests) if n.startswith("test_")]:
    setattr(GovernanceAndOrdersTests, _name, None)
del EndToEndLifecycleTests
