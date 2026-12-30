"""Paginated full-text `directives` command and full-text / summary_only `recall` behavior."""
from __future__ import annotations

import io
import json
import time
from contextlib import redirect_stderr, redirect_stdout
from typing import Any, Dict, List
from unittest import mock

from test_document_lifecycle import MEMGRAPH, EndToEndLifecycleTests

DAY = 86400


class DirectivesAndRecallTests(EndToEndLifecycleTests):
    def setUp(self) -> None:
        super().setUp()
        self.now = int(time.time())
        self.db = self._db()
        self.db.isolation_level = None
        self.db.execute("DROP TABLE memory_vec")
        self.db.execute("CREATE TABLE memory_vec(rowid INTEGER PRIMARY KEY, embedding TEXT)")

    def _run_cli_text(self, *argv: str) -> str:
        args = MEMGRAPH.build_parser().parse_args(list(argv))
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            args.func(args)
        return out.getvalue()

    def _object(
        self, kind: str, title: str, summary: str, body: str, tags: str, ts: int
    ) -> int:
        oid = MEMGRAPH.insert_object(self.db, kind, ts)
        MEMGRAPH.upsert_index_doc(
            self.db, oid, kind, title, summary, body, tags, "", f"{title}\n{summary}\n{body}", ts
        )
        self.db.execute("INSERT INTO memory_vec(rowid, embedding) VALUES (?, 'v')", (oid,))
        self.db.execute("INSERT INTO embedding_meta VALUES (?, 'h', 'm', 512, ?)", (oid, ts))
        return oid

    def _policy(
        self,
        name: str,
        text: str,
        *,
        status: str = "active",
        source_file: str = "AGENTS.md",
        age_days: int = 1,
    ) -> int:
        ts = self.now - age_days * DAY
        oid = self._object("policy", name, text[:200], text, "policy", ts)
        self.db.execute(
            "INSERT INTO policies(object_id, policy_name, effective_from, source_file, status,"
            " policy_text, scope, created_at, updated_at) VALUES (?,?,?,?,?,?,'memory',?,?)",
            (oid, name, ts, source_file, status, text, ts, ts),
        )
        return oid

    def _rule(
        self,
        statement: str,
        *,
        claim_type: str = "rule",
        status: str = "active",
        age_days: int = 1,
        valid_until=None,
    ) -> int:
        ts = self.now - age_days * DAY
        oid = self._object("claim", statement[:80], statement, statement, claim_type, ts)
        self.db.execute(
            "INSERT INTO claims(object_id, claim_type, statement, status, recorded_at,"
            " valid_until, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?)",
            (oid, claim_type, statement, status, ts, valid_until, ts, ts),
        )
        return oid

    def _decision(
        self,
        title: str,
        summary: str,
        decision_text: str,
        *,
        tags: str = "",
        status: str = "active",
        age_days: int = 1,
        valid_until=None,
    ) -> int:
        ts = self.now - age_days * DAY
        oid = self._object("decision", title, summary, decision_text, tags, ts)
        self.db.execute(
            "INSERT INTO decisions(object_id, title, summary, decision_text, status,"
            " decided_at, valid_until, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
            (oid, title, summary, decision_text, status, ts, valid_until, ts, ts),
        )
        return oid

    def _edge(self, source: int, relation: str, target: int) -> None:
        """An edge as it lies in the DB, without the authority checks."""
        self.db.execute(
            "INSERT INTO relations(source_object_id, relation, target_object_id, status, created_at)"
            " VALUES (?,?,?,'active',?)", (source, relation, target, self.now))

    def test_directives_empty_db_and_bounds_errors(self) -> None:
        self.assertEqual(MEMGRAPH.DIRECTIVES_DEFAULT_BYTE_LIMIT, 64000)
        text = self._run_cli_text("directives")
        self.assertLessEqual(len(text.encode("utf-8")), 8000)
        self.assertIn("page 1 of 1 | records 0..0 of 0 | ids: none", text)
        self.assertIn("=== end of directives: 0 directives delivered", text)

        js = self._run_cli("directives", "--format", "json")
        self.assertEqual(
            (js["ok"], js["page"], js["total_pages"], js["total_directives"], js["has_next"], js["ids"]),
            (True, 1, 1, 0, False, []),
        )

        err, code = self._run_cli_expect_exit("directives", "--page", "2")
        self.assertEqual(code, 2)
        self.assertIn("total_pages=1", err["error"])
        self.assertIn(js["snapshot"], err["error"])

        err0, code0 = self._run_cli_expect_exit("directives", "--page", "0")
        self.assertEqual(code0, 2)
        self.assertIn("--page", err0["error"])

        errb, codeb = self._run_cli_expect_exit("directives", "--byte-limit", "512")
        self.assertEqual(codeb, 2)
        self.assertIn("--byte-limit", errb["error"])

    def test_directives_cyrillic_pagination_full_coverage_and_exclusions(self) -> None:
        live_texts: Dict[int, str] = {}
        # 12 Cyrillic policies (~1000+ UTF-8 bytes each) + 8 Cyrillic rules.
        for i in range(12):
            body = (
                f"Политика владельца №{i}: "
                + ("запрещено менять правила без прямого приказа. " * 14).strip()
            )
            oid = self._policy(f"owner-policy-{i}", body, status="locked" if i == 0 else "active", age_days=i + 1)
            live_texts[oid] = body
        for i in range(8):
            body = (
                f"Постоянное правило №{i}: "
                + ("дословное требование по проверке каждого пакета. " * 12).strip()
            )
            oid = self._rule(body, age_days=i + 1)
            live_texts[oid] = body
        # Decisions never enter directives, even if their text, title, or tags
        # would once have looked like an owner standing order.
        d_standing = self._decision(
            "owner-standing-regions",
            "Краткая сводка регионов",
            "Полный дословный текст постоянного решения по регионам: США, Западная Европа, Великобритания.",
            tags="memory,standing",
            age_days=1,
        )
        d_directive = self._decision(
            "owner-directive-workflow",
            "Полный текст совпадает",
            "Полный текст совпадает",
            tags="directive,process",
            age_days=2,
        )

        # Excluded records: superseded, invalidated, expired, retired, ordinary decision, non-rule claim
        excluded: List[int] = []
        sup_pol = self._policy("superseded-pol", "Заменённая политика", age_days=20)
        self._edge(next(iter(live_texts)), "supersedes", sup_pol)
        excluded.append(sup_pol)
        excluded.append(self._policy("retired-pol", "Закрытая политика", status="retired", age_days=20))
        inv_rule = self._rule("Отменённое правило", age_days=20)
        self._edge(next(iter(live_texts)), "invalidates", inv_rule)
        excluded.append(inv_rule)
        excluded.append(self._rule("Просроченное правило", age_days=5, valid_until=self.now - 10))
        excluded.append(self._rule("Обычный факт, не правило", claim_type="fact", age_days=1))
        excluded.append(
            self._decision(
                "ordinary-tactical-decision",
                "Разовое техническое решение",
                "Не должно попадать в directives без тега directive/standing.",
                tags="tactical,owner-order",
                age_days=1,
            )
        )
        excluded.append(
            self._decision(
                "expired-standing-decision",
                "Истекло",
                "Истёкшее постоянное решение",
                tags="standing",
                age_days=5,
                valid_until=self.now - 10,
            )
        )
        excluded.extend([d_standing, d_directive])

        # Verify read-only: DB dump unchanged before and after directives
        before_dump = "\n".join(self.db.iterdump())

        first_json = self._run_cli("directives", "--byte-limit", "8000", "--format", "json")
        total_pages = first_json["total_pages"]
        snapshot = first_json["snapshot"]
        self.assertGreater(total_pages, 1)
        self.assertEqual(first_json["total_directives"], len(live_texts))

        seen_ids: List[int] = []
        all_text_pages: List[str] = []
        for page in range(1, total_pages + 1):
            page_text = self._run_cli_text("directives", "--byte-limit", "8000", "--page", str(page))
            self.assertLessEqual(
                len(page_text.encode("utf-8")),
                8000,
                f"page {page} exceeded 8000 UTF-8 bytes ({len(page_text.encode('utf-8'))})",
            )
            self.assertIn(f"page {page} of {total_pages}", page_text)
            self.assertIn(f"snapshot {snapshot}", page_text)
            if page < total_pages:
                self.assertIn(f"Next page: memgraph/memgraph directives --page {page + 1}", page_text)
            else:
                self.assertIn(f"=== end of directives: {len(live_texts)} directives delivered", page_text)
            all_text_pages.append(page_text)

            page_json = self._run_cli("directives", "--byte-limit", "8000", "--page", str(page), "--format", "json")
            self.assertEqual(page_json["snapshot"], snapshot)
            self.assertEqual(page_json["has_next"], page < total_pages)
            seen_ids.extend(page_json["ids"])

        self.assertEqual(set(seen_ids), set(live_texts))
        self.assertEqual(len(seen_ids), len(live_texts))
        combined = "\n".join(all_text_pages)
        for oid, expected_body in live_texts.items():
            self.assertIn(f"#{oid} ", combined)
            self.assertIn(expected_body, combined)
        for oid in excluded:
            self.assertNotIn(f"#{oid} ", combined)

        # Verify startup slice always includes the directives footer and fits SLICE_MAX_BYTES
        slice_text = MEMGRAPH.render_startup_slice(self.db)
        self.assertLessEqual(len(slice_text.encode("utf-8")), MEMGRAPH.SLICE_MAX_BYTES)
        self.assertIn(
            f"- Full untruncated text of all {len(live_texts)} directives:"
            " memgraph/memgraph directives --page 1",
            slice_text,
        )

        # Read-only invariant
        self.assertEqual("\n".join(self.db.iterdump()), before_dump)

    def test_directives_oversized_single_record_splits_losslessly_within_byte_limit(self) -> None:
        # Multiline Cyrillic directive > 18,000 UTF-8 bytes, plus solid no-space Cyrillic > 10,000 bytes
        multiline = "\n".join(
            f"Пункт {i:03d}: Длинное дословное указание владельца с кириллицей и деталями №{i:03d}."
            for i in range(160)
        )
        solid = "АБВГДЕЖЗИЙКЛМНОПРСТУФХЦЧШЩЪЫЬЭЮЯ" * 200
        self.assertGreater(len(multiline.encode("utf-8")), 18000)
        self.assertGreater(len(solid.encode("utf-8")), 10000)

        oid_multi = self._policy("oversized-multiline", multiline, age_days=1)
        oid_solid = self._rule(solid, age_days=2)

        for byte_limit in (8000, 1500):
            first = self._run_cli(
                "directives", "--byte-limit", str(byte_limit), "--format", "json"
            )
            total_pages = first["total_pages"]
            self.assertGreaterEqual(total_pages, 4)

            reconstructed: Dict[int, List[str]] = {oid_multi: [], oid_solid: []}
            for page in range(1, total_pages + 1):
                txt = self._run_cli_text(
                    "directives", "--page", str(page), "--byte-limit", str(byte_limit)
                )
                self.assertLessEqual(
                    len(txt.encode("utf-8")),
                    byte_limit,
                    f"limit={byte_limit} page={page} bytes={len(txt.encode('utf-8'))}",
                )
                self.assertIn("[part ", txt)
                js = self._run_cli(
                    "directives",
                    "--page",
                    str(page),
                    "--byte-limit",
                    str(byte_limit),
                    "--format",
                    "json",
                )
                self.assertEqual(len(js["directives"]), 1)
                d = js["directives"][0]
                self.assertIn("part", d)
                self.assertIn("total_parts", d)
                reconstructed[d["object_id"]].append(d["text"])

            self.assertEqual("".join(reconstructed[oid_multi]), multiline)
            self.assertEqual("".join(reconstructed[oid_solid]), solid)

    def test_directives_snapshot_changes_iff_content_changes(self) -> None:
        oid = self._rule("Первое правило владельца", age_days=1)
        snap1 = self._run_cli("directives", "--format", "json")["snapshot"]
        snap2 = self._run_cli("directives", "--format", "json")["snapshot"]
        self.assertEqual(snap1, snap2)

        # Adding an ordinary non-directive claim must not change snapshot
        self._rule("Обычный факт", claim_type="fact", age_days=1)
        snap3 = self._run_cli("directives", "--format", "json")["snapshot"]
        self.assertEqual(snap1, snap3)

        # Modifying a live directive changes snapshot
        self.db.execute(
            "UPDATE claims SET statement = ? WHERE object_id = ?",
            ("Изменённое правило владельца", oid),
        )
        snap4 = self._run_cli("directives", "--format", "json")["snapshot"]
        self.assertNotEqual(snap1, snap4)

        policy = self._policy("source-sensitive", "Правило из файла", source_file="one.md")
        snap5 = self._run_cli("directives", "--format", "json")["snapshot"]
        self.db.execute("UPDATE policies SET source_file = ? WHERE object_id = ?", ("two.md", policy))
        self.assertNotEqual(snap5, self._run_cli("directives", "--format", "json")["snapshot"])

    def test_startup_slice_shows_directives_footer_even_when_all_fit(self) -> None:
        self._rule("Короткое правило", age_days=1)
        slice_text = MEMGRAPH.render_startup_slice(self.db)
        self.assertIn("Standing rules and owner orders, newest first (1):", slice_text)
        self.assertIn(
            "- Full untruncated text of all 1 directives: memgraph/memgraph directives --page 1",
            slice_text,
        )
        self.assertLessEqual(len(slice_text.encode("utf-8")), MEMGRAPH.SLICE_MAX_BYTES)

    def test_recall_returns_full_permanent_directives_and_marks_other_previews(self) -> None:
        # A decision that names Pavel and says it is verbatim remains a decision;
        # it must not be silently elevated to a standing directive.
        short_summary = (
            "Павел 2026-12-24: искать по времени Америки, Западной Европы, Великобритании, "
            "Японии и Австралии; прототипы делать без подтверждения; брать сложное и достойно "
            "оплаченное, что можно показать сразу; раскладывать по полочкам для повторного "
            "использования в будущих заказах на фриланс"
        )
        verbatim_166 = (
            "Павел 2026-12-24 дословно: «Зачем ты привязываешься к местному времени? "
            "Желательно американские заказы ловить и привязываться к их времени, и к Западной "
            "Европе, Великобритании, Америке и Дальнему Востоку типа Япония, Австралия. "
            "Вне зависимости от моего подтверждения и присутствия ты можешь сделать прототипы "
            "на каждый подходящий заказ. По принципу тому, что если за заказ платят 15-30 долларов, "
            "то это неквалифицированный труд. Поэтому мы выбираем сложное задание, достойно "
            "оплачиваемое по нормальным расценкам, и то, что можно показать прямо сейчас. "
            "Кроме того, изготовление прототипов позволит иметь готовые на похожие случаи: "
            "их нужно раскладывать по полочкам и папочкам для переиспользования позже.» "
            + ("Подробность прототипа и географии. " * 12).strip()
        )
        self.assertGreater(len(verbatim_166), 1100)

        oid_166 = self._decision(
            "owner-regions-hard-well-paid-prototypes-2026-12-24",
            short_summary,
            verbatim_166,
            tags="",
        )
        # Policy > 1500 chars returns its original text without truncation.
        long_policy = "Политика прототипы: " + ("текст политики владельца " * 90)
        self.assertGreater(len(long_policy), 2000)
        oid_pol = self._policy("owner-long-policy", long_policy)

        # Claim:rule > 1500 chars returns its original text without truncation.
        long_rule = "Правило прототипы: " + ("текст правила владельца " * 90)
        self.assertGreater(len(long_rule), 2000)
        oid_rule = self._rule(long_rule)

        # A permanent directive has no recall preview ceiling.
        huge_policy = "Политика прототипы огромная: " + ("Я" * 8500)
        oid_huge = self._policy("owner-huge-policy", huge_policy)

        # Ordinary non-owner decision with short summary and longer distinct body -> must emit summary_only
        oid_ord = self._decision(
            "technical-prototype-cache-layout",
            "Краткая сводка про прототипы в кеше.",
            "Полный технический текст решения про прототипы в кеше, который длиннее сводки и содержит детали хранения.",
            tags="architecture",
        )
        long_decision_summary = "Краткая сводка про прототипы: " + ("достаточно " * 220)
        oid_long_ord = self._decision(
            "long-technical-prototype-decision",
            long_decision_summary,
            "Полный текст отличается от summary и описывает реализацию прототипов.",
            tags="architecture",
        )

        with mock.patch.object(MEMGRAPH, "call_embed", return_value=[0.0]):
            hits = {
                h["object_id"]: h
                for h in self._run_cli("recall", "прототипы", "--k", "20")["hits"]
            }

        self.assertEqual(hits[oid_166]["summary"], short_summary)
        self.assertNotIn("truncated", hits[oid_166])
        self.assertIn("summary_only", hits[oid_166])
        self.assertIn(f"show {oid_166}", hits[oid_166]["summary_only"])

        # Policy and claim:rule > 1500 chars returned in full without truncation
        self.assertEqual(hits[oid_pol]["summary"], long_policy)
        self.assertNotIn("truncated", hits[oid_pol])
        self.assertEqual(hits[oid_rule]["summary"], long_rule)
        self.assertNotIn("truncated", hits[oid_rule])

        self.assertEqual(hits[oid_huge]["summary"], huge_policy)
        self.assertNotIn("truncated", hits[oid_huge])

        # Ordinary decision with distinct body: returns summary + explicit summary_only warning
        self.assertEqual(hits[oid_ord]["summary"], "Краткая сводка про прототипы в кеше.")
        self.assertNotIn("truncated", hits[oid_ord])
        self.assertIn("summary_only", hits[oid_ord])
        self.assertIn(f"memgraph show {oid_ord}", hits[oid_ord]["summary_only"])
        self.assertIn(str(len(hits[oid_ord]["summary"])), hits[oid_ord]["summary_only"])
        self.assertEqual(hits[oid_long_ord]["summary"], long_decision_summary[:1500] + "…")
        self.assertIn("truncated", hits[oid_long_ord])
        self.assertIn("summary_only", hits[oid_long_ord])
        self.assertIn(f"show {oid_long_ord}", hits[oid_long_ord]["summary_only"])


# Inherit fixtures only, not EndToEndLifecycleTests test methods.
for _name in [n for n in dir(EndToEndLifecycleTests) if n.startswith("test_")]:
    setattr(DirectivesAndRecallTests, _name, None)
del EndToEndLifecycleTests
