"""Tests for governed wrong-batch rollback: rollback manifests, outside-order adjudication,
count tie-outs, non-overwriting per-file archival, guard recurrence protection, and fresh recomputation."""

from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from book_isbn_index.api import dispatch
from book_isbn_index.cli import BookCatalogRuntime, main as cli_main
from book_isbn_index.core.marc_store_db import (
    write_json_archive,
    unique_archive_file_name,
)
from book_isbn_index.withdrawal_fence.contracts import (
    RollbackGovernancePolicy,
    WithdrawalFenceRecord,
    normalize_policy_action,
)
from book_isbn_index.withdrawal_fence.guard_adjudicator import adjudicate_order

SAMPLE_DIR = Path(__file__).resolve().parents[1] / "sample_data"
AS_OF = "2026-03-15T10:00:00Z"
WRONG_ISBN = "9787101003048"
WRONG_ORDER = "WDF-2026-001"


def _sample(name: str) -> dict:
    return json.loads((SAMPLE_DIR / name).read_text(encoding="utf-8"))


def _recatalog_wrong_batch() -> dict:
    """A future re-catalog batch that re-introduces the same misprinted ISBN."""
    return {
        "batch_id": "marc-recatalog-wrong-isbn-20260401",
        "records": [
            {
                "control_number": "CNB-000999",
                "operation": "REISSUE",
                "fields": {
                    "020": "978-7-101-00304-8",
                    "245": "中国古籍版本目录学（重编校勘本）",
                    "100": "目录学教研室",
                    "650": ["古籍版本", "目录学", "重编校勘"],
                    "264": "中华书局, 2026",
                    "901": "G256.2/L018",
                },
                "subject_vector": [0.31, 0.62, 0.88, 0.14, 0.05, 0.77, 0.59, 0.21],
                "circulation_weight": 88.0,
                "prior_exposure_rank": 3,
            }
        ],
    }


class TestRollbackGovernance(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        self.db_path = root / "governance.sqlite3"
        self.manifest_dir = root / "manifests"
        self.runtime = BookCatalogRuntime(
            db_path=self.db_path,
            manifest_dir=self.manifest_dir,
        )
        self.base = _sample("baseline_marc_catalog.json")
        self.inc = _sample("incremental_catalog_batch.json")
        self.fences_doc = _sample("withdrawal_fence_orders.json")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _publish_base_and_wrong_generation(self) -> None:
        ep1 = self.runtime.publish_batch(self.base, epoch_id="epoch-0001", as_of=AS_OF)
        self.assertEqual(ep1["epoch_receipt"]["epoch"]["inverted_doc_count"], 6)
        ep2 = self.runtime.publish_batch(self.inc, epoch_id="epoch-0002", as_of=AS_OF)
        self.assertEqual(ep2["epoch_receipt"]["epoch"]["inverted_doc_count"], 10)

    def _apply_fence_orders(self, indexes=(0,)) -> list[dict]:
        results = []
        for idx in indexes:
            decision = self.runtime.apply_withdrawal(self.fences_doc["orders"][idx], as_of=AS_OF)
            self.assertTrue(decision["decision"]["accepted"], decision)
            results.append(decision["decision"])
        return results

    # ------------------------------------------------------------------
    # 1. Rollback manifest content and count reconciliation
    # ------------------------------------------------------------------

    def test_rollback_manifest_documents_every_outside_order_and_ties_counts(self) -> None:
        self._publish_base_and_wrong_generation()
        self._apply_fence_orders(indexes=(0, 1, 2))  # all three sample orders

        result = self.runtime.revert_epoch("epoch-0001", reason="WRONG_BATCH_ROLLBACK", as_of=AS_OF)
        self.assertTrue(result["revert_receipt"]["reverted"])
        self.assertEqual(result["revert_receipt"]["active_epoch"]["epoch_id"], "epoch-0001")

        summary = result["rollback_manifest"]
        self.assertIsNotNone(summary)
        report = summary["report"]
        manifest_path = Path(summary["manifest_path"])
        self.assertTrue(manifest_path.is_file())
        verification = self.runtime.ledger.verify_manifest(manifest_path)
        self.assertTrue(verification["valid"], verification)
        self.assertEqual(verification["kind"], "ROLLBACK_MANIFEST")

        # Restored inventory conservation: 在馆可检索 + 在馆下架 == 恢复后馆藏总量
        self.assertEqual(report["restored_catalog_total"], 6)
        self.assertEqual(report["in_catalog_active"], 6)
        self.assertEqual(report["withdrawn_in_catalog"], 0)
        self.assertEqual(
            report["in_catalog_active"] + report["withdrawn_in_catalog"],
            report["restored_catalog_total"],
        )

        # All three ACTIVE orders target ISBNs absent from the restored baseline.
        self.assertEqual(report["in_catalog_order_count"], 0)
        self.assertEqual(report["outside_catalog_order_count"], 3)
        self.assertEqual(report["outside_catalog_distinct_isbn_count"], 2)
        self.assertEqual(report["retained_guard_order_count"], 3)
        self.assertEqual(report["archived_order_count"], 0)
        self.assertTrue(report["counts_reconciled"])
        self.assertFalse(report["reused_legacy_manifest"])
        self.assertIn("RECOMPUTED_FROM_ACTIVE_RESTORED_EPOCH", report["recomputation_basis"])
        self.assertTrue(all(c["passed"] for c in report["count_checks"]))

        by_order = {d["order_id"]: d for d in report["dispositions"]}
        self.assertEqual(set(by_order), {"WDF-2026-001", "WDF-2026-002", "WDF-2026-003"})
        self.assertEqual(by_order[WRONG_ORDER]["isbn13"], WRONG_ISBN)
        self.assertFalse(by_order[WRONG_ORDER]["in_restored_catalog"])
        self.assertEqual(by_order[WRONG_ORDER]["decision"], "RETAIN_AS_GUARD")
        self.assertEqual(by_order[WRONG_ORDER]["decision_code"], "OUTSIDE_ORDER_RETAINED_AS_GUARD")
        self.assertEqual(by_order[WRONG_ORDER]["apply_status"], "APPLIED")
        self.assertIn("护栏", by_order[WRONG_ORDER]["rationale"])
        # The adjacent future-window extension is classified and adjudicated too.
        self.assertEqual(by_order["WDF-2026-003"]["window_state"], "WINDOW_FUTURE")
        self.assertEqual(by_order["WDF-2026-002"]["isbn13"], "9787532776771")

        # Guard registry is deduplicated per order and visible via the service/API surface.
        guards = self.runtime.list_guards()
        self.assertEqual(guards["guard_count"], 3)
        self.assertEqual(guards["active_guard_isbn_count"], 2)
        self.assertTrue(all(g["guard_status"] == "ACTIVE_GUARD" for g in guards["guards"]))

        # Back-compat: the ordinary WAL reconciliation ledger entry still carries tied counts.
        ledger_rec = result["reconciliation"]["ledger_record"]
        self.assertEqual(ledger_rec["catalog_total"], 6)
        self.assertEqual(ledger_rec["published_active"] + ledger_rec["withdrawn_in_catalog"], 6)

        archives = self.runtime.ledger.list_archives(kind="ROLLBACK_MANIFEST")
        self.assertEqual(len(archives), 1)
        self.assertEqual(archives[0].archive_key, summary["rollback_id"])
        self.assertEqual(archives[0].file_path, str(manifest_path))

    def test_in_catalog_withdrawal_keeps_enforcement_and_counts(self) -> None:
        """A fence whose ISBN survives in the restored epoch stays enforced and counts as withdrawn."""
        self._publish_base_and_wrong_generation()
        # Fence a baseline ISBN (present in epoch-0001) before the rollback.
        decision = self.runtime.apply_withdrawal(
            {
                "order_id": "WDF-BASE-001",
                "isbn13": "9787111544937",
                "reason_code": "MISPRINT_RECALL",
                "effective_from": "2026-03-01T00:00:00Z",
                "effective_until": None,
                "expected_version": 0,
                "operator": "qa",
            },
            as_of=AS_OF,
        )
        self.assertTrue(decision["decision"]["accepted"])

        result = self.runtime.revert_epoch("epoch-0001", as_of=AS_OF)
        report = result["rollback_manifest"]["report"]
        self.assertEqual(report["restored_catalog_total"], 6)
        self.assertEqual(report["withdrawn_in_catalog"], 1)
        self.assertEqual(report["in_catalog_active"], 5)
        self.assertEqual(report["in_catalog_order_count"], 1)
        self.assertEqual(report["outside_catalog_order_count"], 0)
        self.assertTrue(report["counts_reconciled"])
        disp = next(d for d in report["dispositions"] if d["order_id"] == "WDF-BASE-001")
        self.assertTrue(disp["in_restored_catalog"])
        self.assertEqual(disp["decision"], "KEEP_ACTIVE")
        # The restored-catalog withdrawal still excludes the book from search.
        search = self.runtime.search_catalog(
            query_text="深入理解计算机系统 底层架构",
            subject_vector=[0.82, 0.14, 0.05, 0.76, 0.61, 0.0, 0.22, 0.48],
            top_k=10,
            as_of=AS_OF,
        )
        self.assertNotIn("9787111544937", [h["isbn13"] for h in search["hits"]])

    # ------------------------------------------------------------------
    # 2. Guard retention prevents recurrence in future re-cataloging
    # ------------------------------------------------------------------

    def test_retained_guard_blocks_recatalog_then_governed_release_lifts_it(self) -> None:
        self._publish_base_and_wrong_generation()
        self._apply_fence_orders(indexes=(0,))
        revert = self.runtime.revert_epoch("epoch-0001", reason="WRONG_BATCH_ROLLBACK", as_of=AS_OF)
        self.assertEqual(revert["rollback_manifest"]["report"]["retained_guard_order_count"], 1)

        # Later re-cataloging re-introduces the same wrong ISBN.
        recat = self.runtime.publish_batch(_recatalog_wrong_batch(), epoch_id="epoch-0003-recat", as_of=AS_OF)
        self.assertEqual(recat["guard_protection"]["guard_isbn_hits"], [WRONG_ISBN])
        self.assertTrue(recat["guard_protection"]["recurrence_blocked_at_search"])

        query_vec = [0.31, 0.62, 0.88, 0.14, 0.05, 0.77, 0.59, 0.21]
        blocked = self.runtime.search_catalog(
            query_text="中国古籍版本目录学 重编校勘",
            subject_vector=query_vec,
            top_k=10,
            as_of=AS_OF,
            query_id="Q-RECAT-BLOCKED",
        )
        self.assertNotIn(WRONG_ISBN, [h["isbn13"] for h in blocked["hits"]])
        self.assertIn(WRONG_ISBN, blocked["excluded_isbns"])

        # Growth control: guards can only be deliberately retired through the
        # optimistic-lock release workflow (which revokes the underlying order).
        released = self.runtime.release_guard(WRONG_ORDER, expected_version=1, operator="catalog-qa-chief")
        self.assertTrue(released["decision"]["accepted"], released["decision"])
        self.assertEqual(released["decision"]["status_code"], "FENCE_REVOKED")
        self.assertEqual(released["guard"]["guard_status"], "RELEASED")

        visible = self.runtime.search_catalog(
            query_text="中国古籍版本目录学 重编校勘",
            subject_vector=query_vec,
            top_k=10,
            as_of=AS_OF,
            query_id="Q-RECAT-VISIBLE",
        )
        self.assertIn(WRONG_ISBN, [h["isbn13"] for h in visible["hits"]])
        self.assertNotIn(WRONG_ISBN, visible["excluded_isbns"])

        # Releasing again is a safe, explicit conflict-style outcome rather than a crash.
        again = self.runtime.release_guard(WRONG_ORDER, expected_version=2, operator="catalog-qa-chief")
        self.assertFalse(again["decision"]["accepted"])
        self.assertEqual(again["decision"]["status_code"], "GUARD_NOT_ACTIVE")

    # ------------------------------------------------------------------
    # 3. Each rollback / reconciliation export is a separate archive
    # ------------------------------------------------------------------

    def test_repeated_rollbacks_and_reconcile_exports_never_overwrite_archives(self) -> None:
        self._publish_base_and_wrong_generation()
        self._apply_fence_orders(indexes=(0,))

        r1 = self.runtime.revert_epoch("epoch-0001", reason="FIRST_ROLLBACK", as_of=AS_OF)
        m1 = Path(r1["rollback_manifest"]["manifest_path"])
        rb1_id = r1["rollback_manifest"]["rollback_id"]
        self.assertTrue(m1.is_file())

        # A second wrong generation is published and a second non-overlapping
        # extension order is registered for the same wrong ISBN.
        self.runtime.publish_batch(self.inc, epoch_id="epoch-0003", as_of=AS_OF)
        second_order = {
            "order_id": "WDF-RB-002",
            "isbn13": WRONG_ISBN,
            "reason_code": "MISPRINT_EXTENDED_AUDIT",
            "effective_from": "2026-04-01T00:00:00Z",
            "effective_until": None,
            "expected_version": 1,
            "operator": "catalog-qa-chief",
            "notes": "端点相接的复检延期",
        }
        second = self.runtime.apply_withdrawal(second_order, as_of=AS_OF)
        self.assertTrue(second["decision"]["accepted"], second["decision"])

        r2 = self.runtime.revert_epoch("epoch-0001", reason="SECOND_ROLLBACK", as_of=AS_OF)
        m2 = Path(r2["rollback_manifest"]["manifest_path"])
        rb2_id = r2["rollback_manifest"]["rollback_id"]
        self.assertTrue(m2.is_file())
        self.assertNotEqual(str(m1), str(m2))
        self.assertNotEqual(rb1_id, rb2_id)

        # Both archive files survive and remain individually verifiable with their own digest.
        self.assertTrue(self.runtime.ledger.verify_manifest(m1)["valid"])
        self.assertTrue(self.runtime.ledger.verify_manifest(m2)["valid"])
        first_payload = json.loads(m1.read_text(encoding="utf-8"))
        second_payload = json.loads(m2.read_text(encoding="utf-8"))
        self.assertEqual(first_payload["rollback"]["rollback_id"], rb1_id)
        self.assertEqual(second_payload["rollback"]["rollback_id"], rb2_id)
        # The first manifest keeps its own one-order snapshot; the second sees both orders.
        self.assertEqual(first_payload["rollback"]["outside_catalog_order_count"], 1)
        self.assertEqual(second_payload["rollback"]["outside_catalog_order_count"], 2)

        # Repeated manual reconciliation exports each get distinct files and ledger archive rows.
        exp1 = self.runtime.reconcile_current_catalog(as_of=AS_OF, event_type="MANUAL_RECONCILE")
        exp2 = self.runtime.reconcile_current_catalog(as_of=AS_OF, event_type="MANUAL_RECONCILE")
        p1, p2 = Path(exp1["manifest_path"]), Path(exp2["manifest_path"])
        self.assertTrue(p1.is_file() and p2.is_file())
        self.assertNotEqual(str(p1), str(p2))
        self.assertTrue(self.runtime.ledger.verify_manifest(p1)["valid"])
        self.assertTrue(self.runtime.ledger.verify_manifest(p2)["valid"])

        archives = self.runtime.ledger.list_archives(limit=200)
        paths = [e.file_path for e in archives]
        self.assertEqual(len(paths), len(set(paths)))
        keys = [e.archive_key for e in archives]
        self.assertEqual(len(keys), len(set(keys)))
        # Every archived path still exists on disk.
        self.assertTrue(all(Path(p).is_file() for p in paths))

        # Repeated rollback adjudication reuses the same guard row and increments its count
        # instead of growing duplicate guard entries for the same order.
        wdf1_guards = [g for g in self.runtime.list_guards()["guards"] if g["order_id"] == WRONG_ORDER]
        self.assertEqual(len(wdf1_guards), 1)
        self.assertEqual(wdf1_guards[0]["rollback_count"], 2)
        self.assertEqual(wdf1_guards[0]["first_rollback_id"], rb1_id)

    def test_archive_writer_uses_unique_names_and_refuses_overwrite(self) -> None:
        name_a = unique_archive_file_name("unit", "epoch-x", "event", watermark=0)
        name_b = unique_archive_file_name("unit", "epoch-x", "event", watermark=0)
        self.assertNotEqual(name_a, name_b)
        target = self.manifest_dir / "fixed_name.json"
        write_json_archive(self.manifest_dir, "fixed_name.json", {"a": 1})
        with self.assertRaises(FileExistsError):
            write_json_archive(self.manifest_dir, "fixed_name.json", {"a": 2})
        self.assertEqual(json.loads(target.read_text(encoding="utf-8"))["a"], 1)

    # ------------------------------------------------------------------
    # 4. Explicit archive policy with risk acknowledgement
    # ------------------------------------------------------------------

    def test_archive_policy_requires_acknowledgement_then_retires_orders(self) -> None:
        self._publish_base_and_wrong_generation()
        self._apply_fence_orders(indexes=(0,))

        # Without acknowledgement the destructive ruling is rejected BEFORE the pointer moves.
        with self.assertRaises(ValueError) as ctx:
            self.runtime.revert_epoch("epoch-0001", outside_order_policy="archive_orders", as_of=AS_OF)
        self.assertIn("ARCHIVE_POLICY_REQUIRES_ACKNOWLEDGEMENT", str(ctx.exception))
        self.assertEqual(self.runtime.epochs.active_epoch().epoch_id, "epoch-0002")
        self.assertEqual(self.runtime.ledger.list_archives(kind="ROLLBACK_MANIFEST"), [])

        result = self.runtime.revert_epoch(
            "epoch-0001",
            outside_order_policy="archive_orders",
            archive_acknowledged=True,
            operator="qa-chief",
            as_of=AS_OF,
        )
        report = result["rollback_manifest"]["report"]
        self.assertEqual(report["outside_catalog_order_count"], 1)
        self.assertEqual(report["archived_order_count"], 1)
        self.assertEqual(report["retained_guard_order_count"], 0)
        disp = report["dispositions"][0]
        self.assertEqual(disp["decision"], "ARCHIVE_ORDER")
        self.assertEqual(disp["apply_status"], "APPLIED")

        record = self.runtime.fences.list_orders(isbn13=WRONG_ISBN)[0]
        self.assertEqual(record.status, "REVOKED")
        guard = self.runtime.fences.list_guards(isbn13=WRONG_ISBN)[0]
        self.assertEqual(guard.guard_status, "ARCHIVED")
        # Archiving advances the monotonic withdrawal watermark through the revoke path.
        self.assertEqual(self.runtime.fences.current_watermark_seq(), 2)
        self.assertTrue(report["counts_reconciled"])

    def test_adjudicate_by_reason_keeps_misprint_floor_and_applies_overrides(self) -> None:
        self._publish_base_and_wrong_generation()
        self._apply_fence_orders(indexes=(0, 1))  # MISPRINT order + COPYRIGHT order

        policy = RollbackGovernancePolicy(
            outside_catalog_action="adjudicate_by_reason",
            reason_action_overrides={"COPYRIGHT_TERRITORY_HOLD": "archive_orders"},
        )
        result = self.runtime.revert_epoch("epoch-0001", rollback_policy=policy, as_of=AS_OF)
        by_order = {d["order_id"]: d for d in result["rollback_manifest"]["report"]["dispositions"]}
        self.assertEqual(by_order[WRONG_ORDER]["decision"], "RETAIN_AS_GUARD")
        self.assertEqual(by_order[WRONG_ORDER]["decision_code"], "MISPRINT_GUARD_RETAINED")
        self.assertEqual(by_order["WDF-2026-002"]["decision"], "ARCHIVE_ORDER")
        self.assertEqual(by_order["WDF-2026-002"]["decision_code"], "REASON_POLICY_ARCHIVED")

        guards = {g["order_id"]: g for g in self.runtime.list_guards()["guards"]}
        self.assertEqual(guards[WRONG_ORDER]["guard_status"], "ACTIVE_GUARD")
        self.assertEqual(guards["WDF-2026-002"]["guard_status"], "ARCHIVED")

    def test_misprint_prefix_safety_floor_cannot_be_overridden_to_archive(self) -> None:
        record = WithdrawalFenceRecord(
            fence_seq=1,
            order_id="WDF-X",
            isbn13=WRONG_ISBN,
            reason_code="MISPRINT_MISSING_SIGNATURES",
            effective_from="2026-03-01T00:00:00Z",
            effective_until=None,
            status="ACTIVE",
            fence_version=1,
            watermark_seq=1,
            operator="qa",
            notes="",
            created_at=AS_OF,
        )
        policy = RollbackGovernancePolicy(
            outside_catalog_action="adjudicate_by_reason",
            reason_action_overrides={"MISPRINT_MISSING_SIGNATURES": "archive_orders"},
        )
        decision = adjudicate_order(record, in_restored_catalog=False, as_of_iso=AS_OF, policy=policy)
        self.assertEqual(decision.decision, "RETAIN_AS_GUARD")
        self.assertEqual(decision.decision_code, "MISPRINT_GUARD_RETAINED")

    # ------------------------------------------------------------------
    # 5. Preview is read-only; post-revert reconciliation never reuses old lists
    # ------------------------------------------------------------------

    def test_preview_rollback_plans_without_mutation(self) -> None:
        self._publish_base_and_wrong_generation()
        self._apply_fence_orders(indexes=(0,))

        preview = self.runtime.preview_rollback("epoch-0001", as_of=AS_OF)
        self.assertTrue(preview["preview"])
        self.assertEqual(preview["status_code"], "ROLLBACK_PREVIEW")
        report = preview["rollback_manifest"]["report"]
        self.assertEqual(report["outside_catalog_order_count"], 1)
        self.assertEqual(report["retained_guard_order_count"], 1)
        self.assertTrue(all(d["apply_status"] == "PLANNED" for d in report["dispositions"]))
        self.assertIsNone(preview["rollback_manifest"]["manifest_path"])

        # Nothing was switched, archived, or registered.
        self.assertEqual(self.runtime.epochs.active_epoch().epoch_id, "epoch-0002")
        self.assertEqual(self.runtime.list_guards()["guard_count"], 0)
        self.assertEqual(self.runtime.ledger.list_archives(kind="ROLLBACK_MANIFEST"), [])

        missing = self.runtime.preview_rollback("epoch-9999", as_of=AS_OF)
        self.assertEqual(missing["status_code"], "TARGET_EPOCH_NOT_FOUND")
        self.assertIsNone(missing["rollback_manifest"])

    def test_post_revert_recomputation_uses_restored_catalog_not_old_manifest(self) -> None:
        self._publish_base_and_wrong_generation()
        self._apply_fence_orders(indexes=(0,))

        # Old reconciliation export while the wrong generation is active lists the ISBN as in-catalog withdrawn.
        old_export = self.runtime.reconcile_current_catalog(as_of=AS_OF, event_type="PRE_ROLLBACK_AUDIT")
        old_path = Path(old_export["manifest_path"])
        old_payload = json.loads(old_path.read_text(encoding="utf-8"))
        self.assertEqual(old_payload["reconciliation"]["withdrawn_isbns"], [WRONG_ISBN])

        result = self.runtime.revert_epoch("epoch-0001", as_of=AS_OF)
        report = result["rollback_manifest"]["report"]
        fresh_recon = report["reconciliation"]
        self.assertEqual(fresh_recon["epoch_id"], "epoch-0001")
        self.assertEqual(fresh_recon["withdrawn_isbns"], [])
        self.assertEqual(len(fresh_recon["active_searchable_isbns"]), 6)
        self.assertNotIn(WRONG_ISBN, fresh_recon["active_searchable_isbns"])
        self.assertIn(WRONG_ISBN, [d["isbn13"] for d in report["dispositions"] if not d["in_restored_catalog"]])

        # The old manifest is untouched and still verifies (each export archived separately).
        self.assertTrue(old_path.is_file())
        self.assertTrue(self.runtime.ledger.verify_manifest(old_path)["valid"])
        self.assertEqual(
            json.loads(old_path.read_text(encoding="utf-8"))["reconciliation"]["withdrawn_isbns"],
            [WRONG_ISBN],
        )

        # Search results are recomputed against the restored generation: epoch-0002-only ISBN absent.
        after = self.runtime.search_catalog(
            query_text="推荐系统 多路召回",
            subject_vector=[0.21, 0.86, 0.93, 0.14, 0.08, 0.91, 0.82, 0.19],
            top_k=5,
            as_of=AS_OF,
            query_id="Q-POST-REVERT-FRESH",
        )
        self.assertNotIn("9787121316623", [h["isbn13"] for h in after["hits"]])
        self.assertEqual(after["catalog_epoch"], "epoch-0001")

    # ------------------------------------------------------------------
    # 6. HTTP API and CLI entry points
    # ------------------------------------------------------------------

    def test_http_api_governed_revert_preview_archives_and_guards(self) -> None:
        st, body = dispatch("GET", "/routes", runtime=self.runtime)
        self.assertEqual(st, 200)
        route_paths = {item["path"] for item in body["routes"]}
        for path in (
            "/api/v1/epochs/revert",
            "/api/v1/epochs/revert/preview",
            "/api/v1/ledger/reconcile",
            "/api/v1/manifests",
            "/api/v1/withdrawals/guards",
            "/api/v1/withdrawals/guards/release",
        ):
            self.assertIn(path, route_paths)

        st, body = dispatch("POST", "/api/v1/catalog/publish", self.base, runtime=self.runtime)
        self.assertEqual(st, 200, body)
        st, body = dispatch("POST", "/api/v1/catalog/publish", self.inc, runtime=self.runtime)
        self.assertEqual(st, 200, body)

        order = {
            "order_id": "WDF-HTTP-RB-1",
            "isbn13": WRONG_ISBN,
            "reason_code": "MISPRINT_RECALL",
            "effective_from": "2026-03-01T00:00:00Z",
            "effective_until": None,
            "expected_version": 0,
            "operator": "http-qa",
        }
        st, body = dispatch("POST", "/api/v1/withdrawals", order, runtime=self.runtime)
        self.assertEqual(st, 200, body)

        st, preview = dispatch(
            "POST", "/api/v1/epochs/revert/preview",
            {"target_epoch": "epoch-0001", "as_of": AS_OF},
            runtime=self.runtime,
        )
        self.assertEqual(st, 200, preview)
        self.assertEqual(preview["rollback_manifest"]["report"]["outside_catalog_order_count"], 1)

        # Archive policy without acknowledgement -> 400 and no rollback.
        st, denied = dispatch(
            "POST", "/api/v1/epochs/revert",
            {"target_epoch": "epoch-0001", "outside_order_policy": "archive_orders", "as_of": AS_OF},
            runtime=self.runtime,
        )
        self.assertEqual(st, 400)
        self.assertEqual(denied["status_code"], "GOVERNANCE_VALIDATION_FAILED")
        st, epochs = dispatch("GET", "/api/v1/epochs", runtime=self.runtime)
        self.assertEqual(epochs["active_epoch"]["epoch_id"], "epoch-0002")

        st, reverted = dispatch(
            "POST", "/api/v1/epochs/revert",
            {
                "target_epoch": "epoch-0001",
                "outside_order_policy": "archive_orders",
                "archive_acknowledged": True,
                "as_of": AS_OF,
            },
            runtime=self.runtime,
        )
        self.assertEqual(st, 200, reverted)
        self.assertEqual(reverted["rollback_manifest"]["report"]["archived_order_count"], 1)

        st, archives = dispatch("GET", "/api/v1/manifests?limit=100", runtime=self.runtime)
        self.assertEqual(st, 200)
        self.assertGreaterEqual(archives["archive_count"], 1)
        self.assertTrue(any(a["kind"] == "ROLLBACK_MANIFEST" for a in archives["archives"]))

        st, guards = dispatch("GET", "/api/v1/withdrawals/guards", runtime=self.runtime)
        self.assertEqual(st, 200)
        self.assertEqual(guards["guard_count"], 1)
        self.assertEqual(guards["guards"][0]["guard_status"], "ARCHIVED")

        st, reconciled = dispatch("POST", "/api/v1/ledger/reconcile", {"as_of": AS_OF}, runtime=self.runtime)
        self.assertEqual(st, 200, reconciled)
        self.assertTrue(Path(reconciled["manifest_path"]).is_file())

        st, health = dispatch("GET", "/healthz", runtime=self.runtime)
        self.assertEqual(st, 200)
        self.assertEqual(health["active_epoch"], "epoch-0001")
        self.assertEqual(health["active_guard_isbn_count"], 0)

    def test_cli_revert_command_emits_archived_rollback_manifest(self) -> None:
        self._publish_base_and_wrong_generation()
        self._apply_fence_orders(indexes=(0,))
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(
                [
                    "--db-path", str(self.db_path),
                    "--manifest-dir", str(self.manifest_dir),
                    "revert",
                    "--target-epoch", "epoch-0001",
                    "--reason", "CLI_GOVERNED_ROLLBACK",
                    "--as-of", AS_OF,
                ]
            )
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        report = payload["rollback_manifest"]["report"]
        self.assertTrue(report["counts_reconciled"])
        self.assertEqual(report["retained_guard_order_count"], 1)
        self.assertTrue(Path(payload["rollback_manifest"]["manifest_path"]).is_file())

        # The acknowledgement gate is enforced by the CLI as a structured error with exit code 2.
        buf2 = io.StringIO()
        with redirect_stdout(buf2):
            rc2 = cli_main(
                [
                    "--db-path", str(self.db_path),
                    "--manifest-dir", str(self.manifest_dir),
                    "revert",
                    "--target-epoch", "epoch-0001",
                    "--outside-policy", "archive_orders",
                    "--as-of", AS_OF,
                ]
            )
        self.assertEqual(rc2, 2)
        error_payload = json.loads(buf2.getvalue())
        self.assertEqual(error_payload["status_code"], "GOVERNANCE_VALIDATION_FAILED")

    def test_policy_name_aliases_normalize_to_canonical_rulings(self) -> None:
        self.assertEqual(normalize_policy_action("keep"), "retain_guard")
        self.assertEqual(normalize_policy_action("RETAIN"), "retain_guard")
        self.assertEqual(normalize_policy_action("remove"), "archive_orders")
        self.assertEqual(normalize_policy_action("cleanup"), "archive_orders")
        self.assertEqual(normalize_policy_action("by-reason"), "adjudicate_by_reason")
        self.assertEqual(normalize_policy_action(None), "retain_guard")
        policy = RollbackGovernancePolicy.from_mapping(
            {"outside_catalog_action": "purge", "reason_action_overrides": {"X": "delete"}}
        )
        self.assertEqual(policy.outside_catalog_action, "archive_orders")
        self.assertEqual(policy.reason_action_overrides["X"], "archive_orders")

    def test_http_api_accepts_aliased_target_policy_and_ack_fields(self) -> None:
        st, _ = dispatch("POST", "/api/v1/catalog/publish", self.base, runtime=self.runtime)
        self.assertEqual(st, 200)
        st, _ = dispatch("POST", "/api/v1/catalog/publish", self.inc, runtime=self.runtime)
        self.assertEqual(st, 200)
        order = {
            "order_id": "WDF-ALIAS-1",
            "isbn13": WRONG_ISBN,
            "reason_code": "MISPRINT_RECALL",
            "effective_from": "2026-03-01T00:00:00Z",
            "effective_until": None,
            "expected_version": 0,
            "operator": "alias-qa",
        }
        st, body = dispatch("POST", "/api/v1/withdrawals", order, runtime=self.runtime)
        self.assertEqual(st, 200, body)

        # Aliased body convention: target / policy=remove / acknowledged=true.
        st, body = dispatch(
            "POST",
            "/api/v1/epochs/revert",
            {"target": "epoch-0001", "policy": "remove", "acknowledged": True, "as_of": AS_OF},
            runtime=self.runtime,
        )
        self.assertEqual(st, 200, body)
        report = body["rollback_manifest"]["report"]
        self.assertEqual(report["policy"]["outside_catalog_action"], "archive_orders")
        self.assertEqual(report["archived_order_count"], 1)

        st, archives = dispatch("GET", "/api/v1/manifests", runtime=self.runtime)
        self.assertEqual(st, 200)
        self.assertIn("manifests", archives)
        self.assertEqual(len(archives["manifests"]), archives["archive_count"])


if __name__ == "__main__":
    unittest.main()
