"""CLI entrypoint and cross-module catalog runtime orchestrating M1..M7."""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any, Mapping, Sequence

from book_isbn_index.bibliographic_searcher.contracts import BibliographicQuery, SearchConfig
from book_isbn_index.bibliographic_searcher.service import BibliographicSearcherService
from book_isbn_index.catalog_epoch_revert.service import CatalogEpochRevertService
from book_isbn_index.core.marc_store_db import (
    MarcStoreDatabase,
    canonical_json_digest,
    load_policy_config,
    new_rollback_id,
    utc_now_iso,
)
from book_isbn_index.isbn_inverted_packer.contracts import InvertedPackConfig, InvertedSegment
from book_isbn_index.isbn_inverted_packer.service import IsbnInvertedPackerService
from book_isbn_index.library_release_log.service import LibraryReleaseLogService
from book_isbn_index.library_release_log.rollback_manifest import build_rollback_manifest_report
from book_isbn_index.marc_delta_parser.contracts import MarcParseOptions
from book_isbn_index.marc_delta_parser.service import MarcDeltaParserService
from book_isbn_index.subject_quant_shard.contracts import QuantShardConfig, SubjectQuantShard
from book_isbn_index.subject_quant_shard.service import SubjectQuantShardService
from book_isbn_index.withdrawal_fence.contracts import (
    RollbackGovernancePolicy,
    normalize_policy_action,
)
from book_isbn_index.withdrawal_fence.service import WithdrawalFenceService


def _default_sample_dir() -> Path:
    return Path(__file__).resolve().parents[2] / "sample_data"


class BookCatalogRuntime:
    """High-level runtime coordinating M1..M7 services over a shared SQLite WAL database."""

    def __init__(
        self,
        db_path: str | Path,
        manifest_dir: str | Path,
        policy_path: str | Path | None = None,
    ) -> None:
        self.policy = load_policy_config(policy_path)
        self.db = MarcStoreDatabase(db_path)
        self.manifest_dir = Path(manifest_dir)

        tok_cfg = self.policy["tokenizer"]
        self.parser = MarcDeltaParserService(
            MarcParseOptions(
                normalize_nfkc=bool(tok_cfg["normalize_nfkc"]),
                enable_cjk_bigrams=bool(tok_cfg["enable_cjk_bigrams"]),
                min_latin_token_len=int(tok_cfg["min_latin_token_len"]),
                convert_isbn10_to_13=bool(tok_cfg["convert_isbn10_to_13"]),
            )
        )

        inv_cfg = self.policy["inverted_index"]
        self.packer = IsbnInvertedPackerService(
            InvertedPackConfig(
                bm25_k1=float(inv_cfg["bm25_k1"]),
                bm25_b=float(inv_cfg["bm25_b"]),
                welford_eps=float(inv_cfg["welford_eps"]),
                field_boosts={k: float(v) for k, v in inv_cfg["field_boosts"].items()},
            )
        )

        q_cfg = self.policy["subject_quant"]
        self.quantizer = SubjectQuantShardService(
            QuantShardConfig(
                group_size=int(q_cfg["group_size"]),
                asymmetric=bool(q_cfg["asymmetric"]),
                min_scale_floor=float(q_cfg["min_scale_floor"]),
                qmin=int(q_cfg["qmin"]),
                qmax=int(q_cfg["qmax"]),
            )
        )

        self.fences = WithdrawalFenceService(self.db)
        self.epochs = CatalogEpochRevertService(self.db, withdrawal_service=self.fences)

        s_cfg = self.policy["search"]
        self.searcher = BibliographicSearcherService(
            config=SearchConfig(
                bm25_k1=float(inv_cfg["bm25_k1"]),
                bm25_b=float(inv_cfg["bm25_b"]),
                rrf_k=int(s_cfg["rrf_k"]),
                lexical_weight=float(s_cfg["lexical_weight"]),
                vector_weight=float(s_cfg["vector_weight"]),
                ips_gamma=float(s_cfg["ips_gamma"]),
                ips_min_propensity=float(s_cfg["ips_min_propensity"]),
                default_top_k=int(s_cfg["default_top_k"]),
            ),
            parser_service=self.parser,
            quant_service=self.quantizer,
            withdrawal_service=self.fences,
        )
        self.ledger = LibraryReleaseLogService(self.db, self.manifest_dir)
        self.rollback_policy = RollbackGovernancePolicy.from_mapping(
            self.policy.get("rollback_governance", {})
        )

    def resolve_rollback_policy(
        self,
        outside_order_policy: str | None = None,
        rollback_policy: RollbackGovernancePolicy | None = None,
    ) -> RollbackGovernancePolicy:
        """Resolve the adjudication policy for one rollback call.

        An explicit ``rollback_policy`` object wins; otherwise the configured
        default is copied and its ``outside_catalog_action`` overridden by the
        caller-supplied policy name.
        """
        if rollback_policy is not None:
            return rollback_policy
        policy = RollbackGovernancePolicy.from_mapping(self.policy.get("rollback_governance", {}))
        if outside_order_policy:
            policy = RollbackGovernancePolicy(
                outside_catalog_action=normalize_policy_action(outside_order_policy),
                misprint_reason_prefixes=policy.misprint_reason_prefixes,
                reason_action_overrides={
                    k: normalize_policy_action(v) for k, v in policy.reason_action_overrides.items()
                },
                guard_review_days=policy.guard_review_days,
                archive_requires_acknowledgement=policy.archive_requires_acknowledgement,
            )
        return policy

    def _load_active_segments(self) -> tuple[Any, InvertedSegment | None, SubjectQuantShard | None]:
        epoch, bundle = self.epochs.active_bundle()
        if epoch is None or bundle is None:
            return None, None, None
        inv_seg = self.packer.load_segment(bundle["inverted_segment"])
        q_shard = self.quantizer.load_shard(bundle["quant_shard"])
        return epoch, inv_seg, q_shard

    def _next_epoch_id(self) -> str:
        existing = self.epochs.list_epochs()
        return f"epoch-{len(existing) + 1:04d}"

    def _stage_configs(self) -> dict[str, dict[str, Any]]:
        return {
            "marc_parse": self.parser.options.to_dict(),
            "inverted_pack": self.packer.config.to_dict(),
            "subject_quant": self.quantizer.config.to_dict(),
            "rrf_search_ready": self.searcher.config.to_dict(),
        }

    def publish_batch(
        self,
        batch_payload: Mapping[str, Any],
        epoch_id: str | None = None,
        as_of: str = "2026-03-15T10:00:00Z",
    ) -> dict[str, Any]:
        target_epoch = epoch_id or self._next_epoch_id()
        parse_report = self.parser.parse_batch(batch_payload)
        _, prev_inv, prev_quant = self._load_active_segments()
        wm_seq = self.fences.current_watermark_seq()

        inv_seg = self.packer.build_segment(
            records=parse_report.parsed_records,
            catalog_epoch=target_epoch,
            base_segment=prev_inv,
            withdrawal_watermark=wm_seq,
        )
        q_shard = self.quantizer.build_shard(
            records=parse_report.parsed_records,
            catalog_epoch=target_epoch,
            base_shard=prev_quant,
            withdrawal_watermark=wm_seq,
        )

        bundle = {
            "inverted_segment": self.packer.export_segment(inv_seg),
            "quant_shard": self.quantizer.export_shard(q_shard),
        }
        upstream_digest = canonical_json_digest(
            {
                "batch_id": parse_report.batch_id,
                "parent_epoch": prev_inv.catalog_epoch if prev_inv is not None else None,
                "isbns": [r.isbn13 for r in parse_report.parsed_records],
            }
        )[:24]

        receipt = self.epochs.publish_epoch(
            epoch_id=target_epoch,
            batch_id=parse_report.batch_id,
            inverted_segment=inv_seg,
            quant_shard=q_shard,
            serialized_bundle=bundle,
            code_version=str(self.policy["code_version"]),
            stage_configs=self._stage_configs(),
            upstream_digest=upstream_digest,
        )
        active_fences = self.fences.active_fence_records(as_of_iso=as_of)
        manifest = self.ledger.reconcile_and_record(
            active_epoch=receipt.epoch,
            inverted_segment=inv_seg,
            quant_shard=q_shard,
            active_fences=active_fences,
            as_of=as_of,
            event_type="PUBLISH",
            current_watermark=wm_seq,
            extra_metadata={
                "batch_id": parse_report.batch_id,
                "parsed_count": len(parse_report.parsed_records),
                "rejected_count": len(parse_report.rejected_records),
            },
        )
        quant_audit = self.quantizer.audit_shard_records(parse_report.parsed_records, q_shard)
        # Recurrence protection: retained rollback guards / live fences still cover
        # ISBNs re-cataloged by this batch. Search-time exclusion enforces the block;
        # surface the intersection explicitly so the publish entry reports it.
        guarded_isbns = self.fences.active_withdrawn_isbns(as_of_iso=as_of)
        batch_isbns = [r.isbn13 for r in parse_report.parsed_records]
        guard_hits = sorted({isbn for isbn in batch_isbns if isbn in guarded_isbns})
        guard_protection = {
            "active_guard_isbn_count": len(self.fences.active_guard_isbns()),
            "live_fence_isbn_count": len(guarded_isbns),
            "batch_isbn_count": len(set(batch_isbns)),
            "guard_isbn_hits": guard_hits,
            "recurrence_blocked_at_search": bool(guard_hits),
            "note": (
                "Guarded wrong-edition ISBNs remain excluded from search by the live fence; "
                "release the guard through the governed guard-release workflow to lift protection."
            ),
        }
        return {
            "status": "OK",
            "epoch_receipt": receipt.to_dict(),
            "parse_summary": {
                "batch_id": parse_report.batch_id,
                "parsed_count": len(parse_report.parsed_records),
                "rejected_count": len(parse_report.rejected_records),
                "rejected_records": [r.to_dict() for r in parse_report.rejected_records],
            },
            "guard_protection": guard_protection,
            "inverted_integrity": self.packer.validate_segment_integrity(inv_seg),
            "quant_audit": {
                "audited_count": quant_audit["audited_count"],
                "worst_max_abs_error": quant_audit["worst_max_abs_error"],
                "all_exact_zeros_preserved": quant_audit["all_exact_zeros_preserved"],
            },
            "reconciliation": manifest.to_dict(),
        }

    def apply_withdrawal(
        self,
        order_payload: Mapping[str, Any],
        as_of: str = "2026-03-15T10:00:00Z",
    ) -> dict[str, Any]:
        decision = self.fences.submit_order_dict(order_payload)
        reconciliation_dict: dict[str, Any] | None = None
        if decision.accepted:
            epoch, inv_seg, q_shard = self._load_active_segments()
            if epoch is not None and inv_seg is not None and q_shard is not None:
                active_fences = self.fences.active_fence_records(as_of_iso=as_of)
                summary = self.ledger.reconcile_and_record(
                    active_epoch=epoch,
                    inverted_segment=inv_seg,
                    quant_shard=q_shard,
                    active_fences=active_fences,
                    as_of=as_of,
                    event_type="WITHDRAWAL_FENCE",
                    current_watermark=decision.watermark_seq,
                    extra_metadata={"order_id": decision.order_id, "isbn13": decision.isbn13},
                )
                reconciliation_dict = summary.to_dict()
        return {
            "decision": decision.to_dict(),
            "reconciliation": reconciliation_dict,
        }

    def _build_rollback_plan(
        self,
        target_epoch_id: str,
        reason: str,
        as_of: str,
        policy: RollbackGovernancePolicy,
    ) -> tuple[Any, Any, Any, Any, Any, list[Any]]:
        """Load the target (restored) epoch bundle and recompute its fresh count sheet.

        Everything here is recomputed from the restored epoch's persisted bundle and
        the live fence table — no previous rollback/reconciliation manifest is read.
        """
        target_record = next((e for e in self.epochs.list_epochs() if e.epoch_id == target_epoch_id), None)
        if target_record is None:
            return None, None, None, None, None, []
        bundle = self.epochs.load_epoch_bundle(target_epoch_id)
        if bundle is None:
            return target_record, None, None, None, None, []
        inv_seg = self.packer.load_segment(bundle["inverted_segment"])
        q_shard = self.quantizer.load_shard(bundle["quant_shard"])
        active_fences = self.fences.active_fence_records(as_of_iso=as_of)
        wm_seq = self.fences.current_watermark_seq()
        report = self.ledger.preview_reconciliation(
            active_epoch=target_record,
            inverted_segment=inv_seg,
            quant_shard=q_shard,
            active_fences=active_fences,
            as_of=as_of,
            event_type="EPOCH_REVERT",
            current_watermark=wm_seq,
        )
        all_orders = self.fences.active_order_records()
        dispositions = self.fences.adjudicate_rollback_orders(
            restored_isbns=set(inv_seg.documents.keys()),
            as_of_iso=as_of,
            policy=policy,
            orders=all_orders,
        )
        return target_record, inv_seg, q_shard, report, active_fences, dispositions

    def preview_rollback(
        self,
        target_epoch_id: str,
        reason: str = "MISPRINT_ROLLBACK",
        as_of: str = "2026-03-15T10:00:00Z",
        outside_order_policy: str | None = None,
        rollback_policy: RollbackGovernancePolicy | None = None,
    ) -> dict[str, Any]:
        """Dry-run the governed rollback: recompute the manifest plan without switching pointers or mutating fences."""
        policy = self.resolve_rollback_policy(outside_order_policy, rollback_policy)
        target_record, _inv_seg, _q_shard, report, _, dispositions = self._build_rollback_plan(
            target_epoch_id, reason, as_of, policy
        )
        current = self.epochs.active_epoch()
        if target_record is None or report is None:
            return {
                "preview": True,
                "reverted": False,
                "status_code": "TARGET_EPOCH_NOT_FOUND",
                "from_epoch": current.epoch_id if current else None,
                "to_epoch": target_epoch_id,
                "rollback_manifest": None,
            }
        from dataclasses import replace as dc_replace

        planned = [
            dc_replace(d, apply_status="PLANNED", apply_message="Dry-run preview; no mutation applied")
            for d in dispositions
        ]
        draft = build_rollback_manifest_report(
            rollback_id=f"PREVIEW-{target_epoch_id}",
            created_at=utc_now_iso(),
            from_epoch=current.epoch_id if current else None,
            to_epoch=target_epoch_id,
            from_batch_id=current.batch_id if current is not None else None,
            to_batch_id=target_record.batch_id,
            reason=reason,
            as_of=as_of,
            policy=policy,
            reconciliation=report,
            dispositions=planned,
        )
        return {
            "preview": True,
            "reverted": False,
            "status_code": "ROLLBACK_PREVIEW",
            "from_epoch": current.epoch_id if current else None,
            "to_epoch": target_epoch_id,
            "rollback_manifest": {
                "rollback_id": draft.rollback_id,
                "manifest_path": None,
                "manifest_digest": None,
                "archive_id": None,
                "report": draft.to_dict(),
            },
        }

    def revert_epoch(
        self,
        target_epoch_id: str,
        reason: str = "MISPRINT_ROLLBACK",
        as_of: str = "2026-03-15T10:00:00Z",
        outside_order_policy: str | None = None,
        archive_acknowledged: bool = False,
        rollback_policy: RollbackGovernancePolicy | None = None,
        operator: str = "runtime-operator",
        rollback_id: str | None = None,
    ) -> dict[str, Any]:
        """Atomically revert to a prior generation and issue the governed rollback manifest.

        The rollback manifest explicitly rules every withdrawal order whose ISBN is
        absent from the restored catalog (retain-as-guard by default, or archive with
        acknowledgement), ties in-catalog/withdrawn counts to the restored inventory,
        and is archived under a unique filename. Search and reconciliation always
        recompute from the restored epoch bundle afterwards.
        """
        policy = self.resolve_rollback_policy(outside_order_policy, rollback_policy)
        # Validate the destructive archive ruling BEFORE touching the active pointer.
        policy.validate_request(archive_acknowledged)

        receipt = self.epochs.revert_to_epoch(target_epoch_id=target_epoch_id, reason=reason)
        if not receipt.reverted and receipt.status_code != "EPOCH_REVERTED":
            return {
                "revert_receipt": receipt.to_dict(),
                "reconciliation": None,
                "rollback_manifest": None,
            }

        rb_id = rollback_id or new_rollback_id()
        created_at = utc_now_iso()

        # Fresh recomputation against the restored generation (never an old manifest).
        epoch, inv_seg, q_shard = self._load_active_segments()
        if epoch is None or inv_seg is None or q_shard is None:
            return {
                "revert_receipt": receipt.to_dict(),
                "reconciliation": None,
                "rollback_manifest": None,
                "error": "RESTORED_EPOCH_BUNDLE_UNAVAILABLE",
            }
        active_fences = self.fences.active_fence_records(as_of_iso=as_of)
        wm_seq = self.fences.current_watermark_seq()
        report_at_rollback = self.ledger.preview_reconciliation(
            active_epoch=receipt.active_epoch or epoch,
            inverted_segment=inv_seg,
            quant_shard=q_shard,
            active_fences=active_fences,
            as_of=as_of,
            event_type="EPOCH_REVERT",
            current_watermark=wm_seq,
        )

        all_orders = self.fences.active_order_records()
        dispositions = self.fences.adjudicate_rollback_orders(
            restored_isbns=set(inv_seg.documents.keys()),
            as_of_iso=as_of,
            policy=policy,
            orders=all_orders,
        )
        outcomes = self.fences.apply_rollback_dispositions(
            dispositions=dispositions,
            rollback_id=rb_id,
            review_days=policy.guard_review_days,
            operator=operator,
        )
        from dataclasses import replace as dc_replace

        finalized = [
            dc_replace(
                d,
                apply_status=outcomes.get(d.order_id, {}).get("apply_status", "APPLIED"),
                apply_message=outcomes.get(d.order_id, {}).get("apply_message", ""),
            )
            for d in dispositions
        ]

        from_batch_id = None
        if receipt.from_epoch is not None:
            from_record = next(
                (e for e in self.epochs.list_epochs() if e.epoch_id == receipt.from_epoch),
                None,
            )
            from_batch_id = from_record.batch_id if from_record is not None else None
        manifest_report = build_rollback_manifest_report(
            rollback_id=rb_id,
            created_at=created_at,
            from_epoch=receipt.from_epoch,
            to_epoch=receipt.to_epoch or target_epoch_id,
            from_batch_id=from_batch_id,
            to_batch_id=receipt.active_epoch.batch_id if receipt.active_epoch is not None else None,
            reason=reason,
            as_of=as_of,
            policy=policy,
            reconciliation=report_at_rollback,
            dispositions=finalized,
        )
        rollback_summary = self.ledger.record_rollback_manifest(manifest_report)

        # Record the post-governance current-state reconciliation in the WAL ledger
        # and export its own uniquely archived manifest.
        active_fences_after = self.fences.active_fence_records(as_of_iso=as_of)
        wm_after = self.fences.current_watermark_seq()
        reconciliation_summary = self.ledger.reconcile_and_record(
            active_epoch=receipt.active_epoch or epoch,
            inverted_segment=inv_seg,
            quant_shard=q_shard,
            active_fences=active_fences_after,
            as_of=as_of,
            event_type="EPOCH_REVERT",
            current_watermark=wm_after,
            extra_metadata={
                "from_epoch": receipt.from_epoch,
                "to_epoch": receipt.to_epoch,
                "reason": reason,
                "rollback_id": rb_id,
                "outside_catalog_action": policy.outside_catalog_action,
                "rollback_manifest_path": rollback_summary.manifest_path,
                "rollback_counts": {
                    "outside_catalog_orders": manifest_report.outside_catalog_order_count,
                    "retained_guard_orders": manifest_report.retained_guard_order_count,
                    "archived_order_count": manifest_report.archived_order_count,
                    "counts_reconciled": manifest_report.counts_reconciled,
                },
                "recomputed_from_restored_epoch": True,
            },
        )
        return {
            "revert_receipt": receipt.to_dict(),
            "reconciliation": reconciliation_summary.to_dict(),
            "rollback_manifest": rollback_summary.to_dict(),
        }

    def reconcile_current_catalog(
        self,
        as_of: str = "2026-03-15T10:00:00Z",
        event_type: str = "MANUAL_RECONCILE",
        extra_metadata: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Recompute the cross-module balance sheet from the active restored catalog and export a fresh archive."""
        epoch, inv_seg, q_shard = self._load_active_segments()
        if epoch is None or inv_seg is None or q_shard is None:
            return {"status_code": "NO_ACTIVE_EPOCH", "manifest": None}
        active_fences = self.fences.active_fence_records(as_of_iso=as_of)
        wm_seq = self.fences.current_watermark_seq()
        summary = self.ledger.reconcile_and_record(
            active_epoch=epoch,
            inverted_segment=inv_seg,
            quant_shard=q_shard,
            active_fences=active_fences,
            as_of=as_of,
            event_type=event_type,
            current_watermark=wm_seq,
            extra_metadata=dict(extra_metadata or {"manual_export": True}),
        )
        return summary.to_dict()

    def list_guards(self, isbn13: str | None = None, guard_status: str | None = None) -> dict[str, Any]:
        guards = self.fences.list_guards(isbn13=isbn13, guard_status=guard_status)
        return {
            "guard_count": len(guards),
            "active_guard_isbn_count": len(self.fences.active_guard_isbns()),
            "guards": [g.to_dict() for g in guards],
        }

    def release_guard(
        self,
        order_id: str,
        expected_version: int,
        operator: str = "cli-operator",
    ) -> dict[str, Any]:
        decision, guard = self.fences.release_guard(
            order_id=order_id,
            expected_version=expected_version,
            operator=operator,
        )
        return {
            "decision": decision.to_dict(),
            "guard": guard.to_dict() if guard is not None else None,
        }

    def search_catalog(
        self,
        query_text: str,
        subject_vector: Sequence[float] = (),
        top_k: int = 5,
        as_of: str = "2026-03-15T10:00:00Z",
        query_id: str = "Q-ADHOC",
    ) -> dict[str, Any]:
        epoch, inv_seg, q_shard = self._load_active_segments()
        if epoch is None or inv_seg is None or q_shard is None:
            return {
                "query_id": query_id,
                "status_code": "NO_ACTIVE_EPOCH",
                "hit_count": 0,
                "hits": [],
            }
        query = BibliographicQuery(
            query_id=query_id,
            text=query_text,
            subject_vector=tuple(float(x) for x in subject_vector),
            top_k=top_k,
            as_of=as_of,
        )
        resp = self.searcher.search(query=query, inverted_segment=inv_seg, quant_shard=q_shard)
        return resp.to_dict()

    def run_demo_scenario(self, sample_dir: Path | None = None) -> dict[str, Any]:
        sdir = sample_dir or _default_sample_dir()
        baseline = json.loads((sdir / "baseline_marc_catalog.json").read_text(encoding="utf-8"))
        incremental = json.loads((sdir / "incremental_catalog_batch.json").read_text(encoding="utf-8"))
        fences_doc = json.loads((sdir / "withdrawal_fence_orders.json").read_text(encoding="utf-8"))
        queries_doc = json.loads((sdir / "bibliographic_queries.json").read_text(encoding="utf-8"))
        as_of = str(queries_doc.get("as_of") or "2026-03-15T10:00:00Z")

        ep1 = self.publish_batch(baseline, epoch_id="epoch-0001", as_of=as_of)
        ep2 = self.publish_batch(incremental, epoch_id="epoch-0002", as_of=as_of)
        fence_results = [self.apply_withdrawal(order, as_of=as_of)["decision"] for order in fences_doc["orders"]]

        epoch, inv_seg, q_shard = self._load_active_segments()
        assert epoch is not None and inv_seg is not None and q_shard is not None
        queries = [
            BibliographicQuery(
                query_id=str(q["query_id"]),
                text=str(q["text"]),
                subject_vector=tuple(float(v) for v in q.get("subject_vector", [])),
                top_k=int(q.get("top_k", 5)),
                as_of=as_of,
                relevant_isbns=tuple(str(x) for x in q.get("relevant_isbns", [])),
            )
            for q in queries_doc["queries"]
        ]
        responses, eval_summary = self.searcher.evaluate_queries(queries, inv_seg, q_shard)

        revert_res = self.revert_epoch("epoch-0001", reason="DEMO_ROLLBACK_TO_BASELINE", as_of=as_of)
        post_revert_search = self.search_catalog(
            query_text="倒排索引 信息检索",
            subject_vector=[0.24, 0.72, 0.95, 0.19, 0.11, 0.88, 0.79, 0.0],
            top_k=5,
            as_of=as_of,
            query_id="Q-POST-REVERT",
        )
        return {
            "scenario": "demo",
            "active_epoch_after_demo": self.epochs.active_epoch().to_dict() if self.epochs.active_epoch() else None,
            "published_epochs": [ep1["epoch_receipt"]["epoch"]["epoch_id"], ep2["epoch_receipt"]["epoch"]["epoch_id"]],
            "fence_decisions": fence_results,
            "search_responses": [r.to_dict() for r in responses],
            "evaluation_summary": eval_summary.to_dict(),
            "revert_result": revert_res["revert_receipt"],
            "rollback_manifest": revert_res.get("rollback_manifest"),
            "post_revert_search": post_revert_search,
            "ledger_summary": self.ledger.latest_summary(),
            "archive_entries": [e.to_dict() for e in self.ledger.list_archives(limit=20)],
        }

    def run_degraded_scenario(self, sample_dir: Path | None = None) -> dict[str, Any]:
        sdir = sample_dir or _default_sample_dir()
        degraded = json.loads((sdir / "degraded_misprint_batch.json").read_text(encoding="utf-8"))
        fences_doc = json.loads((sdir / "withdrawal_fence_orders.json").read_text(encoding="utf-8"))
        as_of = "2026-03-15T10:00:00Z"

        pub = self.publish_batch(degraded, epoch_id="epoch-degraded-0001", as_of=as_of)
        first_fence = self.apply_withdrawal(fences_doc["orders"][0], as_of=as_of)["decision"]
        stale_decision = self.apply_withdrawal(degraded["stale_fence_attempt"], as_of=as_of)["decision"]
        overlap_decision = self.apply_withdrawal(degraded["overlapping_fence_attempt"], as_of=as_of)["decision"]

        empty_search = self.search_catalog(
            query_text="不存在的异常零向量词条zzz",
            subject_vector=[0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            top_k=5,
            as_of=as_of,
            query_id="Q-DEGRADED-EMPTY",
        )
        mixed_title_sample = degraded["records"][0]["fields"]["245"]
        token_spans = self.parser.tokenize_text(mixed_title_sample, field_name="title")
        span_exact_match = all(
            mixed_title_sample[s.start : s.end] == s.surface for s in token_spans
        )
        return {
            "scenario": "degraded",
            "publish_result": pub,
            "first_fence": first_fence,
            "stale_version_rejected": stale_decision,
            "overlap_window_rejected": overlap_decision,
            "empty_search_response": empty_search,
            "unicode_offset_exact_match": span_exact_match,
            "unicode_token_count": len(token_spans),
        }


def build_runtime_from_env(ephemeral: bool = False) -> BookCatalogRuntime:
    if ephemeral:
        tmp_dir = Path(tempfile.mkdtemp(prefix="book_isbn_index_"))
        return BookCatalogRuntime(db_path=tmp_dir / "catalog.sqlite3", manifest_dir=tmp_dir / "manifests")
    db_path = Path(os.environ.get("BOOK_INDEX_DB_PATH", "./data/book_isbn_index.sqlite3"))
    manifest_dir = Path(os.environ.get("BOOK_INDEX_MANIFEST_DIR", "./data/manifests"))
    return BookCatalogRuntime(db_path=db_path, manifest_dir=manifest_dir)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="book_isbn_index.cli", description="Library MARC incremental index CLI")
    parser.add_argument("--db-path", help="Path to SQLite WAL database")
    parser.add_argument("--manifest-dir", help="Path to atomic JSON manifest output directory")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run full publish -> withdraw -> search -> revert demo scenario")
    sub.add_parser("degraded", help="Run degraded/misprint edge-case scenario (zero vector, stale lock, overlap, Unicode)")

    p_pub = sub.add_parser("publish", help="Publish a MARC delta JSON file as a new catalog epoch")
    p_pub.add_argument("--batch-file", required=True, help="Path to MARC delta batch JSON")
    p_pub.add_argument("--epoch-id", help="Optional explicit epoch ID")
    p_pub.add_argument("--as-of", default="2026-03-15T10:00:00Z")

    p_wd = sub.add_parser("withdraw", help="Commit a withdrawal fence order from JSON file or inline flags")
    p_wd.add_argument("--order-file", help="Path to JSON file containing a withdrawal order")
    p_wd.add_argument("--order-id")
    p_wd.add_argument("--isbn13")
    p_wd.add_argument("--reason-code", default="MISPRINT_RECALL")
    p_wd.add_argument("--effective-from", default="2026-03-01T00:00:00Z")
    p_wd.add_argument("--effective-until")
    p_wd.add_argument("--expected-version", type=int, default=0)
    p_wd.add_argument("--operator", default="cli-operator")
    p_wd.add_argument("--as-of", default="2026-03-15T10:00:00Z")

    p_rev = sub.add_parser("revert", help="Atomically revert active catalog pointer to an earlier epoch and issue the rollback manifest")
    p_rev.add_argument("--target-epoch", required=True)
    p_rev.add_argument("--reason", default="MISPRINT_ROLLBACK")
    p_rev.add_argument("--as-of", default="2026-03-15T10:00:00Z")
    p_rev.add_argument(
        "--outside-policy",
        "--policy",
        dest="outside_policy",
        choices=["retain_guard", "archive_orders", "adjudicate_by_reason"],
        help="Ruling for withdrawal orders whose ISBN is absent from the restored catalog (default from policy config: retain_guard)",
    )
    p_rev.add_argument(
        "--acknowledge-archive",
        action="store_true",
        help="Acknowledge recurrence risk required when --outside-policy archive_orders is used",
    )
    p_rev.add_argument("--operator", default="cli-operator")

    p_rec = sub.add_parser("reconcile", help="Recompute the current-catalog reconciliation and export a uniquely archived manifest")
    p_rec.add_argument("--as-of", default="2026-03-15T10:00:00Z")
    p_rec.add_argument("--event-type", default="MANUAL_RECONCILE")

    p_guards = sub.add_parser("guards", help="List rollback retention guards for outside-catalog withdrawal orders")
    p_guards.add_argument("--isbn13")
    p_guards.add_argument("--status", choices=["ACTIVE_GUARD", "ARCHIVED", "RELEASED"])

    p_grel = sub.add_parser("guard-release", help="Deliberately release a retained guard via optimistic-lock revoke")
    p_grel.add_argument("--order-id", required=True)
    p_grel.add_argument("--expected-version", type=int, required=True)
    p_grel.add_argument("--operator", default="cli-operator")

    p_srch = sub.add_parser("search", help="Run hybrid BM25 + quantized subject-vector RRF search")
    p_srch.add_argument("--query", required=True)
    p_srch.add_argument("--vector", help="Comma-separated float subject vector")
    p_srch.add_argument("--top-k", type=int, default=5)
    p_srch.add_argument("--as-of", default="2026-03-15T10:00:00Z")

    args = parser.parse_args(argv)
    if args.db_path or args.manifest_dir:
        base_db = Path(args.db_path) if args.db_path else Path("./data/book_isbn_index.sqlite3")
        base_mf = Path(args.manifest_dir) if args.manifest_dir else base_db.parent / "manifests"
        runtime = BookCatalogRuntime(db_path=base_db, manifest_dir=base_mf)
    else:
        runtime = build_runtime_from_env(ephemeral=args.command in {"demo", "degraded"})

    try:
        if args.command == "demo":
            result = runtime.run_demo_scenario()
        elif args.command == "degraded":
            result = runtime.run_degraded_scenario()
        elif args.command == "publish":
            payload = json.loads(Path(args.batch_file).read_text(encoding="utf-8"))
            result = runtime.publish_batch(payload, epoch_id=args.epoch_id, as_of=args.as_of)
        elif args.command == "withdraw":
            if args.order_file:
                order_payload = json.loads(Path(args.order_file).read_text(encoding="utf-8"))
            else:
                order_payload = {
                    "order_id": args.order_id or "WDF-CLI-001",
                    "isbn13": args.isbn13 or "",
                    "reason_code": args.reason_code,
                    "effective_from": args.effective_from,
                    "effective_until": args.effective_until,
                    "expected_version": args.expected_version,
                    "operator": args.operator,
                }
            result = runtime.apply_withdrawal(order_payload, as_of=args.as_of)
        elif args.command == "revert":
            result = runtime.revert_epoch(
                args.target_epoch,
                reason=args.reason,
                as_of=args.as_of,
                outside_order_policy=args.outside_policy,
                archive_acknowledged=bool(args.acknowledge_archive),
                operator=args.operator,
            )
        elif args.command == "reconcile":
            result = runtime.reconcile_current_catalog(as_of=args.as_of, event_type=args.event_type)
        elif args.command == "guards":
            result = runtime.list_guards(isbn13=args.isbn13, guard_status=args.status)
        elif args.command == "guard-release":
            result = runtime.release_guard(
                order_id=args.order_id,
                expected_version=args.expected_version,
                operator=args.operator,
            )
        elif args.command == "search":
            vec = [float(x.strip()) for x in args.vector.split(",") if x.strip()] if args.vector else []
            result = runtime.search_catalog(
                query_text=args.query,
                subject_vector=vec,
                top_k=args.top_k,
                as_of=args.as_of,
            )
        else:
            result = {"error": f"Unknown command {args.command}"}
    except ValueError as exc:
        print(json.dumps({"error": str(exc), "status_code": "GOVERNANCE_VALIDATION_FAILED"}, ensure_ascii=False, indent=2))
        return 2

    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
