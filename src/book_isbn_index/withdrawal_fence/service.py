"""Public service facade for misprint/copyright withdrawal fences persisted in SQLite WAL."""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from book_isbn_index.core.marc_store_db import MarcStoreDatabase
from book_isbn_index.withdrawal_fence.contracts import (
    FenceCommitDecision,
    OrderDisposition,
    RollbackGovernancePolicy,
    WithdrawalFenceOrder,
    WithdrawalFenceRecord,
    WithdrawalGuardRecord,
    WithdrawalWatermarkState,
)
from book_isbn_index.withdrawal_fence.fence_engine import WithdrawalFenceEngine
from book_isbn_index.withdrawal_fence.guard_adjudicator import (
    adjudicate_orders,
    summarize_dispositions,
)


class WithdrawalFenceService:
    """Coordinates SQLite WAL withdrawal fences, overlap validation, and watermark propagation."""

    def __init__(self, db: MarcStoreDatabase) -> None:
        self._engine = WithdrawalFenceEngine(db)

    def watermark_state(self) -> WithdrawalWatermarkState:
        return self._engine.current_watermark()

    def current_watermark_seq(self) -> int:
        return self._engine.current_watermark().watermark_seq

    def current_isbn_version(self, isbn13: str) -> int:
        return self._engine.get_isbn_version(isbn13)

    def submit_order(self, order: WithdrawalFenceOrder) -> FenceCommitDecision:
        return self._engine.submit_order(order)

    def submit_order_dict(self, payload: Mapping[str, Any]) -> FenceCommitDecision:
        order = WithdrawalFenceOrder(
            order_id=str(payload["order_id"]),
            isbn13=str(payload["isbn13"]),
            reason_code=str(payload.get("reason_code") or "MISPRINT_RECALL"),
            effective_from=str(payload["effective_from"]),
            effective_until=(
                str(payload["effective_until"]) if payload.get("effective_until") is not None else None
            ),
            expected_version=int(payload.get("expected_version", 0)),
            operator=str(payload.get("operator") or "catalog-system"),
            notes=str(payload.get("notes") or ""),
        )
        return self._engine.submit_order(order)

    def submit_batch(self, orders: Sequence[Mapping[str, Any]]) -> list[FenceCommitDecision]:
        return [self.submit_order_dict(item) for item in orders]

    def revoke_order(self, order_id: str, expected_version: int, operator: str) -> FenceCommitDecision:
        return self._engine.revoke_order(order_id=order_id, expected_version=expected_version, operator=operator)

    def active_withdrawn_isbns(
        self,
        as_of_iso: str,
        max_watermark: int | None = None,
    ) -> set[str]:
        records = self._engine.active_fences_at(as_of_iso=as_of_iso, max_watermark=max_watermark)
        return {rec.isbn13 for rec in records}

    def active_fence_records(
        self,
        as_of_iso: str,
        max_watermark: int | None = None,
    ) -> list[WithdrawalFenceRecord]:
        return self._engine.active_fences_at(as_of_iso=as_of_iso, max_watermark=max_watermark)

    def list_orders(self, isbn13: str | None = None) -> list[WithdrawalFenceRecord]:
        return self._engine.list_all_fences(isbn13=isbn13)

    def summarize_fences(self, as_of_iso: str) -> dict[str, Any]:
        wm = self.watermark_state()
        active = self.active_fence_records(as_of_iso=as_of_iso)
        return {
            "as_of": as_of_iso,
            "watermark": wm.to_dict(),
            "active_at_timestamp_count": len(active),
            "active_withdrawn_isbns": sorted({rec.isbn13 for rec in active}),
            "active_orders": [rec.to_dict() for rec in active],
        }

    # ------------------------------------------------------------------
    # Rollback governance: adjudicate outside-catalog orders and guards
    # ------------------------------------------------------------------

    def active_order_records(self) -> list[WithdrawalFenceRecord]:
        """Return every ACTIVE-status fence order (including future windows)."""
        return [rec for rec in self._engine.list_all_fences() if rec.status == "ACTIVE"]

    def adjudicate_rollback_orders(
        self,
        restored_isbns: Sequence[str] | set[str],
        as_of_iso: str,
        policy: RollbackGovernancePolicy,
        orders: Sequence[WithdrawalFenceRecord] | None = None,
    ) -> list[OrderDisposition]:
        """Rule on every active order against the ISBN set of the restored epoch."""
        source = orders if orders is not None else self.active_order_records()
        return adjudicate_orders(source, restored_isbns, as_of_iso=as_of_iso, policy=policy)

    def disposition_count_sheet(self, dispositions: Sequence[OrderDisposition]) -> dict[str, int]:
        return summarize_dispositions(dispositions)

    def apply_rollback_dispositions(
        self,
        dispositions: Sequence[OrderDisposition],
        rollback_id: str,
        review_days: int | None = None,
        operator: str = "rollback-governance",
    ) -> dict[str, dict[str, Any]]:
        """Persist guard registry rows and apply archive rulings atomically.

        Returns an ``order_id -> application outcome`` map used to finalize the
        per-order entries in the rollback manifest.
        """
        guard_records, archive_decisions = self._engine.record_rollback_dispositions(
            dispositions=dispositions,
            rollback_id=rollback_id,
            review_days=review_days,
            operator=operator,
        )
        archive_by_order = {d.order_id: d for d in archive_decisions}
        guards_by_order = {g.order_id: g for g in guard_records}
        outcomes: dict[str, dict[str, Any]] = {}
        for disp in dispositions:
            if disp.in_restored_catalog:
                outcomes[disp.order_id] = {
                    "apply_status": "APPLIED",
                    "apply_message": "Order remains ACTIVE and continues enforcing the withdrawal in the restored catalog",
                    "guard_status": None,
                }
                continue
            guard = guards_by_order.get(disp.order_id)
            if disp.decision == "ARCHIVE_ORDER":
                decision = archive_by_order.get(disp.order_id)
                ok = decision is not None and decision.accepted
                outcomes[disp.order_id] = {
                    "apply_status": "APPLIED" if ok else "FAILED",
                    "apply_message": decision.message if decision is not None else "Archive ruling was not executed",
                    "guard_status": guard.guard_status if guard is not None else None,
                    "watermark_seq": decision.watermark_seq if decision is not None else None,
                }
            else:
                outcomes[disp.order_id] = {
                    "apply_status": "APPLIED",
                    "apply_message": (
                        f"Guard registry upserted (rollback_count={guard.rollback_count})"
                        if guard is not None
                        else "Guard retained"
                    ),
                    "guard_status": guard.guard_status if guard is not None else "ACTIVE_GUARD",
                    "guard_id": guard.guard_id if guard is not None else None,
                }
        return outcomes

    def list_guards(
        self,
        isbn13: str | None = None,
        guard_status: str | None = None,
    ) -> list[WithdrawalGuardRecord]:
        return self._engine.list_guard_records(isbn13=isbn13, guard_status=guard_status)

    def active_guard_isbns(self) -> set[str]:
        return self._engine.active_guard_isbns()

    def release_guard(
        self,
        order_id: str,
        expected_version: int,
        operator: str,
    ) -> tuple[FenceCommitDecision, WithdrawalGuardRecord | None]:
        """Deliberately retire a retained guard via optimistic-lock revoke."""
        return self._engine.release_guard_record(
            order_id=order_id,
            expected_version=expected_version,
            operator=operator,
        )
