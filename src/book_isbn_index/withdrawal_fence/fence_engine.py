"""SQLite WAL withdrawal fence engine enforcing half-open window overlap and optimistic locking."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta, timezone
from typing import Any, Sequence

from book_isbn_index.core.marc_store_db import (
    MarcStoreDatabase,
    normalize_utc_timestamp,
    utc_now_iso,
)
from book_isbn_index.withdrawal_fence.contracts import (
    DECISION_ARCHIVE_ORDER,
    DECISION_KEEP_ACTIVE,
    DECISION_RETAIN_AS_GUARD,
    GUARD_STATUS_ACTIVE,
    GUARD_STATUS_ARCHIVED,
    FenceCommitDecision,
    FenceOverlapConflict,
    OrderDisposition,
    WithdrawalFenceOrder,
    WithdrawalFenceRecord,
    WithdrawalGuardRecord,
    WithdrawalWatermarkState,
)


def intervals_overlap_half_open(
    start_a: str,
    end_a: str | None,
    start_b: str,
    end_b: str | None,
) -> bool:
    """Return True iff half-open UTC intervals [start_a, end_a) and [start_b, end_b) intersect."""
    a_before_b = end_a is not None and end_a <= start_b
    b_before_a = end_b is not None and end_b <= start_a
    return not (a_before_b or b_before_a)


def is_timestamp_in_half_open_window(
    as_of: str,
    effective_from: str,
    effective_until: str | None,
) -> bool:
    """Return True iff effective_from <= as_of < effective_until (with None treated as +inf)."""
    if as_of < effective_from:
        return False
    if effective_until is not None and as_of >= effective_until:
        return False
    return True


def _row_to_fence_record(row: sqlite3.Row) -> WithdrawalFenceRecord:
    return WithdrawalFenceRecord(
        fence_seq=int(row["fence_seq"]),
        order_id=str(row["order_id"]),
        isbn13=str(row["isbn13"]),
        reason_code=str(row["reason_code"]),
        effective_from=str(row["effective_from"]),
        effective_until=str(row["effective_until"]) if row["effective_until"] is not None else None,
        status=str(row["status"]),
        fence_version=int(row["fence_version"]),
        watermark_seq=int(row["watermark_seq"]),
        operator=str(row["operator"]),
        notes=str(row["notes"]),
        created_at=str(row["created_at"]),
    )


def _row_to_guard_record(row: sqlite3.Row) -> WithdrawalGuardRecord:
    return WithdrawalGuardRecord(
        guard_id=int(row["guard_id"]),
        order_id=str(row["order_id"]),
        isbn13=str(row["isbn13"]),
        reason_code=str(row["reason_code"]),
        effective_from=str(row["effective_from"]),
        effective_until=str(row["effective_until"]) if row["effective_until"] is not None else None,
        window_state=str(row["window_state"]),
        in_restored_catalog=bool(row["in_restored_catalog"]),
        decision=str(row["decision"]),
        guard_status=str(row["guard_status"]),
        rollback_id=str(row["rollback_id"]),
        first_rollback_id=str(row["first_rollback_id"]),
        rollback_count=int(row["rollback_count"]),
        review_due_at=str(row["review_due_at"]) if row["review_due_at"] is not None else None,
        notes=str(row["notes"]),
        created_at=str(row["created_at"]),
        updated_at=str(row["updated_at"]),
    )


class WithdrawalFenceEngine:
    """Transactional withdrawal fence engine backed by SQLite WAL."""

    def __init__(self, db: MarcStoreDatabase) -> None:
        self.db = db

    def current_watermark(self) -> WithdrawalWatermarkState:
        conn = self.db.connect()
        try:
            wm_row = conn.execute(
                "SELECT seq_value FROM watermark_counters WHERE counter_name = 'withdrawal'"
            ).fetchone()
            wm_seq = int(wm_row["seq_value"]) if wm_row else 0
            count_row = conn.execute(
                "SELECT COUNT(*) AS cnt, COUNT(DISTINCT isbn13) AS uniq_cnt "
                "FROM withdrawal_fences WHERE status = 'ACTIVE'"
            ).fetchone()
            active_cnt = int(count_row["cnt"]) if count_row else 0
            distinct_cnt = int(count_row["uniq_cnt"]) if count_row else 0
            jmode = self.db.read_journal_mode()
            return WithdrawalWatermarkState(
                watermark_seq=wm_seq,
                active_fence_count=active_cnt,
                distinct_fenced_isbns=distinct_cnt,
                journal_mode=jmode,
            )
        finally:
            conn.close()

    def get_isbn_version(self, isbn13: str) -> int:
        conn = self.db.connect()
        try:
            row = conn.execute(
                "SELECT current_version FROM isbn_version_locks WHERE isbn13 = ?",
                (isbn13,),
            ).fetchone()
            return int(row["current_version"]) if row else 0
        finally:
            conn.close()

    def submit_order(self, order: WithdrawalFenceOrder) -> FenceCommitDecision:
        """Validate window boundaries, optimistic lock version, and window overlaps."""
        eff_from = normalize_utc_timestamp(order.effective_from)
        eff_until = normalize_utc_timestamp(order.effective_until) if order.effective_until is not None else None
        if eff_until is not None and eff_until <= eff_from:
            return FenceCommitDecision(
                accepted=False,
                status_code="INVALID_WINDOW_RANGE",
                order_id=order.order_id,
                isbn13=order.isbn13,
                current_version=self.get_isbn_version(order.isbn13),
                watermark_seq=self.current_watermark().watermark_seq,
                message=f"Half-open window requires effective_until > effective_from ({eff_from} >= {eff_until})",
            )

        with self.db.transaction() as conn:
            wm_row = conn.execute(
                "SELECT seq_value FROM watermark_counters WHERE counter_name = 'withdrawal'"
            ).fetchone()
            current_wm = int(wm_row["seq_value"]) if wm_row else 0

            existing_order = conn.execute(
                "SELECT * FROM withdrawal_fences WHERE order_id = ?",
                (order.order_id,),
            ).fetchone()
            if existing_order is not None:
                rec = _row_to_fence_record(existing_order)
                return FenceCommitDecision(
                    accepted=False,
                    status_code="DUPLICATE_ORDER_ID",
                    order_id=order.order_id,
                    isbn13=order.isbn13,
                    current_version=rec.fence_version,
                    watermark_seq=current_wm,
                    message=f"Order {order.order_id} was already recorded",
                    record=rec,
                )

            lock_row = conn.execute(
                "SELECT current_version FROM isbn_version_locks WHERE isbn13 = ?",
                (order.isbn13,),
            ).fetchone()
            current_version = int(lock_row["current_version"]) if lock_row else 0

            if order.expected_version != current_version:
                return FenceCommitDecision(
                    accepted=False,
                    status_code="STALE_VERSION_CONFLICT",
                    order_id=order.order_id,
                    isbn13=order.isbn13,
                    current_version=current_version,
                    watermark_seq=current_wm,
                    message=(
                        f"Optimistic lock rejected stale commit for ISBN {order.isbn13}: "
                        f"expected_version={order.expected_version}, current_version={current_version}"
                    ),
                )

            active_rows = conn.execute(
                "SELECT * FROM withdrawal_fences WHERE isbn13 = ? AND status = 'ACTIVE' ORDER BY effective_from",
                (order.isbn13,),
            ).fetchall()
            conflicts: list[FenceOverlapConflict] = []
            for row in active_rows:
                ex_from = str(row["effective_from"])
                ex_until = str(row["effective_until"]) if row["effective_until"] is not None else None
                if intervals_overlap_half_open(ex_from, ex_until, eff_from, eff_until):
                    conflicts.append(
                        FenceOverlapConflict(
                            existing_order_id=str(row["order_id"]),
                            existing_from=ex_from,
                            existing_until=ex_until,
                            candidate_from=eff_from,
                            candidate_until=eff_until,
                        )
                    )
            if conflicts:
                return FenceCommitDecision(
                    accepted=False,
                    status_code="WINDOW_OVERLAP_CONFLICT",
                    order_id=order.order_id,
                    isbn13=order.isbn13,
                    current_version=current_version,
                    watermark_seq=current_wm,
                    message=(
                        f"Effective half-open window [{eff_from}, {eff_until or 'INF'}) "
                        f"overlaps {len(conflicts)} active withdrawal window(s) for ISBN {order.isbn13}"
                    ),
                    conflicts=tuple(conflicts),
                )

            next_version = current_version + 1
            next_wm = current_wm + 1
            now_iso = utc_now_iso()
            conn.execute(
                "UPDATE watermark_counters SET seq_value = ? WHERE counter_name = 'withdrawal'",
                (next_wm,),
            )
            conn.execute(
                "INSERT INTO isbn_version_locks (isbn13, current_version, last_order_id, updated_at) "
                "VALUES (?, ?, ?, ?) "
                "ON CONFLICT(isbn13) DO UPDATE SET "
                "current_version = excluded.current_version, "
                "last_order_id = excluded.last_order_id, "
                "updated_at = excluded.updated_at",
                (order.isbn13, next_version, order.order_id, now_iso),
            )
            cursor = conn.execute(
                "INSERT INTO withdrawal_fences "
                "(order_id, isbn13, reason_code, effective_from, effective_until, status, "
                " fence_version, watermark_seq, operator, notes, created_at) "
                "VALUES (?, ?, ?, ?, ?, 'ACTIVE', ?, ?, ?, ?, ?)",
                (
                    order.order_id,
                    order.isbn13,
                    order.reason_code,
                    eff_from,
                    eff_until,
                    next_version,
                    next_wm,
                    order.operator,
                    order.notes,
                    now_iso,
                ),
            )
            inserted_row = conn.execute(
                "SELECT * FROM withdrawal_fences WHERE fence_seq = ?",
                (cursor.lastrowid,),
            ).fetchone()
            record = _row_to_fence_record(inserted_row)
            return FenceCommitDecision(
                accepted=True,
                status_code="FENCE_COMMITTED",
                order_id=order.order_id,
                isbn13=order.isbn13,
                current_version=next_version,
                watermark_seq=next_wm,
                message=f"Committed withdrawal fence {order.order_id} at watermark {next_wm}",
                record=record,
            )

    def revoke_order(self, order_id: str, expected_version: int, operator: str) -> FenceCommitDecision:
        """Revoke an active withdrawal order under optimistic version protection."""
        with self.db.transaction() as conn:
            wm_row = conn.execute(
                "SELECT seq_value FROM watermark_counters WHERE counter_name = 'withdrawal'"
            ).fetchone()
            current_wm = int(wm_row["seq_value"]) if wm_row else 0
            row = conn.execute(
                "SELECT * FROM withdrawal_fences WHERE order_id = ?",
                (order_id,),
            ).fetchone()
            if row is None:
                return FenceCommitDecision(
                    accepted=False,
                    status_code="ORDER_NOT_FOUND",
                    order_id=order_id,
                    isbn13="",
                    current_version=0,
                    watermark_seq=current_wm,
                    message=f"Withdrawal order {order_id} does not exist",
                )
            isbn13 = str(row["isbn13"])
            lock_row = conn.execute(
                "SELECT current_version FROM isbn_version_locks WHERE isbn13 = ?",
                (isbn13,),
            ).fetchone()
            current_version = int(lock_row["current_version"]) if lock_row else 0
            if expected_version != current_version:
                return FenceCommitDecision(
                    accepted=False,
                    status_code="STALE_VERSION_CONFLICT",
                    order_id=order_id,
                    isbn13=isbn13,
                    current_version=current_version,
                    watermark_seq=current_wm,
                    message=f"Revoke rejected: expected_version={expected_version}, current_version={current_version}",
                )
            next_version = current_version + 1
            next_wm = current_wm + 1
            now_iso = utc_now_iso()
            conn.execute(
                "UPDATE watermark_counters SET seq_value = ? WHERE counter_name = 'withdrawal'",
                (next_wm,),
            )
            conn.execute(
                "UPDATE isbn_version_locks SET current_version = ?, last_order_id = ?, updated_at = ? "
                "WHERE isbn13 = ?",
                (next_version, order_id, now_iso, isbn13),
            )
            conn.execute(
                "UPDATE withdrawal_fences SET status = 'REVOKED', notes = notes || ? WHERE order_id = ?",
                (f" [revoked by {operator} at {now_iso}]", order_id),
            )
            updated_row = conn.execute(
                "SELECT * FROM withdrawal_fences WHERE order_id = ?",
                (order_id,),
            ).fetchone()
            return FenceCommitDecision(
                accepted=True,
                status_code="FENCE_REVOKED",
                order_id=order_id,
                isbn13=isbn13,
                current_version=next_version,
                watermark_seq=next_wm,
                message=f"Revoked withdrawal fence {order_id} at watermark {next_wm}",
                record=_row_to_fence_record(updated_row),
            )

    def active_fences_at(
        self,
        as_of_iso: str,
        max_watermark: int | None = None,
    ) -> list[WithdrawalFenceRecord]:
        """Return all ACTIVE fences whose half-open window covers as_of_iso (optionally capped by watermark)."""
        target_ts = normalize_utc_timestamp(as_of_iso)
        conn = self.db.connect()
        try:
            if max_watermark is None:
                rows = conn.execute(
                    "SELECT * FROM withdrawal_fences WHERE status = 'ACTIVE' ORDER BY fence_seq"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM withdrawal_fences WHERE status = 'ACTIVE' AND watermark_seq <= ? ORDER BY fence_seq",
                    (max_watermark,),
                ).fetchall()
            matched: list[WithdrawalFenceRecord] = []
            for row in rows:
                rec = _row_to_fence_record(row)
                if is_timestamp_in_half_open_window(target_ts, rec.effective_from, rec.effective_until):
                    matched.append(rec)
            return matched
        finally:
            conn.close()

    def list_all_fences(self, isbn13: str | None = None) -> list[WithdrawalFenceRecord]:
        conn = self.db.connect()
        try:
            if isbn13:
                rows = conn.execute(
                    "SELECT * FROM withdrawal_fences WHERE isbn13 = ? ORDER BY fence_seq",
                    (isbn13,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM withdrawal_fences ORDER BY fence_seq"
                ).fetchall()
            return [_row_to_fence_record(row) for row in rows]
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Rollback governance guard registry
    # ------------------------------------------------------------------

    def get_guard_record(self, order_id: str) -> WithdrawalGuardRecord | None:
        conn = self.db.connect()
        try:
            row = conn.execute(
                "SELECT * FROM withdrawal_guards WHERE order_id = ?",
                (order_id,),
            ).fetchone()
            return _row_to_guard_record(row) if row is not None else None
        finally:
            conn.close()

    def list_guard_records(
        self,
        isbn13: str | None = None,
        guard_status: str | None = None,
    ) -> list[WithdrawalGuardRecord]:
        clauses: list[str] = []
        params: list[Any] = []
        if isbn13:
            clauses.append("isbn13 = ?")
            params.append(isbn13)
        if guard_status:
            clauses.append("guard_status = ?")
            params.append(guard_status)
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        conn = self.db.connect()
        try:
            rows = conn.execute(
                f"SELECT * FROM withdrawal_guards{where} ORDER BY guard_id",
                tuple(params),
            ).fetchall()
            return [_row_to_guard_record(row) for row in rows]
        finally:
            conn.close()

    def active_guard_isbns(self) -> set[str]:
        conn = self.db.connect()
        try:
            rows = conn.execute(
                "SELECT DISTINCT isbn13 FROM withdrawal_guards WHERE guard_status = ?",
                (GUARD_STATUS_ACTIVE,),
            ).fetchall()
            return {str(row["isbn13"]) for row in rows}
        finally:
            conn.close()

    def _archive_fence_in_tx(
        self,
        conn: sqlite3.Connection,
        disposition: OrderDisposition,
        rollback_id: str,
        now_iso: str,
    ) -> FenceCommitDecision:
        """Revoke an outside-catalog order inside the rollback transaction using its current lock version."""
        wm_row = conn.execute(
            "SELECT seq_value FROM watermark_counters WHERE counter_name = 'withdrawal'"
        ).fetchone()
        current_wm = int(wm_row["seq_value"]) if wm_row else 0
        row = conn.execute(
            "SELECT * FROM withdrawal_fences WHERE order_id = ?",
            (disposition.order_id,),
        ).fetchone()
        if row is None:
            return FenceCommitDecision(
                accepted=False,
                status_code="ORDER_NOT_FOUND",
                order_id=disposition.order_id,
                isbn13=disposition.isbn13,
                current_version=0,
                watermark_seq=current_wm,
                message=f"Cannot archive missing order {disposition.order_id}",
            )
        isbn13 = str(row["isbn13"])
        lock_row = conn.execute(
            "SELECT current_version FROM isbn_version_locks WHERE isbn13 = ?",
            (isbn13,),
        ).fetchone()
        current_version = int(lock_row["current_version"]) if lock_row else 0
        next_version = current_version + 1
        next_wm = current_wm + 1
        conn.execute(
            "UPDATE watermark_counters SET seq_value = ? WHERE counter_name = 'withdrawal'",
            (next_wm,),
        )
        conn.execute(
            "UPDATE isbn_version_locks SET current_version = ?, last_order_id = ?, updated_at = ? "
            "WHERE isbn13 = ?",
            (next_version, disposition.order_id, now_iso, isbn13),
        )
        conn.execute(
            "UPDATE withdrawal_fences SET status = 'REVOKED', notes = notes || ? WHERE order_id = ?",
            (f" [archived by rollback {rollback_id} at {now_iso}]", disposition.order_id),
        )
        updated = conn.execute(
            "SELECT * FROM withdrawal_fences WHERE order_id = ?",
            (disposition.order_id,),
        ).fetchone()
        return FenceCommitDecision(
            accepted=True,
            status_code="OUTSIDE_ORDER_ARCHIVED",
            order_id=disposition.order_id,
            isbn13=isbn13,
            current_version=next_version,
            watermark_seq=next_wm,
            message=f"Archived withdrawal order {disposition.order_id} with rollback {rollback_id} at watermark {next_wm}",
            record=_row_to_fence_record(updated),
        )

    def record_rollback_dispositions(
        self,
        dispositions: Sequence[OrderDisposition],
        rollback_id: str,
        review_days: int | None = None,
        operator: str = "rollback-governance",
    ) -> tuple[list[WithdrawalGuardRecord], list[FenceCommitDecision]]:
        """Atomically register adjudication outcomes and apply archive rulings.

        Retained outside orders are upserted into the deduplicated guard registry
        (repeated rollbacks increment ``rollback_count`` instead of duplicating the
        order). Archive rulings revoke the underlying fence and mark the registry
        row ``ARCHIVED``. In-catalog ``KEEP_ACTIVE`` orders are not registered.
        """
        del operator  # operator is captured in rollback/audit notes via rollback_id
        now_iso = utc_now_iso()
        review_due_at: str | None = None
        if review_days is not None and int(review_days) > 0:
            review_due_at = (
                datetime.now(timezone.utc) + timedelta(days=int(review_days))
            ).strftime("%Y-%m-%dT%H:%M:%SZ")

        guard_records: list[WithdrawalGuardRecord] = []
        archive_decisions: list[FenceCommitDecision] = []
        with self.db.transaction() as conn:
            for disp in dispositions:
                if disp.in_restored_catalog or disp.decision == DECISION_KEEP_ACTIVE:
                    continue
                is_archive = disp.decision == DECISION_ARCHIVE_ORDER
                archive_decision: FenceCommitDecision | None = None
                if is_archive:
                    archive_decision = self._archive_fence_in_tx(conn, disp, rollback_id, now_iso)
                    archive_decisions.append(archive_decision)
                    if not archive_decision.accepted:
                        # Let the outer transaction roll back so no half-applied ruling persists.
                        raise RuntimeError(archive_decision.message)
                    guard_status = GUARD_STATUS_ARCHIVED
                else:
                    guard_status = GUARD_STATUS_ACTIVE

                row = conn.execute(
                    "SELECT guard_id FROM withdrawal_guards WHERE order_id = ?",
                    (disp.order_id,),
                ).fetchone()
                if row is None:
                    conn.execute(
                        "INSERT INTO withdrawal_guards "
                        "(order_id, isbn13, reason_code, effective_from, effective_until, "
                        " window_state, in_restored_catalog, decision, guard_status, rollback_id, "
                        " first_rollback_id, rollback_count, review_due_at, notes, created_at, updated_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, '', ?, ?)",
                        (
                            disp.order_id,
                            disp.isbn13,
                            disp.reason_code,
                            normalize_utc_timestamp(disp.effective_from),
                            normalize_utc_timestamp(disp.effective_until) if disp.effective_until else None,
                            disp.window_state,
                            0,
                            disp.decision,
                            guard_status,
                            rollback_id,
                            rollback_id,
                            review_due_at if not is_archive else None,
                            now_iso,
                            now_iso,
                        ),
                    )
                else:
                    conn.execute(
                        "UPDATE withdrawal_guards SET isbn13 = ?, reason_code = ?, effective_from = ?, "
                        " effective_until = ?, window_state = ?, in_restored_catalog = 0, decision = ?, "
                        " guard_status = ?, rollback_id = ?, rollback_count = rollback_count + 1, "
                        " review_due_at = ?, updated_at = ? WHERE order_id = ?",
                        (
                            disp.isbn13,
                            disp.reason_code,
                            normalize_utc_timestamp(disp.effective_from),
                            normalize_utc_timestamp(disp.effective_until) if disp.effective_until else None,
                            disp.window_state,
                            disp.decision,
                            guard_status,
                            rollback_id,
                            review_due_at if not is_archive else None,
                            now_iso,
                            disp.order_id,
                        ),
                    )
                saved = conn.execute(
                    "SELECT * FROM withdrawal_guards WHERE order_id = ?",
                    (disp.order_id,),
                ).fetchone()
                guard_records.append(_row_to_guard_record(saved))

        return guard_records, archive_decisions

    def release_guard_record(
        self,
        order_id: str,
        expected_version: int,
        operator: str,
    ) -> tuple[FenceCommitDecision, WithdrawalGuardRecord | None]:
        """Release an active guard through the standard optimistic-lock revoke path."""
        guard = self.get_guard_record(order_id)
        if guard is None:
            return FenceCommitDecision(
                accepted=False,
                status_code="GUARD_NOT_FOUND",
                order_id=order_id,
                isbn13="",
                current_version=0,
                watermark_seq=self.current_watermark().watermark_seq,
                message=f"No rollback guard registered for order {order_id}",
            ), None
        if guard.guard_status != GUARD_STATUS_ACTIVE:
            return FenceCommitDecision(
                accepted=False,
                status_code="GUARD_NOT_ACTIVE",
                order_id=order_id,
                isbn13=guard.isbn13,
                current_version=self.get_isbn_version(guard.isbn13),
                watermark_seq=self.current_watermark().watermark_seq,
                message=f"Guard {order_id} is already {guard.guard_status}; release is idempotent via audit history",
                record=None,
            ), guard
        decision = self.revoke_order(order_id=order_id, expected_version=expected_version, operator=operator)
        if decision.accepted:
            now_iso = utc_now_iso()
            with self.db.transaction() as conn:
                conn.execute(
                    "UPDATE withdrawal_guards SET guard_status = ?, notes = notes || ?, updated_at = ? "
                    "WHERE order_id = ?",
                    (
                        "RELEASED",
                        f" [released by {operator} at {now_iso} via optimistic lock]",
                        now_iso,
                        order_id,
                    ),
                )
            guard = self.get_guard_record(order_id)
        return decision, guard
