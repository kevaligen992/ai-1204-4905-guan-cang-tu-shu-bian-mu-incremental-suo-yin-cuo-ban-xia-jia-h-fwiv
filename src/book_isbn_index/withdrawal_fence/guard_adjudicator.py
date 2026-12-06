"""Deterministic adjudication of withdrawal orders when rolling back a wrong-version batch.

When a rollback restores an older catalog generation, some withdrawal orders target
ISBNs that no longer exist in the restored collection (the wrong-version batch that
carried them was rolled away). The system must rule on each such order:

* ``RETAIN_AS_GUARD`` — keep the order active and register it as a deduplicated
  protective guard. A future re-catalog batch carrying the same wrong ISBN stays
  excluded by the live fence, so the错版 cannot silently re-surface. Repeated
  rollbacks reuse the same guard row (``rollback_count`` grows) instead of growing
  the list unbounded.
* ``ARCHIVE_ORDER`` — retire the order together with the rollback. This removes the
  recurrence barrier and therefore requires explicit risk acknowledgement; every
  archived order is still persisted in the guard registry and in the rollback
  manifest for audit.
* ``KEEP_ACTIVE`` — the order targets an ISBN still present in the restored catalog;
  the fence continues to enforce the withdrawal and is counted in
  ``withdrawn_in_catalog``.

The misprint safety floor is non-negotiable: reasons carrying a configured misprint
prefix (default ``MISPRINT``) are always retained as guards even under
``adjudicate_by_reason`` overrides.
"""

from __future__ import annotations

from typing import Iterable, Sequence

from book_isbn_index.core.marc_store_db import normalize_utc_timestamp
from book_isbn_index.withdrawal_fence.contracts import (
    DECISION_ARCHIVE_ORDER,
    DECISION_KEEP_ACTIVE,
    DECISION_RETAIN_AS_GUARD,
    POLICY_ADJUDICATE_BY_REASON,
    POLICY_ARCHIVE_ORDERS,
    POLICY_RETAIN_GUARD,
    WINDOW_STATE_ACTIVE,
    WINDOW_STATE_EXPIRED,
    WINDOW_STATE_FUTURE,
    OrderDisposition,
    RollbackGovernancePolicy,
    WithdrawalFenceRecord,
)


def classify_window_state(
    as_of_iso: str,
    effective_from: str,
    effective_until: str | None,
) -> str:
    """Classify a half-open window relative to the rollback evaluation timestamp."""
    target = normalize_utc_timestamp(as_of_iso)
    start = normalize_utc_timestamp(effective_from)
    end = normalize_utc_timestamp(effective_until) if effective_until is not None else None
    if target < start:
        return WINDOW_STATE_FUTURE
    if end is not None and target >= end:
        return WINDOW_STATE_EXPIRED
    return WINDOW_STATE_ACTIVE


def _is_misprint_reason(reason_code: str, prefixes: Sequence[str]) -> bool:
    upper = str(reason_code or "").upper()
    return any(upper.startswith(str(prefix).upper()) for prefix in prefixes if prefix)


def adjudicate_order(
    record: WithdrawalFenceRecord,
    *,
    in_restored_catalog: bool,
    as_of_iso: str,
    policy: RollbackGovernancePolicy,
) -> OrderDisposition:
    """Issue the deterministic disposition for a single ACTIVE withdrawal order."""
    window_state = classify_window_state(
        as_of_iso=as_of_iso,
        effective_from=record.effective_from,
        effective_until=record.effective_until,
    )
    common = dict(
        order_id=record.order_id,
        isbn13=record.isbn13,
        reason_code=record.reason_code,
        effective_from=record.effective_from,
        effective_until=record.effective_until,
        fence_status=record.status,
        window_state=window_state,
        in_restored_catalog=in_restored_catalog,
    )

    if in_restored_catalog:
        return OrderDisposition(
            **common,
            decision=DECISION_KEEP_ACTIVE,
            decision_code="WITHDRAWAL_STAYS_ENFORCED",
            rationale=(
                f"下架令 {record.order_id} 指向的 {record.isbn13} 仍在恢复后馆藏中，"
                "半开窗口继续生效，计入在馆下架数量并在检索时实时屏蔽。"
            ),
        )

    action = policy.outside_catalog_action
    misprint = _is_misprint_reason(record.reason_code, policy.misprint_reason_prefixes)

    if action == POLICY_RETAIN_GUARD:
        return OrderDisposition(
            **common,
            decision=DECISION_RETAIN_AS_GUARD,
            decision_code="OUTSIDE_ORDER_RETAINED_AS_GUARD",
            rationale=(
                f"下架令 {record.order_id}（{record.reason_code}）对应书目 {record.isbn13} "
                "已不在恢复后馆藏；保留该令作为错版防重现护栏，日后重编同 ISBN 批次时"
                "仍会被栅栏屏蔽，护栏按订单去重登记以控制名单增长。"
            ),
        )

    if action == POLICY_ARCHIVE_ORDERS:
        return OrderDisposition(
            **common,
            decision=DECISION_ARCHIVE_ORDER,
            decision_code="OUTSIDE_ORDER_ARCHIVED_ON_ROLLBACK",
            rationale=(
                f"按裁定策略 archive_orders 将下架令 {record.order_id} 随回滚归档；"
                "该 ISBN 不在恢复后馆藏，清理后同一错版若被重编可能再次上架，"
                "本次处置已在回滚清单与台账中留档。"
            ),
        )

    if action == POLICY_ADJUDICATE_BY_REASON:
        override = policy.reason_action_overrides.get(record.reason_code)
        archive_override = override in {POLICY_ARCHIVE_ORDERS, DECISION_ARCHIVE_ORDER}
        if archive_override and not misprint:
            return OrderDisposition(
                **common,
                decision=DECISION_ARCHIVE_ORDER,
                decision_code="REASON_POLICY_ARCHIVED",
                rationale=(
                    f"原因码 {record.reason_code} 命中策略覆盖表（{override}），裁定下架令 "
                    f"{record.order_id} 随回滚归档；非错版安全下限范围，风险已记录。"
                ),
            )
        if misprint:
            return OrderDisposition(
                **common,
                decision=DECISION_RETAIN_AS_GUARD,
                decision_code="MISPRINT_GUARD_RETAINED",
                rationale=(
                    f"下架令 {record.order_id} 的原因码 {record.reason_code} 属于错版类"
                    "（MISPRINT 前缀安全下限）；即使策略为按原因裁定，也必须保留护栏，"
                    "防止同一错版在日后重编时再次上架。"
                ),
            )
        return OrderDisposition(
            **common,
            decision=DECISION_RETAIN_AS_GUARD,
            decision_code="OUTSIDE_ORDER_RETAINED_AS_GUARD",
            rationale=(
                f"原因码 {record.reason_code} 未配置归档覆盖，系统默认保留下架令 "
                f"{record.order_id} 作为防护护栏；可经护栏释放流程逐单审慎清理。"
            ),
        )

    # Unknown policy value: fail safe by retaining the guard.
    return OrderDisposition(
        **common,
        decision=DECISION_RETAIN_AS_GUARD,
        decision_code="UNKNOWN_POLICY_FAIL_SAFE_RETAIN",
        rationale=(
            f"未知裁定策略 {action!r}，按安全兜底保留下架令 {record.order_id} 作为护栏。"
        ),
    )


def adjudicate_orders(
    records: Iterable[WithdrawalFenceRecord],
    restored_isbns: Iterable[str],
    *,
    as_of_iso: str,
    policy: RollbackGovernancePolicy,
) -> list[OrderDisposition]:
    """Adjudicate every ACTIVE order against the ISBN set of the restored epoch."""
    restored = {str(isbn) for isbn in restored_isbns}
    dispositions: list[OrderDisposition] = []
    for record in sorted(records, key=lambda r: (r.fence_seq, r.order_id)):
        dispositions.append(
            adjudicate_order(
                record,
                in_restored_catalog=record.isbn13 in restored,
                as_of_iso=as_of_iso,
                policy=policy,
            )
        )
    return dispositions


def summarize_dispositions(dispositions: Sequence[OrderDisposition]) -> dict[str, int]:
    """Return the count sheet used by the rollback manifest to prove quantities tie."""
    outside = [d for d in dispositions if not d.in_restored_catalog]
    in_catalog = [d for d in dispositions if d.in_restored_catalog]
    return {
        "total_orders": len(dispositions),
        "in_catalog_orders": len(in_catalog),
        "outside_catalog_orders": len(outside),
        "outside_catalog_distinct_isbns": len({d.isbn13 for d in outside}),
        "retained_guard_orders": sum(1 for d in outside if d.decision == DECISION_RETAIN_AS_GUARD),
        "archived_orders": sum(1 for d in outside if d.decision == DECISION_ARCHIVE_ORDER),
        "kept_active_orders": sum(1 for d in in_catalog if d.decision == DECISION_KEEP_ACTIVE),
    }
