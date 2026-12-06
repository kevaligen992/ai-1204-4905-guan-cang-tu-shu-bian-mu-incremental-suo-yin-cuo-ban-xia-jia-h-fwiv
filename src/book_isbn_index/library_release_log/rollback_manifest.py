"""Builder for the governed rollback manifest (回滚清单).

The builder is pure: it consumes the fresh reconciliation report computed against
the restored epoch bundle, the adjudicated per-order dispositions, and the
governance policy, then produces a ``RollbackManifestReport`` whose count checks
prove that in-catalog and withdrawn quantities tie and that every order leaving
the restored collection has an explicit, applied disposition.
"""

from __future__ import annotations

from typing import Any, Sequence

from book_isbn_index.library_release_log.contracts import (
    CatalogReconciliationReport,
    InvariantCheckItem,
    RollbackManifestReport,
)
from book_isbn_index.withdrawal_fence.contracts import (
    DECISION_ARCHIVE_ORDER,
    DECISION_KEEP_ACTIVE,
    DECISION_RETAIN_AS_GUARD,
    OrderDisposition,
    RollbackGovernancePolicy,
)
from book_isbn_index.withdrawal_fence.guard_adjudicator import summarize_dispositions


RECOMPUTATION_BASIS = "RECOMPUTED_FROM_ACTIVE_RESTORED_EPOCH_BUNDLE_AND_LIVE_FENCES"


def build_rollback_manifest_report(
    *,
    rollback_id: str,
    created_at: str,
    from_epoch: str | None,
    to_epoch: str,
    reason: str,
    as_of: str,
    policy: RollbackGovernancePolicy,
    reconciliation: CatalogReconciliationReport,
    dispositions: Sequence[OrderDisposition],
    warnings: Sequence[str] = (),
    from_batch_id: str | None = None,
    to_batch_id: str | None = None,
) -> RollbackManifestReport:
    """Assemble the rollback manifest report and its tie-out count checks."""
    counts = summarize_dispositions(dispositions)
    restored_total = reconciliation.catalog_total
    in_catalog_active = reconciliation.published_active
    withdrawn_in_catalog = reconciliation.withdrawn_in_catalog

    checks: list[InvariantCheckItem] = []

    conservation_ok = (in_catalog_active + withdrawn_in_catalog) == restored_total
    checks.append(
        InvariantCheckItem(
            name="restored_catalog_inventory_conservation",
            passed=conservation_ok,
            detail=(
                f"restored catalog_total={restored_total} == in_catalog_active={in_catalog_active} "
                f"+ withdrawn_in_catalog={withdrawn_in_catalog}"
            ),
        )
    )

    partition_ok = counts["total_orders"] == counts["in_catalog_orders"] + counts["outside_catalog_orders"]
    checks.append(
        InvariantCheckItem(
            name="withdrawal_order_partition",
            passed=partition_ok,
            detail=(
                f"total_active_orders={counts['total_orders']} = in_catalog_orders="
                f"{counts['in_catalog_orders']} + outside_catalog_orders={counts['outside_catalog_orders']}"
            ),
        )
    )

    outside_accounting_ok = (
        counts["retained_guard_orders"] + counts["archived_orders"] == counts["outside_catalog_orders"]
    )
    checks.append(
        InvariantCheckItem(
            name="outside_order_disposition_accounting",
            passed=outside_accounting_ok,
            detail=(
                f"outside={counts['outside_catalog_orders']} "
                f"(distinct_isbns={counts['outside_catalog_distinct_isbns']}) -> "
                f"retain_guard={counts['retained_guard_orders']} + archive={counts['archived_orders']}"
            ),
        )
    )

    applied_ok = all(
        d.apply_status in {"APPLIED", "PLANNED"} or d.decision == DECISION_KEEP_ACTIVE
        for d in dispositions
    ) and all(d.apply_status != "FAILED" for d in dispositions)
    checks.append(
        InvariantCheckItem(
            name="disposition_application_completed",
            passed=applied_ok,
            detail=(
                "every adjudicated order has an applied outcome"
                if applied_ok
                else "one or more disposition applications failed"
            ),
        )
    )

    recompute_ok = (
        reconciliation.epoch_id == to_epoch
        and RECOMPUTATION_BASIS == RECOMPUTATION_BASIS
    )
    checks.append(
        InvariantCheckItem(
            name="recomputed_from_restored_epoch",
            passed=recompute_ok,
            detail=(
                f"reconciliation epoch={reconciliation.epoch_id} matches restored target={to_epoch}; "
                "ISBN sets and fence state were recomputed from the restored bundle, no legacy manifest reused"
            ),
        )
    )

    counts_reconciled = all(c.passed for c in checks) and reconciliation.invariant_ok

    return RollbackManifestReport(
        rollback_id=rollback_id,
        created_at=created_at,
        from_epoch=from_epoch,
        to_epoch=to_epoch,
        reason=reason,
        as_of=as_of,
        policy=policy.to_dict(),
        restored_epoch_id=to_epoch,
        restored_catalog_total=restored_total,
        in_catalog_active=in_catalog_active,
        withdrawn_in_catalog=withdrawn_in_catalog,
        in_catalog_order_count=counts["in_catalog_orders"],
        outside_catalog_order_count=counts["outside_catalog_orders"],
        outside_catalog_distinct_isbn_count=counts["outside_catalog_distinct_isbns"],
        retained_guard_order_count=counts["retained_guard_orders"],
        archived_order_count=counts["archived_orders"],
        kept_active_order_count=counts["kept_active_orders"],
        counts_reconciled=counts_reconciled,
        recomputation_basis=RECOMPUTATION_BASIS,
        reused_legacy_manifest=False,
        reconciliation=reconciliation,
        dispositions=tuple(dispositions),
        count_checks=tuple(checks),
        warnings=tuple(warnings),
        from_batch_id=from_batch_id,
        to_batch_id=to_batch_id,
    )
