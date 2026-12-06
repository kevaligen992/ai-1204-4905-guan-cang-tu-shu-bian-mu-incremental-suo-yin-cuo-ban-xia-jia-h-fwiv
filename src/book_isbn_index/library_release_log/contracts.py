"""Data contracts for cross-module catalog release reconciliation and atomic JSON manifests."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from book_isbn_index.withdrawal_fence.contracts import OrderDisposition


@dataclass(frozen=True)
class InvariantCheckItem:
    """Single reconciliation invariant verification outcome."""

    name: str
    passed: bool
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "passed": self.passed,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class CatalogReconciliationReport:
    """Cross-module balance sheet reconciling catalog documents, subject shards, and withdrawal fences."""

    epoch_id: str
    event_type: str
    as_of: str
    withdrawal_watermark: int
    catalog_total: int
    published_active: int
    withdrawn_in_catalog: int
    withdrawn_outside_catalog: int
    inverted_doc_count: int
    quant_vector_count: int
    zero_vector_count: int
    withdrawn_isbns: tuple[str, ...]
    active_searchable_isbns: tuple[str, ...]
    invariant_ok: bool
    reconciliation_status: str
    checks: tuple[InvariantCheckItem, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "epoch_id": self.epoch_id,
            "event_type": self.event_type,
            "as_of": self.as_of,
            "withdrawal_watermark": self.withdrawal_watermark,
            "catalog_total": self.catalog_total,
            "published_active": self.published_active,
            "withdrawn_in_catalog": self.withdrawn_in_catalog,
            "withdrawn_outside_catalog": self.withdrawn_outside_catalog,
            "inverted_doc_count": self.inverted_doc_count,
            "quant_vector_count": self.quant_vector_count,
            "zero_vector_count": self.zero_vector_count,
            "withdrawn_isbns": list(self.withdrawn_isbns),
            "active_searchable_isbns": list(self.active_searchable_isbns),
            "invariant_ok": self.invariant_ok,
            "reconciliation_status": self.reconciliation_status,
            "checks": [c.to_dict() for c in self.checks],
        }


@dataclass(frozen=True)
class ReleaseLedgerRecord:
    """Immutable audit entry persisted to SQLite WAL release_ledger_entries."""

    ledger_id: int
    epoch_id: str
    event_type: str
    withdrawal_watermark: int
    catalog_total: int
    published_active: int
    withdrawn_in_catalog: int
    reconciliation_status: str
    invariant_ok: bool
    manifest_path: str | None
    recorded_at: str
    details: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "ledger_id": self.ledger_id,
            "epoch_id": self.epoch_id,
            "event_type": self.event_type,
            "withdrawal_watermark": self.withdrawal_watermark,
            "catalog_total": self.catalog_total,
            "published_active": self.published_active,
            "withdrawn_in_catalog": self.withdrawn_in_catalog,
            "reconciliation_status": self.reconciliation_status,
            "invariant_ok": self.invariant_ok,
            "manifest_path": self.manifest_path,
            "recorded_at": self.recorded_at,
            "details": self.details,
        }


@dataclass(frozen=True)
class ReleaseManifestSummary:
    """Atomic JSON manifest export summary linked to its SQLite WAL ledger record."""

    ledger_record: ReleaseLedgerRecord
    manifest_path: str
    manifest_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "ledger_record": self.ledger_record.to_dict(),
            "manifest_path": self.manifest_path,
            "manifest_digest": self.manifest_digest,
        }


@dataclass(frozen=True)
class RollbackManifestReport:
    """The immutable 回滚清单 for one wrong-version batch rollback.

    It carries the freshly recomputed reconciliation against the *restored* epoch,
    the per-order adjudication/disposition of every withdrawal order (including
    orders whose ISBN has left the restored collection), and explicit count checks
    proving that in-catalog and withdrawn quantities tie out.
    """

    rollback_id: str
    created_at: str
    from_epoch: str | None
    to_epoch: str
    reason: str
    as_of: str
    policy: dict[str, Any]
    restored_epoch_id: str
    restored_catalog_total: int
    in_catalog_active: int
    withdrawn_in_catalog: int
    in_catalog_order_count: int
    outside_catalog_order_count: int
    outside_catalog_distinct_isbn_count: int
    retained_guard_order_count: int
    archived_order_count: int
    kept_active_order_count: int
    counts_reconciled: bool
    recomputation_basis: str
    reused_legacy_manifest: bool
    reconciliation: CatalogReconciliationReport
    dispositions: tuple[OrderDisposition, ...]
    count_checks: tuple[InvariantCheckItem, ...]
    warnings: tuple[str, ...] = ()
    from_batch_id: str | None = None
    to_batch_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "rollback_id": self.rollback_id,
            "created_at": self.created_at,
            "from_epoch": self.from_epoch,
            "to_epoch": self.to_epoch,
            "from_batch_id": self.from_batch_id,
            "to_batch_id": self.to_batch_id,
            "reason": self.reason,
            "as_of": self.as_of,
            "policy": dict(self.policy),
            "restored_epoch_id": self.restored_epoch_id,
            "restored_catalog_total": self.restored_catalog_total,
            "in_catalog_active": self.in_catalog_active,
            "withdrawn_in_catalog": self.withdrawn_in_catalog,
            "in_catalog_order_count": self.in_catalog_order_count,
            "outside_catalog_order_count": self.outside_catalog_order_count,
            "outside_catalog_distinct_isbn_count": self.outside_catalog_distinct_isbn_count,
            "retained_guard_order_count": self.retained_guard_order_count,
            "archived_order_count": self.archived_order_count,
            "kept_active_order_count": self.kept_active_order_count,
            "counts_reconciled": self.counts_reconciled,
            "recomputation_basis": self.recomputation_basis,
            "reused_legacy_manifest": self.reused_legacy_manifest,
            "warnings": list(self.warnings),
            "reconciliation": self.reconciliation.to_dict(),
            "dispositions": [d.to_dict() for d in self.dispositions],
            "count_checks": [c.to_dict() for c in self.count_checks],
        }


@dataclass(frozen=True)
class RollbackManifestSummary:
    """Archived rollback manifest file linked to its archive index row."""

    rollback_id: str
    manifest_path: str
    manifest_digest: str
    archive_id: int | None
    report: RollbackManifestReport

    def to_dict(self) -> dict[str, Any]:
        return {
            "rollback_id": self.rollback_id,
            "manifest_path": self.manifest_path,
            "manifest_digest": self.manifest_digest,
            "archive_id": self.archive_id,
            "report": self.report.to_dict(),
        }


@dataclass(frozen=True)
class ManifestArchiveEntry:
    """One separately archived manifest file (release reconciliation or rollback)."""

    archive_id: int
    kind: str
    archive_key: str
    file_name: str
    file_path: str
    digest: str
    epoch_id: str | None
    event_type: str | None
    ref_id: str | None
    created_at: str
    detail: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "archive_id": self.archive_id,
            "kind": self.kind,
            "archive_key": self.archive_key,
            "file_name": self.file_name,
            "file_path": self.file_path,
            "digest": self.digest,
            "epoch_id": self.epoch_id,
            "event_type": self.event_type,
            "ref_id": self.ref_id,
            "created_at": self.created_at,
            "detail": self.detail,
        }
