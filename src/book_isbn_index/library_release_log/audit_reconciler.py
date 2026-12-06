"""Cross-module catalog release reconciliation engine backed by SQLite WAL and atomic JSON manifests."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any, Sequence

from book_isbn_index.catalog_epoch_revert.contracts import CatalogEpochRecord
from book_isbn_index.core.marc_store_db import (
    MarcStoreDatabase,
    canonical_json_digest,
    unique_archive_file_name,
    utc_now_iso,
    write_json_archive,
)
from book_isbn_index.isbn_inverted_packer.contracts import InvertedSegment
from book_isbn_index.library_release_log.contracts import (
    CatalogReconciliationReport,
    InvariantCheckItem,
    ManifestArchiveEntry,
    ReleaseLedgerRecord,
    ReleaseManifestSummary,
    RollbackManifestReport,
    RollbackManifestSummary,
)
from book_isbn_index.subject_quant_shard.contracts import SubjectQuantShard
from book_isbn_index.withdrawal_fence.contracts import WithdrawalFenceRecord


def reconcile_catalog_snapshot(
    active_epoch: CatalogEpochRecord,
    inverted_segment: InvertedSegment,
    quant_shard: SubjectQuantShard,
    active_fences: Sequence[WithdrawalFenceRecord],
    as_of: str,
    event_type: str,
    current_watermark: int,
) -> CatalogReconciliationReport:
    """Verify cross-module conservation invariants between inverted segments, INT8 shards, and fences."""
    inv_isbns = set(inverted_segment.documents.keys())
    quant_isbns = set(quant_shard.entries.keys())
    fenced_isbns = {f.isbn13 for f in active_fences}

    withdrawn_in_catalog = sorted(inv_isbns & fenced_isbns)
    withdrawn_outside = sorted(fenced_isbns - inv_isbns)
    searchable_active = sorted(inv_isbns - fenced_isbns)

    checks: list[InvariantCheckItem] = []

    epoch_aligned = (
        active_epoch.epoch_id == inverted_segment.catalog_epoch
        and active_epoch.epoch_id == quant_shard.catalog_epoch
    )
    checks.append(
        InvariantCheckItem(
            name="epoch_alignment",
            passed=epoch_aligned,
            detail=(
                f"active={active_epoch.epoch_id}, "
                f"inverted={inverted_segment.catalog_epoch}, "
                f"quant={quant_shard.catalog_epoch}"
            ),
        )
    )

    isbn_parity = inv_isbns == quant_isbns
    checks.append(
        InvariantCheckItem(
            name="inverted_quant_isbn_parity",
            passed=isbn_parity,
            detail=(
                f"inverted_only={len(inv_isbns - quant_isbns)}, "
                f"quant_only={len(quant_isbns - inv_isbns)}"
            ),
        )
    )

    catalog_total = len(inv_isbns)
    conservation_ok = (len(searchable_active) + len(withdrawn_in_catalog)) == catalog_total
    checks.append(
        InvariantCheckItem(
            name="published_plus_withdrawn_conservation",
            passed=conservation_ok,
            detail=(
                f"searchable={len(searchable_active)} + withdrawn_in_catalog={len(withdrawn_in_catalog)} "
                f"== catalog_total={catalog_total}"
            ),
        )
    )

    watermark_monotonic = current_watermark >= inverted_segment.withdrawal_watermark
    checks.append(
        InvariantCheckItem(
            name="watermark_monotonicity",
            passed=watermark_monotonic,
            detail=(
                f"live_watermark={current_watermark}, "
                f"segment_watermark={inverted_segment.withdrawal_watermark}"
            ),
        )
    )

    all_passed = all(c.passed for c in checks)
    status = "RECONCILED_OK" if all_passed else "INVARIANT_MISMATCH"

    return CatalogReconciliationReport(
        epoch_id=active_epoch.epoch_id,
        event_type=event_type,
        as_of=as_of,
        withdrawal_watermark=current_watermark,
        catalog_total=catalog_total,
        published_active=len(searchable_active),
        withdrawn_in_catalog=len(withdrawn_in_catalog),
        withdrawn_outside_catalog=len(withdrawn_outside),
        inverted_doc_count=inverted_segment.doc_count,
        quant_vector_count=quant_shard.vector_count,
        zero_vector_count=quant_shard.zero_vector_count,
        withdrawn_isbns=tuple(withdrawn_in_catalog),
        active_searchable_isbns=tuple(searchable_active),
        invariant_ok=all_passed,
        reconciliation_status=status,
        checks=tuple(checks),
    )


def _row_to_ledger(row: sqlite3.Row) -> ReleaseLedgerRecord:
    return ReleaseLedgerRecord(
        ledger_id=int(row["ledger_id"]),
        epoch_id=str(row["epoch_id"]),
        event_type=str(row["event_type"]),
        withdrawal_watermark=int(row["withdrawal_watermark"]),
        catalog_total=int(row["catalog_total"]),
        published_active=int(row["published_active"]),
        withdrawn_in_catalog=int(row["withdrawn_in_catalog"]),
        reconciliation_status=str(row["reconciliation_status"]),
        invariant_ok=bool(row["invariant_ok"]),
        manifest_path=str(row["manifest_path"]) if row["manifest_path"] is not None else None,
        recorded_at=str(row["recorded_at"]),
        details=json.loads(str(row["details_json"])),
    )


class ReleaseAuditRepository:
    """Persists reconciliation records to SQLite WAL and exports atomic JSON manifests."""

    def __init__(self, db: MarcStoreDatabase, manifest_dir: Path) -> None:
        self.db = db
        self.manifest_dir = Path(manifest_dir)
        self.manifest_dir.mkdir(parents=True, exist_ok=True)

    def record_reconciliation(
        self,
        report: CatalogReconciliationReport,
        extra_metadata: dict[str, Any] | None = None,
        export_manifest: bool = True,
    ) -> ReleaseManifestSummary:
        now_iso = utc_now_iso()
        details: dict[str, Any] = {
            "report": report.to_dict(),
            "extra": extra_metadata or {},
        }
        manifest_digest = canonical_json_digest(details)
        details["manifest_digest"] = manifest_digest

        manifest_path_str: str | None = None
        if export_manifest:
            # Every export gets a timestamp+nonce unique name so repeated rollbacks
            # or reconciliation exports never overwrite an earlier archive.
            file_name = unique_archive_file_name(
                "release",
                report.epoch_id,
                report.event_type.lower(),
                watermark=report.withdrawal_watermark,
            )
            payload = {
                "schema": "book_isbn_index.release_manifest.v1",
                "recorded_at": now_iso,
                "manifest_digest": manifest_digest,
                "reconciliation": report.to_dict(),
                "extra": extra_metadata or {},
            }
            written = write_json_archive(self.manifest_dir, file_name, payload)
            manifest_path_str = str(written)

        with self.db.transaction() as conn:
            cursor = conn.execute(
                "INSERT INTO release_ledger_entries "
                "(epoch_id, event_type, withdrawal_watermark, catalog_total, published_active, "
                " withdrawn_in_catalog, reconciliation_status, invariant_ok, manifest_path, "
                " details_json, recorded_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    report.epoch_id,
                    report.event_type,
                    report.withdrawal_watermark,
                    report.catalog_total,
                    report.published_active,
                    report.withdrawn_in_catalog,
                    report.reconciliation_status,
                    1 if report.invariant_ok else 0,
                    manifest_path_str,
                    json.dumps(details, ensure_ascii=False, sort_keys=True),
                    now_iso,
                ),
            )
            ledger_id = int(cursor.lastrowid)
            if manifest_path_str is not None:
                conn.execute(
                    "INSERT INTO manifest_archive "
                    "(kind, archive_key, file_name, file_path, digest, epoch_id, event_type, "
                    " ref_id, detail_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        "RELEASE_RECONCILIATION",
                        f"ledger-{ledger_id}",
                        Path(manifest_path_str).name,
                        manifest_path_str,
                        manifest_digest,
                        report.epoch_id,
                        report.event_type,
                        str(ledger_id),
                        json.dumps({"ledger_id": ledger_id}, ensure_ascii=False, sort_keys=True),
                        now_iso,
                    ),
                )
            row = conn.execute(
                "SELECT * FROM release_ledger_entries WHERE ledger_id = ?",
                (ledger_id,),
            ).fetchone()

        ledger_rec = _row_to_ledger(row)
        return ReleaseManifestSummary(
            ledger_record=ledger_rec,
            manifest_path=manifest_path_str or "",
            manifest_digest=manifest_digest,
        )

    def record_rollback_manifest(
        self,
        report: RollbackManifestReport,
    ) -> RollbackManifestSummary:
        """Archive one governed rollback manifest under a unique, never-overwritten file."""
        now_iso = utc_now_iso()
        report_dict = report.to_dict()
        digest_material = {"schema": "book_isbn_index.rollback_manifest.v1", "rollback": report_dict}
        manifest_digest = canonical_json_digest(digest_material)
        file_name = unique_archive_file_name(
            "rollback_manifest",
            f"{report.from_epoch or 'none'}_to_{report.to_epoch}",
            report.reason.lower(),
        )
        payload = {
            "schema": "book_isbn_index.rollback_manifest.v1",
            "rollback_id": report.rollback_id,
            "recorded_at": now_iso,
            "manifest_digest": manifest_digest,
            "rollback": report_dict,
        }
        written = write_json_archive(self.manifest_dir, file_name, payload)
        manifest_path_str = str(written)

        with self.db.transaction() as conn:
            cursor = conn.execute(
                "INSERT INTO manifest_archive "
                "(kind, archive_key, file_name, file_path, digest, epoch_id, event_type, "
                " ref_id, detail_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    "ROLLBACK_MANIFEST",
                    report.rollback_id,
                    Path(manifest_path_str).name,
                    manifest_path_str,
                    manifest_digest,
                    report.to_epoch,
                    f"ROLLBACK_{report.reason}",
                    report.rollback_id,
                    json.dumps(
                        {
                            "from_epoch": report.from_epoch,
                            "to_epoch": report.to_epoch,
                            "counts_reconciled": report.counts_reconciled,
                            "outside_catalog_order_count": report.outside_catalog_order_count,
                            "retained_guard_order_count": report.retained_guard_order_count,
                            "archived_order_count": report.archived_order_count,
                        },
                        ensure_ascii=False,
                        sort_keys=True,
                    ),
                    now_iso,
                ),
            )
            archive_id = int(cursor.lastrowid)

        return RollbackManifestSummary(
            rollback_id=report.rollback_id,
            manifest_path=manifest_path_str,
            manifest_digest=manifest_digest,
            archive_id=archive_id,
            report=report,
        )

    def list_archive_entries(
        self,
        kind: str | None = None,
        limit: int = 50,
    ) -> list[ManifestArchiveEntry]:
        conn = self.db.connect()
        try:
            if kind:
                rows = conn.execute(
                    "SELECT * FROM manifest_archive WHERE kind = ? ORDER BY archive_id DESC LIMIT ?",
                    (kind, max(1, int(limit))),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM manifest_archive ORDER BY archive_id DESC LIMIT ?",
                    (max(1, int(limit)),),
                ).fetchall()
            entries: list[ManifestArchiveEntry] = []
            for row in rows:
                entries.append(
                    ManifestArchiveEntry(
                        archive_id=int(row["archive_id"]),
                        kind=str(row["kind"]),
                        archive_key=str(row["archive_key"]),
                        file_name=str(row["file_name"]),
                        file_path=str(row["file_path"]),
                        digest=str(row["digest"]),
                        epoch_id=str(row["epoch_id"]) if row["epoch_id"] is not None else None,
                        event_type=str(row["event_type"]) if row["event_type"] is not None else None,
                        ref_id=str(row["ref_id"]) if row["ref_id"] is not None else None,
                        created_at=str(row["created_at"]),
                        detail=json.loads(str(row["detail_json"])),
                    )
                )
            return entries
        finally:
            conn.close()

    def list_entries(self, limit: int = 50) -> list[ReleaseLedgerRecord]:
        conn = self.db.connect()
        try:
            rows = conn.execute(
                "SELECT * FROM release_ledger_entries ORDER BY ledger_id DESC LIMIT ?",
                (max(1, int(limit)),),
            ).fetchall()
            return [_row_to_ledger(r) for r in rows]
        finally:
            conn.close()

    def verify_manifest_file(self, manifest_path: str | Path) -> dict[str, Any]:
        target = Path(manifest_path)
        if not target.is_file():
            return {"valid": False, "reason": "MANIFEST_NOT_FOUND", "path": str(target)}
        payload = json.loads(target.read_text(encoding="utf-8"))
        stored_digest = str(payload.get("manifest_digest") or "")
        schema = str(payload.get("schema") or "")
        if schema == "book_isbn_index.rollback_manifest.v1":
            recomputed = canonical_json_digest(
                {"schema": schema, "rollback": payload.get("rollback")}
            )
            kind = "ROLLBACK_MANIFEST"
        else:
            recomputed = canonical_json_digest(
                {
                    "report": payload.get("reconciliation"),
                    "extra": payload.get("extra", {}),
                }
            )
            kind = "RELEASE_RECONCILIATION"
        return {
            "valid": stored_digest == recomputed,
            "kind": kind,
            "schema": schema,
            "path": str(target),
            "stored_digest": stored_digest,
            "recomputed_digest": recomputed,
        }
