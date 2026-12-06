"""Data contracts for misprint/copyright withdrawal fences, half-open windows, and optimistic locks."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping


# Disposition decisions issued by the rollback governance adjudicator.
DECISION_KEEP_ACTIVE = "KEEP_ACTIVE"
DECISION_RETAIN_AS_GUARD = "RETAIN_AS_GUARD"
DECISION_ARCHIVE_ORDER = "ARCHIVE_ORDER"

# Governance policies for withdrawal orders whose ISBN is absent from the restored epoch.
POLICY_RETAIN_GUARD = "retain_guard"
POLICY_ARCHIVE_ORDERS = "archive_orders"
POLICY_ADJUDICATE_BY_REASON = "adjudicate_by_reason"

WINDOW_STATE_ACTIVE = "WINDOW_ACTIVE"
WINDOW_STATE_FUTURE = "WINDOW_FUTURE"
WINDOW_STATE_EXPIRED = "WINDOW_EXPIRED"

GUARD_STATUS_ACTIVE = "ACTIVE_GUARD"
GUARD_STATUS_ARCHIVED = "ARCHIVED"
GUARD_STATUS_RELEASED = "RELEASED"


def normalize_policy_action(value: Any) -> str:
    """Map common caller spellings of the rollback ruling onto canonical policy names."""
    if value is None:
        return POLICY_RETAIN_GUARD
    token = str(value).strip().lower().replace("-", "_")
    aliases = {
        "retain_guard": POLICY_RETAIN_GUARD,
        "retain": POLICY_RETAIN_GUARD,
        "keep": POLICY_RETAIN_GUARD,
        "guard": POLICY_RETAIN_GUARD,
        "keep_as_guard": POLICY_RETAIN_GUARD,
        "archive_orders": POLICY_ARCHIVE_ORDERS,
        "archive_order": POLICY_ARCHIVE_ORDERS,
        "archive": POLICY_ARCHIVE_ORDERS,
        "remove": POLICY_ARCHIVE_ORDERS,
        "cleanup": POLICY_ARCHIVE_ORDERS,
        "purge": POLICY_ARCHIVE_ORDERS,
        "delete": POLICY_ARCHIVE_ORDERS,
        "retain_as_guard": POLICY_RETAIN_GUARD,
        "keep_active": POLICY_RETAIN_GUARD,
        "adjudicate_by_reason": POLICY_ADJUDICATE_BY_REASON,
        "adjudicate": POLICY_ADJUDICATE_BY_REASON,
        "by_reason": POLICY_ADJUDICATE_BY_REASON,
        "reason": POLICY_ADJUDICATE_BY_REASON,
    }
    return aliases.get(token, POLICY_RETAIN_GUARD)


@dataclass(frozen=True)
class RollbackGovernancePolicy:
    """System ruling policy for outside-restored-catalog withdrawal orders during a rollback.

    ``retain_guard`` (default) keeps every such order active and registers it in the
    deduplicated guard registry so a future re-catalog of the same wrong ISBN stays
    blocked. ``archive_orders`` removes the orders together with the rollback and is
    only allowed when the caller explicitly acknowledges the recurrence risk.
    ``adjudicate_by_reason`` applies ``reason_action_overrides`` and the misprint
    safety floor: any reason carrying a ``misprint_reason_prefixes`` prefix is always
    retained as a guard.
    """

    outside_catalog_action: str = POLICY_RETAIN_GUARD
    misprint_reason_prefixes: tuple[str, ...] = ("MISPRINT",)
    reason_action_overrides: dict[str, str] = field(default_factory=dict)
    guard_review_days: int | None = None
    archive_requires_acknowledgement: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "outside_catalog_action": self.outside_catalog_action,
            "misprint_reason_prefixes": list(self.misprint_reason_prefixes),
            "reason_action_overrides": dict(sorted(self.reason_action_overrides.items())),
            "guard_review_days": self.guard_review_days,
            "archive_requires_acknowledgement": self.archive_requires_acknowledgement,
        }

    @classmethod
    def from_mapping(cls, data: Mapping[str, Any] | None) -> "RollbackGovernancePolicy":
        data = dict(data or {})
        prefixes = data.get("misprint_reason_prefixes") or ("MISPRINT",)
        overrides = data.get("reason_action_overrides") or {}
        review_days = data.get("guard_review_days")
        return cls(
            outside_catalog_action=normalize_policy_action(
                data.get("outside_catalog_action") or POLICY_RETAIN_GUARD
            ),
            misprint_reason_prefixes=tuple(str(p) for p in prefixes),
            reason_action_overrides={
                str(k): normalize_policy_action(v) for k, v in dict(overrides).items()
            },
            guard_review_days=int(review_days) if review_days is not None else None,
            archive_requires_acknowledgement=bool(data.get("archive_requires_acknowledgement", True)),
        )

    def validate_request(self, archive_acknowledged: bool) -> None:
        """Raise ValueError when an archive ruling lacks the required risk acknowledgement."""
        if (
            self.outside_catalog_action == POLICY_ARCHIVE_ORDERS
            and self.archive_requires_acknowledgement
            and not archive_acknowledged
        ):
            raise ValueError(
                "ARCHIVE_POLICY_REQUIRES_ACKNOWLEDGEMENT: policy archive_orders removes "
                "outside-catalog withdrawal orders and may allow the same wrong edition to "
                "be re-listed; pass archive_acknowledged=true to confirm the risk, or use the "
                "default retain_guard policy."
            )


@dataclass(frozen=True)
class OrderDisposition:
    """Adjudicated handling of one withdrawal order relative to the restored catalog."""

    order_id: str
    isbn13: str
    reason_code: str
    effective_from: str
    effective_until: str | None
    fence_status: str
    window_state: str
    in_restored_catalog: bool
    decision: str
    decision_code: str
    rationale: str
    apply_status: str = "PLANNED"
    apply_message: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "isbn13": self.isbn13,
            "reason_code": self.reason_code,
            "effective_from": self.effective_from,
            "effective_until": self.effective_until,
            "fence_status": self.fence_status,
            "window_state": self.window_state,
            "in_restored_catalog": self.in_restored_catalog,
            "decision": self.decision,
            "decision_code": self.decision_code,
            "rationale": self.rationale,
            "apply_status": self.apply_status,
            "apply_message": self.apply_message,
        }


@dataclass(frozen=True)
class WithdrawalGuardRecord:
    """Deduplicated guard registry row tracking a retained/archived outside-catalog order."""

    guard_id: int
    order_id: str
    isbn13: str
    reason_code: str
    effective_from: str
    effective_until: str | None
    window_state: str
    in_restored_catalog: bool
    decision: str
    guard_status: str
    rollback_id: str
    first_rollback_id: str
    rollback_count: int
    review_due_at: str | None
    notes: str
    created_at: str
    updated_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "guard_id": self.guard_id,
            "order_id": self.order_id,
            "isbn13": self.isbn13,
            "reason_code": self.reason_code,
            "effective_from": self.effective_from,
            "effective_until": self.effective_until,
            "window_state": self.window_state,
            "in_restored_catalog": self.in_restored_catalog,
            "decision": self.decision,
            "guard_status": self.guard_status,
            "rollback_id": self.rollback_id,
            "first_rollback_id": self.first_rollback_id,
            "rollback_count": self.rollback_count,
            "review_due_at": self.review_due_at,
            "notes": self.notes,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class WithdrawalFenceOrder:
    """Incoming request to fence an ISBN-13 over a half-open UTC window [effective_from, effective_until)."""

    order_id: str
    isbn13: str
    reason_code: str
    effective_from: str
    effective_until: str | None
    expected_version: int
    operator: str
    notes: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "isbn13": self.isbn13,
            "reason_code": self.reason_code,
            "effective_from": self.effective_from,
            "effective_until": self.effective_until,
            "expected_version": self.expected_version,
            "operator": self.operator,
            "notes": self.notes,
        }


@dataclass(frozen=True)
class WithdrawalFenceRecord:
    """Persisted withdrawal fence entry stored in SQLite WAL."""

    fence_seq: int
    order_id: str
    isbn13: str
    reason_code: str
    effective_from: str
    effective_until: str | None
    status: str
    fence_version: int
    watermark_seq: int
    operator: str
    notes: str
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "fence_seq": self.fence_seq,
            "order_id": self.order_id,
            "isbn13": self.isbn13,
            "reason_code": self.reason_code,
            "effective_from": self.effective_from,
            "effective_until": self.effective_until,
            "status": self.status,
            "fence_version": self.fence_version,
            "watermark_seq": self.watermark_seq,
            "operator": self.operator,
            "notes": self.notes,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class FenceOverlapConflict:
    """Diagnostic descriptor emitted when two active withdrawal windows overlap."""

    existing_order_id: str
    existing_from: str
    existing_until: str | None
    candidate_from: str
    candidate_until: str | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "existing_order_id": self.existing_order_id,
            "existing_from": self.existing_from,
            "existing_until": self.existing_until,
            "candidate_from": self.candidate_from,
            "candidate_until": self.candidate_until,
        }


@dataclass(frozen=True)
class FenceCommitDecision:
    """Outcome of attempting to commit or revoke a withdrawal fence order."""

    accepted: bool
    status_code: str
    order_id: str
    isbn13: str
    current_version: int
    watermark_seq: int
    message: str
    record: WithdrawalFenceRecord | None = None
    conflicts: tuple[FenceOverlapConflict, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "accepted": self.accepted,
            "status_code": self.status_code,
            "order_id": self.order_id,
            "isbn13": self.isbn13,
            "current_version": self.current_version,
            "watermark_seq": self.watermark_seq,
            "message": self.message,
            "record": self.record.to_dict() if self.record is not None else None,
            "conflicts": [c.to_dict() for c in self.conflicts],
        }


@dataclass(frozen=True)
class WithdrawalWatermarkState:
    """Global monotonic withdrawal watermark and active fence counts."""

    watermark_seq: int
    active_fence_count: int
    distinct_fenced_isbns: int
    journal_mode: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "watermark_seq": self.watermark_seq,
            "active_fence_count": self.active_fence_count,
            "distinct_fenced_isbns": self.distinct_fenced_isbns,
            "journal_mode": self.journal_mode,
        }
