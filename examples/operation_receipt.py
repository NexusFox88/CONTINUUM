"""Reconcile one uncertain action against a remote worker's final receipt.

An operation can be readable long before the worker finishes. Even an
empty, successful lookup tells us nothing about whether the effect landed.
See docs/guides/reconciler-plugins.md for the worker and recovery steps.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from uuid import UUID

from continuum.models import Action
from continuum.plugins import Reconciliation


def _valid_id(value: object) -> bool:
    if not isinstance(value, str):
        return False
    try:
        parsed = UUID(value)
    except ValueError:
        return False
    return parsed.int != 0 and str(parsed) == value


@dataclass(frozen=True)
class OperationReceipt:
    """Bind a trusted, read-only lookup to one attempt before dispatch."""

    run_id: str
    action_id: str
    action_type: str
    job_id: str
    generation: str
    read: Callable[[], Mapping[str, object] | None]
    name = "operation_receipt"

    def reconcile(self, action: Action) -> Reconciliation:
        if (action.run_id, action.action_id, action.action_type) != (
            self.run_id,
            self.action_id,
            self.action_type,
        ):
            return Reconciliation()
        if not self.job_id or not action.arguments_hash or not _valid_id(self.generation):
            return Reconciliation(note="Incomplete operation binding")
        try:
            row = self.read()
        except Exception:
            # Keep transport details out of persisted diagnostics. A failed
            # source must still veto settlement by a second reconciler.
            raise RuntimeError("Operation lookup failed") from None
        if not row or row.get("state") != "applied":
            return Reconciliation(note="No confirmed write")
        if (
            row.get("run_id") != self.job_id
            or row.get("operation_id") != self.action_id
            or row.get("generation") != self.generation
            or row.get("intent_ref") != action.arguments_hash
        ):
            return Reconciliation(note="Receipt belongs to another attempt")
        receipt, stop = row.get("receipt_id"), row.get("stop_id")
        if not _valid_id(receipt) or not _valid_id(stop) or receipt == stop:
            return Reconciliation(note="Missing or invalid evidence")
        return Reconciliation(occurred=True, external_id=str(receipt))


def hexagon_receipt(
    *, run_id: str, action_id: str, action_type: str, job_id: str, generation: str
) -> OperationReceipt:
    """Use a trusted dispatch record from the host, never IDs from tool input."""

    def read() -> Mapping[str, object] | None:
        from hexagon import Hexagon

        job = Hexagon.local().tracked(job_id)
        return job.operation(action_id).read()

    return OperationReceipt(run_id, action_id, action_type, job_id, generation, read)
