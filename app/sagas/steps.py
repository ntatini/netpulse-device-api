from dataclasses import dataclass
from typing import Any, Callable
from uuid import NAMESPACE_URL, uuid5

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from app.sagas.models import (
    AlertRuleRecord,
    IdempotencyRecord,
    OnboardingTargetRecord,
    OutboxRecord,
    ProbeSlotRecord,
)


class SagaStepError(Exception):
    """Raised when a forward Saga step cannot complete."""


@dataclass(frozen=True)
class StepOutcome:
    result: dict[str, Any]
    no_op: bool = False


StepHandler = Callable[[Session, dict[str, Any]], StepOutcome | dict[str, Any]]


def provision_probe_slots(sessions: sessionmaker[Session], count: int) -> None:
    if count < 0:
        raise ValueError("Probe slot count cannot be negative")
    with sessions.begin() as session:
        existing = set(session.scalars(select(ProbeSlotRecord.slot_number)).all())
        next_slot = max(existing, default=0) + 1
        while len(existing) < count:
            session.add(ProbeSlotRecord(slot_number=next_slot))
            existing.add(next_slot)
            next_slot += 1


class IdempotentStepExecutor:
    def __init__(self, sessions: sessionmaker[Session]) -> None:
        self._sessions = sessions

    def execute(
        self,
        saga_id: str,
        step_name: str,
        direction: str,
        payload: dict[str, Any],
        handler: StepHandler,
    ) -> dict[str, Any]:
        idempotency_key = f"{saga_id}:{step_name}:{direction}"
        with self._sessions() as session, session.begin():
            previous = session.get(IdempotencyRecord, idempotency_key)
            if previous is not None and previous.status in {
                "SUCCEEDED",
                "NO_OP_COMPENSATED",
            }:
                return previous.result_json or {}

            record = IdempotencyRecord(
                idempotency_key=idempotency_key,
                status="IN_PROGRESS",
            )
            session.add(record)
            session.flush()
            outcome = handler(session, payload)
            if not isinstance(outcome, StepOutcome):
                outcome = StepOutcome(outcome)
            status = "NO_OP_COMPENSATED" if outcome.no_op else "SUCCEEDED"
            record.status = status
            record.result_json = outcome.result
            event_type = {
                ("assign_probe_slot", "FORWARD"): "ProbeSlotAssigned",
                ("assign_probe_slot", "COMPENSATE"): "ProbeSlotReleased",
            }.get((step_name, direction))
            if event_type is None:
                event_type = (
                    "StepCompleted" if direction == "FORWARD" else "StepCompensated"
                )
            session.add(
                OutboxRecord(
                    event_id=str(uuid5(NAMESPACE_URL, idempotency_key)),
                    idempotency_key=idempotency_key,
                    event_type=event_type,
                    aggregate_id=saga_id,
                    payload_json={
                        "saga_id": saga_id,
                        "step_name": step_name,
                        "direction": direction,
                        "status": status,
                        "result": outcome.result,
                    },
                )
            )
            return outcome.result


class TargetOnboardingSteps:
    def __init__(self, sessions: sessionmaker[Session]) -> None:
        self.executor = IdempotentStepExecutor(sessions)

    def register_node(self, session: Session, payload: dict[str, Any]) -> dict[str, Any]:
        target_id = payload["target_id"]
        target = session.get(OnboardingTargetRecord, target_id)
        if target is None:
            session.add(
                OnboardingTargetRecord(
                    target_id=target_id,
                    name=payload["name"],
                    ip_address=payload["ip_address"],
                    status="PROVISIONING",
                )
            )
        else:
            target.status = "PROVISIONING"
        return {"target_id": target_id, "status": "PROVISIONING"}

    def deactivate_node(
        self, session: Session, payload: dict[str, Any]
    ) -> dict[str, Any] | StepOutcome:
        target = session.get(OnboardingTargetRecord, payload["target_id"])
        if target is None:
            return StepOutcome({"target_id": payload["target_id"]}, no_op=True)
        target.status = "DEPROVISIONED"
        return {"target_id": target.target_id, "status": target.status}

    def assign_probe_slot(self, session: Session, payload: dict[str, Any]) -> dict[str, Any]:
        target_id = payload["target_id"]
        current = session.scalar(
            select(ProbeSlotRecord).where(ProbeSlotRecord.target_id == target_id)
        )
        if current is not None:
            return {"target_id": target_id, "slot_number": current.slot_number}
        available = session.scalar(
            select(ProbeSlotRecord)
            .where(ProbeSlotRecord.target_id.is_(None))
            .order_by(ProbeSlotRecord.slot_number)
            .limit(1)
        )
        if available is None:
            raise SagaStepError("No probe slots are available")
        available.target_id = target_id
        return {"target_id": target_id, "slot_number": available.slot_number}

    def release_probe_slot(
        self, session: Session, payload: dict[str, Any]
    ) -> dict[str, Any] | StepOutcome:
        slot = session.scalar(
            select(ProbeSlotRecord).where(ProbeSlotRecord.target_id == payload["target_id"])
        )
        if slot is None:
            return StepOutcome({"target_id": payload["target_id"]}, no_op=True)
        slot_number = slot.slot_number
        slot.target_id = None
        return {"target_id": payload["target_id"], "slot_number": slot_number}

    def enable_alert_rule(self, session: Session, payload: dict[str, Any]) -> dict[str, Any]:
        target_id = payload["target_id"]
        rule = session.get(AlertRuleRecord, target_id)
        if rule is None:
            rule = AlertRuleRecord(
                target_id=target_id,
                enabled=True,
                offline_threshold_seconds=payload.get("offline_threshold_seconds", 300),
            )
            session.add(rule)
        else:
            rule.enabled = True
        return {"target_id": target_id, "enabled": True}

    def disable_alert_rule(
        self, session: Session, payload: dict[str, Any]
    ) -> dict[str, Any] | StepOutcome:
        rule = session.get(AlertRuleRecord, payload["target_id"])
        if rule is None or not rule.enabled:
            return StepOutcome({"target_id": payload["target_id"]}, no_op=True)
        rule.enabled = False
        return {"target_id": payload["target_id"], "enabled": False}
