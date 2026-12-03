import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker

from app.db.sql_models import Base
from app.sagas.models import IdempotencyRecord, OutboxRecord, ProbeSlotRecord
from app.sagas.outbox import OutboxDispatcher
from app.sagas.steps import (
    IdempotentStepExecutor,
    SagaStepError,
    TargetOnboardingSteps,
    provision_probe_slots,
)


@pytest.fixture
def sessions() -> sessionmaker:
    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory.begin() as session:
        session.add(ProbeSlotRecord(slot_number=1))
    yield factory
    engine.dispose()


def test_duplicate_forward_step_has_one_allocation_and_one_outbox_event(
    sessions: sessionmaker,
) -> None:
    executor = IdempotentStepExecutor(sessions)
    handler = TargetOnboardingSteps(sessions).assign_probe_slot
    payload = {"target_id": "RTR-101"}

    first = executor.execute("saga-1", "assign_probe_slot", "FORWARD", payload, handler)
    second = executor.execute("saga-1", "assign_probe_slot", "FORWARD", payload, handler)

    assert first == second
    with sessions() as session:
        assert session.scalar(
            select(func.count()).select_from(ProbeSlotRecord).where(
                ProbeSlotRecord.target_id == "RTR-101"
            )
        ) == 1
        assert session.scalar(
            select(func.count()).select_from(OutboxRecord).where(
                OutboxRecord.event_type == "ProbeSlotAssigned"
            )
        ) == 1


def test_no_op_compensation_is_cached_and_recorded(sessions: sessionmaker) -> None:
    executor = IdempotentStepExecutor(sessions)
    handler = TargetOnboardingSteps(sessions).release_probe_slot
    payload = {"target_id": "never-assigned"}

    executor.execute("saga-2", "assign_probe_slot", "COMPENSATE", payload, handler)
    executor.execute("saga-2", "assign_probe_slot", "COMPENSATE", payload, handler)

    with sessions() as session:
        record = session.get(IdempotencyRecord, "saga-2:assign_probe_slot:COMPENSATE")
        assert record is not None and record.status == "NO_OP_COMPENSATED"
        assert session.scalar(
            select(func.count()).select_from(OutboxRecord).where(
                OutboxRecord.idempotency_key == "saga-2:assign_probe_slot:COMPENSATE"
            )
        ) == 1


def test_failed_handler_rolls_back_idempotency_row_and_business_mutation(
    sessions: sessionmaker,
) -> None:
    executor = IdempotentStepExecutor(sessions)

    def fail_after_mutation(session, payload):
        session.add(ProbeSlotRecord(slot_number=99, target_id="partial"))
        raise SagaStepError("simulated failure")

    with pytest.raises(SagaStepError):
        executor.execute("saga-3", "assign_probe_slot", "FORWARD", {}, fail_after_mutation)

    with sessions() as session:
        assert session.get(ProbeSlotRecord, 99) is None
        assert session.get(IdempotencyRecord, "saga-3:assign_probe_slot:FORWARD") is None
        assert session.scalar(
            select(func.count()).select_from(OutboxRecord).where(
                OutboxRecord.aggregate_id == "saga-3"
            )
        ) == 0


def test_outbox_dispatcher_delivers_and_marks_event(sessions: sessionmaker) -> None:
    executor = IdempotentStepExecutor(sessions)
    executor.execute(
        "saga-4",
        "assign_probe_slot",
        "FORWARD",
        {"target_id": "RTR-404"},
        TargetOnboardingSteps(sessions).assign_probe_slot,
    )
    delivered: list[tuple[str, dict, str]] = []

    count = OutboxDispatcher(sessions).dispatch_pending(
        lambda event_type, payload, event_id: delivered.append(
            (event_type, payload, event_id)
        )
    )

    assert count == 1
    assert delivered[0][0] == "ProbeSlotAssigned"
    with sessions() as session:
        record = session.scalar(
            select(OutboxRecord).where(OutboxRecord.aggregate_id == "saga-4")
        )
        assert record is not None and record.published_at is not None
        assert record.attempts == 1 and record.last_error is None


def test_probe_slot_provisioning_is_idempotent(sessions: sessionmaker) -> None:
    provision_probe_slots(sessions, count=3)
    provision_probe_slots(sessions, count=3)

    with sessions() as session:
        assert session.scalar(select(func.count()).select_from(ProbeSlotRecord)) == 3