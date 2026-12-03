import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from app.db.sql_models import Base
from app.sagas.models import (
    AlertRuleRecord,
    OnboardingTargetRecord,
    ProbeSlotRecord,
    SagaDeadLetter,
    SagaExecution,
    OutboxRecord,
    SagaStepLog,
)
from app.sagas.orchestrator import SagaStep, TargetOnboardingSaga
from app.sagas.steps import SagaStepError, TargetOnboardingSteps


@pytest.fixture
def sessions() -> sessionmaker:
    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory.begin() as session:
        session.add_all([ProbeSlotRecord(slot_number=1), ProbeSlotRecord(slot_number=2)])
    yield factory
    engine.dispose()


def payload() -> dict[str, str]:
    return {"target_id": "RTR-101", "name": "Core Router", "ip_address": "192.0.2.10"}


def test_onboarding_happy_path_completes_all_steps(sessions: sessionmaker) -> None:
    saga_id = TargetOnboardingSaga(sessions).run(payload(), correlation_id="corr-1")

    with sessions() as session:
        execution = session.get(SagaExecution, saga_id)
        assert execution is not None and execution.status == "COMPLETED"
        assert execution.correlation_id == "corr-1"
        target = session.get(OnboardingTargetRecord, "RTR-101")
        assert target is not None and target.status == "PROVISIONING"
        assert session.scalar(
            select(ProbeSlotRecord).where(ProbeSlotRecord.target_id == "RTR-101")
        ) is not None
        rule = session.get(AlertRuleRecord, "RTR-101")
        assert rule is not None and rule.enabled is True


def test_step_three_failure_compensates_completed_steps_in_lifo_order(
    sessions: sessionmaker,
) -> None:
    handlers = TargetOnboardingSteps(sessions)
    calls: list[str] = []

    def fail_alert(session, data):
        calls.append("enable_alert_rule")
        raise SagaStepError("alert service unavailable")

    def release(session, data):
        calls.append("release_probe_slot")
        return handlers.release_probe_slot(session, data)

    def deactivate(session, data):
        calls.append("deactivate_node")
        return handlers.deactivate_node(session, data)

    steps = [
        SagaStep("register_node", handlers.register_node, deactivate),
        SagaStep("assign_probe_slot", handlers.assign_probe_slot, release),
        SagaStep("enable_alert_rule", fail_alert, handlers.disable_alert_rule),
    ]
    saga_id = TargetOnboardingSaga(sessions, steps=steps, sleep=lambda _: None).run(payload())

    assert calls == ["enable_alert_rule", "release_probe_slot", "deactivate_node"]
    with sessions() as session:
        execution = session.get(SagaExecution, saga_id)
        assert execution is not None and execution.status == "ROLLED_BACK"
        target = session.get(OnboardingTargetRecord, "RTR-101")
        assert target is not None and target.status == "DEPROVISIONED"
        assert session.scalar(
            select(ProbeSlotRecord).where(ProbeSlotRecord.target_id == "RTR-101")
        ) is None
        logs = session.scalars(
            select(SagaStepLog).where(
                SagaStepLog.saga_id == saga_id, SagaStepLog.direction == "COMPENSATE"
            )
        ).all()
        assert [log.step_name for log in logs] == ["assign_probe_slot", "register_node"]


def test_transient_compensation_failure_recovers_with_bounded_retries(
    sessions: sessionmaker,
) -> None:
    handlers = TargetOnboardingSteps(sessions)
    release_attempts = 0

    def fail_alert(session, data):
        raise SagaStepError("alert service unavailable")

    def flaky_release(session, data):
        nonlocal release_attempts
        release_attempts += 1
        if release_attempts < 3:
            raise RuntimeError("simulated database deadlock")
        return handlers.release_probe_slot(session, data)

    steps = [
        SagaStep("register_node", handlers.register_node, handlers.deactivate_node),
        SagaStep("assign_probe_slot", handlers.assign_probe_slot, flaky_release),
        SagaStep("enable_alert_rule", fail_alert, handlers.disable_alert_rule),
    ]
    saga_id = TargetOnboardingSaga(
        sessions,
        steps=steps,
        base_retry_delay=0,
        sleep=lambda _: None,
    ).run(payload())

    with sessions() as session:
        execution = session.get(SagaExecution, saga_id)
        assert release_attempts == 3
        assert execution is not None and execution.status == "ROLLED_BACK"
        assert session.get(SagaDeadLetter, 1) is None


def test_persistent_compensation_failure_can_be_resumed_by_operator(
    sessions: sessionmaker,
) -> None:
    handlers = TargetOnboardingSteps(sessions)
    failure_state = {"enabled": True}
    release_attempts = 0

    def fail_alert(session, data):
        raise SagaStepError("alert service unavailable")

    def failing_release(session, data):
        nonlocal release_attempts
        release_attempts += 1
        if failure_state["enabled"]:
            raise RuntimeError("persistent database lock")
        return handlers.release_probe_slot(session, data)

    steps = [
        SagaStep("register_node", handlers.register_node, handlers.deactivate_node),
        SagaStep("assign_probe_slot", handlers.assign_probe_slot, failing_release),
        SagaStep("enable_alert_rule", fail_alert, handlers.disable_alert_rule),
    ]
    saga = TargetOnboardingSaga(
        sessions,
        steps=steps,
        base_retry_delay=0,
        sleep=lambda _: None,
    )
    saga_id = saga.run(payload())

    with sessions() as session:
        execution = session.get(SagaExecution, saga_id)
        dead_letter = session.scalar(
            select(SagaDeadLetter).where(SagaDeadLetter.saga_id == saga_id)
        )
        intervention = session.scalar(
            select(OutboxRecord).where(
                OutboxRecord.aggregate_id == saga_id,
                OutboxRecord.event_type == "SagaInterventionRequired",
            )
        )
        assert release_attempts == 3
        assert execution is not None and execution.status == "COMPENSATION_FAILED"
        assert dead_letter is not None and dead_letter.failed_step_index == 1
        assert dead_letter.attempts == 3 and "persistent database lock" in dead_letter.exception_trace
        assert intervention is not None and intervention.payload_json["high_priority"] is True

    failure_state["enabled"] = False
    saga.resume_failed_compensation(saga_id)

    with sessions() as session:
        execution = session.get(SagaExecution, saga_id)
        target = session.get(OnboardingTargetRecord, "RTR-101")
        assert release_attempts == 4
        assert execution is not None and execution.status == "ROLLED_BACK"
        assert target is not None and target.status == "DEPROVISIONED"
        assert session.scalar(
            select(SagaDeadLetter).where(SagaDeadLetter.saga_id == saga_id)
        ) is None