import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker

from app.db.sql_models import Base
from app.sagas.choreography import (
    EscalationFailed,
    IncidentOpened,
    OfflineEscalationChoreography,
)
from app.sagas.models import IncidentRecord, OutboxRecord, ProcessedEventRecord


@pytest.fixture
def sessions() -> sessionmaker:
    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    yield factory
    engine.dispose()


def test_notification_failure_compensates_incident_with_trace_ids(
    sessions: sessionmaker,
) -> None:
    def fail_notification(event: IncidentOpened) -> None:
        raise RuntimeError("webhook unavailable")

    choreography = OfflineEscalationChoreography(sessions, notifier=fail_notification)
    choreography.start("RTR-101", correlation_id="trace-1")

    assert [event.event_type for event in choreography.bus.events] == [
        "ProbeMarkedOffline",
        "IncidentOpened",
        "EscalationFailed",
    ]
    assert {event.correlation_id for event in choreography.bus.events} == {"trace-1"}
    assert choreography.bus.events[1].causation_id == choreography.bus.events[0].event_id
    assert choreography.bus.events[2].causation_id == choreography.bus.events[1].event_id
    incident_id = choreography.bus.events[1].incident_id
    with sessions() as session:
        incident = session.get(IncidentRecord, incident_id)
        assert incident is not None
        assert incident.status == "ESCALATION_UNDELIVERED"
        assert incident.auto_paging_enabled is False


def test_duplicate_failure_event_is_deduplicated(sessions: sessionmaker) -> None:
    def fail_notification(event: IncidentOpened) -> None:
        raise RuntimeError("webhook unavailable")

    choreography = OfflineEscalationChoreography(sessions, notifier=fail_notification)
    choreography.start("RTR-202", correlation_id="trace-2")
    failure = next(
        event for event in choreography.bus.events if isinstance(event, EscalationFailed)
    )

    assert choreography.bus.publish(failure) is False
    with sessions() as session:
        assert session.scalar(
            select(func.count()).select_from(ProcessedEventRecord).where(
                ProcessedEventRecord.event_id == failure.event_id
            )
        ) == 1
        assert session.scalar(
            select(func.count()).select_from(OutboxRecord).where(
                OutboxRecord.event_id == failure.event_id
            )
        ) == 1