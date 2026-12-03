from datetime import datetime, timezone
from typing import Callable, Literal
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, sessionmaker

from app.sagas.models import (
    IncidentRecord,
    OutboxRecord,
    ProcessedEventRecord,
)


class EventEnvelope(BaseModel):
    model_config = ConfigDict(frozen=True)

    event_id: str = Field(default_factory=lambda: str(uuid4()))
    correlation_id: str
    causation_id: str | None = None
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    event_type: str


class ProbeMarkedOffline(EventEnvelope):
    event_type: Literal["ProbeMarkedOffline"] = "ProbeMarkedOffline"
    target_id: str


class IncidentOpened(EventEnvelope):
    event_type: Literal["IncidentOpened"] = "IncidentOpened"
    incident_id: str
    target_id: str


class EscalationNotified(EventEnvelope):
    event_type: Literal["EscalationNotified"] = "EscalationNotified"
    incident_id: str


class EscalationFailed(EventEnvelope):
    event_type: Literal["EscalationFailed"] = "EscalationFailed"
    incident_id: str
    reason: str


EventHandler = Callable[[EventEnvelope], None]
NotificationHandler = Callable[[IncidentOpened], None]


class InProcessEventBus:
    def __init__(self, sessions: sessionmaker[Session]) -> None:
        self._sessions = sessions
        self._subscribers: dict[type[EventEnvelope], list[EventHandler]] = {}
        self.events: list[EventEnvelope] = []

    def subscribe(self, event_class: type[EventEnvelope], handler: EventHandler) -> None:
        self._subscribers.setdefault(event_class, []).append(handler)

    def publish(self, event: EventEnvelope) -> bool:
        if not self._claim(event):
            return False
        self.events.append(event)
        self._write_outbox(event)
        try:
            for event_class, handlers in self._subscribers.items():
                if isinstance(event, event_class):
                    for handler in handlers:
                        handler(event)
        except Exception:
            with self._sessions.begin() as session:
                session.query(ProcessedEventRecord).filter_by(
                    event_id=event.event_id
                ).delete()
            raise
        with self._sessions.begin() as session:
            processed = session.get(ProcessedEventRecord, event.event_id)
            if processed is not None:
                processed.status = "PROCESSED"
        return True

    def _claim(self, event: EventEnvelope) -> bool:
        with self._sessions.begin() as session:
            existing = session.get(ProcessedEventRecord, event.event_id)
            if existing is not None:
                return False
            session.add(
                ProcessedEventRecord(
                    event_id=event.event_id,
                    event_type=event.event_type,
                    status="PROCESSING",
                )
            )
        return True

    def _write_outbox(self, event: EventEnvelope) -> None:
        with self._sessions.begin() as session:
            existing = session.scalar(
                select(OutboxRecord).where(OutboxRecord.event_id == event.event_id)
            )
            if existing is None:
                session.add(
                    OutboxRecord(
                        event_id=event.event_id,
                        event_type=event.event_type,
                        aggregate_id=event.correlation_id,
                        payload_json=event.model_dump(mode="json"),
                    )
                )


class OfflineEscalationChoreography:
    def __init__(
        self,
        sessions: sessionmaker[Session],
        notifier: NotificationHandler | None = None,
        bus: InProcessEventBus | None = None,
    ) -> None:
        self._sessions = sessions
        self._notifier = notifier or (lambda _: None)
        self.bus = bus or InProcessEventBus(sessions)
        self.bus.subscribe(ProbeMarkedOffline, self._open_incident)
        self.bus.subscribe(IncidentOpened, self._notify)
        self.bus.subscribe(EscalationFailed, self._compensate_incident)

    def start(self, target_id: str, correlation_id: str | None = None) -> ProbeMarkedOffline:
        event = ProbeMarkedOffline(
            target_id=target_id,
            correlation_id=correlation_id or str(uuid4()),
        )
        self.bus.publish(event)
        return event

    def _open_incident(self, event: ProbeMarkedOffline) -> None:
        incident_id = str(uuid4())
        with self._sessions.begin() as session:
            session.add(
                IncidentRecord(
                    incident_id=incident_id,
                    target_id=event.target_id,
                    status="OPEN",
                    auto_paging_enabled=True,
                )
            )
        self.bus.publish(
            IncidentOpened(
                incident_id=incident_id,
                target_id=event.target_id,
                correlation_id=event.correlation_id,
                causation_id=event.event_id,
            )
        )

    def _notify(self, event: IncidentOpened) -> None:
        try:
            self._notifier(event)
        except Exception as error:
            self.bus.publish(
                EscalationFailed(
                    incident_id=event.incident_id,
                    reason=str(error),
                    correlation_id=event.correlation_id,
                    causation_id=event.event_id,
                )
            )
            return
        self.bus.publish(
            EscalationNotified(
                incident_id=event.incident_id,
                correlation_id=event.correlation_id,
                causation_id=event.event_id,
            )
        )

    def _compensate_incident(self, event: EscalationFailed) -> None:
        with self._sessions.begin() as session:
            incident = session.get(IncidentRecord, event.incident_id)
            if incident is not None:
                incident.status = "ESCALATION_UNDELIVERED"
                incident.auto_paging_enabled = False
