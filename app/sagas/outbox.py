from collections.abc import Callable
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from app.sagas.models import OutboxRecord, utc_now


OutboxPublisher = Callable[[str, dict[str, Any], str], None]


class OutboxDispatcher:
    """Deliver pending events at least once; consumers should deduplicate by event_id."""

    def __init__(self, sessions: sessionmaker[Session]) -> None:
        self._sessions = sessions

    def dispatch_pending(self, publisher: OutboxPublisher, limit: int = 100) -> int:
        with self._sessions() as session:
            records = session.scalars(
                select(OutboxRecord)
                .where(OutboxRecord.published_at.is_(None))
                .order_by(OutboxRecord.id)
                .limit(limit)
            ).all()
            pending = [
                (record.id, record.event_id, record.event_type, record.payload_json)
                for record in records
            ]

        delivered = 0
        for record_id, event_id, event_type, payload in pending:
            error: Exception | None = None
            try:
                publisher(event_type, payload, event_id)
            except Exception as publish_error:
                error = publish_error
            with self._sessions.begin() as session:
                record = session.get(OutboxRecord, record_id)
                if record is None or record.published_at is not None:
                    continue
                record.attempts += 1
                record.last_error = str(error) if error is not None else None
                if error is None:
                    record.published_at = utc_now()
                    delivered += 1
        return delivered