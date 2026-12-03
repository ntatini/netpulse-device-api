import random
import time
import traceback
from dataclasses import dataclass
from typing import Any, Callable
from uuid import NAMESPACE_URL, uuid4, uuid5

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from app.sagas.models import OutboxRecord, SagaDeadLetter, SagaExecution, SagaStepLog, utc_now
from app.sagas.steps import IdempotentStepExecutor, StepHandler, TargetOnboardingSteps


@dataclass(frozen=True)
class SagaStep:
    name: str
    forward: StepHandler
    compensate: StepHandler


class TargetOnboardingSaga:
    def __init__(
        self,
        sessions: sessionmaker[Session],
        steps: list[SagaStep] | None = None,
        max_compensation_attempts: int = 3,
        base_retry_delay: float = 0.1,
        max_retry_delay: float = 2.0,
        random_value: Callable[[], float] = random.random,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._sessions = sessions
        self._executor = IdempotentStepExecutor(sessions)
        self._max_attempts = max_compensation_attempts
        self._base_retry_delay = base_retry_delay
        self._max_retry_delay = max_retry_delay
        self._random_value = random_value
        self._sleep = sleep
        if steps is None:
            handlers = TargetOnboardingSteps(sessions)
            steps = [
                SagaStep("register_node", handlers.register_node, handlers.deactivate_node),
                SagaStep("assign_probe_slot", handlers.assign_probe_slot, handlers.release_probe_slot),
                SagaStep("enable_alert_rule", handlers.enable_alert_rule, handlers.disable_alert_rule),
            ]
        self._steps = steps

    def run(
        self,
        payload: dict[str, Any],
        saga_id: str | None = None,
        correlation_id: str | None = None,
    ) -> str:
        saga_id = saga_id or str(uuid4())
        correlation_id = correlation_id or str(uuid4())
        with self._sessions.begin() as session:
            session.add(
                SagaExecution(
                    saga_id=saga_id,
                    correlation_id=correlation_id,
                    workflow_type="TARGET_ONBOARDING",
                    status="RUNNING",
                    current_step_index=0,
                    payload_json=payload,
                )
            )

        completed: list[int] = []
        for index, step in enumerate(self._steps):
            try:
                result = self._executor.execute(
                    saga_id, step.name, "FORWARD", payload, step.forward
                )
            except Exception as error:
                self._record_step(saga_id, step.name, "FORWARD", "FAILED", error=error)
                self._set_execution(
                    saga_id,
                    status="COMPENSATING",
                    current_step_index=index,
                    error_reason=str(error),
                )
                self._compensate(
                    saga_id, payload, list(reversed(completed)), failure_index=index
                )
                return saga_id
            completed.append(index)
            self._record_step(saga_id, step.name, "FORWARD", "SUCCEEDED", result=result)
            self._set_execution(saga_id, status="RUNNING", current_step_index=index + 1)

        self._set_execution(saga_id, status="COMPLETED", current_step_index=len(self._steps))
        return saga_id

    def resume_failed_compensation(self, saga_id: str) -> str:
        with self._sessions() as session:
            dead_letter = session.scalar(
                select(SagaDeadLetter).where(SagaDeadLetter.saga_id == saga_id)
            )
            execution = session.get(SagaExecution, saga_id)
            if dead_letter is None or execution is None:
                raise ValueError(f"No failed compensation found for Saga {saga_id}")
            failed_index = dead_letter.failed_step_index
            payload = dict(dead_letter.payload_json)
            failure_index = execution.current_step_index
        completed = list(range(failure_index - 1, -1, -1))
        self._compensate(
            saga_id, payload, completed, failure_index=failure_index, start_at=failed_index
        )
        return saga_id

    def _compensate(
        self,
        saga_id: str,
        payload: dict[str, Any],
        indices: list[int],
        failure_index: int,
        start_at: int | None = None,
    ) -> None:
        if start_at is not None:
            try:
                indices = indices[indices.index(start_at):]
            except ValueError:
                indices = []
        for step_index in indices:
            step = self._steps[step_index]
            last_error: Exception | None = None
            for attempt in range(1, self._max_attempts + 1):
                try:
                    result = self._executor.execute(
                        saga_id, step.name, "COMPENSATE", payload, step.compensate
                    )
                    self._record_step(
                        saga_id, step.name, "COMPENSATE", "SUCCEEDED", result=result
                    )
                    last_error = None
                    break
                except Exception as error:
                    last_error = error
                    if attempt < self._max_attempts:
                        delay = min(
                            self._base_retry_delay * (2 ** (attempt - 1)),
                            self._max_retry_delay,
                        )
                        self._sleep(delay * (0.5 + self._random_value()))
            if last_error is not None:
                self._record_step(
                    saga_id, step.name, "COMPENSATE", "FAILED", error=last_error
                )
                self._persist_dead_letter(
                    saga_id, step_index, self._max_attempts, last_error, payload
                )
                self._set_execution(
                    saga_id,
                    status="COMPENSATION_FAILED",
                    current_step_index=failure_index,
                    error_reason=str(last_error),
                )
                return
        with self._sessions.begin() as session:
            session.query(SagaDeadLetter).filter_by(saga_id=saga_id).delete()
            execution = session.get(SagaExecution, saga_id)
            if execution is not None:
                execution.status = "ROLLED_BACK"
                execution.updated_at = utc_now()

    def _persist_dead_letter(
        self,
        saga_id: str,
        step_index: int,
        attempts: int,
        error: Exception,
        payload: dict[str, Any],
    ) -> None:
        with self._sessions.begin() as session:
            record = session.scalar(select(SagaDeadLetter).where(SagaDeadLetter.saga_id == saga_id))
            values = {
                "failed_step_index": step_index,
                "attempts": attempts,
                "exception_trace": "".join(
                    traceback.format_exception(type(error), error, error.__traceback__)
                ),
                "payload_json": payload,
            }
            if record is None:
                session.add(SagaDeadLetter(saga_id=saga_id, **values))
            else:
                for key, value in values.items():
                    setattr(record, key, value)
            intervention_key = f"{saga_id}:intervention-required"
            existing_event = session.scalar(
                select(OutboxRecord).where(
                    OutboxRecord.idempotency_key == intervention_key
                )
            )
            if existing_event is None:
                session.add(
                    OutboxRecord(
                        event_id=str(uuid5(NAMESPACE_URL, intervention_key)),
                        idempotency_key=intervention_key,
                        event_type="SagaInterventionRequired",
                        aggregate_id=saga_id,
                        payload_json={
                            "saga_id": saga_id,
                            "failed_step_index": step_index,
                            "attempts": attempts,
                            "high_priority": True,
                            "error": str(error),
                        },
                    )
                )

    def _record_step(
        self,
        saga_id: str,
        step_name: str,
        direction: str,
        status: str,
        result: dict[str, Any] | None = None,
        error: Exception | None = None,
    ) -> None:
        with self._sessions.begin() as session:
            session.add(
                SagaStepLog(
                    saga_id=saga_id,
                    step_name=step_name,
                    direction=direction,
                    status=status,
                    result_json=result,
                    error_reason=str(error) if error else None,
                )
            )

    def _set_execution(
        self,
        saga_id: str,
        status: str,
        current_step_index: int,
        error_reason: str | None = None,
    ) -> None:
        with self._sessions.begin() as session:
            execution = session.get(SagaExecution, saga_id)
            if execution is not None:
                execution.status = status
                execution.current_step_index = current_step_index
                if error_reason is not None:
                    execution.error_reason = error_reason
                execution.updated_at = utc_now()
