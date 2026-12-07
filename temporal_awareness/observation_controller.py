from __future__ import annotations

"""Persistent time-aware observation controller for action feedback windows."""

import asyncio
import hashlib
import threading
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

from .models import ActionItem, ObservationPlan, normalize_stream_id, parse_dt
from .storage import SQLiteRepository


FINAL_PLAN_STATUSES = {"resolved", "cancelled"}
FINAL_ACTION_STATUSES = {"completed", "dismissed", "superseded"}


@dataclass
class ObservationTickResult:
    stream_id: str
    as_of: datetime
    checked: int = 0
    scheduled: int = 0
    due: int = 0
    overdue: int = 0
    resolved: int = 0
    cancelled: int = 0
    changed_plan_ids: list[str] = field(default_factory=list)
    followup_action_ids: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "stream_id": self.stream_id,
            "as_of": self.as_of.isoformat(),
            "checked": self.checked,
            "scheduled": self.scheduled,
            "due": self.due,
            "overdue": self.overdue,
            "resolved": self.resolved,
            "cancelled": self.cancelled,
            "changed_plan_ids": list(self.changed_plan_ids),
            "followup_action_ids": list(self.followup_action_ids),
        }


class ObservationController:
    """Advance observation windows and create overdue follow-up work.

    This controller does not execute external commands. It turns elapsed time
    into persistent operational state: scheduled -> due -> overdue, and creates
    one auditable follow-up action when an outcome is missing after the grace
    period.
    """

    def __init__(self, repository: SQLiteRepository, stream_id: str) -> None:
        self.repository = repository
        self.stream_id = normalize_stream_id(stream_id)

    @staticmethod
    def build_plan(action: ActionItem, *, start_at: datetime | str | None = None) -> ObservationPlan | None:
        if not action.observation_window_seconds:
            return None
        start = parse_dt(start_at, "start_at") if start_at is not None else (
            action.updated_at or action.created_at or datetime.now(timezone.utc)
        )
        window_seconds = int(action.observation_window_seconds)
        due_at = start + timedelta(seconds=window_seconds)
        grace_seconds = max(300, min(3600, int(window_seconds * 0.25)))
        overdue_at = due_at + timedelta(seconds=grace_seconds)
        raw = "\0".join([
            action.stream_id,
            action.action_id,
            str(action.version),
            start.isoformat(),
        ])
        plan_id = f"OBS-{hashlib.sha256(raw.encode('utf-8')).hexdigest()[:18].upper()}"
        return ObservationPlan(
            plan_id=plan_id,
            action_id=action.action_id,
            stream_id=action.stream_id,
            source_state_id=action.state_id,
            action_version=action.version,
            status="scheduled",
            window_started_at=start,
            due_at=due_at,
            overdue_at=overdue_at,
            intended_effect=action.intended_effect,
            success_observations=list(action.success_observations),
            failure_observations=list(action.failure_observations),
            created_at=start,
            updated_at=start,
            note="Observation window started when the action entered active work.",
        )

    def start_for_action(self, action: ActionItem, *, start_at: datetime | str | None = None) -> ObservationPlan | None:
        plan = self.build_plan(action, start_at=start_at)
        if plan is None:
            return None
        return self.repository.save_observation_plan(plan)

    def tick(
        self,
        as_of: datetime | str | None = None,
        *,
        create_followups: bool = True,
    ) -> ObservationTickResult:
        now = parse_dt(as_of, "as_of") if as_of is not None else datetime.now(timezone.utc)
        result = ObservationTickResult(stream_id=self.stream_id, as_of=now)
        with self.repository.atomic():
            plans = self.repository.list_observation_plans(stream_id=self.stream_id)
            for plan in plans:
                result.checked += 1
                old_status = plan.status
                created_followup = False
                action = self.repository.get_action(plan.action_id, stream_id=self.stream_id)

                if plan.status in FINAL_PLAN_STATUSES:
                    pass
                elif action is None:
                    plan.status = "cancelled"
                    plan.resolved_at = now
                    plan.note = "Action no longer exists in this stream."
                elif action.outcome_ids:
                    plan.status = "resolved"
                    plan.outcome_id = action.outcome_ids[-1]
                    plan.resolved_at = action.last_outcome_at or now
                    plan.note = "Resolved by recorded action outcome."
                elif action.status in FINAL_ACTION_STATUSES:
                    plan.status = "cancelled"
                    plan.resolved_at = now
                    plan.note = f"Action reached final status {action.status} without an outcome record."
                elif now < plan.due_at:
                    plan.status = "scheduled"
                elif now <= plan.overdue_at:
                    plan.status = "due"
                    plan.note = "Observation window ended; an outcome should now be collected."
                else:
                    plan.status = "overdue"
                    plan.note = "Outcome is overdue beyond the configured grace period."
                    if create_followups and not plan.followup_action_id:
                        followup = self._build_followup_action(action, plan, now)
                        self.repository._insert_action_no_commit(followup)
                        plan.followup_action_id = followup.action_id
                        created_followup = True
                        result.followup_action_ids.append(followup.action_id)

                plan.check_count += 1
                plan.last_checked_at = now
                plan.updated_at = now
                self.repository._update_observation_plan_no_commit(plan)
                if plan.status != old_status or created_followup:
                    if plan.plan_id not in result.changed_plan_ids:
                        result.changed_plan_ids.append(plan.plan_id)

                if plan.status == "scheduled":
                    result.scheduled += 1
                elif plan.status == "due":
                    result.due += 1
                elif plan.status == "overdue":
                    result.overdue += 1
                elif plan.status == "resolved":
                    result.resolved += 1
                elif plan.status == "cancelled":
                    result.cancelled += 1
        return result

    @staticmethod
    def _build_followup_action(action: ActionItem, plan: ObservationPlan, now: datetime) -> ActionItem:
        digest = hashlib.sha256(f"{plan.plan_id}\0collect_outcome".encode("utf-8")).hexdigest()[:18].upper()
        priority = "critical" if action.priority == "critical" else "high"
        return ActionItem(
            action_id=f"ACT-{digest}",
            stream_id=action.stream_id,
            state_id=action.state_id,
            action_type="collect_action_outcome",
            title=f"Überfälliges Ergebnis für „{action.title}“ erfassen",
            rationale=(
                f"Das Beobachtungsfenster endete am {plan.due_at.isoformat()} und blieb bis "
                f"{plan.overdue_at.isoformat()} ohne Ergebnis. Wirkung oder Fehlschlag muss als Fakt erfasst werden."
            ),
            priority=priority,
            hypothesis_label=action.hypothesis_label,
            evidence_event_ids=list(action.evidence_event_ids),
            intended_effect="Ein reales Ergebnisereignis schließt den offenen zeitlichen Arbeitskreislauf.",
            success_observations=list(action.success_observations),
            failure_observations=list(action.failure_observations),
            observation_window_seconds=None,
            created_at=now,
            updated_at=now,
            transition_history=[{
                "from": None,
                "to": "proposed",
                "actor": "system:observation-controller",
                "note": f"Created for overdue observation plan {plan.plan_id}",
                "changed_at": now.isoformat(),
            }],
        )


class ObservationScheduler:
    """Background service that advances all open observation streams.

    It is intentionally limited to temporal coordination.  It never runs an
    infrastructure command; its only operational side effect is the same
    auditable follow-up action produced by :class:`ObservationController`.
    """

    def __init__(
        self,
        repository: SQLiteRepository,
        *,
        poll_seconds: float = 30.0,
        create_followups: bool = True,
    ) -> None:
        self.repository = repository
        self.poll_seconds = max(0.0, float(poll_seconds))
        self.create_followups = bool(create_followups)
        self._lock = threading.RLock()
        self._cycle_count = 0
        self._last_run_at: datetime | None = None
        self._last_error: str | None = None
        self._last_checked_plans = 0
        self._last_changed_plans = 0
        self._last_followups = 0
        self._last_streams: list[str] = []

    @property
    def enabled(self) -> bool:
        return self.poll_seconds > 0

    def run_once(self, as_of: datetime | str | None = None) -> dict[str, Any]:
        now = parse_dt(as_of, "as_of") if as_of is not None else datetime.now(timezone.utc)
        streams = self.repository.list_observation_stream_ids(open_only=True)
        checked = 0
        changed = 0
        followups: list[str] = []
        per_stream: list[dict[str, Any]] = []
        try:
            for stream_id in streams:
                result = ObservationController(self.repository, stream_id).tick(
                    now,
                    create_followups=self.create_followups,
                )
                checked += result.checked
                changed += len(result.changed_plan_ids)
                followups.extend(result.followup_action_ids)
                per_stream.append(result.to_dict())
            with self._lock:
                self._cycle_count += 1
                self._last_run_at = now
                self._last_error = None
                self._last_checked_plans = checked
                self._last_changed_plans = changed
                self._last_followups = len(followups)
                self._last_streams = list(streams)
        except Exception as exc:
            with self._lock:
                self._cycle_count += 1
                self._last_run_at = now
                self._last_error = str(exc)
                self._last_streams = list(streams)
            raise
        return {
            "as_of": now.isoformat(),
            "stream_count": len(streams),
            "checked_plans": checked,
            "changed_plans": changed,
            "followup_action_ids": followups,
            "streams": per_stream,
        }

    async def run(self, stop_event: asyncio.Event) -> None:
        if not self.enabled:
            return
        while not stop_event.is_set():
            try:
                await asyncio.to_thread(self.run_once)
            except Exception:
                # The error is retained in snapshot(); one failing cycle must
                # not permanently stop temporal progression.
                pass
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self.poll_seconds)
            except asyncio.TimeoutError:
                continue

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "enabled": self.enabled,
                "poll_seconds": self.poll_seconds,
                "create_followups": self.create_followups,
                "cycle_count": self._cycle_count,
                "last_run_at": self._last_run_at.isoformat() if self._last_run_at else None,
                "last_error": self._last_error,
                "last_checked_plans": self._last_checked_plans,
                "last_changed_plans": self._last_changed_plans,
                "last_followups": self._last_followups,
                "last_streams": list(self._last_streams),
            }
