"""Randomized property/invariant tests for the core temporal guarantee.

These tests use only the standard library (random) and assert the central
promise of Temporal Awareness directly, on many generated timelines, instead
of relying on a handful of fixed cases:

  1. A checkpoint never exposes an event whose capture_time is after the
     analysis_time (no future leak), regardless of timezone offsets.
  2. allowed and excluded events form an exact partition of the ledger.
  3. The full StateUpdateEngine never uses a future event in its output state.
  4. Naive (timezone-unaware) datetimes are rejected, not silently accepted.

Run a fixed seed for reproducibility; increase TA_INVARIANT_ITERS to stress it.
"""

from __future__ import annotations

import os
import random
import unittest
from datetime import datetime, timedelta, timezone

from temporal_awareness.consistency_guard import ConsistencyGuard
from temporal_awareness.ledger import EventLedger
from temporal_awareness.models import parse_dt
from temporal_awareness.state_engine import StateUpdateEngine

ITERATIONS = int(os.environ.get("TA_INVARIANT_ITERS", "200"))
OFFSETS = [
    timezone.utc,
    timezone(timedelta(hours=2)),
    timezone(timedelta(hours=-5)),
    timezone(timedelta(hours=5, minutes=30)),
]


def _random_event(index: int, rng: random.Random) -> dict:
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    event_offset = rng.choice(OFFSETS)
    capture_offset = rng.choice(OFFSETS)
    event_time = (base + timedelta(minutes=rng.randint(0, 100_000))).astimezone(event_offset)
    # capture_time is at or after event_time (information is known no earlier than the event)
    capture_time = (event_time + timedelta(minutes=rng.randint(0, 5_000))).astimezone(capture_offset)
    return {
        "event_id": f"INV-{index:04d}",
        "content": rng.choice(
            [
                "Antwortzeit steigt; steigende Last moeglich.",
                "Fehlerrate steigt von 2% auf 9%.",
                "Last bleibt konstant, Netzwerkproblem plausibel.",
                "Paketverluste steigen stark.",
            ]
        ),
        "event_time": event_time.isoformat(),
        "capture_time": capture_time.isoformat(),
        "source": {"type": "monitoring", "name": "inv_test", "reliability": "medium"},
        "evidence_strength": round(rng.uniform(0.1, 0.95), 3),
        "uncertainty": round(rng.uniform(0.05, 0.6), 3),
        "relations_to_previous_events": [],
    }


class TemporalInvariantTests(unittest.TestCase):
    def test_checkpoint_partition_and_no_future_leak(self) -> None:
        rng = random.Random(20260628)
        for iteration in range(ITERATIONS):
            ledger = EventLedger()
            events = [_random_event(i, rng) for i in range(rng.randint(1, 12))]
            stored = ledger.add_events(events)
            all_ids = {e.event_id for e in stored}

            # pick an analysis time somewhere across the span (and sometimes outside it)
            captures = sorted(e.capture_time for e in stored)
            low = captures[0] - timedelta(days=1)
            high = captures[-1] + timedelta(days=1)
            span = (high - low).total_seconds()
            analysis_time = low + timedelta(seconds=rng.uniform(0, span))

            allowed = ledger.get_allowed_events(analysis_time)
            excluded = ledger.get_excluded_future_events(analysis_time)
            allowed_ids = {e.event_id for e in allowed}
            excluded_ids = {e.event_id for e in excluded}

            # exact partition
            self.assertEqual(allowed_ids | excluded_ids, all_ids, f"iter {iteration}: partition gap")
            self.assertEqual(allowed_ids & excluded_ids, set(), f"iter {iteration}: overlap")

            # core guarantee: nothing allowed was captured after the analysis time
            for event in allowed:
                self.assertLessEqual(
                    event.capture_time, analysis_time, f"iter {iteration}: future leak via {event.event_id}"
                )
            for event in excluded:
                self.assertGreater(event.capture_time, analysis_time, f"iter {iteration}: misclassified")

            # the consistency guard agrees
            guard = ConsistencyGuard(ledger)
            guard.assert_no_future_leak(analysis_time, allowed)  # must not raise
            if excluded:
                with self.assertRaises(ValueError):
                    guard.assert_no_future_leak(analysis_time, allowed + excluded)

    def test_engine_output_never_uses_future_events(self) -> None:
        rng = random.Random(987654321)
        for iteration in range(ITERATIONS):
            ledger = EventLedger()
            events = [_random_event(i, rng) for i in range(rng.randint(1, 10))]
            ledger.add_events(events)
            captures = sorted(e.capture_time for e in ledger.all_events())
            analysis_time = captures[rng.randint(0, len(captures) - 1)]

            allowed_ids = {e.event_id for e in ledger.get_allowed_events(analysis_time)}
            engine = StateUpdateEngine(ledger, run_id="INV")
            state = engine.analyze_checkpoint(analysis_time)

            for used_id in state.used_events:
                self.assertIn(used_id, allowed_ids, f"iter {iteration}: engine used future/unknown event {used_id}")

    def test_naive_datetimes_are_rejected(self) -> None:
        with self.assertRaises(ValueError):
            parse_dt("2026-06-01T12:00:00")  # no offset
        with self.assertRaises(ValueError):
            parse_dt(datetime(2026, 6, 1, 12, 0, 0))  # naive datetime object
        # a timezone-aware value is accepted
        self.assertIsNotNone(parse_dt("2026-06-01T12:00:00+02:00"))


if __name__ == "__main__":
    unittest.main()
