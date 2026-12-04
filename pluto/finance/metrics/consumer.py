"""A consumer of the event stream of a book that computes metrics from it.

``StreamMetrics`` reads the stream the broker service publishes on the bus (``book.stream``, ``consumer.subscribe(bus)``;
the events are protobuf messages, ``pluto.broker_service.wire``): it folds every event into its own copy of the book
(``stream.Replica``) and, at each observation point (``events.Observed``: the book is complete for a SESSION_START,
MINUTE_END or SESSION_END signal), calls the tracker with the ledger of that copy. It is built from its own inputs (the
start and the capital of the book, the tracker) and the bus: it holds nothing of the broker service.

The copy is written by the fold only and read at observation points only: the portfolio is revalued lazily and each
revaluation compounds returns and pnl, so where the copy revalues (``events.Revalued``, replayed by the fold) and
where it is read is part of the result; a reader that reads at other points changes the last digits.

A failure of the tracker (or of the fold) never reaches the book's write that published the event: it is recorded in
``error`` (with ``error_sequence``, the sequence number of the event being handled), said on the bus
(``metrics.failed``) and the consumer ignores the events that follow, since its copy of the book is no longer known to be
right. What a run does with it is the run's policy: a simulated run stops (the controller, which listens to
``metrics.failed``, raises ``MetricsError`` after the book phase of the tick).
"""
import time

import logbook
from typing import Protocol

import pandas as pd

from pluto.broker_service import events, stream, wire
from pluto.bus import Bus, Delivery, Start
from pluto.control import phases

from protos import phases_pb2
from protos.clock_pb2 import (
    MINUTE_END,
    SESSION_END,
    SESSION_START)

log = logbook.Logger('StreamMetrics')


class MetricsError(RuntimeError):
    """The metrics consumer of a book failed (see ``StreamMetrics.error``).

    Raised directly by ``StreamMetrics.raise_if_failed`` with the original exception chained as ``__cause__``, or by
    the controller from a ``metrics.failed`` message on the bus (no ``__cause__``; the consumer logs the traceback
    locally)."""

class Tracker(Protocol):
    """What the consumer needs of the tracker: it reads the ledger of a calendar at three clock events."""

    def end_of_bar(self, dt: pd.Timestamp, calendar_name: str, ledger) -> None: ...

    def start_of_session(self, dt: pd.Timestamp, calendar_name: str, ledger) -> None: ...

    def end_of_session(self, dt: pd.Timestamp, calendar_name: str, ledger) -> None: ...


class StreamMetrics(object):
    def __init__(self, start_dt: pd.Timestamp, capital: float, tracker: Tracker):
        """
        Parameters
        ----------
        start_dt: pandas.Timestamp
            Start of the book (as given to the broker service).
        capital: float
            Starting cash of the book.
        tracker
            Called at the observation points.
        """
        self._replica = stream.Replica(start_dt, capital)
        self._tracker = tracker

        self._bus = None
        self._handling = None  # the envelope being handled: the failure is published with its time and step
        self._subscription = None

        self.error = None
        self.error_sequence = None

    def subscribe(self, bus: Bus, *, start: Start = Start.LATEST) -> None:
        """Reads the stream of the book on ``bus`` and says on it if the consumer fails. ``start=Start.EARLIEST``
        rebuilds a consumer that lost its memory (a crash) from the whole stream: the fold and the observation points
        are the same, so the tracker ends with the same results. It needs the stream since the start of the run
        (``PositionTooOld`` otherwise: a retention window or stream limits dropped its start), and the replay is bounded
        by the bus's ``queue_capacity`` (``QueueFull`` beyond it; 100,000 messages by default)."""
        self.close()
        self._bus = bus
        self._subscription = bus.subscribe(phases.BOOK_STREAM_TOPIC, self._on_message, start=start)

    def close(self) -> None:
        """Cancel this consumer's bus subscription (idempotent)."""
        if self._subscription is not None:
            self._subscription.cancel()
            self._subscription = None

    def drain(self, target_sequence: int, timeout: float | None) -> None:
        """At the end of a run, before its results are read: reads the bus until this consumer has folded the book's
        event ``target_sequence`` (the broker service's last), or failed, bounded by ``timeout`` seconds. Trailing writes
        of the last tick may still be in flight on a delayed or networked bus, and an error of the last tick's submit phase
        is not checked by the controller. Raises ``MetricsError`` if the consumer failed or did not get there (the
        message says why: dead letters, the timeout, or a bus on which nothing more can arrive)."""
        bus = self._bus
        deadline = None if timeout is None else time.monotonic() + timeout
        looked = False
        timed_out = False
        dead = []

        while self.error is None and self._replica.sequence < target_sequence:
            bus.run_until_idle()
            dead = [letter for letter in bus.dead_letters() if letter.envelope.topic == phases.BOOK_STREAM_TOPIC]
            if self.error is not None or self._replica.sequence >= target_sequence or dead:
                break
            if not bus.networked:
                break
            wait = phases.POLL_SLICE if deadline is None else min(phases.POLL_SLICE, deadline - time.monotonic())
            if wait <= 0 and not looked:
                looked = True
                bus.poll(0)
                continue
            if wait <= 0:
                timed_out = True
                break
            bus.poll(wait)

        self.raise_if_failed()
        if self._replica.sequence < target_sequence:
            if dead:
                reasons = '; '.join(
                    'dead-lettered on {} after {} attempts: {}: {}'.format(
                        letter.envelope.topic, letter.attempts, letter.error_type, letter.error_message)
                    for letter in dead)
                detail = ' ({})'.format(reasons)
            elif timed_out:
                detail = ' (timed out within {:g} s)'.format(timeout)
            elif not bus.networked:
                detail = ' (bus is not networked; no further deliveries can arrive)'
            else:
                detail = ''
            raise MetricsError(
                'the metrics consumer stopped at event {} of the stream of the book (expected {}){}'.format(
                    self._replica.sequence, target_sequence, detail))

    def _on_message(self, delivery: Delivery) -> None:
        envelope = delivery.envelope

        if self.error is not None or envelope.payload.sequence <= self._replica.sequence:
            return  # failed already, or delivered again (at-least-once): folded, and its observation point read

        self._handling = envelope

        try:
            self(wire.from_message(envelope.payload))
        except Exception as e:  # a message that cannot be read: the copy of the book cannot go on
            self._fail(e, envelope.payload.sequence)
        finally:
            self._handling = None

    def _fail(self, error: Exception, sequence: int) -> None:
        self.error = error
        self.error_sequence = sequence
        log.exception('the metrics consumer failed at event {} of the stream of the book', sequence)

        envelope = self._handling

        if self._bus is None or envelope is None:
            return

        try:
            phases.publish_with_retry(
                self._bus,
                phases.METRICS_FAILED_TOPIC,
                phases_pb2.MetricsFailed(sequence=sequence, error='{}: {}'.format(type(error).__name__, error)),
                msg_id=phases.metrics_failed_msg_id(sequence),
                correlation_id=envelope.correlation_id,
                type=phases.message_type(phases_pb2.MetricsFailed),
                logical_ts=envelope.logical_ts,
                producer_id=phases.METRICS_ID,
                phase=envelope.phase + phases.DONE_AFTER,
                key='')
        except phases.PhaseError as e:
            # nobody is told: the run's harness reads ``error`` at its end
            log.error('the metrics consumer failed at event {} and could not say so: {}', sequence, e)

    @property
    def replica(self) -> stream.Replica:
        """The consumer's copy of the book, for tests: the consumer writes it (the fold) and reads it at observation
        points only; anything else that reads it may revalue it where the book did not, and change the results."""
        return self._replica

    def raise_if_failed(self) -> None:
        """Raises ``MetricsError`` (from the error that was recorded) if the consumer failed."""
        error = self.error

        if error is not None:
            raise MetricsError(
                'the metrics consumer failed at event {} of the stream of the book: {}: {}'.format(
                    self.error_sequence, type(error).__name__, error)) from error

    def __call__(self, stream_event: events.StreamEvent) -> None:
        if self.error is not None:
            return

        if stream_event.sequence <= self._replica.sequence:
            # delivered again (at-least-once delivery): already folded, and its observation point already read
            return

        try:
            stream.fold((stream_event,), self._replica)

            event = stream_event.event

            if isinstance(event, events.Observed):
                self._observe(stream_event.calendar_name, event)
        except Exception as e:
            self._fail(e, stream_event.sequence)

    def _observe(self, calendar_name: str, observed: events.Observed) -> None:
        tracker = self._tracker
        clock_event = observed.clock_event

        if clock_event == MINUTE_END:
            read = tracker.end_of_bar
        elif clock_event == SESSION_START:
            read = tracker.start_of_session
        elif clock_event == SESSION_END:
            read = tracker.end_of_session
        else:
            raise ValueError('no read at the clock event {}'.format(clock_event))

        read(observed.dt, calendar_name, self._replica.ledgers[calendar_name])
