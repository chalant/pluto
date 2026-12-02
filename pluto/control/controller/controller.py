from pluto.bus import Bus, Delivery
from pluto.control import phases
from pluto.control.controller import behavior as bv
from pluto.finance.metrics import consumer

from protos import broker_pb2, clock_pb2, phases_pb2


def _asset_prices(pairs):
    return [broker_pb2.AssetPrice(sid=sid, price=price) for sid, price in pairs]


class Controller(object):
    """Owns the clock of the run and drives it through the phases of ``pluto.control.phases``, on the bus of the run: at
    each clock event it publishes one event per phase and waits for the ``done`` of every participant before the next
    (``PhaseError`` if one is missing). The components do the work: the broker service writes the book (and publishes the
    stream the metrics are computed from), the strategies' runtimes trade.

    It is built from the bus and the behavior (the data side of the controller) only, and it holds nothing of the other
    components: the runtimes it expects come in the broker's ``done`` of the book phase (strategies register before
    tick 0; mid-run registration is not supported), what the book holds comes in the broker's ``done`` of the account
    phase, and a failure of the metrics consumer is a message (``metrics.failed``)."""

    def __init__(
            self,
            bus: Bus,
            behavior: bv.AbstractControllerBehavior,
            phase_timeout: float | None = phases.DEFAULT_TIMEOUT):
        """
        Parameters
        ----------
        bus: pluto.bus.Bus
            The bus of the run.
        phase_timeout: float, optional
            Seconds a phase waits for the dones of its participants on a networked bus (``None``: no deadline); a
            participant that did not answer fails the phase (``PhaseError`` naming it). Not used on the in-memory bus.
        """
        self._bus = bus
        self._behavior = behavior

        # the runtimes the broker side took into the run, in registration order (carried in the broker's book done;
        # None until the first book done has been received)
        self._runtimes = None
        # what the book holds, by calendar: the sids, as the broker said in its last account done.
        # Precondition: a fresh run starts with an empty book, so tick 0 prices nothing; future state recovery with
        # pre-existing open positions must supply the initial held positions in its startup handshake.
        self._held = {}
        # the failure of the metrics consumer, if it said so
        self._metrics_failure = None

        self._metrics_subscription = bus.subscribe(phases.METRICS_FAILED_TOPIC, self._on_metrics_failed)
        self._driver = phases.PhaseDriver(bus, timeout=phase_timeout)

    def close(self) -> None:
        """Cancel this controller's bus subscriptions (idempotent)."""
        self._metrics_subscription.cancel()
        self._driver.close()

    @property
    def phase_timeout(self) -> float | None:
        """The phase timeout configured on this controller's driver (``None``: no deadline)."""
        return self._driver.timeout

    def _on_metrics_failed(self, delivery: Delivery) -> None:
        if self._metrics_failure is None:
            self._metrics_failure = delivery.envelope.payload

    def _raise_if_metrics_failed(self) -> None:
        failure = self._metrics_failure

        if failure is not None:
            raise consumer.MetricsError(
                'the metrics consumer failed at event {} of the stream of the book: {}'.format(
                    failure.sequence, failure.error))

    def clock_update(self, ts, evt, signals):
        behavior = self._behavior
        driver = self._driver

        # read before any write of this tick: the prices of the positions the book holds now (said in the broker's done
        # of the account phase of the last tick)
        last_sale_prices = behavior.get_last_sale_prices(ts, self._held, signals)

        # todo: we need to optimize the control flow...
        #  we don't want data downloads and ingestion from session end
        #  events to block the execution of the other strategies
        #  we might need thread-safety (for the blotter, ledger etc.)

        # todo: we need to trigger any of these functions once the data tasks have been executed!
        #  this means that we need a class to handle each process callback
        #  once all the processes have ran, we update the blotter, ledger, metrics tracker...

        # todo: session_end events for data must be executed last since they are low priority.
        #  bar, trade end are high priority, since they involve trading...

        ts_ns = ts.value
        stamp = phases.proto_timestamp(ts)

        # the book is updated before the strategies run, so that they see the positions and fills of this event;
        # one signal after the other: the calendars' ledgers share a portfolio
        for cts, c_evt, calendar in signals:
            calendar_name = calendar.name
            signal = clock_pb2.Signal(
                timestamp=phases.proto_timestamp(cts),
                event=c_evt,
                calendar_name=calendar_name)

            driver.drive(
                phases.BOOK,
                phases_pb2.SignalEvent(
                    timestamp=stamp,
                    signal=signal,
                    last_sale_prices=_asset_prices(last_sale_prices.get(calendar_name, ()))),
                ts_ns,
                (phases.BROKER_ID,),
                key=calendar_name)

        # strategies register before tick 0 (mid-run registration is not supported); if tick 0 has no calendar signals
        # (e.g. a holiday on the 24/7 clock), query the broker once with a signal-less book event so the registered
        # runtimes are known before the first account phase
        if signals:
            self._runtimes = tuple(driver.done_of(phases.BOOK, phases.BROKER_ID).runtimes)
        elif self._runtimes is None:
            driver.drive(phases.BOOK, phases_pb2.SignalEvent(timestamp=stamp), ts_ns, (phases.BROKER_ID,))
            self._runtimes = tuple(driver.done_of(phases.BOOK, phases.BROKER_ID).runtimes)
        # the metrics consumer reads the stream of the book as it is written: if it failed, it said so on the bus, and
        # its failure never interrupted a write of the book, which is complete here. Contract: when the metrics
        # consumer runs in the same process on an undelayed bus, a simulated run stops on the exact tick of the
        # failure (the strategies do not run this tick); otherwise (delayed delivery or another process) it stops on
        # the first tick after ``metrics.failed`` is read.
        self._raise_if_metrics_failed()

        # the runtimes of the strategies: a missing done of one aborts the run (on a networked bus after the deadline
        # of the driver: a process that crashed does not make the controller wait forever)
        runtimes = self._runtimes
        clock = clock_pb2.ClockEvent(timestamp=stamp, event=evt)

        # flatten last sale prices to send to the strategies
        values = []

        for pairs in last_sale_prices.values():
            values.extend(_asset_prices(pairs))

        # update all strategies state
        driver.drive(
            phases.ACCOUNT,
            phases_pb2.AccountEvent(clock=clock, last_sale_prices=values),
            ts_ns,
            (phases.BROKER_ID,) + runtimes)

        # the book's writes of the tick are done: what it holds is what the next tick prices
        held = driver.done_of(phases.ACCOUNT, phases.BROKER_ID).held
        self._held = {positions.calendar_name: tuple(positions.sids) for positions in held}

        # todo: we need to call all trade events first, then session end events next...
        # we could separate them into different threads: we have a thread for executing live
        # events and a thread for executing session end events...
        # session end events trigger a write to the core database, for all assets in the database
        # problem: what if there is a session start for a strategy before all its session end data
        # is ingested?

        # advance all processes; their new orders reach the manager on the bus
        driver.drive(phases.TRADE, clock, ts_ns, runtimes)

        behavior.ingest_all_data(ts, signals)

        # new orders reach the book: the submit event says what each runtime announced and the log shows has arrived
        announced = driver.announced_orders(ts_ns, runtimes)
        driver.drive(
            phases.SUBMIT, phases_pb2.SubmitEvent(clock=clock, runtimes=announced), ts_ns, (phases.BROKER_ID,))
