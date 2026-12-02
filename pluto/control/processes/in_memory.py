from pluto.bus import Bus
from pluto.finance.broker import broker_stub

from pluto.control.controllable import server
from pluto.control.controllable.utils import factory
from pluto.control.controllable import simulation_controllable
from pluto.control.controllable import live_controllable
from pluto.control.controllable import stub
from pluto.control.processes import endpoint
from pluto.utils import stream

from protos import broker_pb2


class FakeContext(object):
    __slots__ = ['_invocation_metadata', '_status_code']

    def __init__(self, metadata=None):
        self._invocation_metadata = metadata if metadata else ()
        self._status_code = ''

    def invocation_metadata(self):
        return self._invocation_metadata

    def set_code(self, status_code):
        self._status_code = status_code

    def set_details(self, message):
        raise RuntimeError(
            self._status_code,
            message)

    def abort(self, status_code, message):
        raise RuntimeError(
            status_code,
            message)


def _unchunk(request_iterator):
    return b''.join(chunk.data for chunk in request_iterator)


class BrokerStub(broker_stub.BrokerStub):
    def __init__(self, endpoint_, session_id):
        '''

        Parameters
        ----------
        endpoint_: pluto.control.processes.endpoint.RuntimeEndpoint
            The runtime's own endpoint on the bus of the run: the orders of the runtime go onto the bus through it, and it
            counts them for its done. The stub holds nothing of the controller or of the broker side.
        '''
        self._endpoint = endpoint_
        self._session_id = session_id

    def _execute_cancel_policy(self, request, metadata):
        raise NotImplementedError(
            'ExecuteCancelPolicy: not implemented; the strategy executes its cancel'
            ' policy and relays the cancelled orders')

    def _place_orders(self, request_iterator, metadata):
        batch = broker_pb2.OrderBatch()
        batch.ParseFromString(_unchunk(request_iterator))

        self._endpoint.send_orders(batch)

    def _cancel_all_orders_for_asset(self, request, metadata):
        raise NotImplementedError(
            'CancelAllOrdersForAsset: not implemented; strategies cancel by relaying'
            ' cancelled orders with their next batch (BrokerService.submit)')

    def _cancel_order(self, request, metadata):
        raise NotImplementedError(
            'CancelOrder: not implemented; strategies cancel by relaying'
            ' cancelled orders with their next batch (BrokerService.submit)')

    def _stopped(self, request, metadata):
        raise NotImplementedError(
            'Stopped: not implemented; a runtime in this process that runs its clock event synchronously'
            ' (running_behavior.Blocking) answers the phases, and a runtime in another process needs the networked bus')


class InMemoryControllableFactory(factory.ControllableFactory):
    def __init__(self, endpoint_for):
        """
        Parameters
        ----------
        endpoint_for: callable
            ``endpoint_for(process_id)``: the runtime's own endpoint on the bus.
        """
        self._endpoint_for = endpoint_for

    def _create_broker(self, session_id):
        return BrokerStub(self._endpoint_for(session_id), session_id)

    def _create_controllable(self, params):
        if params.mode == 'backtesting':
            return simulation_controllable.SimulationControllable()
        elif params.mode == 'live':
            return live_controllable.LiveControllable()
        else:
            raise ValueError('Mode: {} not supported'.format(params.mode))


class InMemoryControllableStub(stub.ControllableStub):
    def __init__(self, directory, mode, bus, running_behavior):
        """
        Parameters
        ----------
        bus: pluto.bus.Bus
            The bus of the run, the runtime's only link to the controller and the broker side.
        """
        # compatibility bridge for the protected tests/test_pluto_examples.py harness, which passes StrategyManager
        resolved = bus if isinstance(bus, Bus) else getattr(bus, 'bus', None)
        if not isinstance(resolved, Bus):
            raise TypeError('expected a Bus (or an object exposing .bus), got {!r}'.format(type(bus).__name__))
        self._bus = resolved
        self._endpoints = {}
        self._servicer = server.ControllableService(
            directory,
            InMemoryControllableFactory(self._endpoint_for),
            mode,
            running_behavior)

    def _endpoint_for(self, process_id):
        """The runtime's endpoint on the bus, built when the runtime starts (``Run``): it answers the phases with this
        runtime's own clock event and account update."""
        found = self._endpoints.get(process_id)

        if found is None:
            found = self._endpoints[process_id] = endpoint.RuntimeEndpoint(
                self._bus, process_id, self._run_clock_event, self._run_account_update)

        return found

    def close(self) -> None:
        """Cancel this runtime's bus subscriptions and release its worker pool (idempotent)."""
        for ep in self._endpoints.values():
            ep.close()
        self._endpoints.clear()
        self._servicer._thread_pool.shutdown(wait=False)

    def _run_clock_event(self, event):
        self.ClockUpdate(event, ())

    def _run_account_update(self, broker_state):
        self.UpdateAccount(stream.chunk_bytes(broker_state.SerializeToString()), ())

    def _run(self, request, metadata):
        return self._servicer.Run(request, FakeContext(metadata))

    def _initialize(self, request, metadata=None):
        return self._servicer.Initialize(
            request,
            FakeContext(metadata))

    def _update_parameters(self, request, metadata):
        return self._servicer.UpdateParameters(
            request,
            FakeContext(metadata))

    def _clock_update(self, request, metadata):
        return self._servicer.ClockUpdate(
            request,
            FakeContext(metadata))

    def _stop(self, request, metadata):
        return self._servicer.Stop(
            request,
            FakeContext(metadata))

    def _update_account(self, request, metadata):
        return self._servicer.UpdateAccount(
            request,
            FakeContext(metadata))
