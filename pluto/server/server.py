import threading
import signal
from concurrent import futures

import grpc


class _Server(object):
    def __init__(self, service):
        self._event = threading.Event()
        self._server = server = grpc.server(
            futures.ThreadPoolExecutor())
        self._service = service
        service.set_server(server)

    def serve(self, framework_url=None):
        server = self._server
        if framework_url:
            port = server.add_insecure_port(framework_url)
        else:
            port = server.add_insecure_port('localhost:0')

        # todo: should pipe this...
        print(port)

        service = self._service
        server.start()

        event = self._event
        event.clear()
        event.wait()
        service.stop()
        server.stop(0)

    def add_service(self, service):
        service.set_server(
            self._server
        )

    def stop(self):
        self._event.set()


_SERVERS = []


def termination_handler(signum, frame):
    for srv in _SERVERS:
        srv.stop()


def interruption_handler(signum, frame):
    for srv in _SERVERS:
        srv.stop()


def get_server(service):
    # the handlers stop the servers of this process; installed with the first one, so that importing this module does not
    # take Ctrl-C and SIGTERM away from a process that runs no server (`pluto run`)
    if not _SERVERS:
        signal.signal(signal.SIGINT, interruption_handler)
        signal.signal(signal.SIGTERM, termination_handler)
    srv = _Server(service)
    _SERVERS.append(srv)
    return srv
