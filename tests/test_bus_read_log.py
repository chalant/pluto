"""Contract tests for ``Bus.read_log`` across ``InMemoryBus``, ``SerializingBus``, ``SeededFaultBus`` and ``LogBus``."""
import unittest

from pluto.bus import (
    Bus,
    BusClosed,
    InMemoryBus,
    JsonCodec,
    LogEntry,
    PositionTooOld,
    Retention,
    SeededFaultBus,
    SerializingBus,
)
from pluto.bus.faults import FaultConfig
from pluto.bus.log import LogBus
from tests import nats_support


class _CountingCodec(JsonCodec):
    def __init__(self):
        self.decoded_types = []

    def decode(self, data: bytes, type: str):
        self.decoded_types.append(type)
        return super().decode(data, type)


class ReadLogContractMixin:
    def make_bus(self, **options) -> Bus:
        raise NotImplementedError

    def test_read_log_returns_log_entries_with_valid_positions_and_filters(self):
        bus = self.make_bus()
        self.addCleanup(bus.close)
        self.assertIsInstance(bus, Bus)

        r1 = bus.publish("alpha.one", {"n": 1}, type="t_alpha", logical_ts=1, producer_id="p1", msg_id="m1")
        r2 = bus.publish("beta.two", {"n": 2}, type="t_beta", logical_ts=2, producer_id="p2", msg_id="m2")
        r3 = bus.publish("alpha.one", {"n": 3}, type="t_alpha", logical_ts=3, producer_id="p1", msg_id="m3")

        all_entries = bus.read_log()
        self.assertEqual(len(all_entries), 3)
        self.assertTrue(all(isinstance(e, LogEntry) for e in all_entries))

        by_id = {e.envelope.msg_id: e for e in all_entries}
        self.assertEqual(by_id["m1"].offset, 0)
        self.assertEqual(by_id["m3"].offset, 1)
        self.assertEqual(by_id["m2"].offset, 0)

        # Bus-issued Position tokens match Receipt.position and work with subscribe(start=...).
        self.assertEqual(by_id["m1"].position, r1.position)
        self.assertEqual(by_id["m2"].position, r2.position)
        self.assertEqual(by_id["m3"].position, r3.position)

        seen = []
        bus.subscribe("alpha.one", lambda d: seen.append(d.envelope.msg_id), start=by_id["m3"].position)
        bus.run_until_idle()
        self.assertEqual(seen, ["m3"])

        # Pattern + producer filtering returns the union of matching topics and matching producers.
        filtered = bus.read_log(["beta.*"], producer_ids=("p1",))
        self.assertEqual({e.envelope.msg_id for e in filtered}, {"m1", "m2", "m3"})

        only_beta = bus.read_log(["beta.*"], producer_ids=("p_other",))
        self.assertEqual([e.envelope.msg_id for e in only_beta], ["m2"])

        only_p2 = bus.read_log(producer_ids=("p2",))
        self.assertEqual([e.envelope.msg_id for e in only_p2], ["m2"])

    def test_read_log_raises_position_too_old_even_when_trimmed_topic_is_filtered_out(self):
        bus = self.make_bus()
        self.addCleanup(bus.close)
        bus.publish("alpha.one", {"n": 1}, type="t", logical_ts=1, producer_id="p1", msg_id="m1")
        r2 = bus.publish("alpha.one", {"n": 2}, type="t", logical_ts=2, producer_id="p1", msg_id="m2")
        bus.publish("beta.two", {"n": 3}, type="t", logical_ts=3, producer_id="p2", msg_id="m3")
        bus.trim(r2.position)

        # Even filtering for the untrimmed topic fails because the run's log lost part of its start.
        with self.assertRaises(PositionTooOld):
            bus.read_log(["beta.two"])

    def test_read_log_after_close_raises_bus_closed(self):
        bus = self.make_bus()
        bus.close()
        with self.assertRaises(BusClosed):
            bus.read_log()


class InMemoryReadLogTests(ReadLogContractMixin, unittest.TestCase):
    def make_bus(self, **options):
        return InMemoryBus(**options)

    def test_retention_trim_raises_position_too_old(self):
        bus = InMemoryBus(retention=Retention(max_messages=4))
        for i in range(10):
            bus.publish("t.one", {"i": i}, type="t", logical_ts=i, producer_id="p1", msg_id=f"m{i}")
        with self.assertRaises(PositionTooOld):
            bus.read_log()


class SerializingReadLogTests(ReadLogContractMixin, unittest.TestCase):
    def make_bus(self, **options):
        return SerializingBus(InMemoryBus(**options), JsonCodec())

    def test_filtered_read_log_only_decodes_matching_entries(self):
        codec = _CountingCodec()
        bus = SerializingBus(InMemoryBus(), codec)
        for i in range(10):
            bus.publish("phase.book", {"i": i}, type="SignalEvent", logical_ts=i, producer_id="controller", msg_id=f"c{i}")
        bus.publish("book.stream", {"seq": 1}, type="BookEvent", logical_ts=1, producer_id="broker", msg_id="b1")
        bus.publish("book.stream", {"seq": 2}, type="BookEvent", logical_ts=2, producer_id="broker", msg_id="b2")

        codec.decoded_types.clear()
        entries = bus.read_log(["book.stream"], producer_ids=("metrics",))
        self.assertEqual([e.envelope.msg_id for e in entries], ["b1", "b2"])
        self.assertEqual(codec.decoded_types, ["BookEvent", "BookEvent"])


class FaultBusReadLogTests(ReadLogContractMixin, unittest.TestCase):
    def make_bus(self, **options):
        return SeededFaultBus(
            SerializingBus(InMemoryBus(**options), JsonCodec()),
            seed=11,
            faults=FaultConfig(delay=0.4, max_delay=5),
        )

    def test_held_messages_are_in_the_log_it_returns(self):
        bus = SeededFaultBus(InMemoryBus(), seed=11, faults=FaultConfig(delay=1.0, max_delay=5))
        self.addCleanup(bus.close)
        for i in range(5):
            bus.publish("t.one", {"i": i}, type="t", logical_ts=i, producer_id="p1", msg_id=f"m{i}")
        self.assertGreater(bus.in_flight(), 0)
        self.assertEqual(sorted(e.envelope.msg_id for e in bus.read_log()), [f"m{i}" for i in range(5)])


@nats_support.needs_server
class JetStreamReadLogTests(ReadLogContractMixin, unittest.TestCase):
    def make_bus(self, **options):
        return SerializingBus(
            LogBus(nats_support.jetstream.JetStreamLog(drop_on_close=True), **options),
            JsonCodec(),
        )

    def test_jetstream_read_log_returns_global_stream_sequence_positions(self):
        log = nats_support.jetstream.JetStreamLog(drop_on_close=True)
        bus = SerializingBus(LogBus(log), JsonCodec())
        self.addCleanup(bus.close)

        # Interleave two topics so local offset (0, 1) differs from JetStream global sequence (1, 2, 3)!
        r1 = bus.publish("topic.a", {"v": 1}, type="t", logical_ts=1, producer_id="p1", msg_id="a1")
        r2 = bus.publish("topic.b", {"v": 2}, type="t", logical_ts=2, producer_id="p2", msg_id="b1")
        r3 = bus.publish("topic.a", {"v": 3}, type="t", logical_ts=3, producer_id="p1", msg_id="a2")

        entries = bus.read_log(["topic.a"])
        self.assertEqual(len(entries), 2)
        # Local offsets on topic.a are 0 and 1, while JetStream positions are global stream sequences 1 and 3.
        self.assertEqual([e.offset for e in entries], [0, 1])
        self.assertEqual(entries[0].position, r1.position)
        self.assertEqual(entries[1].position, r3.position)
        self.assertNotEqual(entries[1].position.token, entries[1].offset)
        self.assertEqual(r2.position.token, 2)

    def test_a_bus_attaching_after_the_stream_limits_dropped_its_start_cannot_read_the_log(self):
        log = nats_support.jetstream.JetStreamLog(drop_on_close=True, max_messages=3)
        writer = SerializingBus(LogBus(log), JsonCodec())
        self.addCleanup(writer.close)
        for i in range(10):  # read back after each publish: the limits must exceed what is written between two reads
            writer.publish("topic.a", {"i": i}, type="t", logical_ts=i, producer_id="p1", msg_id=f"m{i}")
            writer.run_until_idle()
        reader = SerializingBus(LogBus(nats_support.jetstream.JetStreamLog(log.namespace, create=False)), JsonCodec())
        self.addCleanup(reader.close)
        with self.assertRaises(PositionTooOld):
            reader.read_log()


if __name__ == "__main__":
    unittest.main()
