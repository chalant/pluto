import collections
import typing

from zipline.data import data_portal

from protos.clock_pb2 import (
    SESSION_START,
    BEFORE_TRADING_START,
    BAR,
    MINUTE_END,
    TRADE_END,
    SESSION_END)

from pluto.control.controller.behavior import AbstractControllerBehavior


class SimulationControllerBehavior(AbstractControllerBehavior):
    def __init__(self, data_frequency):
        self._data_portals = {}
        self._data_frequency = data_frequency

    def get_last_sale_prices(self, ts, held, signals, handle_non_market_minutes=False) -> \
            typing.Dict[str, typing.List[typing.Tuple[int, float]]]:
        """The last sale prices of what the book holds (``held``: the sids by calendar name, as the broker said in its
        done of the account phase), read from the data portal of each calendar (the data plane, not on the bus); the
        assets are the portal's own asset finder's."""
        dp = self._data_portals
        res = collections.defaultdict(list)
        data_frequency = self._data_frequency

        targets = [
            (cts, calendar.name)
            for cts, c_evt, calendar in signals
            if c_evt == BAR or
               c_evt == MINUTE_END or
               c_evt == TRADE_END or
               c_evt == SESSION_END or
               c_evt == BEFORE_TRADING_START]

        for cts, cal in targets:
            portal = dp[cal]

            for sid in held.get(cal, ()):
                asset = portal.asset_finder.retrieve_asset(sid)
                if not handle_non_market_minutes:
                    price = portal.get_scalar_asset_spot_value(
                        asset,
                        field='price',
                        dt=cts,
                        data_frequency=data_frequency)
                else:
                    price = portal.get_adjusted_value(
                        asset,
                        field='price',
                        dt=cts,
                        data_frequency=data_frequency)
                res[cal].append((asset.sid, price))
        return res

    # in simulation all the data is already in the bundle: nothing to ingest.
    def ingest_all_data(self, ts, signals):
        pass

    def add_data_portal(self, calendar_name: str, dp: data_portal.DataPortal):
        self._data_portals[calendar_name] = dp