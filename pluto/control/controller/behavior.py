import typing
from abc import ABC, abstractmethod

import pandas as pd


class AbstractControllerBehavior(ABC):
    @abstractmethod
    def get_last_sale_prices(self, ts, held, signals, handle_non_market_minutes=False):
        """The last sale prices of the positions the book holds, by calendar name: a list of (sid, price).

        ``held`` is what the book said it holds, by calendar name (the sids; the broker's done of the account phase)."""

    @abstractmethod
    def ingest_all_data(self, ts: pd.Timestamp, signals: typing.List):
        pass
