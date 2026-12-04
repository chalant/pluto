from abc import abstractmethod, ABC

from pluto.setup import layout


class AbstractBundleIngester(ABC):
    def __init__(self, name, root_dir):
        self.name = name
        self._data_dir = layout.data(root_dir, name)

    def ingest(self, *args, **kwargs):
        self._data_dir.mkdir(parents=True, exist_ok=True)
        self._ingest(self._data_dir)

    @abstractmethod
    def _ingest(self, data_dir, *args, **kwargs):
        pass


class AbstractBundleLoader(ABC):
    def load(self):
        return self._load()

    @abstractmethod
    def _load(self):
        pass
