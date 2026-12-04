"""Pluto's root directory (`~/.pluto` by default): `strategies/` holds the stored strategy scripts (`<name>.py`, read by the
strategy's runtime) and their saved states (`<name>.bin`); `data/` holds one directory per ingested universe."""
import filecmp
import os
import shutil
from pathlib import Path


def create(path) -> Path:
    """The root at ``path``, with its directories created if missing."""
    root = Path(path)
    for directory in (strategies(root), data(root)):
        directory.mkdir(parents=True, exist_ok=True)
    return root


def strategies(root) -> Path:
    return Path(root) / 'strategies'


def data(root, universe: str | None = None) -> Path:
    """The data directory of the root, or of ``universe`` in it."""
    directory = Path(root) / 'data'
    return directory if universe is None else directory / universe


def add_strategy_script(root, name: str, source_path) -> Path:
    """Copy the strategy script at ``source_path`` to `<root>/strategies/<name>.py`, where the strategy's runtime reads
    it (interim convention: no strategy database; the strategy store will be redesigned). A script already stored under
    ``name`` is replaced when its content differs; the file is replaced at once (written aside, then renamed), so a reader
    never sees a part of it."""
    stored = strategies(root) / '{}.py'.format(name)
    if not (stored.exists() and filecmp.cmp(stored, source_path, shallow=False)):
        partial = stored.with_name('{}.{}.partial'.format(stored.name, os.getpid()))
        shutil.copyfile(source_path, partial)
        os.replace(partial, stored)
    return stored
