import os
import filecmp
import shutil

from os import path

import toml

from directory import directory as dr


def create_directory(root_path):
    root_dir = dr.create_directory(root_path, 'root')

    root_dir.add_file('setup', 'yaml')

    setup_dir = root_dir.add_directory('setup')

    setup_dir.add_file('run_setup', 'yaml')
    setup_dir.add_file('metadata', 'sqlite')

    data_dir = root_dir.add_directory('data')
    data_dir.add_file('metadata', 'sqlite')

    # universe_engine = create_engine('sqlite://' + universes_dir.get_file('metadata', 'sqlite').path)

    strategies_dir = root_dir.add_directory('strategies')
    strategy_states_dir = strategies_dir.add_directory('states')
    strategy_performance_dir = strategies_dir.add_directory('performance')

    root_dir.add_file('metadata', 'sqlite')

    return root_dir


def add_strategy_script(root_dir, name, source_path):
    """Copy the strategy script at source_path to <root>/strategies/<name>.py.

    ControllableService.Initialize reads the script of strategy <name> from
    that file (interim convention: no strategy database; the strategy store
    will be redesigned). A script already stored under <name> is replaced when
    its content differs; the file is replaced at once (written aside, then
    renamed), so a reader never sees a part of it.
    """
    fl = root_dir.get_directory('strategies').add_file(name, 'py')
    if not (path.exists(fl.path) and filecmp.cmp(fl.path, source_path, shallow=False)):
        partial = '{}.{}.partial'.format(fl.path, os.getpid())
        shutil.copyfile(source_path, partial)
        os.replace(partial, fl.path)
    return fl
