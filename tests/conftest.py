import tempfile
from pathlib import Path

import pytest
from mail_stand_ins import cluster, database, process, records  # noqa: F401


@pytest.fixture
def short_socket_dir():
    """A directory whose path leaves room for a tmux socket, which tmp_path may not."""
    with tempfile.TemporaryDirectory(dir="/tmp") as path:
        yield Path(path)
