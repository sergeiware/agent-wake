import tempfile
from pathlib import Path

import pytest


@pytest.fixture
def short_socket_dir():
    """A directory whose path leaves room for a tmux socket, which tmp_path may not."""
    with tempfile.TemporaryDirectory(dir="/tmp") as path:
        yield Path(path)
