import shutil
from pathlib import Path

import pytest


@pytest.fixture
def example(tmp_path: Path) -> Path:
    fixtures = Path(__file__).resolve().parents[1] / "examples" / "synthetic"
    shutil.copytree(fixtures / "sql", tmp_path / "sql")
    config = tmp_path / "config.yaml"
    shutil.copyfile(fixtures / "config.yaml", config)
    return config
