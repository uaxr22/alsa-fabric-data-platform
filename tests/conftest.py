import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
os.environ["ALSA_FORCE_LOCAL"] = "1"


@pytest.fixture(scope="session")
def spark():
    from alsa_platform.common.spark import get_spark

    s = get_spark("alsa-tests")
    yield s
    s.stop()
