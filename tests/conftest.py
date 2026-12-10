import shutil
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
FIXTURE = ROOT / "tests" / "fixtures" / "sample_events.json.gz"


@pytest.fixture(scope="session")
def spark():
    pyspark = pytest.importorskip("pyspark")  # noqa: F841
    if shutil.which("java") is None:
        pytest.skip("Java is required for Spark tests")
    from pulselake.transform.silver import build_spark
    session = build_spark("pulselake-tests", use_s3=False)
    yield session
    session.stop()


@pytest.fixture
def lake(tmp_path):
    """A local lake laid out like the real one, holding the fixture as one bronze hour."""
    bronze = tmp_path / "bronze" / "date=2025-01-15" / "hour=14"
    bronze.mkdir(parents=True)
    shutil.copy(FIXTURE, bronze / "events.json.gz")
    return {"bronze": str(tmp_path / "bronze"),
            "silver": str(tmp_path / "silver" / "events"),
            "quarantine": str(tmp_path / "quarantine")}
