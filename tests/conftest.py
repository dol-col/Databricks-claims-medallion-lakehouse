
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))


@pytest.fixture(scope="session")
def spark():
    from claims_lakehouse.spark_local import get_spark

    s = get_spark("tests")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def landing(tmp_path_factory):
    from claims_lakehouse import datagen

    d = tmp_path_factory.mktemp("landing")
    stats = datagen.generate(d, n_per_tenant=100)
    return d, stats


@pytest.fixture(scope="session")
def delta_spark(spark, tmp_path_factory):
    """Reuse the Delta-enabled session configured by the spark fixture."""
    probe = str(tmp_path_factory.mktemp("probe") / "t")

    try:
        spark.range(1).write.format("delta").save(probe)
    except Exception as e:
        pytest.skip(f"Delta Lake unavailable: {type(e).__name__}: {e}")

    return spark
