import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tests"))


@pytest.fixture(scope="session")
def spark():
    from evsg.spark import get_spark
    return get_spark("evsg-tests")


@pytest.fixture(scope="session")
def pipeline_run(tmp_path_factory, spark):
    """Run the real pipeline once on the real raw files. Many tests share the result."""
    from evsg import pipeline
    base = tmp_path_factory.mktemp("run")
    code = pipeline.run("all", raw_dir=ROOT / "data" / "raw", lake_dir=base / "lake", output_dir=base / "output")
    assert code == 0, "pipeline failed on the real data"
    return {"lake": base / "lake", "out": base / "output", "gold": base / "lake" / "gold",
            "silver": base / "lake" / "silver", "bronze": base / "lake" / "bronze"}


@pytest.fixture(scope="session")
def store(pipeline_run, tmp_path_factory):
    from evsg.mcp_server.store import GoldStore
    return GoldStore(pipeline_run["gold"], pipeline_run["out"], tmp_path_factory.mktemp("no_events"))
