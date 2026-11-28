"""Job 01: raw -> Bronze Parquet (public Excel) -> Silver (public + OEM + live payloads), with quarantine."""
from _common import config, done, setup
from evsg.analytics.oem_silver import build_oem_silver
from evsg.ingest.bronze import build_bronze
from evsg.transform.silver import build_silver

spark, silver, gold = setup("01_raw_cleaning")
bronze = config.LAKE_DIR / "bronze"
counts = {"bronze": build_bronze(config.RAW_DIR, bronze)["tables"]}
counts.update(build_silver(spark, bronze, silver))
landing = config.LANDING_DIR if config.LANDING_DIR.exists() else None
counts.update(build_oem_silver(spark, config.SYNTHETIC_DIR, silver, landing))
done("01_raw_cleaning", counts)
