"""Job 08: gold_product_supply_risk (SG-1 in Spark, RS-2 risk, drivers, actions). Needs jobs 02-07.
Run validation first (python -m evsg.pipeline validate): this script does not bypass the gate."""
import json
import sys

from _common import as_of, config, done, policy, setup
from evsg.analytics.supply_risk import build_supply_risk

report = config.OUTPUT_DIR / "validation_report.json"
if not report.exists() or json.loads(report.read_text())["summary"]["errors"]:
    sys.exit("Validation report missing or has ERRORs: refusing to publish the product table.")
spark, silver, gold = setup("08_supply_risk_table")
done("08_supply_risk_table", build_supply_risk(spark, silver, gold, as_of(spark, silver), policy()))
