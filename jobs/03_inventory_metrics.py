"""Job 03: see src/evsg/analytics/features.py::inventory_metrics. Needs Silver (job 01)."""
from _common import as_of, done, policy, setup  # noqa: F401
from evsg.analytics.features import inventory_metrics

spark, silver, gold = setup("03_inventory_metrics")
done("03_inventory_metrics", inventory_metrics(spark, silver, gold, as_of(spark, silver)))
