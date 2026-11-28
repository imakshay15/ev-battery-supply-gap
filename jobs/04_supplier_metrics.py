"""Job 04: see src/evsg/analytics/features.py::supplier_metrics. Needs Silver (job 01)."""
from _common import as_of, done, policy, setup  # noqa: F401
from evsg.analytics.features import supplier_metrics

spark, silver, gold = setup("04_supplier_metrics")
done("04_supplier_metrics", supplier_metrics(spark, silver, gold, as_of(spark, silver)))
