"""Job 02: see src/evsg/analytics/features.py::demand_features. Needs Silver (job 01)."""
from _common import as_of, done, policy, setup  # noqa: F401
from evsg.analytics.features import demand_features

spark, silver, gold = setup("02_demand_features")
done("02_demand_features", demand_features(spark, silver, gold, as_of(spark, silver), int(policy()['product_thresholds']['horizon_days'])))
