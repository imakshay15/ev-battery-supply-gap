"""Job 06: see src/evsg/analytics/features.py::disruption_features. Needs Silver (job 01)."""
from _common import as_of, done, policy, setup  # noqa: F401
from evsg.analytics.features import disruption_features

spark, silver, gold = setup("06_disruption_features")
done("06_disruption_features", disruption_features(spark, silver, gold, as_of(spark, silver), policy()['thresholds']['disruption_scale']))
