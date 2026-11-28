"""Job 07: see src/evsg/analytics/features.py::port_weather_features. Needs Silver (job 01)."""
from _common import as_of, done, policy, setup  # noqa: F401
from evsg.analytics.features import port_weather_features

spark, silver, gold = setup("07_port_weather_features")
done("07_port_weather_features", port_weather_features(spark, silver, gold, as_of(spark, silver)))
