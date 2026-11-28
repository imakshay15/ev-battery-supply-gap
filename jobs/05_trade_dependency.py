"""Job 05: see src/evsg/analytics/features.py::trade_dependency. Needs Silver (job 01)."""
from _common import as_of, done, policy, setup  # noqa: F401
from evsg.analytics.features import trade_dependency

spark, silver, gold = setup("05_trade_dependency")
done("05_trade_dependency", trade_dependency(spark, silver, gold))
