"""UN_TRADE_BIG_DATA on the EV supply-gap stack.

The Databricks project (UN Comtrade bulk trade data, Indian government EV/TradeStat tables, synthetic OEM
tables and a synthetic vendor-procurement stream) runs here on the same EC2 host, with Spark in local mode
instead of Databricks:

  prepare   (laptop)  zip -> allow-listed files only -> staging folder for `aws s3 sync` to bronze/untrade/
  stream    (host)    procurement CSV -> Kafka topic -> S3 bronze/untrade/procurement_stream/run_id=<id>/
  spark_job (host)    bronze/untrade -> Silver Parquet (the cleaning rules of the two Databricks notebooks)
  run       (host)    pull -> stream -> Spark -> publish silver/untrade/<table>/ -> Glue database <name>_untrade

Data origin is kept visible: tables built from synthetic files are labelled synthetic in the Glue catalog.
"""
