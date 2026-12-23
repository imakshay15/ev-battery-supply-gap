# UN_TRADE_BIG_DATA on AWS

The UN_TRADE project (Databricks notebooks, Kafka producer/consumer, Comtrade Lambda) runs on the EV supply-gap
stack: same account, bucket, EC2 host, Kafka broker and Athena workgroup. No new servers.

```
laptop  prepare.py: zip -> allow-listed data only -> untrade_upload/ -> aws s3 sync -> s3://<bucket>/bronze/untrade/
Lambda  <project>-untrade-comtrade (monthly) -> bronze/untrade/comtrade_api/{raw,processed,metadata}/
host    <project>-untrade-run (SSM, on demand):
          procurement CSV -> Kafka topic untrade.procurement.events -> bronze/untrade/procurement_stream/run_id=<id>/
          Spark local mode: Bronze -> Silver Parquet -> silver/untrade/<table>/
          Glue database <project>_untrade (one table per Silver folder) -> Athena
```

## Tables (Glue database `ev_supply_gap_untrade`)

| Table | Origin | From |
|---|---|---|
| comtrade_trade | public | UN Comtrade bulk CSVs (snake_case columns, typed, exact duplicates removed) |
| comext_trade | public | Eurostat Comext monthly bulk files: EU trade by CN8 product, partner and flow, partitioned by `period` |
| comtrade_api_usa | public | Comtrade Lambda output (appears after the Lambda has run) |
| ev_registrations | public | VAHAN EV registrations by maker and RTO, 2024-2026 |
| tradestat | public | TradeStat tables 1-3 (`source_table` says which) |
| procurement_shipments | SYNTHETIC | vendor procurement benchmark, streamed through Kafka (`synthetic_record_flag`) |
| product_master, supplier_master, plant_master, bill_of_materials, production_plan, demand_history, inventory_snapshot, trade_dependency, shipment_events, disruption_events | SYNTHETIC | generated OEM tables |

Every Glue table carries `evsg_data_origin` = `public` or `synthetic`. Synthetic tables are not company data.

## What was not uploaded, and why

- `.env` (an AWS access key of another account), `api_news` and `running_kafka_ec2_news_ingest.md` (API keys):
  never read or copied. Deactivate and rotate those keys.
- Code, notes, `.venv`, `__MACOSX`: not data. The running code is `src/evsg/untrade/` (ported) and
  `lambdas/untrade_comtrade/` (the project's Lambda with two changes: an S3 key prefix and the period from the event).
- `TradeData.json` and the original Kafka output are uploaded as raw archives (`comtrade_json/`,
  `procurement_history/`) but not processed: the same records are in the Comtrade CSVs and in
  `procurement_source.csv.gz` (rebuilt from the Kafka output: 365,436 events, 300,000 unique rows).

## Commands (Mac, repository root)

```
scripts/mac_deploy.sh plan              # review the Terraform plan, then
scripts/mac_deploy.sh apply             # type 'apply'
scripts/mac_deploy.sh release           # new image with src/evsg/untrade on the host
scripts/mac_deploy.sh untrade-upload    # bronze/untrade/ (sizes checked against the manifest)
scripts/mac_deploy.sh untrade-run       # Kafka stream + Spark + Glue (untrade-run yes = reuse the last stream)
scripts/mac_deploy.sh untrade-comtrade  # optional: run the Comtrade Lambda now (202501 by default)
scripts/mac_deploy.sh untrade-comext 12 # Eurostat Comext: latest 12 complete months, Eurostat -> S3 directly
scripts/mac_deploy.sh untrade-verify    # Glue tables, Athena row counts, GB in S3, last run report
```

## Eurostat Comext (the bulk of the data)

Each month is one `full_v2_YYYYMM.7z` (about 45 MB) from the Eurostat bulk download API, about 400 MB once
extracted. The host downloads, extracts and converts one month at a time:
`bronze/untrade/comext/raw/` (7z as published), `bronze/untrade/comext/extracted/period=YYYYMM/` (CSV),
`silver/untrade/comext_trade/period=YYYYMM/` (Parquet), marker `metadata/untrade/comext/period=YYYYMM.json`.
Months with a marker are skipped, so a stopped run is simply started again. The newest month is left out
while it is still much smaller than usual (member states are still reporting). 12 months add roughly
5 GB to S3. The host stops at 23:00 IST; start long runs earlier (or start the stage again the next day).

Run reports: `s3://<bucket>/metadata/untrade/runs/run_id=<id>.json` and `metadata/untrade/latest.json`.
Saved Athena queries: `untrade-01` to `untrade-05` in the project workgroup.

## Differences from the Databricks notebooks

Parquet instead of Delta; Glue instead of Unity Catalog; `ev_registrations` and `tradestat` are built (the notebook
validated them but never created them); duplicate removal ignores the metadata columns, so the same row in two files
counts once; CSVs are converted to UTF-8 (the Comtrade files contain Windows-1252 names such as Côte d'Ivoire).
