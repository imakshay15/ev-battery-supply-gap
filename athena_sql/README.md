# Athena example queries (Gold layer)

Run in the `ev-supply-gap` workgroup against the `ev_supply_gap_gold` database. Table names are the
folder names under `s3://<bucket>/gold/` (the crawler uses one table per folder). Terraform saves each
file as an Athena "named query". The workgroup enforces encrypted results and a 100 MB scan limit.

| File | Question | Data |
|---|---|---|
| 01 | EV registrations per year | real (VAHAN) |
| 02 | Top states in the latest year | real (VAHAN) |
| 03 | Import concentration (top origin share, HHI) per year | real (TradeStat, 13 countries, value) |
| 04 | Monthly import value trend | real (TradeStat) |
| 05 | Origin countries in the latest year | real (TradeStat) |
| 06 | Product supply risk table | synthetic OEM demo + real trade concentration |
| 07 | Inbound shipments that arrive too late | synthetic |
| 08 | Supplier performance and spare capacity | synthetic |
