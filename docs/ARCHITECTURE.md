# Architecture

## Layers

| Layer | What it holds | Built with | Rule |
|---|---|---|---|
| Raw | Excel files exactly as downloaded, with SHA-256 checksums | files | Never edited |
| Bronze | Same content as Parquet, plus source file and Excel row number | pandas + openpyxl | Nothing cleaned or corrected |
| Silver | Typed, de-duplicated tables. Bad rows go to `quarantine_*` | PySpark | Explicit schemas. Quarantine fails the build |
| Gold | Small decision tables (parquet + CSV) | PySpark | Built only from silver. Built only if validation has no ERROR |
| Serving | MCP tools, dashboard, playbook | pandas (no Spark) | Read-only |

## Decisions and reasons

1. **Excel is read with pandas, Spark starts at silver.** Spark cannot read `.xlsx`. Excel files are small. Bronze keeps the raw values.
2. **Validation sits between silver and gold.** Bad data is stopped before it can reach a dashboard or an LLM.
3. **Serving does not need Spark.** Gold tables are small. A lightweight server starts fast and is easy to test.
4. **Kafka is used for the news feed only.** The registrations and trade files are static, so streaming them adds nothing. News arrives continuously, so a stream is the honest fit.
5. **Delivery is at-least-once, de-duplicated by event id.** The consumer commits offsets only after a file is safely written. Event ids come from a hash of the content, so a replay does not make duplicates.
6. **The LLM never reads raw data and cannot act.** It gets seven read-only tools. A number guard rejects answers with unsupported numbers.
7. **Heuristics are labelled as heuristics.** The risk score and disruption score are transparent weighted formulas with editable weights in `config/policy.toml`. They are not probabilities.
8. **AWS uses IAM roles, not access keys.** The server and the Lambda get roles. SSH is closed. Access is through Session Manager.

## Streaming path

```
news JSONL ──producer──> Kafka (3 partitions) ──consumer──> JSONL batches ──> S3 bronze/news
                          each partition gets an END marker      │
                                                                 └─> Spark Structured Streaming (classifier) ──> data/events/ ──> get_disruptions
```

The consumer stops only when **every** partition has sent its END marker. A simpler loop that stops at the first marker loses the messages still waiting in other partitions. A test covers this.
