## Phase 3 Athena Benchmark (Parquet vs. CSV)

Query: `SELECT product_id, SUM(net_amount) AS total_net_amount, SUM(quantity) AS total_units FROM ... WHERE dt = '2026-12-03' GROUP BY product_id ORDER BY total_net_amount DESC;`

| Metric | CSV (`validated/transactions/`) | Partitioned Parquet (`curated/transactions/`) |
| :--- | :--- | :--- |
| Data Scanned | `22,555 B` (~22.03 KB) | `1,412 B` (~1.38 KB) |
| Query Duration | `520 ms` | `547 ms` |
| Est. Cost (@ $5 / TB) | `~$0.00 (1.13e-7 USD)` | `~$0.00 (7.06e-9 USD)` |