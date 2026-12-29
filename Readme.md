# End-to-End AWS Pharmaceutical Sales ETL & Incentive Analytics Pipeline

An end-to-end serverless data engineering pipeline that generates synthetic pharmaceutical sales data, validates and lands it in Amazon S3, transforms it into a curated star schema, and surfaces commercial and sales-rep incentive analytics in **Power BI** via **Amazon Athena**.

---

## Architecture & Workflow

1. **Synthetic Data Generation (`Python` + `Faker`)**
   - Generates realistic pharmaceutical transactions, products, territories, sales reps, and monthly target/incentive data.
2. **Ingestion & Event-Driven Validation (`S3` + `EventBridge` + `Lambda` + `SQS`)**
   - Raw files land in `s3://<bucket>/raw/`.
   - **EventBridge** triggers an **AWS Lambda** validation handler (`schemas.py` / `handler.py`) to enforce schema and data-quality checks.
   - Valid records route to `validated/`; malformed records route to `quarantine/` with validation audit logs in `_logs/validation/` and failures pushed to an **SQS Dead-Letter Queue (DLQ)**.
3. **Transformation & Curation (`AWS Glue` / `dbt` / `Athena`)**
   - Curated marts are exposed in Athena schema **`pharma_data_44_curated_marts`** as a star schema:
     - **Facts & Bridges:** `fact_sales`, `fct_rep_incentives`, `int_rep_attainment`
     - **Dimensions & Reference:** `dim_date`, `dim_product`, `dim_territory`, `dim_rep`, `incentive_slabs`
4. **Infrastructure as Code (`Terraform`)**
   - Provisions S3 bucket prefixes, IAM roles/policies, Lambda functions, EventBridge rules, SQS DLQ, and Glue resources.
5. **BI & Reporting (`Power BI Desktop` via Athena ODBC)**
   - Imported into Power BI in **Import** mode to power a 2-page interactive dashboard.

---

## Data Model (Power BI)

All relationships are **1-to-many**, **Single** cross-filter direction:

| From (1) | To (Many) | Key | Notes |
| --- | --- | --- | --- |
| `dim_date[date_key]` | `fact_sales[date_key]` | `date_key` | `month_name` sorted by `calendar_month` |
| `dim_product[product_id]` | `fact_sales[product_id]` | `product_id` | Therapeutic area & list price |
| `dim_territory[territory_id]` | `fact_sales[territory_id]` | `territory_id` | Zone & territory hierarchy |
| `dim_rep[rep_id]` | `fact_sales[rep_id]` | `rep_id` | Active rep attributes (`email` & `hire_date` pruned) |
| `dim_rep[rep_id]` | `fct_rep_incentives[rep_id]` | `rep_id` | Monthly rep attainment & payouts |

*`incentive_slabs` and `int_rep_attainment` are kept as disconnected reference/audit tables to avoid ambiguous filter paths.*

### Core DAX Measures

```dax
Total Net Sales = SUM(fact_sales[net_sales_amount])
Total Orders    = DISTINCTCOUNT(fact_sales[transaction_id])
AOV             = DIVIDE([Total Net Sales], [Total Orders], 0)
Total Units     = SUM(fact_sales[quantity])
Total Target    = SUM(fct_rep_incentives[target_amount])
Total Payout    = SUM(fct_rep_incentives[incentive_payout_amount])
Avg Attainment  = DIVIDE(SUM(fct_rep_incentives[actual_sales_amount]), [Total Target], 0)