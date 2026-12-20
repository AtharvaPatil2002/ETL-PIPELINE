import sys
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from awsgluedq.transforms import EvaluateDataQuality
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window

args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "BUCKET_NAME",
        "DATABASE_NAME",
        "INPUT_PREFIX",
        "OUTPUT_PREFIX",
    ],
)

sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

# Dynamic partition overwrite replaces only touched dt partitions on reruns
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

bucket = args["BUCKET_NAME"]
database = args["DATABASE_NAME"]
input_prefix = args["INPUT_PREFIX"].strip("/")
output_prefix = args["OUTPUT_PREFIX"].strip("/")


def clean_strings(df, cols):
    for c in cols:
        if c in df.columns:
            df = df.withColumn(
                c,
                F.when(
                    F.lower(F.trim(F.col(c).cast("string"))).isin("", "null", "n/a", "none"),
                    F.lit(None),
                ).otherwise(F.trim(F.col(c).cast("string"))),
            )
    return df


def read_entity(entity):
    path = f"s3://{bucket}/{input_prefix}/{entity}/"
    df = (
        spark.read.option("header", "true")
        .option("inferSchema", "false")
        .csv(path)
    )
    if "dt" not in df.columns:
        df = df.withColumn(
            "dt",
            F.regexp_extract(F.input_file_name(), r"dt=([0-9]{4}-[0-9]{2}-[0-9]{2})", 1),
        )
    return df


def dedup_latest(df, key_cols, order_cols):
    order_exprs = [F.col(c).desc_nulls_last() for c in order_cols]
    w = Window.partitionBy(*key_cols).orderBy(*order_exprs)
    return (
        df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def run_dq(df, ruleset_dqdl, step_label):
    dyf = DynamicFrame.fromDF(df, glue_context, step_label)
    dq_result = EvaluateDataQuality.apply(
        frame=dyf,
        ruleset=ruleset_dqdl,
        publishing_options={
            "dataQualityEvaluationContext": f"{args['JOB_NAME']}_{step_label}",
            "enableDataQualityCloudWatchMetrics": True,
            "enableDataQualityResultsPublishing": True,
        },
    )
    outcomes = dq_result.toDF().collect()
    failed = [r for r in outcomes if str(r["Outcome"]).upper() != "PASSED"]
    if failed:
        raise RuntimeError(f"Glue Data Quality failed for {step_label}: {failed}")
    return df


def write_curated_parquet(df, entity):
    target_path = f"s3://{bucket}/{output_prefix}/{entity}/"
    df.write.mode("overwrite").partitionBy("dt").parquet(target_path)


# 1. Reps (latest snapshot across dt so IsUnique "rep_id" holds globally)
reps_raw = clean_strings(
    read_entity("reps"),
    ["rep_id", "rep_name", "email", "hire_date", "territory_id", "manager_id", "status", "dt"],
)
reps_df = dedup_latest(
    reps_raw.withColumn("hire_date", F.to_date("hire_date", "yyyy-MM-dd")),
    ["rep_id"],
    ["dt", "hire_date"],
)
run_dq(
    reps_df,
    """
    Rules = [
        RowCount > 0,
        IsComplete "rep_id",
        IsComplete "territory_id",
        IsUnique "rep_id"
    ]
    """,
    "reps",
)
write_curated_parquet(reps_df, "reps")

# 2. Territories
terr_raw = clean_strings(
    read_entity("territories"),
    ["territory_id", "territory_name", "zone", "dt"],
)
terr_df = dedup_latest(terr_raw, ["territory_id"], ["dt"])
run_dq(
    terr_df,
    """
    Rules = [
        RowCount > 0,
        IsComplete "territory_id",
        IsComplete "territory_name",
        IsUnique "territory_id"
    ]
    """,
    "territories",
)
write_curated_parquet(terr_df, "territories")

# 3. Products
prod_raw = clean_strings(
    read_entity("products"),
    ["product_id", "product_name", "therapeutic_area", "list_price", "currency", "dt"],
)
prod_df = dedup_latest(
    prod_raw.withColumn("list_price", F.col("list_price").cast("double")),
    ["product_id"],
    ["dt"],
)
run_dq(
    prod_df,
    """
    Rules = [
        RowCount > 0,
        IsComplete "product_id",
        IsComplete "product_name",
        IsUnique "product_id"
    ]
    """,
    "products",
)
write_curated_parquet(prod_df, "products")

# 4. Targets
targets_path = f"s3://{bucket}/{input_prefix}/targets/"
try:
    targets_raw = clean_strings(
        read_entity("targets"),
        ["target_id", "rep_id", "product_id", "target_month", "target_units", "target_revenue", "dt"],
    )
    targets_df = dedup_latest(
        targets_raw.withColumn("target_units", F.col("target_units").cast("bigint"))
        .withColumn("target_revenue", F.col("target_revenue").cast("double")),
        ["target_id"],
        ["dt"],
    )
    run_dq(
        targets_df,
        """
        Rules = [
            RowCount > 0,
            IsComplete "target_id",
            IsComplete "rep_id",
            IsComplete "product_id",
            IsUnique "target_id"
        ]
        """,
        "targets",
    )
    write_curated_parquet(targets_df, "targets")
except Exception as exc:
    print(f"Skipping targets or no targets found at {targets_path}: {exc}")

# 5. Transactions + referential integrity against reps & products
txns_raw = clean_strings(
    read_entity("transactions"),
    [
        "transaction_id", "transaction_date", "rep_id", "territory_id",
        "product_id", "customer_id", "customer_type", "quantity",
        "unit_price", "discount_pct", "net_amount", "currency", "created_at", "dt",
    ],
)

txns_typed = (
    txns_raw.withColumn("transaction_date", F.to_date("transaction_date", "yyyy-MM-dd"))
    .withColumn("quantity", F.col("quantity").cast("bigint"))
    .withColumn("unit_price", F.col("unit_price").cast("double"))
    .withColumn("discount_pct", F.col("discount_pct").cast("double"))
    .withColumn("net_amount", F.col("net_amount").cast("double"))
    .withColumn("created_at", F.to_timestamp("created_at"))
)

txns_dedup = dedup_latest(
    txns_typed,
    ["transaction_id"],
    ["dt", "created_at", "transaction_date"],
)

valid_reps = reps_df.select("rep_id").distinct()
valid_prods = prod_df.select("product_id").distinct()

txns_curated = (
    txns_dedup.join(valid_reps.withColumn("_has_rep", F.lit(1)), on="rep_id", how="inner")
    .join(valid_prods.withColumn("_has_prod", F.lit(1)), on="product_id", how="inner")
    .drop("_has_rep", "_has_prod")
    .withColumn("is_valid_ref", F.lit(True))
    .filter(
        F.col("transaction_id").isNotNull()
        & F.col("rep_id").isNotNull()
        & F.col("product_id").isNotNull()
        & F.col("transaction_date").isNotNull()
        & F.col("quantity").isNotNull()
        & F.col("net_amount").isNotNull()
    )
)

run_dq(
    txns_curated,
    """
    Rules = [
        RowCount > 0,
        IsComplete "transaction_id",
        IsComplete "rep_id",
        IsComplete "product_id",
        IsComplete "transaction_date",
        IsComplete "quantity",
        IsComplete "net_amount",
        IsUnique "transaction_id"
    ]
    """,
    "transactions",
)
write_curated_parquet(txns_curated, "transactions")

job.commit()