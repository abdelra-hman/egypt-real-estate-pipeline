from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Ensure schemas exist
spark.sql("CREATE SCHEMA IF NOT EXISTS real_estate.bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS real_estate.silver")

VOLUME_DIR = "/Volumes/real_estate/raw/propertyfinder"
LISTINGS_CSV = f"{VOLUME_DIR}/propertyfinder_apartments_53.csv"
HISTORY_CSV = f"{VOLUME_DIR}/propertyfinder_price_history.csv"

BRONZE_LISTINGS_TABLE = "real_estate.bronze.pf_listings_raw"
BRONZE_HISTORY_TABLE = "real_estate.bronze.pf_price_history_raw"

# ---------------------------------------------------------------------------
# 1. Ingest Listings (Incremental via record_hash)
# ---------------------------------------------------------------------------
raw_df = (
    spark.read
    .option("header", "true")
    .option("encoding", "UTF-8")
    .option("quote", '"')
    .option("escape", '"')
    .option("multiLine", "true")
    .csv(LISTINGS_CSV)
)

# Clean UTF-8 BOM and whitespace from column names
raw_df = raw_df.toDF(*[c.lstrip("\ufeff").strip() for c in raw_df.columns])
raw_df = raw_df.filter(F.col("listing_id").isNotNull() & (F.trim(F.col("listing_id")) != ""))

hash_cols = [c for c in raw_df.columns if c != "scraped_at"]
staged_df = (
    raw_df
    .withColumn(
        "record_hash",
        F.sha2(
            F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("__NULL__")) for c in hash_cols]),
            256,
        ),
    )
    .withColumn("bronze_ingested_at", F.current_timestamp())
    .withColumn("source_file", F.lit(LISTINGS_CSV))
)

if spark.catalog.tableExists(BRONZE_LISTINGS_TABLE):
    w = Window.partitionBy("listing_id").orderBy(F.col("bronze_ingested_at").desc())
    latest_bronze = (
        spark.table(BRONZE_LISTINGS_TABLE)
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .select(F.col("listing_id"), F.col("record_hash").alias("existing_hash"))
    )

    to_insert_df = (
        staged_df.alias("src")
        .join(latest_bronze.alias("tgt"), on="listing_id", how="left")
        .filter(
            F.col("tgt.existing_hash").isNull()
            | (F.col("src.record_hash") != F.col("tgt.existing_hash"))
        )
        .withColumn(
            "bronze_change_type",
            F.when(F.col("tgt.existing_hash").isNull(), F.lit("NEW")).otherwise(F.lit("UPDATED")),
        )
        .drop("existing_hash")
    )
else:
    to_insert_df = staged_df.withColumn("bronze_change_type", F.lit("NEW"))

to_insert_df.cache()
new_rows_count = to_insert_df.count()

if new_rows_count > 0:
    (
        to_insert_df.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(BRONZE_LISTINGS_TABLE)
    )
    counts = {r["bronze_change_type"]: r["count"] for r in to_insert_df.groupBy("bronze_change_type").count().collect()}
    print(f"[BRONZE LISTINGS] Appended {new_rows_count:,} row(s) -> {counts}")
else:
    print("[BRONZE LISTINGS] No new or updated rows detected.")

to_insert_df.unpersist()

# ---------------------------------------------------------------------------
# 2. Ingest Price/Area Change History (Append new events only)
# ---------------------------------------------------------------------------
try:
    raw_hist_df = (
        spark.read
        .option("header", "true")
        .option("encoding", "UTF-8")
        .option("quote", '"')
        .option("escape", '"')
        .csv(HISTORY_CSV)
    )
    raw_hist_df = raw_hist_df.toDF(*[c.lstrip("\ufeff").strip() for c in raw_hist_df.columns])
    raw_hist_df = (
        raw_hist_df
        .filter(F.col("listing_id").isNotNull() & (F.trim(F.col("listing_id")) != ""))
        .withColumn("bronze_ingested_at", F.current_timestamp())
    )

    if spark.catalog.tableExists(BRONZE_HISTORY_TABLE):
        existing_hist = spark.table(BRONZE_HISTORY_TABLE).select("listing_id", "field_changed", "detected_at")
        new_hist_df = raw_hist_df.join(
            existing_hist,
            on=["listing_id", "field_changed", "detected_at"],
            how="left_anti",
        )
    else:
        new_hist_df = raw_hist_df

    hist_count = new_hist_df.count()
    if hist_count > 0:
        (
            new_hist_df.write
            .format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(BRONZE_HISTORY_TABLE)
        )
        print(f"[BRONZE HISTORY] Appended {hist_count:,} new row(s).")
    else:
        print("[BRONZE HISTORY] No new history rows.")
except Exception as e:
    print(f"[BRONZE HISTORY] Skipped or empty ({e})")