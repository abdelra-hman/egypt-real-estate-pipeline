from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ============================================================================
# CONFIGURATION
# 1) Run ONCE with True to rebuild Silver from Bronze cleanly.
# 2) Change back to False and Save for all future incremental runs.
# ============================================================================
REBUILD_SILVER_FROM_BRONZE = False

BRONZE_LISTINGS = "real_estate.bronze.pf_listings_raw"
BRONZE_HISTORY = "real_estate.bronze.pf_price_history_raw"

SILVER_LISTINGS = "real_estate.silver.pf_listings"
SILVER_HISTORY = "real_estate.silver.pf_price_history"

<<<<<<< HEAD
df_incoming = (
    df_latest
    .withColumn("price_egp_clean", F.expr("try_cast(regexp_replace(price_egp, '[^0-9.]', '') as double)"))
    .withColumn("area_clean", F.expr("try_cast(area_value as double)"))
    .withColumn("bedrooms_clean", F.expr("try_cast(regexp_replace(bedrooms, '[^0-9]', '') as int)"))
    .withColumn("bathrooms_clean", F.expr("try_cast(regexp_replace(bathrooms, '[^0-9]', '') as int)"))
    .withColumn("lat_clean", F.expr("try_cast(lat as double)"))
    .withColumn("lon_clean", F.expr("try_cast(lon as double)"))
    .withColumn("listed_date_clean", F.expr("try_cast(listed_date as date)"))
    .withColumn("scraped_at_ts", F.expr("try_cast(scraped_at as timestamp)"))
    .filter((F.col("price_egp_clean") > 0) & (F.col("area_clean") >= 30))
    .withColumn("is_shifted", F.col("scraped_at_ts").isNull())
    .withColumn("payment_method", F.when(F.col("is_shifted"), F.lit(None)).otherwise(F.col("payment_method")))
    .withColumn("broker_name", F.when(F.col("is_shifted"), F.lit(None)).otherwise(F.col("broker_name")))
    .withColumn("agent_name", F.when(F.col("is_shifted"), F.lit(None)).otherwise(F.col("agent_name")))
    .withColumn("scraped_at", F.when(F.col("is_shifted"), F.col("ingestion_timestamp").cast("string")).otherwise(F.col("scraped_at")))
    .withColumn("price_per_sqm", F.round(F.col("price_egp_clean") / F.col("area_clean"), 2))
    .select(
        "listing_id",
        "title",
        "detail_url",
        "category",
        "property_type",
        "offering_type",
        "completion_status",
        F.col("price_egp_clean").alias("price_egp"),
        "price_period",
        F.col("area_clean").alias("area_value"),
        "area_unit",
        "price_per_sqm",
        F.col("bedrooms_clean").alias("bedrooms"),
        F.col("bathrooms_clean").alias("bathrooms"),
        "furnished",
        "city",
        "town",
        "district",
        "subdistrict",
        F.col("lat_clean").alias("lat"),
        F.col("lon_clean").alias("lon"),
        "payment_method",
        "broker_name",
        "agent_name",
        F.col("listed_date_clean").alias("listed_date"),
        "scraped_at",
        "ingestion_timestamp"
=======
EXCLUDED_HASH_COLS = {
    "scraped_at",
    "scraped_at_ts",
    "bronze_ingested_at",
    "bronze_change_type",
    "source_file",
    "record_hash",
    "silver_hash",
    "effective_from",
    "effective_to",
    "is_current",
    "silver_processed_at",
}

if REBUILD_SILVER_FROM_BRONZE:
    print("[SILVER REBUILD] Dropping existing Silver tables to apply updated rules across all historical data...")
    spark.sql(f"DROP TABLE IF EXISTS {SILVER_LISTINGS}")
    spark.sql(f"DROP TABLE IF EXISTS {SILVER_HISTORY}")

# ============================================================================
# HELPER FUNCTIONS
# ============================================================================
def clean_str(col_name):
    trimmed = F.trim(F.col(col_name))
    return F.when(trimmed == "", F.lit(None).cast("string")).otherwise(trimmed)

def normalize_egypt_phone_col(col_expr):
    digits = F.regexp_replace(F.trim(col_expr), r"[^0-9]", "")
    return (
        F.when(col_expr.isNull() | (digits == ""), F.lit(None).cast("string"))
        # استبعاد الأرقام الوهمية مثل +0000000000 أو تكرار نفس الرقم
        .when(digits.rlike(r"^([0-9])\1+$"), F.lit(None).cast("string"))
        # موبايل دولي بـ 0020 -> +201xxxxxxxxx (13 خانة)
        .when(digits.rlike(r"^00201[0125][0-9]{8}$"), F.concat(F.lit("+"), F.substring(digits, 3, 12)))
        # موبايل دولي بـ 20 أو +20 -> +201xxxxxxxxx (13 خانة)
        .when(digits.rlike(r"^201[0125][0-9]{8}$"), F.concat(F.lit("+"), digits))
        # موبايل محلي 11 رقم بـ 01 -> +201xxxxxxxxx (13 خانة)
        .when(digits.rlike(r"^01[0125][0-9]{8}$"), F.concat(F.lit("+2"), digits))
        # موبايل 10 أرقام ناقص صفر البداية 1xxxxxxxxx -> +201xxxxxxxxx (13 خانة)
        .when(digits.rlike(r"^1[0125][0-9]{8}$"), F.concat(F.lit("+20"), digits))
        # أي صيغة أخرى (أرضي 12 خانة أو أرقام غير صالحة) -> NULL لضمان توحيد الـ 13 خانة
        .otherwise(F.lit(None).cast("string"))
>>>>>>> c4cf58a (Add Changes)
    )

def normalize_furnished_col(col_expr):
    f = F.lower(F.trim(col_expr))
    return (
        F.when(f.isNull() | (f == "") | (f == "no"), F.lit("No"))
        .when(f.isin("yes", "furnished"), F.lit("Yes"))
        .when(f.isin("partly", "partly furnished", "semi-furnished", "semi furnished"), F.lit("Partly Furnished"))
        .otherwise(F.initcap(f))
    )

def normalize_completion_col(col_expr):
    c = F.lower(F.trim(col_expr))
    return (
        F.when(
            c.isNull()
            | (c == "")
            | c.isin("offplan", "off-plan", "off plan", "off_plan", "off_plan_primary", "off_plan_resale")
            | c.startswith("off_plan")
            | c.startswith("off-plan"),
            F.lit("Off-plan"),
        )
        .when(
            c.isin("completed", "completed_primary", "completed_resale", "ready")
            | c.startswith("completed"),
            F.lit("Completed"),
        )
        .otherwise(F.initcap(c))
    )

def normalize_payment_col(col_expr):
    p = F.lower(F.trim(col_expr))
    return (
        F.when(p.isNull() | (p == "") | (p == "cash"), F.lit("Cash"))
        .when(p == "installments", F.lit("Installments"))
        .when(p.contains("cash") & p.contains("installments"), F.lit("Cash | Installments"))
        .otherwise(F.initcap(p))
    )

def compute_silver_hash(df):
    tracked_cols = [c for c in df.columns if c not in EXCLUDED_HASH_COLS]
    return F.sha2(
        F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("__NULL__")) for c in tracked_cols]),
        256,
    )

def to_slug(col_expr):
    return F.regexp_replace(
        F.regexp_replace(F.lower(F.trim(col_expr)), r"[^a-z0-9]+", "-"),
        r"^-+|-+$",
        "",
    )

def strip_slug_prefix(slug_col, prefix_slug_col):
    return (
        F.when(prefix_slug_col.isNull() | (prefix_slug_col == ""), slug_col)
        .when(slug_col == prefix_slug_col, F.lit(""))
        .when(
            slug_col.startswith(F.concat(prefix_slug_col, F.lit("-"))),
            F.substring(slug_col, F.length(prefix_slug_col) + 2, 1000),
        )
        .otherwise(slug_col)
    )

def slug_to_title(slug_col):
    cleaned = F.trim(F.regexp_replace(slug_col, "-", " "))
    return F.when((cleaned == "") | cleaned.isNull(), F.lit(None).cast("string")).otherwise(F.initcap(cleaned))

# Sorted longest-first so compound town names match before shorter prefixes
KNOWN_TOWN_SLUGS = sorted(
    [
        "new-cairo-city", "sheikh-zayed-city", "6-october-city", "new-capital-city",
        "10th-of-ramadan-city", "new-heliopolis-city", "new-damietta-city", "new-mansoura-city",
        "new-alamein-city", "hadayek-al-ahram", "hadayek-october", "mostakbal-city",
        "shorouk-city", "madinaty", "rehab-city", "el-rehab", "badr-city", "obour-city",
        "nasr-city", "heliopolis-masr-el-gedida", "heliopolis", "maadi", "zamalek",
        "dokki", "mohandessin", "agouza", "haram", "faisal", "mokattam", "katameya",
        "ain-sokhna", "al-ain-al-sokhna", "north-coast-resorts", "mersea",
        "ras-el-hekma", "ras-al-hekma", "al-alamein", "sidi-abdel-rahman",
        "el-gouna", "sahl-hasheesh", "makadi-bay", "soma-bay", "hurghada",
        "sharm-el-sheikh", "dahab", "mansoura", "talkha", "mit-ghamr", "tanta",
        "mahalla", "zagazig", "ismailia", "port-said", "suez", "damietta",
        "ras-el-bar", "kafr-el-sheikh", "baltim", "banha", "qalyub", "shoubra-el-kheima",
        "minya", "new-minya", "asyut", "new-asyut", "sohag", "qena", "luxor", "aswan",
        "borg-el-arab", "smouha", "gleem", "stanley", "miami", "sidi-gaber", "kafr-abdo",
        "laurent", "san-stefano", "mandara", "montazah", "agamy", "king-mariout",
    ],
    key=len,
    reverse=True,
)

# ============================================================================
# 1. PROCESS LISTINGS BATCH-BY-BATCH IN CHRONOLOGICAL ORDER
# ============================================================================
bronze_all = spark.table(BRONZE_LISTINGS)

if spark.catalog.tableExists(SILVER_LISTINGS):
    last_ts = spark.table(SILVER_LISTINGS).agg(F.max("bronze_ingested_at").alias("max_ts")).collect()[0]["max_ts"]
    if last_ts is not None:
        bronze_all = bronze_all.filter(F.col("bronze_ingested_at") > F.lit(last_ts))

batch_timestamps = [
    r["bronze_ingested_at"]
    for r in bronze_all.select("bronze_ingested_at").distinct().orderBy("bronze_ingested_at").collect()
]

if not batch_timestamps:
    print("[SILVER LISTINGS] No new Bronze rows to process.")
else:
    for batch_ts in batch_timestamps:
        raw_batch = bronze_all.filter(F.col("bronze_ingested_at") == F.lit(batch_ts))

<<<<<<< HEAD
df_check = spark.read.table("real_estate.silver.cleaned_listings")
print(f"Current active listings: {df_check.filter(F.col('is_current') == True).count()}")
print(f"Historical (closed) rows: {df_check.filter(F.col('is_current') == False).count()}")
=======
        w_batch = Window.partitionBy("listing_id").orderBy(
            F.col("scraped_at").desc_nulls_last(),
            F.col("bronze_ingested_at").desc_nulls_last(),
        )
        batch_df = (
            raw_batch
            .filter(F.col("listing_id").isNotNull() & (F.trim(F.col("listing_id")) != ""))
            .withColumn("_rn", F.row_number().over(w_batch))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
        )

        # --------------------------------------------------------------------
        # 1A. Clean Types, Apply Defaults & Backfill Location from URL
        # --------------------------------------------------------------------
        cleaned_df = (
            batch_df
            .withColumn("listing_id", clean_str("listing_id"))
            .withColumn("category", F.lower(clean_str("category")))
            .withColumn("listing_type", F.lower(clean_str("listing_type")))
            .withColumn("detail_url", clean_str("detail_url"))
            .withColumn("property_type", clean_str("property_type"))
            .withColumn("offering_type", clean_str("offering_type"))
            # Rule 5: Normalize completion_status into 2 values ('Off-plan', 'Completed')
            .withColumn("completion_status", normalize_completion_col(F.col("completion_status")))
            .withColumn("title", clean_str("title"))
            .withColumn("price_egp", F.expr("try_cast(nullif(regexp_replace(trim(price_egp), ',', ''), '') as double)"))
            .withColumn("price_period", clean_str("price_period"))
            .withColumn("price_currency", F.upper(clean_str("price_currency")))
            .withColumn("location_full", clean_str("location_full"))
            .withColumn("city", clean_str("city"))
            .withColumn("town", clean_str("town"))
            .withColumn("district", clean_str("district"))
            .withColumn("subdistrict", clean_str("subdistrict"))
            .withColumn("_raw_lat", F.expr("try_cast(nullif(trim(lat), '') as double)"))
            .withColumn("_raw_lon", F.expr("try_cast(nullif(trim(lon), '') as double)"))
            .withColumn(
                "_valid_eg_coords",
                F.col("_raw_lat").between(21.5, 32.0) & F.col("_raw_lon").between(24.5, 37.5),
            )
            .withColumn("lat", F.when(F.col("_valid_eg_coords"), F.col("_raw_lat")).otherwise(F.lit(None).cast("double")))
            .withColumn("lon", F.when(F.col("_valid_eg_coords"), F.col("_raw_lon")).otherwise(F.lit(None).cast("double")))
            .drop("_raw_lat", "_raw_lon", "_valid_eg_coords")
            .withColumn("_bed_digits", F.regexp_extract(F.trim(F.col("bedrooms")), r"^(\d+)", 1))
            .withColumn(
                "bedrooms_num",
                F.when(F.lower(F.trim(F.col("bedrooms"))) == "studio", F.lit(0))
                .otherwise(F.expr("try_cast(nullif(_bed_digits, '') as int)")),
            )
            .withColumn("_bath_digits", F.regexp_extract(F.trim(F.col("bathrooms")), r"^(\d+)", 1))
            .withColumn("bathrooms_num", F.expr("try_cast(nullif(_bath_digits, '') as int)"))
            .drop("_bed_digits", "_bath_digits")
            .withColumn("area_value", F.expr("try_cast(nullif(regexp_replace(trim(area_value), ',', ''), '') as double)"))
            .withColumn("area_unit", clean_str("area_unit"))
            # Rule 2: Normalize furnished into ('No', 'Yes', 'Partly Furnished')
            .withColumn("furnished", normalize_furnished_col(F.col("furnished")))
            .withColumn("listing_level", clean_str("listing_level"))
            .withColumn("is_premium", F.expr("try_cast(nullif(lower(trim(is_premium)), '') as boolean)"))
            .withColumn("is_verified", F.expr("try_cast(nullif(lower(trim(is_verified)), '') as boolean)"))
            .withColumn("is_featured", F.expr("try_cast(nullif(lower(trim(is_featured)), '') as boolean)"))
            .withColumn("is_new_construction", F.expr("try_cast(nullif(lower(trim(is_new_construction)), '') as boolean)"))
            .withColumn("is_direct_from_dev", F.expr("try_cast(nullif(lower(trim(is_direct_from_dev)), '') as boolean)"))
            .withColumn("is_exclusive", F.expr("try_cast(nullif(lower(trim(is_exclusive)), '') as boolean)"))
            # Rule 3: Normalize payment_method into 3 values ('Cash', 'Installments', 'Cash | Installments')
            .withColumn("payment_method", normalize_payment_col(F.col("payment_method")))
            # Rule 4: agent_languages NULL -> 'Arabic'
            .withColumn("agent_languages", F.coalesce(clean_str("agent_languages"), F.lit("Arabic")))
            .withColumn("agent_id", F.expr("try_cast(nullif(trim(agent_id), '') as bigint)"))
            .withColumn("agent_is_super", F.expr("try_cast(nullif(lower(trim(agent_is_super)), '') as boolean)"))
            .withColumn("broker_id", F.expr("try_cast(nullif(trim(broker_id), '') as bigint)"))
            # Rule 7: Strictly 13-char Egypt mobile numbers (+201xxxxxxxxx) or NULL
            .withColumn("contact_phone", normalize_egypt_phone_col(F.col("contact_phone")))
            .withColumn("broker_phone", normalize_egypt_phone_col(F.col("broker_phone")))
            .withColumn("contact_whatsapp", normalize_egypt_phone_col(F.col("contact_whatsapp")))
            .withColumn("listed_date_ts", F.expr("try_to_timestamp(listed_date)"))
            .withColumn("scraped_at_ts", F.expr("try_to_timestamp(scraped_at)"))
            .withColumn(
                "price_per_sqm",
                F.when(
                    (F.col("price_egp") > 0) & (F.col("area_value") > 0),
                    F.round(F.col("price_egp") / F.col("area_value"), 2),
                ).otherwise(F.lit(None).cast("double")),
            )
        )

        # Rule 6: Extract & Backfill city, town, district, subdistrict from detail_url slug
        geo_slug = F.regexp_extract(
            F.lower(F.col("detail_url")),
            r"-(?:for-sale|for-rent|to-rent)-(.+?)(?:-\d+(?:\.html.*)?)?$",
            1,
        )

        city_from_url = (
            F.when(geo_slug.startswith("cairo-"), F.lit("Cairo"))
            .when(geo_slug.startswith("new-cairo-city-") | geo_slug.startswith("new-cairo-"), F.lit("New Cairo City"))
            .when(geo_slug.startswith("giza-"), F.lit("Giza"))
            .when(geo_slug.startswith("alexandria-"), F.lit("Alexandria"))
            .when(geo_slug.startswith("red-sea-"), F.lit("Red Sea"))
            .when(geo_slug.startswith("north-coast-"), F.lit("North Coast"))
            .when(geo_slug.startswith("qalyubia-"), F.lit("Qalyubia"))
            .when(geo_slug.startswith("south-sainai-") | geo_slug.startswith("south-sinai-"), F.lit("South Sainai"))
            .when(geo_slug.startswith("al-daqahlya-") | geo_slug.startswith("dakahlia-"), F.lit("Al Daqahlya"))
            .when(geo_slug.startswith("al-gharbeya-") | geo_slug.startswith("gharbia-"), F.lit("Al Gharbeya"))
            .when(geo_slug.startswith("matrouh-"), F.lit("Matrouh"))
            .when(geo_slug.startswith("demyat-") | geo_slug.startswith("damietta-"), F.lit("Demyat"))
            .when(geo_slug.startswith("sharqia-"), F.lit("Sharqia"))
            .when(geo_slug.startswith("el-esmailia-") | geo_slug.startswith("ismailia-"), F.lit("El Esmailia"))
            .when(geo_slug.startswith("port-saeed-") | geo_slug.startswith("port-said-"), F.lit("Port Saeed"))
            .when(geo_slug.startswith("kafr-el-sheikh-"), F.lit("Kafr El Sheikh"))
            .when(geo_slug.startswith("al-menya-") | geo_slug.startswith("minya-"), F.lit("Al Menya"))
            .otherwise(F.lit(None).cast("string"))
        )

        cleaned_df = (
            cleaned_df
            .withColumn("city", F.coalesce(F.col("city"), city_from_url))
            .withColumn(
                "town",
                F.when(
                    (F.lower(F.col("city")) == "new cairo city") & F.col("town").isNull(),
                    F.lit("New Cairo City"),
                ).otherwise(F.col("town")),
            )
            .withColumn(
                "city",
                F.when(F.lower(F.col("city")) == "new cairo city", F.lit("Cairo")).otherwise(F.col("city")),
            )
            .withColumn("_geo_slug", geo_slug)
            .withColumn("_rem_city", strip_slug_prefix(F.col("_geo_slug"), to_slug(F.col("city"))))
        )

        town_from_slug_expr = F.lit(None).cast("string")
        for t_slug in reversed(KNOWN_TOWN_SLUGS):
            town_from_slug_expr = F.when(
                (F.col("_rem_city") == t_slug) | F.col("_rem_city").startswith(f"{t_slug}-"),
                F.lit(t_slug),
            ).otherwise(town_from_slug_expr)

        cleaned_df = (
            cleaned_df
            .withColumn("town", F.coalesce(F.col("town"), slug_to_title(town_from_slug_expr)))
            .withColumn("_rem_town", strip_slug_prefix(F.col("_rem_city"), to_slug(F.col("town"))))
            .withColumn("_sub_slug", to_slug(F.col("subdistrict")))
            .withColumn(
                "district",
                F.when(
                    F.col("district").isNull() & F.col("subdistrict").isNull(),
                    slug_to_title(F.col("_rem_town")),
                )
                .when(
                    F.col("district").isNull()
                    & F.col("_sub_slug").isNotNull()
                    & (F.col("_sub_slug") != "")
                    & F.col("_rem_town").endswith(F.concat(F.lit("-"), F.col("_sub_slug"))),
                    slug_to_title(F.expr("substring(_rem_town, 1, length(_rem_town) - length(_sub_slug) - 1)")),
                )
                .otherwise(F.col("district")),
            )
            .withColumn("_dist_slug", to_slug(F.col("district")))
            .withColumn(
                "subdistrict",
                F.when(
                    F.col("subdistrict").isNull()
                    & F.col("_dist_slug").isNotNull()
                    & (F.col("_dist_slug") != "")
                    & F.col("_rem_town").startswith(F.concat(F.col("_dist_slug"), F.lit("-"))),
                    slug_to_title(F.expr("substring(_rem_town, length(_dist_slug) + 2, 1000)")),
                ).otherwise(F.col("subdistrict")),
            )
            .drop("_geo_slug", "_rem_city", "_rem_town", "_sub_slug", "_dist_slug")
        )

        # --------------------------------------------------------------------
        # 1B. Data Quality Rules (Filter Out Invalid Rows)
        # --------------------------------------------------------------------
        invalid_reason_expr = (
            F.when(F.col("listing_id").isNull(), F.lit("missing_listing_id"))
            .when(F.col("detail_url").isNull() | (~F.col("detail_url").startswith("http")), F.lit("invalid_detail_url"))
            .when(~F.col("category").isin("buy", "rent"), F.lit("invalid_category"))
            .when(F.col("price_egp").isNotNull() & (F.col("price_egp") < 0), F.lit("negative_price"))
            .when(F.col("area_value").isNotNull() & (F.col("area_value") <= 0), F.lit("non_positive_area"))
            .when(F.col("lat").isNotNull() & ((F.col("lat") < -90) | (F.col("lat") > 90)), F.lit("invalid_lat"))
            .when(F.col("lon").isNotNull() & ((F.col("lon") < -180) | (F.col("lon") > 180)), F.lit("invalid_lon"))
        )

        valid_df = cleaned_df.filter(invalid_reason_expr.isNull())

        # --------------------------------------------------------------------
        # 1C. Rule 1: Treat Area Changes as a New Independent Listing (_2, _3)
        # --------------------------------------------------------------------
        if spark.catalog.tableExists(SILVER_LISTINGS):
            existing_silver = spark.table(SILVER_LISTINGS)

            existing_variants = (
                existing_silver
                .withColumn("_base_id", F.split(F.col("listing_id"), "_").getItem(0))
                .withColumn("_area_key", F.coalesce(F.round(F.col("area_value"), 1), F.lit(-1.0)))
                .groupBy("_base_id", "_area_key")
                .agg(F.first("listing_id").alias("_matched_listing_id"))
            )

            variant_counts = (
                existing_silver
                .withColumn("_base_id", F.split(F.col("listing_id"), "_").getItem(0))
                .groupBy("_base_id")
                .agg(F.countDistinct("listing_id").alias("_variant_cnt"))
            )

            valid_df = (
                valid_df
                .withColumn("_base_id", F.col("listing_id"))
                .withColumn("_area_key", F.coalesce(F.round(F.col("area_value"), 1), F.lit(-1.0)))
                .join(existing_variants, on=["_base_id", "_area_key"], how="left")
                .join(variant_counts, on="_base_id", how="left")
                .withColumn(
                    "listing_id",
                    F.when(F.col("_matched_listing_id").isNotNull(), F.col("_matched_listing_id"))
                    .when(F.col("_variant_cnt").isNull(), F.col("_base_id"))
                    .otherwise(F.concat(F.col("_base_id"), F.lit("_"), (F.col("_variant_cnt") + 1).cast("string"))),
                )
                .drop("_base_id", "_area_key", "_matched_listing_id", "_variant_cnt")
            )

        # --------------------------------------------------------------------
        # 1D. Build SCD Type 2 Columns & Merge into Silver
        # --------------------------------------------------------------------
        valid_df = (
            valid_df
            .withColumn("silver_hash", compute_silver_hash(valid_df))
            .withColumn("effective_from", F.coalesce(F.col("scraped_at_ts"), F.current_timestamp()))
            .withColumn("effective_to", F.lit(None).cast("timestamp"))
            .withColumn("is_current", F.lit(True))
            .withColumn("silver_processed_at", F.current_timestamp())
        )

        if not spark.catalog.tableExists(SILVER_LISTINGS):
            (
                valid_df.write
                .format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .saveAsTable(SILVER_LISTINGS)
            )
            print(f"[SILVER LISTINGS] Batch {batch_ts}: Initialized with {valid_df.count():,} row(s).")
        else:
            silver_dt = DeltaTable.forName(spark, SILVER_LISTINGS)
            current_silver = silver_dt.toDF().filter(F.col("is_current") == True)

            staged_updates = (
                valid_df.alias("inc")
                .join(current_silver.alias("curr"), on="listing_id", how="inner")
                .filter(F.col("curr.silver_hash") != F.col("inc.silver_hash"))
                .select(F.lit(None).cast("string").alias("merge_key"), F.col("inc.*"))
            )

            staged_all = (
                valid_df
                .withColumn("merge_key", F.col("listing_id"))
                .select("merge_key", *valid_df.columns)
                .unionByName(staged_updates)
            )

            insert_cols = {c: F.col(f"src.{c}") for c in valid_df.columns}

            (
                silver_dt.alias("tgt")
                .merge(
                    staged_all.alias("src"),
                    "tgt.listing_id = src.merge_key AND tgt.is_current = true",
                )
                .whenMatchedUpdate(
                    condition="tgt.silver_hash <> src.silver_hash",
                    set={
                        "is_current": F.lit(False),
                        "effective_to": F.col("src.effective_from"),
                        "silver_processed_at": F.current_timestamp(),
                    },
                )
                .whenNotMatchedInsert(values=insert_cols)
                .execute()
            )
            print(f"[SILVER SCD2] Batch {batch_ts}: Merged {valid_df.count():,} valid row(s).")

# ============================================================================
# 1E. ONE-TIME IN-PLACE NORMALIZATION FOR EXISTING SILVER CATEGORIES & PHONES
# (Automatically skips once all rows in Silver are normalized)
# ============================================================================
if spark.catalog.tableExists(SILVER_LISTINGS):
    silver_curr = spark.table(SILVER_LISTINGS)
    valid_phone_regex = r"^\+201[0125][0-9]{8}$"

    unnormalized_cnt = silver_curr.filter(
        F.col("furnished").isNull()
        | (~F.col("furnished").isin("No", "Yes", "Partly Furnished"))
        | F.col("payment_method").isNull()
        | (~F.col("payment_method").isin("Cash", "Installments", "Cash | Installments"))
        | F.col("completion_status").isNull()
        | (~F.col("completion_status").isin("Off-plan", "Completed"))
        | (F.col("contact_phone").isNotNull() & (~F.col("contact_phone").rlike(valid_phone_regex)))
        | (F.col("broker_phone").isNotNull() & (~F.col("broker_phone").rlike(valid_phone_regex)))
        | (F.col("contact_whatsapp").isNotNull() & (~F.col("contact_whatsapp").rlike(valid_phone_regex)))
    ).count()

    if unnormalized_cnt > 0:
        print(f"[SILVER NORMALIZATION FIX] Normalizing {unnormalized_cnt:,} existing row(s) in {SILVER_LISTINGS}...")
        silver_fixed = (
            silver_curr
            .withColumn("furnished", normalize_furnished_col(F.col("furnished")))
            .withColumn("payment_method", normalize_payment_col(F.col("payment_method")))
            .withColumn("completion_status", normalize_completion_col(F.col("completion_status")))
            .withColumn("contact_phone", normalize_egypt_phone_col(F.col("contact_phone")))
            .withColumn("broker_phone", normalize_egypt_phone_col(F.col("broker_phone")))
            .withColumn("contact_whatsapp", normalize_egypt_phone_col(F.col("contact_whatsapp")))
        )
        silver_fixed = silver_fixed.withColumn("silver_hash", compute_silver_hash(silver_fixed))
        (
            silver_fixed.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(SILVER_LISTINGS)
        )
        print("[SILVER NORMALIZATION FIX] Completed in-place normalization for categories & 13-char phone numbers.")

# ============================================================================
# 2. CLEAN PRICE HISTORY IN SILVER (PRICE CHANGES ONLY - EXCLUDE AREA CHANGES)
# ============================================================================
if spark.catalog.tableExists(BRONZE_HISTORY):
    hist_bronze = spark.table(BRONZE_HISTORY)

    if spark.catalog.tableExists(SILVER_HISTORY):
        last_hist_ts = (
            spark.table(SILVER_HISTORY)
            .agg(F.max("bronze_ingested_at").alias("max_ts"))
            .collect()[0]["max_ts"]
        )
        if last_hist_ts is not None:
            hist_bronze = hist_bronze.filter(F.col("bronze_ingested_at") > F.lit(last_hist_ts))

    clean_hist = (
        hist_bronze
        .withColumn("listing_id", F.trim(F.col("listing_id")))
        .withColumn("category", F.lower(F.trim(F.col("category"))))
        .withColumn("field_changed", F.lower(F.trim(F.col("field_changed"))))
        # Rule 1: Keep price changes ONLY (exclude area_value changes)
        .filter(F.col("field_changed").isin("price_egp", "price"))
        .withColumn("old_value_num", F.expr("try_cast(nullif(trim(old_value), '') as double)"))
        .withColumn("new_value_num", F.expr("try_cast(nullif(trim(new_value), '') as double)"))
        .withColumn("price_currency", F.upper(F.trim(F.col("price_currency"))))
        .withColumn("detected_at_ts", F.expr("try_to_timestamp(detected_at)"))
        .withColumn(
            "change_amount",
            F.when(
                F.col("old_value_num").isNotNull() & F.col("new_value_num").isNotNull(),
                F.round(F.col("new_value_num") - F.col("old_value_num"), 2),
            ),
        )
        .withColumn(
            "change_pct",
            F.when(
                (F.col("old_value_num") > 0) & F.col("new_value_num").isNotNull(),
                F.round(((F.col("new_value_num") - F.col("old_value_num")) / F.col("old_value_num")) * 100, 2),
            ),
        )
        .withColumn("silver_processed_at", F.current_timestamp())
        .dropDuplicates(["listing_id", "field_changed", "detected_at"])
    )

    if spark.catalog.tableExists(SILVER_HISTORY):
        existing_silver_hist = spark.table(SILVER_HISTORY).select("listing_id", "field_changed", "detected_at")
        clean_hist = clean_hist.join(
            existing_silver_hist,
            on=["listing_id", "field_changed", "detected_at"],
            how="left_anti",
        )

    clean_hist_count = clean_hist.count()
    if clean_hist_count > 0:
        (
            clean_hist.write
            .format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(SILVER_HISTORY)
        )
        print(f"[SILVER HISTORY] Appended {clean_hist_count:,} price-only history row(s).")
    else:
        print("[SILVER HISTORY] No new price history rows to clean.")
>>>>>>> c4cf58a (Add Changes)
