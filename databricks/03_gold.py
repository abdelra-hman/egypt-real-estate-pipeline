import datetime
from functools import reduce

from pyspark.sql import functions as F
from pyspark.sql.window import Window

SILVER_LISTINGS = "real_estate.silver.pf_listings"
SILVER_HISTORY = "real_estate.silver.pf_price_history"
GOLD_SCHEMA = "real_estate.gold"
MIN_VALID_DATE = "2020-01-01"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD_SCHEMA}")

try:
    if spark.catalog.databaseExists("real_estate.shared"):
        spark.sql("DROP VIEW IF EXISTS real_estate.shared.properties_view")
        if len(spark.catalog.listTables("real_estate.shared")) == 0:
            spark.sql("DROP SCHEMA IF EXISTS real_estate.shared")
        print("[CLEANUP] Removed deprecated real_estate.shared.properties_view.")
except Exception as e:
    print(f"[CLEANUP] Skipped shared-schema cleanup: {e}")

for tbl in [
    "dim_listing_flags",
    "dim_junk",
    "dim_listing",
    "dim_property",
    "dim_payment",
    "dim_location",
    "dim_description",
    "dim_broker",
    "dim_agent",
    "dim_date",
    "dim_time",
    "fact_listing",
    "fact_price_change",
    "obt_listings",
]:
    spark.sql(f"DROP TABLE IF EXISTS {GOLD_SCHEMA}.{tbl}")

listings_df = spark.table(SILVER_LISTINGS)
history_df = spark.table(SILVER_HISTORY) if spark.catalog.tableExists(SILVER_HISTORY) else None


def opt_col(df, *candidates, cast_type="string"):
    existing = {c.lower(): c for c in df.columns}
    for cand in candidates:
        if cand.lower() in existing:
            return F.col(existing[cand.lower()]).cast(cast_type)
    return F.lit(None).cast(cast_type)


def add_identity_key(df, key_name, order_cols):
    w = Window.orderBy(*[F.col(c).asc_nulls_first() for c in order_cols])
    return df.withColumn(key_name, F.row_number().over(w).cast("bigint"))


def with_unknown_member(dim_df, key_name, **overrides):
    cols = []
    for f in dim_df.schema.fields:
        if f.name == key_name:
            cols.append(F.lit(-1).cast(f.dataType).alias(f.name))
        elif f.name in overrides:
            cols.append(F.lit(overrides[f.name]).cast(f.dataType).alias(f.name))
        else:
            cols.append(F.lit(None).cast(f.dataType).alias(f.name))
    return dim_df.unionByName(spark.range(1).select(*cols))


def lookup(fact_df, dim_df, natural_cols, key_col):
    d = dim_df.select(*[F.col(c).alias(f"_d_{c}") for c in natural_cols], F.col(key_col))
    cond = reduce(
        lambda a, b: a & b,
        [F.col(c).eqNullSafe(F.col(f"_d_{c}")) for c in natural_cols],
    )
    return fact_df.join(d, cond, "left").drop(*[f"_d_{c}" for c in natural_cols])


def is_valid_date(d):
    return (d >= F.lit(MIN_VALID_DATE).cast("date")) & (d <= F.date_add(F.current_date(), 1))


def date_key_expr(ts_col):
    d = F.to_date(ts_col)
    return (
        F.when(d.isNotNull() & is_valid_date(d), F.date_format(d, "yyyyMMdd").cast("int"))
        .otherwise(F.lit(-1))
        .cast("int")
    )


def time_key_expr(ts_col):
    return (
        F.when(F.col(ts_col).isNotNull(), F.hour(ts_col) * 100 + F.minute(ts_col))
        .otherwise(F.lit(-1))
        .cast("int")
    )


def write_gold(df, table_name):
    full_name = f"{GOLD_SCHEMA}.{table_name}"
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(full_name)
    )
    print(f"[GOLD] Built {full_name}: {spark.table(full_name).count():,} row(s).")


w_listing = Window.partitionBy("listing_id").orderBy(F.col("effective_from").desc_nulls_last())
dim_listing = (
    listings_df
    .select("listing_id", "listing_type", "listing_level", "effective_from")
    .filter(F.col("listing_id").isNotNull())
    .withColumn("_rn", F.row_number().over(w_listing))
    .filter(F.col("_rn") == 1)
    .drop("_rn", "effective_from")
)
dim_listing = add_identity_key(dim_listing, "listing_key", ["listing_id"]).select(
    "listing_key", "listing_id", "listing_type", "listing_level"
)
dim_listing = with_unknown_member(dim_listing, "listing_key")
write_gold(dim_listing, "dim_listing")

prop_cols = ["property_type", "furnished", "offering_type", "category", "completion_status", "price_period"]
dim_property = listings_df.select(*prop_cols).dropDuplicates()
dim_property = add_identity_key(dim_property, "prop_key", prop_cols).select("prop_key", *prop_cols)
dim_property = with_unknown_member(dim_property, "prop_key", property_type="Unknown")
write_gold(dim_property, "dim_property")

pay_cols = ["payment_method"]
dim_payment = (
    listings_df
    .select(F.coalesce(F.col("payment_method"), F.lit("Unknown")).alias("payment_method"))
    .dropDuplicates()
)
dim_payment = add_identity_key(dim_payment, "pay_key", pay_cols).select("pay_key", *pay_cols)
write_gold(dim_payment, "dim_payment")

loc_cols = ["location_full", "city", "town", "district", "subdistrict", "lat", "lon"]
dim_location = listings_df.select(*loc_cols).dropDuplicates()
dim_location = add_identity_key(dim_location, "location_key", loc_cols).select("location_key", *loc_cols)
write_gold(dim_location, "dim_location")

desc_cols = ["detail_url", "title", "amenities"]
dim_description = (
    listings_df
    .select(
        F.col("detail_url"),
        F.col("title"),
        opt_col(listings_df, "amenities").alias("amenities"),
    )
    .dropDuplicates(desc_cols)
)
dim_description = add_identity_key(dim_description, "des_key", desc_cols).select("des_key", *desc_cols)
write_gold(dim_description, "dim_description")

w_broker = Window.partitionBy("broker_id").orderBy(
    F.col("broker_phone").isNotNull().cast("int").desc(),
    F.col("broker_name").isNotNull().cast("int").desc(),
    F.col("scraped_at_ts").desc_nulls_last(),
)
dim_broker = (
    listings_df
    .select(
        F.col("broker_id"),
        opt_col(listings_df, "broker_name").alias("broker_name"),
        opt_col(listings_df, "broker_email").alias("broker_email"),
        opt_col(listings_df, "broker_phone").alias("broker_phone"),
        opt_col(listings_df, "scraped_at_ts", cast_type="timestamp").alias("scraped_at_ts"),
    )
    .filter(F.col("broker_id").isNotNull())
    .withColumn("_rn", F.row_number().over(w_broker))
    .filter(F.col("_rn") == 1)
    .drop("_rn", "scraped_at_ts")
)
dim_broker = add_identity_key(dim_broker, "broker_key", ["broker_id"]).select(
    "broker_key", "broker_id", "broker_name", "broker_email", "broker_phone"
)
dim_broker = with_unknown_member(dim_broker, "broker_key", broker_name="Unknown")
write_gold(dim_broker, "dim_broker")

w_agent = Window.partitionBy("agent_id").orderBy(
    F.col("contact_phone").isNotNull().cast("int").desc(),
    F.col("contact_whatsapp").isNotNull().cast("int").desc(),
    F.col("agent_name").isNotNull().cast("int").desc(),
    F.col("scraped_at_ts").desc_nulls_last(),
)
dim_agent = (
    listings_df
    .select(
        F.col("agent_id"),
        opt_col(listings_df, "agent_name").alias("agent_name"),
        opt_col(listings_df, "agent_email").alias("agent_email"),
        F.col("agent_is_super"),
        opt_col(listings_df, "agent_languages", "agent_lang").alias("agent_lang"),
        opt_col(listings_df, "contact_phone", "agent_phone").alias("contact_phone"),
        opt_col(listings_df, "contact_whatsapp", "agent_whatsapp").alias("contact_whatsapp"),
        opt_col(listings_df, "scraped_at_ts", cast_type="timestamp").alias("scraped_at_ts"),
    )
    .filter(F.col("agent_id").isNotNull())
    .withColumn("_rn", F.row_number().over(w_agent))
    .filter(F.col("_rn") == 1)
    .drop("_rn", "scraped_at_ts")
)
dim_agent = add_identity_key(dim_agent, "agent_key", ["agent_id"]).select(
    "agent_key",
    "agent_id",
    "agent_name",
    "agent_email",
    "agent_is_super",
    "agent_lang",
    "contact_phone",
    "contact_whatsapp",
)
dim_agent = with_unknown_member(dim_agent, "agent_key", agent_name="Unknown")
write_gold(dim_agent, "dim_agent")

junk_cols = [
    "is_premium",
    "is_verified",
    "is_featured",
    "is_new_construction",
    "is_direct_from_dev",
    "is_exclusive",
]
dim_junk = (
    listings_df
    .select(*[F.coalesce(F.col(c), F.lit(False)).alias(c) for c in junk_cols])
    .dropDuplicates()
)
dim_junk = add_identity_key(dim_junk, "junk_key", junk_cols).select("junk_key", *junk_cols)
write_gold(dim_junk, "dim_junk")

listing_dates = listings_df.select(F.to_date("effective_from").alias("date"))
if history_df is not None:
    hist_dates = history_df.select(F.to_date("detected_at_ts").alias("date"))
    all_dates = listing_dates.union(hist_dates)
else:
    all_dates = listing_dates

all_dates = all_dates.filter(F.col("date").isNotNull() & is_valid_date(F.col("date")))
min_date, max_date = all_dates.agg(F.min("date"), F.max("date")).first()
if min_date is None:
    min_date = max_date = datetime.date.today()

dim_date = (
    spark.createDataFrame([(min_date, max_date)], "mn date, mx date")
    .select(F.explode(F.sequence("mn", "mx", F.expr("interval 1 day"))).alias("date"))
    .withColumn("date_key", F.date_format("date", "yyyyMMdd").cast("int"))
    .withColumn("year", F.year("date"))
    .withColumn("quarter", F.quarter("date"))
    .withColumn("month", F.month("date"))
    .withColumn("month_name", F.date_format("date", "MMMM"))
    .withColumn("year_month", F.date_format("date", "yyyy-MM"))
    .withColumn("day", F.dayofmonth("date"))
    .withColumn("day_of_week", F.date_format("date", "EEEE"))
    .withColumn("day_of_week_num", F.dayofweek("date"))
    .withColumn("is_weekend", F.col("day_of_week_num").isin(6, 7))
    .select(
        "date_key",
        "date",
        "year",
        "quarter",
        "month",
        "month_name",
        "year_month",
        "day",
        "day_of_week",
        "day_of_week_num",
        "is_weekend",
    )
)
dim_date = with_unknown_member(
    dim_date, "date_key", month_name="Unknown", year_month="Unknown", day_of_week="Unknown"
)
write_gold(dim_date, "dim_date")

dim_time = (
    spark.range(0, 1440)
    .withColumn("hours", (F.col("id") / 60).cast("int"))
    .withColumn("minutes", (F.col("id") % 60).cast("int"))
    .withColumn("time_key", (F.col("hours") * 100 + F.col("minutes")).cast("int"))
    .withColumn("effective_time", F.format_string("%02d:%02d:00", F.col("hours"), F.col("minutes")))
    .select("time_key", "effective_time", "hours", "minutes")
)
dim_time = with_unknown_member(dim_time, "time_key", effective_time="Unknown")
write_gold(dim_time, "dim_time")

g_listing = spark.table(f"{GOLD_SCHEMA}.dim_listing")
g_prop = spark.table(f"{GOLD_SCHEMA}.dim_property")
g_pay = spark.table(f"{GOLD_SCHEMA}.dim_payment")
g_loc = spark.table(f"{GOLD_SCHEMA}.dim_location")
g_desc = spark.table(f"{GOLD_SCHEMA}.dim_description")
g_broker = spark.table(f"{GOLD_SCHEMA}.dim_broker")
g_agent = spark.table(f"{GOLD_SCHEMA}.dim_agent")
g_junk = spark.table(f"{GOLD_SCHEMA}.dim_junk")
g_date = spark.table(f"{GOLD_SCHEMA}.dim_date")
g_time = spark.table(f"{GOLD_SCHEMA}.dim_time")

base_fact = (
    listings_df
    .withColumn("amenities", opt_col(listings_df, "amenities"))
    .withColumn("payment_method", F.coalesce(F.col("payment_method"), F.lit("Unknown")))
    .withColumn("date_key", date_key_expr("effective_from"))
    .withColumn("time_key", time_key_expr("effective_from"))
)
for c in junk_cols:
    base_fact = base_fact.withColumn(c, F.coalesce(F.col(c), F.lit(False)))

joined_fact = base_fact
joined_fact = lookup(joined_fact, g_listing, ["listing_id"], "listing_key")
joined_fact = lookup(joined_fact, g_prop, prop_cols, "prop_key")
joined_fact = lookup(joined_fact, g_pay, pay_cols, "pay_key")
joined_fact = lookup(joined_fact, g_loc, loc_cols, "location_key")
joined_fact = lookup(joined_fact, g_desc, desc_cols, "des_key")
joined_fact = lookup(joined_fact, g_broker, ["broker_id"], "broker_key")
joined_fact = lookup(joined_fact, g_agent, ["agent_id"], "agent_key")
joined_fact = lookup(joined_fact, g_junk, junk_cols, "junk_key")

for k in ["listing_key", "prop_key", "broker_key", "agent_key"]:
    joined_fact = joined_fact.withColumn(k, F.coalesce(F.col(k), F.lit(-1).cast("bigint")))

joined_fact = add_identity_key(joined_fact, "fact_key", ["listing_id", "effective_from"])

fact_listing = joined_fact.select(
    "fact_key",
    "date_key",
    "time_key",
    "listing_key",
    "prop_key",
    "location_key",
    "des_key",
    "pay_key",
    "junk_key",
    "agent_key",
    "broker_key",
    "price_egp",
    "area_value",
    "price_per_sqm",
    "bedrooms_num",
    "bathrooms_num",
    "is_current",
    "effective_from",
    "effective_to",
)
write_gold(fact_listing, "fact_listing")

fact_price_change_written = False
if history_df is not None:
    w_cur = Window.partitionBy("listing_id").orderBy(F.col("effective_from").desc_nulls_last())
    current_props = (
        spark.table(f"{GOLD_SCHEMA}.fact_listing")
        .filter(F.col("is_current") == True)
        .join(g_listing.select("listing_key", "listing_id"), on="listing_key", how="inner")
        .filter(F.col("listing_id").isNotNull())
        .withColumn("_rn", F.row_number().over(w_cur))
        .filter(F.col("_rn") == 1)
        .select("listing_id", "prop_key")
    )

    base_pc = (
        history_df
        .withColumn("date_key", date_key_expr("detected_at_ts"))
        .withColumn("time_key", time_key_expr("detected_at_ts"))
    )
    joined_pc = lookup(base_pc, g_listing, ["listing_id"], "listing_key")
    joined_pc = lookup(joined_pc, current_props, ["listing_id"], "prop_key")
    joined_pc = (
        joined_pc
        .withColumn("listing_key", F.coalesce(F.col("listing_key"), F.lit(-1).cast("bigint")))
        .withColumn("prop_key", F.coalesce(F.col("prop_key"), F.lit(-1).cast("bigint")))
    )

    joined_pc = add_identity_key(
        joined_pc, "price_change_key", ["listing_id", "detected_at_ts", "new_value_num"]
    )

    fact_price_change = joined_pc.select(
        "price_change_key",
        "listing_key",
        "listing_id",
        "prop_key",
        "date_key",
        "time_key",
        F.col("old_value_num").alias("old_value"),
        F.col("new_value_num").alias("new_value"),
        "change_amount",
        "change_pct",
    )
    write_gold(fact_price_change, "fact_price_change")
    fact_price_change_written = True

g_fact = spark.table(f"{GOLD_SCHEMA}.fact_listing")

obt_df = (
    g_fact
    .join(g_date, on="date_key", how="left")
    .join(g_time, on="time_key", how="left")
    .join(g_listing, on="listing_key", how="left")
    .join(g_prop, on="prop_key", how="left")
    .join(g_loc, on="location_key", how="left")
    .join(g_desc, on="des_key", how="left")
    .join(g_pay, on="pay_key", how="left")
    .join(g_junk, on="junk_key", how="left")
    .join(g_agent, on="agent_key", how="left")
    .join(g_broker, on="broker_key", how="left")
)

has_price_changes = (
    fact_price_change_written
    and spark.table(f"{GOLD_SCHEMA}.fact_price_change").limit(1).count() > 0
)

if has_price_changes:
    pc_tbl = spark.table(f"{GOLD_SCHEMA}.fact_price_change").filter(F.col("listing_id").isNotNull())
    order_struct = "struct(date_key, time_key, price_change_key)"
    pc_agg = pc_tbl.groupBy("listing_id").agg(
        F.count("*").cast("bigint").alias("price_change_count"),
        F.expr(f"min_by(old_value, {order_struct})").alias("initial_price_egp"),
        F.expr(f"max_by(change_amount, {order_struct})").alias("last_price_change_amount"),
        F.expr(f"max_by(change_pct, {order_struct})").alias("last_price_change_pct"),
        F.max("date_key").alias("last_price_change_date_key"),
    )
    obt_df = obt_df.join(pc_agg, on="listing_id", how="left")

    is_cur = F.col("is_current") == True
    obt_df = (
        obt_df
        .withColumn(
            "price_change_count",
            F.when(is_cur, F.coalesce(F.col("price_change_count"), F.lit(0))).cast("bigint"),
        )
        .withColumn("initial_price_egp", F.when(is_cur, F.col("initial_price_egp")))
        .withColumn("last_price_change_amount", F.when(is_cur, F.col("last_price_change_amount")))
        .withColumn("last_price_change_pct", F.when(is_cur, F.col("last_price_change_pct")))
        .withColumn("last_price_change_date_key", F.when(is_cur, F.col("last_price_change_date_key")))
    )
else:
    obt_df = (
        obt_df
        .withColumn("price_change_count", F.lit(0).cast("bigint"))
        .withColumn("initial_price_egp", F.lit(None).cast("double"))
        .withColumn("last_price_change_amount", F.lit(None).cast("double"))
        .withColumn("last_price_change_pct", F.lit(None).cast("double"))
        .withColumn("last_price_change_date_key", F.lit(None).cast("int"))
    )

write_gold(obt_df, "obt_listings")


def validate_gold():
    issues = []
    fact = spark.table(f"{GOLD_SCHEMA}.fact_listing")

    n_src, n_fact = listings_df.count(), fact.count()
    n_obt = spark.table(f"{GOLD_SCHEMA}.obt_listings").count()
    print(f"[VALIDATE] silver={n_src:,} | fact_listing={n_fact:,} | obt={n_obt:,}")
    if n_fact != n_src:
        issues.append(f"fact_listing rows ({n_fact}) != silver rows ({n_src})")
    if n_obt != n_fact:
        issues.append(f"obt rows ({n_obt}) != fact_listing rows ({n_fact})")

    dims = {
        "dim_listing": "listing_key",
        "dim_property": "prop_key",
        "dim_payment": "pay_key",
        "dim_location": "location_key",
        "dim_description": "des_key",
        "dim_broker": "broker_key",
        "dim_agent": "agent_key",
        "dim_junk": "junk_key",
        "dim_date": "date_key",
        "dim_time": "time_key",
    }
    for dim, pk in dims.items():
        t = spark.table(f"{GOLD_SCHEMA}.{dim}")
        dup = t.groupBy(pk).count().filter("count > 1").count()
        if dup:
            issues.append(f"{dim}.{pk} has {dup} duplicated key(s)")

    fk_map = [
        ("date_key", "dim_date"),
        ("time_key", "dim_time"),
        ("listing_key", "dim_listing"),
        ("prop_key", "dim_property"),
        ("location_key", "dim_location"),
        ("des_key", "dim_description"),
        ("pay_key", "dim_payment"),
        ("junk_key", "dim_junk"),
        ("agent_key", "dim_agent"),
        ("broker_key", "dim_broker"),
    ]
    for fk, dim in fk_map:
        d = spark.table(f"{GOLD_SCHEMA}.{dim}")
        nulls = fact.filter(F.col(fk).isNull()).count()
        orphans = fact.filter(F.col(fk).isNotNull()).join(d, fk, "left_anti").count()
        unknown = fact.filter(F.col(fk) == -1).count()
        print(f"[VALIDATE] fact_listing.{fk}: nulls={nulls}, orphans={orphans}, unknown(-1)={unknown}")
        if nulls or orphans:
            issues.append(f"fact_listing.{fk}: nulls={nulls}, orphans={orphans}")

    if fact_price_change_written:
        pc = spark.table(f"{GOLD_SCHEMA}.fact_price_change")
        for fk, dim in [
            ("date_key", "dim_date"),
            ("time_key", "dim_time"),
            ("listing_key", "dim_listing"),
            ("prop_key", "dim_property"),
        ]:
            d = spark.table(f"{GOLD_SCHEMA}.{dim}")
            nulls = pc.filter(F.col(fk).isNull()).count()
            orphans = pc.filter(F.col(fk).isNotNull()).join(d, fk, "left_anti").count()
            unknown = pc.filter(F.col(fk) == -1).count()
            print(f"[VALIDATE] fact_price_change.{fk}: nulls={nulls}, orphans={orphans}, unknown(-1)={unknown}")
            if nulls or orphans:
                issues.append(f"fact_price_change.{fk}: nulls={nulls}, orphans={orphans}")

    if issues:
        raise AssertionError("Gold validation failed:\n - " + "\n - ".join(issues))
    print("[VALIDATE] All Gold checks passed.")


validate_gold()