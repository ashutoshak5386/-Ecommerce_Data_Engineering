# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "d0ed8ce8-94dd-4286-a9e8-3e239b5701c2",
# META       "default_lakehouse_name": "Ecommerce_Lakehouse",
# META       "default_lakehouse_workspace_id": "e7bcfe1e-9493-4c40-98b5-d4dc030fe09c",
# META       "known_lakehouses": [
# META         {
# META           "id": "d0ed8ce8-94dd-4286-a9e8-3e239b5701c2"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "default_warehouse": "662f6dcb-aba5-48b7-8fb7-1b16ffe3d292",
# META       "known_warehouses": [
# META         {
# META           "id": "662f6dcb-aba5-48b7-8fb7-1b16ffe3d292",
# META           "type": "Lakewarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, trim, lower, when, lit
)

# Load Silver tables
silver_products = spark.table("silver_products")
silver_category_translation = spark.table("silver_category_translation")

# Clean category values and join translations
dim_products = (
    silver_products
    .withColumn(
        "product_category_name",
        when(
            trim(col("product_category_name")) == "",
            None
        ).otherwise(lower(trim(col("product_category_name"))))
    )
    .join(
        silver_category_translation,
        on="product_category_name",
        how="left"
    )
    .withColumn(
        "category_mapping_status",
        when(col("product_category_name").isNull(), "MISSING_CATEGORY")
        .when(col("product_category_name_english").isNull(), "UNMAPPED_CATEGORY")
        .otherwise("MAPPED")
    )
)

display(dim_products.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, count, countDistinct, sum, when

# Overall validation
dim_products.select(
    count("*").alias("total_records"),
    countDistinct("product_id").alias("unique_products"),
    sum(when(col("product_id").isNull(), 1).otherwise(0)).alias("null_product_ids")
).show()

# Category mapping status
dim_products.groupBy("category_mapping_status") \
    .count() \
    .orderBy("category_mapping_status") \
    .show()

# Check duplicate product IDs
dim_products.groupBy("product_id") \
    .count() \
    .filter(col("count") > 1) \
    .show()

# Check missing English translations
dim_products.filter(
    col("category_mapping_status") == "UNMAPPED_CATEGORY"
).select(
    "product_category_name"
).distinct().show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    dim_products.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_dim_products")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_dim_products = spark.table("gold_dim_products")

print("Saved records:", gold_dim_products.count())

gold_dim_products.groupBy("category_mapping_status") \
    .count() \
    .orderBy("category_mapping_status") \
    .show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, trim, lower, upper

silver_customers = spark.table("silver_customers")

dim_customers = (
    silver_customers
    .select(
        col("customer_id"),
        col("customer_unique_id"),
        col("customer_zip_code_prefix"),
        col("customer_city"),
        col("customer_state")
    )
    .withColumn("customer_id", trim(col("customer_id")))
    .withColumn("customer_unique_id", trim(col("customer_unique_id")))
    .withColumn(
        "customer_zip_code_prefix",
        trim(col("customer_zip_code_prefix"))
    )
    .withColumn("customer_city", lower(trim(col("customer_city"))))
    .withColumn("customer_state", upper(trim(col("customer_state"))))
)

display(dim_customers.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, count, countDistinct, sum, when, trim

# Overall validation
dim_customers.select(
    count("*").alias("total_records"),
    countDistinct("customer_id").alias("unique_customer_ids"),
    countDistinct("customer_unique_id").alias("unique_customers"),
    sum(when(col("customer_id").isNull(), 1).otherwise(0)).alias("null_customer_ids"),
    sum(when(col("customer_unique_id").isNull(), 1).otherwise(0)).alias("null_unique_ids")
).show()

# Duplicate customer IDs
dim_customers.groupBy("customer_id") \
    .count() \
    .filter(col("count") > 1) \
    .show()

# Missing or blank location attributes
dim_customers.select(
    sum(when(
        col("customer_zip_code_prefix").isNull() |
        (trim(col("customer_zip_code_prefix")) == ""),
        1
    ).otherwise(0)).alias("missing_zip"),
    sum(when(
        col("customer_city").isNull() |
        (trim(col("customer_city")) == ""),
        1
    ).otherwise(0)).alias("missing_city"),
    sum(when(
        col("customer_state").isNull() |
        (trim(col("customer_state")) == ""),
        1
    ).otherwise(0)).alias("missing_state")
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    dim_customers.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_dim_customers")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_dim_customers = spark.table("gold_dim_customers")

print("Saved records:", gold_dim_customers.count())
print("Unique customer IDs:", gold_dim_customers.select("customer_id").distinct().count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, trim, lower, upper

silver_sellers = spark.table("silver_sellers")
silver_geolocation = spark.table("silver_geolocation")

geo_df = silver_geolocation.select(
    col("geolocation_zip_code_prefix"),
    col("latitude").alias("seller_latitude"),
    col("longitude").alias("seller_longitude")
)

dim_sellers = (
    silver_sellers.alias("s")
    .join(
        geo_df.alias("g"),
        col("s.seller_zip_code_prefix") ==
        col("g.geolocation_zip_code_prefix"),
        "left"
    )
    .select(
        col("s.seller_id"),
        col("s.seller_zip_code_prefix"),
        lower(trim(col("s.seller_city"))).alias("seller_city"),
        upper(trim(col("s.seller_state"))).alias("seller_state"),
        col("g.seller_latitude"),
        col("g.seller_longitude")
    )
)

display(dim_sellers.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, count, countDistinct, sum, when

# 1. Record and unique seller validation
dim_sellers.select(
    count("*").alias("total_records"),
    countDistinct("seller_id").alias("unique_sellers"),
    sum(when(col("seller_id").isNull(), 1).otherwise(0)).alias("null_seller_ids")
).show()

# 2. Duplicate seller IDs
dim_sellers.groupBy("seller_id") \
    .count() \
    .filter(col("count") > 1) \
    .show()

# 3. Geographic enrichment validation
dim_sellers.select(
    sum(when(col("seller_latitude").isNull(), 1).otherwise(0))
        .alias("missing_latitude"),
    sum(when(col("seller_longitude").isNull(), 1).otherwise(0))
        .alias("missing_longitude")
).show()

# 4. Inspect unmatched seller ZIP prefixes
dim_sellers.filter(
    col("seller_latitude").isNull() |
    col("seller_longitude").isNull()
).select(
    "seller_zip_code_prefix",
    "seller_city",
    "seller_state"
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    dim_sellers.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_dim_sellers")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_dim_sellers = spark.table("gold_dim_sellers")

print("Saved records:", gold_dim_sellers.count())
print(
    "Unique sellers:",
    gold_dim_sellers.select("seller_id").distinct().count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, min, max, sequence, explode,
    to_date, year, month, quarter,
    dayofmonth, dayofweek, weekofyear,
    date_format, dayofyear, lit, when
)

# Load order purchase dates
silver_orders = spark.table("silver_orders")

# Find date range
date_range = silver_orders.select(
    min(to_date("order_purchase_timestamp")).alias("min_date"),
    max(to_date("order_purchase_timestamp")).alias("max_date")
).first()

print("Start date:", date_range["min_date"])
print("End date:", date_range["max_date"])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, sequence, explode, lit,
    year, month, quarter, dayofmonth,
    dayofweek, weekofyear, date_format,
    dayofyear, when, to_date
)

# Generate continuous calendar dates
dim_date = (
    spark.range(1)
    .select(
        explode(
            sequence(
                lit(date_range["min_date"]),
                lit(date_range["max_date"]),
                lit(1).cast("interval day")
            )
        ).alias("date")
    )
)

# Create calendar attributes
dim_date = (
    dim_date
    .withColumn("date_key", date_format(col("date"), "yyyyMMdd").cast("int"))
    .withColumn("year", year("date"))
    .withColumn("quarter", quarter("date"))
    .withColumn("month", month("date"))
    .withColumn("month_name", date_format("date", "MMMM"))
    .withColumn("month_short", date_format("date", "MMM"))
    .withColumn("year_month", date_format("date", "yyyy-MM"))
    .withColumn("day", dayofmonth("date"))
    .withColumn("day_of_year", dayofyear("date"))
    .withColumn("day_of_week", dayofweek("date"))
    .withColumn("day_name", date_format("date", "EEEE"))
    .withColumn("week_of_year", weekofyear("date"))
    .withColumn(
        "is_weekend",
        when(dayofweek("date").isin(1, 7), True).otherwise(False)
    )
)

display(dim_date.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    count, countDistinct, min, max, sum, when, col
)

dim_date.select(
    count("*").alias("total_dates"),
    countDistinct("date").alias("unique_dates"),
    countDistinct("date_key").alias("unique_date_keys"),
    min("date").alias("start_date"),
    max("date").alias("end_date")
).show()

# Check duplicate date keys
dim_date.groupBy("date_key") \
    .count() \
    .filter(col("count") > 1) \
    .show()

# Weekend distribution
dim_date.groupBy("is_weekend") \
    .count() \
    .show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    dim_date.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_dim_date")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_dim_date = spark.table("gold_dim_date")

print("Saved records:", gold_dim_date.count())
print("Unique date keys:", gold_dim_date.select("date_key").distinct().count())

gold_dim_date.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, to_date, datediff,
    when, lit
)

silver_orders = spark.table("silver_orders")

fact_orders = (
    silver_orders
    .select(
        col("order_id"),
        col("customer_id"),
        to_date("order_purchase_timestamp").alias("purchase_date"),
        to_date("order_approved_at").alias("approval_date"),
        to_date("order_delivered_carrier_date").alias("carrier_delivery_date"),
        to_date("order_delivered_customer_date").alias("customer_delivery_date"),
        to_date("order_estimated_delivery_date").alias("estimated_delivery_date"),
        col("order_status"),
        col("order_quality_flag")
    )
    .withColumn(
        "delivery_days",
        datediff(
            col("customer_delivery_date"),
            col("purchase_date")
        )
    )
    .withColumn(
        "delivery_delay_days",
        datediff(
            col("customer_delivery_date"),
            col("estimated_delivery_date")
        )
    )
    .withColumn(
        "delivery_status",
        when(col("customer_delivery_date").isNull(), "NOT_DELIVERED")
        .when(col("delivery_delay_days") > 0, "LATE")
        .otherwise("ON_TIME_OR_EARLY")
    )
)

display(fact_orders.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, count, countDistinct, sum, when

# 1. Order grain and uniqueness
fact_orders.select(
    count("*").alias("total_records"),
    countDistinct("order_id").alias("unique_orders"),
    sum(when(col("order_id").isNull(), 1).otherwise(0))
        .alias("null_order_ids"),
    sum(when(col("customer_id").isNull(), 1).otherwise(0))
        .alias("null_customer_ids")
).show()

# 2. Duplicate order IDs
fact_orders.groupBy("order_id") \
    .count() \
    .filter(col("count") > 1) \
    .show()

# 3. Delivery status distribution
fact_orders.groupBy("delivery_status") \
    .count() \
    .orderBy("delivery_status") \
    .show()

# 4. Check invalid delivery calculations
fact_orders.filter(
    (col("delivery_days") < 0) |
    (col("delivery_delay_days").isNotNull() &
     col("customer_delivery_date").isNull())
).show(20, truncate=False)

# 5. Order status distribution
fact_orders.groupBy("order_status") \
    .count() \
    .orderBy("order_status") \
    .show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    fact_orders.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_fact_orders")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_fact_orders = spark.table("gold_fact_orders")

print("Saved records:", gold_fact_orders.count())
print(
    "Unique orders:",
    gold_fact_orders.select("order_id").distinct().count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, trim, lower

silver_payments = spark.table("silver_payments")

fact_payments = (
    silver_payments
    .select(
        col("order_id"),
        col("payment_sequential"),
        lower(trim(col("payment_type"))).alias("payment_type"),
        col("payment_installments"),
        col("payment_value"),
        col("payment_quality_flag")
    )
)

display(fact_payments.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, count, countDistinct, sum, when
)

# 1. Overall record validation
fact_payments.select(
    count("*").alias("total_records"),
    countDistinct("order_id").alias("unique_orders"),
    sum(when(col("order_id").isNull(), 1).otherwise(0))
        .alias("null_order_ids"),
    sum(when(col("payment_value") < 0, 1).otherwise(0))
        .alias("negative_payments"),
    sum(when(col("payment_value") == 0, 1).otherwise(0))
        .alias("zero_payments")
).show()

# 2. Validate composite key
fact_payments.groupBy(
    "order_id", "payment_sequential"
).count().filter(
    col("count") > 1
).show()

# 3. Payment type distribution
fact_payments.groupBy("payment_type") \
    .count() \
    .orderBy("payment_type") \
    .show()

# 4. Payment quality flags
fact_payments.groupBy("payment_quality_flag") \
    .count() \
    .orderBy("payment_quality_flag") \
    .show()

# 5. Payment value summary
fact_payments.select(
    sum("payment_value").alias("total_payment_value"),
    sum("payment_installments").alias("total_installments")
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    fact_payments.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_fact_payments")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_fact_payments = spark.table("gold_fact_payments")

print("Saved records:", gold_fact_payments.count())

print(
    "Unique payment keys:",
    gold_fact_payments.select(
        "order_id", "payment_sequential"
    ).distinct().count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, trim, to_date

silver_reviews = spark.table("silver_reviews")

fact_reviews = (
    silver_reviews
    .select(
        col("review_id"),
        col("order_id"),
        col("review_score"),
        col("review_comment_title"),
        col("review_comment_message"),
        to_date("review_creation_date").alias("review_creation_date"),
        to_date("review_answer_timestamp").alias("review_answer_date")
    )
)

display(fact_reviews.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, count, countDistinct, sum, when
)

# 1. Overall record validation
fact_reviews.select(
    count("*").alias("total_records"),
    countDistinct("review_id", "order_id").alias("unique_review_order_keys"),
    sum(when(col("review_id").isNull(), 1).otherwise(0))
        .alias("null_review_ids"),
    sum(when(col("order_id").isNull(), 1).otherwise(0))
        .alias("null_order_ids")
).show()

# 2. Duplicate composite keys
fact_reviews.groupBy("review_id", "order_id") \
    .count() \
    .filter(col("count") > 1) \
    .show()

# 3. Review score distribution
fact_reviews.groupBy("review_score") \
    .count() \
    .orderBy("review_score") \
    .show()

# 4. Invalid review scores
fact_reviews.filter(
    (col("review_score") < 1) |
    (col("review_score") > 5) |
    col("review_score").isNull()
).show()

# 5. Review response timing
fact_reviews.select(
    sum(when(
        col("review_answer_date") < col("review_creation_date"), 1
    ).otherwise(0)).alias("answer_before_creation"),
    sum(when(
        col("review_answer_date").isNull(), 1
    ).otherwise(0)).alias("missing_answer_dates")
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    fact_reviews.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_fact_reviews")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_fact_reviews = spark.table("gold_fact_reviews")

print("Saved records:", gold_fact_reviews.count())

print(
    "Unique review-order keys:",
    gold_fact_reviews.select(
        "review_id", "order_id"
    ).distinct().count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

# Load Gold tables
orders = spark.table("gold_fact_orders")
order_items = spark.table("gold_fact_order_items")
payments = spark.table("gold_fact_payments")
reviews = spark.table("gold_fact_reviews")

customers = spark.table("gold_dim_customers")
products = spark.table("gold_dim_products")
sellers = spark.table("gold_dim_sellers")
dates = spark.table("gold_dim_date")


def check_orphans(fact_df, dimension_df, fact_key, dimension_key, label):
    orphan_count = (
        fact_df.select(fact_key).distinct()
        .join(
            dimension_df.select(dimension_key).distinct(),
            fact_df[fact_key] == dimension_df[dimension_key],
            "left_anti"
        )
        .count()
    )

    print(f"{label}: {orphan_count} unmatched keys")


# Customer relationships
check_orphans(
    orders, customers,
    "customer_id", "customer_id",
    "Orders -> Customers"
)

# Order relationships
check_orphans(
    order_items, orders,
    "order_id", "order_id",
    "Order Items -> Orders"
)

check_orphans(
    payments, orders,
    "order_id", "order_id",
    "Payments -> Orders"
)

check_orphans(
    reviews, orders,
    "order_id", "order_id",
    "Reviews -> Orders"
)

# Product and seller relationships
check_orphans(
    order_items, products,
    "product_id", "product_id",
    "Order Items -> Products"
)

check_orphans(
    order_items, sellers,
    "seller_id", "seller_id",
    "Order Items -> Sellers"
)

# Date relationships
check_orphans(
    orders.filter(col("purchase_date").isNotNull()),
    dates,
    "purchase_date", "date",
    "Orders -> Date"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, trim, lower, upper, when
)

silver_geolocation = spark.table("silver_geolocation")

dim_geolocation = (
    silver_geolocation
    .select(
        col("geolocation_zip_code_prefix"),
        col("latitude"),
        col("longitude"),
        lower(trim(col("city"))).alias("city"),
        upper(trim(col("state"))).alias("state")
    )
)

display(dim_geolocation.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, count, countDistinct, sum, when
)

# 1. Overall validation
dim_geolocation.select(
    count("*").alias("total_records"),
    countDistinct("geolocation_zip_code_prefix").alias("unique_zip_prefixes"),
    sum(when(col("geolocation_zip_code_prefix").isNull(), 1)
        .otherwise(0)).alias("null_zip_prefixes")
).show()

# 2. Duplicate ZIP prefixes
dim_geolocation.groupBy("geolocation_zip_code_prefix") \
    .count() \
    .filter(col("count") > 1) \
    .show()

# 3. Missing geographic attributes
dim_geolocation.select(
    sum(when(col("latitude").isNull(), 1).otherwise(0))
        .alias("missing_latitude"),
    sum(when(col("longitude").isNull(), 1).otherwise(0))
        .alias("missing_longitude"),
    sum(when(col("city").isNull(), 1).otherwise(0))
        .alias("missing_city"),
    sum(when(col("state").isNull(), 1).otherwise(0))
        .alias("missing_state")
).show()

# 4. Coordinate range validation
dim_geolocation.filter(
    (col("latitude") < -90) |
    (col("latitude") > 90) |
    (col("longitude") < -180) |
    (col("longitude") > 180)
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    dim_geolocation.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_dim_geolocation")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_dim_geolocation = spark.table("gold_dim_geolocation")

print("Saved records:", gold_dim_geolocation.count())

print(
    "Unique ZIP prefixes:",
    gold_dim_geolocation
    .select("geolocation_zip_code_prefix")
    .distinct()
    .count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

customers = spark.table("gold_dim_customers")
sellers = spark.table("gold_dim_sellers")
geolocation = spark.table("gold_dim_geolocation")


def check_zip_mapping(source_df, source_zip, label):

    unmatched = (
        source_df.select(source_zip).distinct()
        .join(
            geolocation.select(
                "geolocation_zip_code_prefix"
            ).distinct(),
            col(source_zip) ==
            col("geolocation_zip_code_prefix"),
            "left_anti"
        )
        .count()
    )

    print(f"{label}: {unmatched} unmatched ZIP prefixes")


check_zip_mapping(
    customers,
    "customer_zip_code_prefix",
    "Customers -> Geolocation"
)

check_zip_mapping(
    sellers,
    "seller_zip_code_prefix",
    "Sellers -> Geolocation"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_tables = [
    "gold_fact_order_items",
    "gold_fact_orders",
    "gold_fact_payments",
    "gold_fact_reviews",
    "gold_dim_products",
    "gold_dim_customers",
    "gold_dim_sellers",
    "gold_dim_date",
    "gold_dim_geolocation"
]

for table_name in gold_tables:
    df = spark.table(table_name)
    print(
        f"{table_name}: {df.count():,} records | "
        f"{len(df.columns)} columns"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import date_format, col

fact_orders = spark.table("gold_fact_orders")

fact_orders_powerbi = (
    fact_orders
    .withColumn(
        "purchase_date_key",
        date_format("purchase_date", "yyyyMMdd").cast("int")
    )
    .withColumn(
        "approval_date_key",
        date_format("approval_date", "yyyyMMdd").cast("int")
    )
    .withColumn(
        "carrier_delivery_date_key",
        date_format("carrier_delivery_date", "yyyyMMdd").cast("int")
    )
    .withColumn(
        "customer_delivery_date_key",
        date_format("customer_delivery_date", "yyyyMMdd").cast("int")
    )
    .withColumn(
        "estimated_delivery_date_key",
        date_format("estimated_delivery_date", "yyyyMMdd").cast("int")
    )
)

display(fact_orders_powerbi.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, count, sum, when

date_key_columns = [
    "purchase_date_key",
    "approval_date_key",
    "carrier_delivery_date_key",
    "customer_delivery_date_key",
    "estimated_delivery_date_key"
]

for key in date_key_columns:
    print(f"\nValidation: {key}")

    fact_orders_powerbi.select(
        count("*").alias("total_records"),
        sum(when(col(key).isNull(), 1).otherwise(0))
            .alias("null_date_keys")
    ).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    fact_orders_powerbi.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_fact_orders_powerbi")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_fact_orders_powerbi = spark.table("gold_fact_orders_powerbi")

print("Saved records:", gold_fact_orders_powerbi.count())
print("Total columns:", len(gold_fact_orders_powerbi.columns))

gold_fact_orders_powerbi.select(
    "order_id",
    "purchase_date_key",
    "approval_date_key",
    "carrier_delivery_date_key",
    "customer_delivery_date_key",
    "estimated_delivery_date_key"
).show(5, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, date_format

fact_reviews = spark.table("gold_fact_reviews")

fact_reviews_powerbi = (
    fact_reviews
    .withColumn(
        "review_creation_date_key",
        date_format(
            col("review_creation_date"), "yyyyMMdd"
        ).cast("int")
    )
    .withColumn(
        "review_answer_date_key",
        date_format(
            col("review_answer_date"), "yyyyMMdd"
        ).cast("int")
    )
)

display(fact_reviews_powerbi.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, count, sum, when

fact_reviews_powerbi.select(
    count("*").alias("total_records"),
    sum(
        when(col("review_creation_date_key").isNull(), 1)
        .otherwise(0)
    ).alias("missing_creation_keys"),
    sum(
        when(col("review_answer_date_key").isNull(), 1)
        .otherwise(0)
    ).alias("missing_answer_keys")
).show()

# Verify date keys against the date dimension
date_dimension = spark.table("gold_dim_date")

for key in [
    "review_creation_date_key",
    "review_answer_date_key"
]:
    print(f"\nChecking {key}")

    fact_reviews_powerbi.filter(
        col(key).isNotNull()
    ).select(key).distinct().join(
        date_dimension.select(
            col("date_key").alias("dimension_date_key")
        ),
        col(key) == col("dimension_date_key"),
        "left_anti"
    ).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import min, max

fact_reviews_powerbi.select(
    min("review_answer_date").alias("earliest_answer_date"),
    max("review_answer_date").alias("latest_answer_date")
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, sequence, explode, lit,
    year, month, quarter, dayofmonth,
    dayofweek, weekofyear, date_format,
    dayofyear, when
)

# Generate the extended calendar
dim_date_extended = (
    spark.range(1)
    .select(
        explode(
            sequence(
                lit(date_range["min_date"]),
                lit("2018-10-29").cast("date"),
                lit(1).cast("interval day")
            )
        ).alias("date")
    )
)

# Add calendar attributes
dim_date_extended = (
    dim_date_extended
    .withColumn("date_key", date_format("date", "yyyyMMdd").cast("int"))
    .withColumn("year", year("date"))
    .withColumn("quarter", quarter("date"))
    .withColumn("month", month("date"))
    .withColumn("month_name", date_format("date", "MMMM"))
    .withColumn("month_short", date_format("date", "MMM"))
    .withColumn("year_month", date_format("date", "yyyy-MM"))
    .withColumn("day", dayofmonth("date"))
    .withColumn("day_of_year", dayofyear("date"))
    .withColumn("day_of_week", dayofweek("date"))
    .withColumn("day_name", date_format("date", "EEEE"))
    .withColumn("week_of_year", weekofyear("date"))
    .withColumn(
        "is_weekend",
        when(dayofweek("date").isin(1, 7), True).otherwise(False)
    )
)

print("Extended calendar records:", dim_date_extended.count())

dim_date_extended.orderBy(col("date").desc()).show(15)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    count, countDistinct, min, max, col
)

dim_date_extended.select(
    count("*").alias("total_dates"),
    countDistinct("date").alias("unique_dates"),
    countDistinct("date_key").alias("unique_date_keys"),
    min("date").alias("start_date"),
    max("date").alias("end_date")
).show()

# Check duplicate date keys
dim_date_extended.groupBy("date_key") \
    .count() \
    .filter(col("count") > 1) \
    .show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    dim_date_extended.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_dim_date")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    dim_date_extended.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_dim_date")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_dim_date = spark.table("gold_dim_date")

print("Saved records:", gold_dim_date.count())
print(
    "Unique date keys:",
    gold_dim_date.select("date_key").distinct().count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

date_dimension = spark.table("gold_dim_date")

for key in [
    "review_creation_date_key",
    "review_answer_date_key"
]:
    unmatched = (
        fact_reviews_powerbi
        .select(key)
        .distinct()
        .join(
            date_dimension.select(
                col("date_key").alias("dimension_date_key")
            ),
            col(key) == col("dimension_date_key"),
            "left_anti"
        )
        .count()
    )

    print(f"{key}: {unmatched} unmatched date keys")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    fact_reviews_powerbi.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_fact_reviews_powerbi")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_fact_reviews_powerbi = spark.table("gold_fact_reviews_powerbi")

print("Saved records:", gold_fact_reviews_powerbi.count())
print("Total columns:", len(gold_fact_reviews_powerbi.columns))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, date_format

fact_order_items = spark.table("gold_fact_order_items")

fact_order_items_powerbi = (
    fact_order_items
    .withColumn(
        "shipping_limit_date_key",
        date_format(
            col("shipping_limit_date"),
            "yyyyMMdd"
        ).cast("int")
    )
)

display(fact_order_items_powerbi.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, count, sum, when

# Check date-key completeness
fact_order_items_powerbi.select(
    count("*").alias("total_records"),
    sum(
        when(col("shipping_limit_date_key").isNull(), 1)
        .otherwise(0)
    ).alias("missing_shipping_date_keys")
).show()

# Check unmatched date keys
date_dimension = spark.table("gold_dim_date")

unmatched_shipping_dates = (
    fact_order_items_powerbi
    .filter(col("shipping_limit_date_key").isNotNull())
    .select("shipping_limit_date_key")
    .distinct()
    .join(
        date_dimension.select(
            col("date_key").alias("dimension_date_key")
        ),
        col("shipping_limit_date_key") ==
        col("dimension_date_key"),
        "left_anti"
    )
)

print(
    "Unmatched shipping date keys:",
    unmatched_shipping_dates.count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, date_format

date_dimension = spark.table("gold_dim_date")

unmatched_shipping_dates = (
    fact_order_items_powerbi
    .filter(col("shipping_limit_date_key").isNotNull())
    .select("shipping_limit_date_key")
    .distinct()
    .join(
        date_dimension.select(
            col("date_key").alias("dimension_date_key")
        ),
        col("shipping_limit_date_key") ==
        col("dimension_date_key"),
        "left_anti"
    )
)

unmatched_shipping_dates.show(truncate=False)

# Find the actual earliest and latest shipping dates
fact_order_items_powerbi.select(
    col("shipping_limit_date").cast("date").alias("shipping_date")
).selectExpr(
    "MIN(shipping_date) AS earliest_shipping_date",
    "MAX(shipping_date) AS latest_shipping_date"
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, sequence, explode, lit,
    year, month, quarter, dayofmonth,
    dayofweek, weekofyear, date_format,
    dayofyear, when
)

dim_date_extended = (
    spark.range(1)
    .select(
        explode(
            sequence(
                lit(date_range["min_date"]),
                lit("2020-04-09").cast("date"),
                lit(1).cast("interval day")
            )
        ).alias("date")
    )
)

dim_date_extended = (
    dim_date_extended
    .withColumn("date_key", date_format("date", "yyyyMMdd").cast("int"))
    .withColumn("year", year("date"))
    .withColumn("quarter", quarter("date"))
    .withColumn("month", month("date"))
    .withColumn("month_name", date_format("date", "MMMM"))
    .withColumn("month_short", date_format("date", "MMM"))
    .withColumn("year_month", date_format("date", "yyyy-MM"))
    .withColumn("day", dayofmonth("date"))
    .withColumn("day_of_year", dayofyear("date"))
    .withColumn("day_of_week", dayofweek("date"))
    .withColumn("day_name", date_format("date", "EEEE"))
    .withColumn("week_of_year", weekofyear("date"))
    .withColumn(
        "is_weekend",
        when(dayofweek("date").isin(1, 7), True).otherwise(False)
    )
)

print("Total calendar dates:", dim_date_extended.count())

dim_date_extended.orderBy(
    col("date").desc()
).show(10)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import count, countDistinct, min, max, col

dim_date_extended.select(
    count("*").alias("total_dates"),
    countDistinct("date").alias("unique_dates"),
    countDistinct("date_key").alias("unique_date_keys"),
    min("date").alias("start_date"),
    max("date").alias("end_date")
).show()

dim_date_extended.groupBy("date_key") \
    .count() \
    .filter(col("count") > 1) \
    .show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    dim_date_extended.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_dim_date")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_dim_date = spark.table("gold_dim_date")
print("Saved records:", gold_dim_date.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

date_dimension = spark.table("gold_dim_date")

date_checks = [
    (fact_orders_powerbi, "purchase_date_key", "Orders"),
    (fact_reviews_powerbi, "review_creation_date_key", "Review creation"),
    (fact_reviews_powerbi, "review_answer_date_key", "Review answer"),
    (fact_order_items_powerbi, "shipping_limit_date_key", "Shipping limit")
]

for fact_df, key, label in date_checks:
    unmatched = (
        fact_df.filter(col(key).isNotNull())
        .select(key).distinct()
        .join(
            date_dimension.select(
                col("date_key").alias("dimension_date_key")
            ),
            col(key) == col("dimension_date_key"),
            "left_anti"
        ).count()
    )

    print(f"{label}: {unmatched} unmatched date keys")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    fact_order_items_powerbi.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_fact_order_items_powerbi")
)

print("Saved gold_fact_order_items_powerbi successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

saved_items = spark.table("gold_fact_order_items_powerbi")

print("Total records:", saved_items.count())
print(
    "Unique order-item keys:",
    saved_items.select("order_id", "order_item_id").distinct().count()
)

saved_items.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_tables = [
    "gold_fact_order_items",
    "gold_fact_order_items_powerbi",
    "gold_fact_orders",
    "gold_fact_orders_powerbi",
    "gold_fact_payments",
    "gold_fact_reviews",
    "gold_fact_reviews_powerbi",
    "gold_dim_products",
    "gold_dim_customers",
    "gold_dim_sellers",
    "gold_dim_date",
    "gold_dim_geolocation"
]

for table_name in gold_tables:
    df = spark.table(table_name)
    print(f"{table_name}: {df.count():,} rows")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

dimension_checks = [
    ("gold_dim_customers", "customer_id"),
    ("gold_dim_products", "product_id"),
    ("gold_dim_sellers", "seller_id"),
    ("gold_dim_date", "date_key"),
    ("gold_dim_geolocation", "geolocation_zip_code_prefix")
]

for table_name, key in dimension_checks:
    df = spark.table(table_name)

    total_rows = df.count()
    unique_keys = df.select(key).distinct().count()
    null_keys = df.filter(col(key).isNull()).count()

    print(f"\nTable: {table_name}")
    print(f"Total rows: {total_rows:,}")
    print(f"Unique keys: {unique_keys:,}")
    print(f"Null keys: {null_keys:,}")
    print(f"Duplicate keys: {total_rows - unique_keys:,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

gold_dim_orders = (
    spark.table("gold_fact_orders_powerbi")
    .select(
        "order_id",
        "customer_id",
        "purchase_date_key",
        "order_status"
    )
    .dropDuplicates(["order_id"])
)

print("Rows:", gold_dim_orders.count())
print(
    "Unique order IDs:",
    gold_dim_orders.select("order_id").distinct().count()
)
print(
    "Null order IDs:",
    gold_dim_orders.filter(col("order_id").isNull()).count()
)

gold_dim_orders.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    gold_dim_orders.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_dim_orders")
)

print("gold_dim_orders saved successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

saved_orders_dim = spark.table("gold_dim_orders")

print("Saved rows:", saved_orders_dim.count())
print(
    "Unique order IDs:",
    saved_orders_dim.select("order_id").distinct().count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

payments = spark.table("gold_fact_payments")
orders_dim = spark.table("gold_dim_orders")

unmatched_payments = (
    payments.select("order_id").distinct()
    .join(
        orders_dim.select("order_id"),
        on="order_id",
        how="left_anti"
    )
)

print("Distinct payment orders:", payments.select("order_id").distinct().count())
print("Unmatched payment orders:", unmatched_payments.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

reviews = spark.table("gold_fact_reviews_powerbi")
orders_dim = spark.table("gold_dim_orders")

unmatched_reviews = (
    reviews.select("order_id").distinct()
    .join(
        orders_dim.select("order_id"),
        on="order_id",
        how="left_anti"
    )
)

print(
    "Distinct reviewed orders:",
    reviews.select("order_id").distinct().count()
)
print(
    "Unmatched reviewed orders:",
    unmatched_reviews.count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

order_items = spark.table("gold_fact_order_items_powerbi")
orders_dim = spark.table("gold_dim_orders")

unmatched_order_items = (
    order_items.select("order_id").distinct()
    .join(
        orders_dim.select("order_id"),
        on="order_id",
        how="left_anti"
    )
)

print(
    "Distinct order-item orders:",
    order_items.select("order_id").distinct().count()
)
print(
    "Unmatched order-item orders:",
    unmatched_order_items.count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

orders_dim = spark.table("gold_dim_orders")
customers = spark.table("gold_dim_customers")
dates = spark.table("gold_dim_date")

# Customer relationship
unmatched_customers = (
    orders_dim.select("customer_id").distinct()
    .join(
        customers.select("customer_id"),
        on="customer_id",
        how="left_anti"
    )
)

# Purchase date relationship
unmatched_purchase_dates = (
    orders_dim.select("purchase_date_key").distinct()
    .filter(col("purchase_date_key").isNotNull())
    .join(
        dates.select(col("date_key").alias("dimension_date_key")),
        col("purchase_date_key") == col("dimension_date_key"),
        "left_anti"
    )
)

print("Unmatched customers:", unmatched_customers.count())
print("Unmatched purchase dates:", unmatched_purchase_dates.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("Spark application:", spark.sparkContext.applicationId)
print("Spark session is responsive")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, lit, broadcast, when, sum as spark_sum
)

orders = spark.table("gold_fact_orders_powerbi")

date_roles = [
    "approval_date_key",
    "carrier_delivery_date_key",
    "customer_delivery_date_key",
    "estimated_delivery_date_key"
]

# Build a combined list of distinct, non-null date keys
all_date_keys = None

for role in date_roles:
    role_keys = (
        orders
        .filter(col(role).isNotNull())
        .select(
            lit(role).alias("date_role"),
            col(role).alias("date_key")
        )
        .distinct()
    )

    all_date_keys = (
        role_keys if all_date_keys is None
        else all_date_keys.unionByName(role_keys)
    )

# Compare all four date roles against the date dimension
date_dimension = broadcast(
    spark.table("gold_dim_date")
    .select(col("date_key").alias("dimension_date_key"))
)

validation = (
    all_date_keys
    .join(
        date_dimension,
        all_date_keys.date_key == date_dimension.dimension_date_key,
        "left"
    )
    .groupBy("date_role")
    .agg(
        spark_sum(
            when(col("dimension_date_key").isNull(), 1).otherwise(0)
        ).alias("unmatched_keys")
    )
    .orderBy("date_role")
)

validation.show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

items = spark.table("gold_fact_order_items_powerbi")

order_lookup = (
    spark.table("gold_dim_orders")
    .select(
        "order_id",
        "customer_id",
        "purchase_date_key"
    )
)

items_model = items.join(
    order_lookup,
    on="order_id",
    how="left"
)

print("Total records:", items_model.count())
print(
    "Unique order-item keys:",
    items_model.select("order_id", "order_item_id").distinct().count()
)
print(
    "Missing customer IDs:",
    items_model.filter(col("customer_id").isNull()).count()
)
print(
    "Missing purchase date keys:",
    items_model.filter(col("purchase_date_key").isNull()).count()
)

items_model.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    items_model.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_fact_order_items_powerbi_enriched")
)

print("Enriched order-items fact saved successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

saved_items_model = spark.table(
    "gold_fact_order_items_powerbi_enriched"
)

print("Saved records:", saved_items_model.count())
print(
    "Unique order-item keys:",
    saved_items_model.select(
        "order_id", "order_item_id"
    ).distinct().count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, broadcast

payments = spark.table("gold_fact_payments")

order_lookup = (
    spark.table("gold_dim_orders")
    .select(
        "order_id",
        "customer_id",
        "purchase_date_key"
    )
)

payments_model = payments.join(
    broadcast(order_lookup),
    on="order_id",
    how="left"
)

print("Total records:", payments_model.count())

print(
    "Unique payment keys:",
    payments_model.select(
        "order_id", "payment_sequential"
    ).distinct().count()
)

print(
    "Missing customer IDs:",
    payments_model.filter(col("customer_id").isNull()).count()
)

print(
    "Missing purchase date keys:",
    payments_model.filter(col("purchase_date_key").isNull()).count()
)

payments_model.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    payments_model.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_fact_payments_powerbi_enriched")
)

print("Enriched payments fact saved successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

saved_payments = spark.table(
    "gold_fact_payments_powerbi_enriched"
)

print("Saved records:", saved_payments.count())

print(
    "Unique payment keys:",
    saved_payments.select(
        "order_id", "payment_sequential"
    ).distinct().count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, broadcast

reviews = spark.table("gold_fact_reviews_powerbi")

order_lookup = (
    spark.table("gold_dim_orders")
    .select(
        "order_id",
        "customer_id",
        "purchase_date_key"
    )
)

reviews_model = reviews.join(
    broadcast(order_lookup),
    on="order_id",
    how="left"
)

print("Total records:", reviews_model.count())

print(
    "Unique review keys:",
    reviews_model.select(
        "review_id", "order_id"
    ).distinct().count()
)

print(
    "Missing customer IDs:",
    reviews_model.filter(col("customer_id").isNull()).count()
)

print(
    "Missing purchase date keys:",
    reviews_model.filter(col("purchase_date_key").isNull()).count()
)

reviews_model.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    reviews_model.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_fact_reviews_powerbi_enriched")
)

print("Enriched reviews fact saved successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

saved_reviews = spark.table(
    "gold_fact_reviews_powerbi_enriched"
)

print("Saved records:", saved_reviews.count())

print(
    "Unique review keys:",
    saved_reviews.select(
        "review_id", "order_id"
    ).distinct().count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

geo = spark.table("gold_dim_geolocation")

geography_tables = [
    "gold_dim_customer_geolocation",
    "gold_dim_seller_geolocation"
]

for table_name in geography_tables:
    (
        geo.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )

    print(f"Saved: {table_name}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    items_model.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_fact_order_items_powerbi_enriched")
)

print("Enriched order-items fact saved successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

geo = spark.table("gold_dim_geolocation")

print("Geolocation records:", geo.count())
geo.show(5)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

geo = spark.table("gold_dim_geolocation")

print("Geolocation records:", geo.count())
geo.show(5)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

geography_tables = [
    "gold_dim_customer_geolocation",
    "gold_dim_seller_geolocation"
]

for table_name in geography_tables:
    (
        geo.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )

    print(f"Saved: {table_name}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

geo = spark.table("gold_dim_geolocation")

geography_tables = [
    "gold_dim_customer_geolocation",
    "gold_dim_seller_geolocation"
]

for table_name in geography_tables:
    (
        geo.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )

    print(f"Saved: {table_name}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

for table_name in geography_tables:
    df = spark.table(table_name)

    print(
        table_name,
        "| Rows:", df.count(),
        "| Unique ZIP keys:",
        df.select("geolocation_zip_code_prefix").distinct().count()
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

customers = spark.table("gold_dim_customers")
sellers = spark.table("gold_dim_sellers")

customer_geo = spark.table("gold_dim_customer_geolocation")
seller_geo = spark.table("gold_dim_seller_geolocation")

# Customer ZIP validation
unmatched_customer_rows = customers.join(
    customer_geo,
    customers.customer_zip_code_prefix ==
    customer_geo.geolocation_zip_code_prefix,
    "left_anti"
)

# Seller ZIP validation
unmatched_seller_rows = sellers.join(
    seller_geo,
    sellers.seller_zip_code_prefix ==
    seller_geo.geolocation_zip_code_prefix,
    "left_anti"
)

print("CUSTOMER GEOGRAPHY")
print("Unmatched customer records:", unmatched_customer_rows.count())
print(
    "Unmatched distinct ZIP prefixes:",
    unmatched_customer_rows
    .select("customer_zip_code_prefix")
    .distinct()
    .count()
)

print("\nSELLER GEOGRAPHY")
print("Unmatched seller records:", unmatched_seller_rows.count())
print(
    "Unmatched distinct ZIP prefixes:",
    unmatched_seller_rows
    .select("seller_zip_code_prefix")
    .distinct()
    .count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

relationship_pairs = [
    ("gold_dim_customers", "customer_id",
     "gold_fact_orders_powerbi", "customer_id"),

    ("gold_dim_customers", "customer_id",
     "gold_fact_order_items_powerbi_enriched", "customer_id"),

    ("gold_dim_customers", "customer_id",
     "gold_fact_payments_powerbi_enriched", "customer_id"),

    ("gold_dim_customers", "customer_id",
     "gold_fact_reviews_powerbi_enriched", "customer_id"),

    ("gold_dim_products", "product_id",
     "gold_fact_order_items_powerbi_enriched", "product_id"),

    ("gold_dim_sellers", "seller_id",
     "gold_fact_order_items_powerbi_enriched", "seller_id"),

    ("gold_dim_date", "date_key",
     "gold_fact_orders_powerbi", "purchase_date_key"),

    ("gold_dim_date", "date_key",
     "gold_fact_order_items_powerbi_enriched", "purchase_date_key"),

    ("gold_dim_date", "date_key",
     "gold_fact_payments_powerbi_enriched", "purchase_date_key"),

    ("gold_dim_date", "date_key",
     "gold_fact_reviews_powerbi_enriched", "review_creation_date_key"),

    ("gold_dim_customer_geolocation", "geolocation_zip_code_prefix",
     "gold_dim_customers", "customer_zip_code_prefix"),

    ("gold_dim_seller_geolocation", "geolocation_zip_code_prefix",
     "gold_dim_sellers", "seller_zip_code_prefix")
]

for left_table, left_key, right_table, right_key in relationship_pairs:

    left_type = spark.table(left_table).schema[left_key].dataType.simpleString()
    right_type = spark.table(right_table).schema[right_key].dataType.simpleString()

    result = "MATCH" if left_type == right_type else "TYPE MISMATCH"

    print(
        f"{left_table}.{left_key} [{left_type}] "
        f"-> {right_table}.{right_key} [{right_type}] : {result}"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_tables = [
    "gold_fact_order_items_powerbi_enriched",
    "gold_fact_orders_powerbi",
    "gold_fact_payments_powerbi_enriched",
    "gold_fact_reviews_powerbi_enriched",
    "gold_dim_customers",
    "gold_dim_products",
    "gold_dim_sellers",
    "gold_dim_date",
    "gold_dim_customer_geolocation",
    "gold_dim_seller_geolocation"
]

for table_name in gold_tables:
    try:
        df = spark.table(table_name)
        print(
            f"{table_name}: "
            f"{df.count():,} records"
        )
    except Exception as e:
        print(f"ERROR - {table_name}: {e}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

key_checks = {
    "gold_fact_order_items_powerbi_enriched": [
        "order_id", "order_item_id"
    ],
    "gold_fact_orders_powerbi": [
        "order_id"
    ],
    "gold_fact_payments_powerbi_enriched": [
        "order_id", "payment_sequential"
    ],
    "gold_fact_reviews_powerbi_enriched": [
        "review_id", "order_id"
    ],
    "gold_dim_customers": [
        "customer_id"
    ],
    "gold_dim_products": [
        "product_id"
    ],
    "gold_dim_sellers": [
        "seller_id"
    ],
    "gold_dim_date": [
        "date_key"
    ],
    "gold_dim_customer_geolocation": [
        "geolocation_zip_code_prefix"
    ],
    "gold_dim_seller_geolocation": [
        "geolocation_zip_code_prefix"
    ]
}

for table_name, key_columns in key_checks.items():

    df = spark.table(table_name)

    null_keys = df.filter(
        F.expr(
            " OR ".join(
                [f"`{c}` IS NULL" for c in key_columns]
            )
        )
    ).count()

    duplicate_keys = (
        df.groupBy(*key_columns)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    print(
        f"{table_name} | "
        f"Null keys: {null_keys} | "
        f"Duplicate keys: {duplicate_keys}"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

foreign_key_checks = [
    ("gold_fact_orders_powerbi", "customer_id",
     "gold_dim_customers", "customer_id"),

    ("gold_fact_order_items_powerbi_enriched", "customer_id",
     "gold_dim_customers", "customer_id"),

    ("gold_fact_order_items_powerbi_enriched", "product_id",
     "gold_dim_products", "product_id"),

    ("gold_fact_order_items_powerbi_enriched", "seller_id",
     "gold_dim_sellers", "seller_id"),

    ("gold_fact_payments_powerbi_enriched", "customer_id",
     "gold_dim_customers", "customer_id"),

    ("gold_fact_reviews_powerbi_enriched", "customer_id",
     "gold_dim_customers", "customer_id"),

    ("gold_fact_orders_powerbi", "purchase_date_key",
     "gold_dim_date", "date_key"),

    ("gold_fact_order_items_powerbi_enriched", "purchase_date_key",
     "gold_dim_date", "date_key"),

    ("gold_fact_payments_powerbi_enriched", "purchase_date_key",
     "gold_dim_date", "date_key"),

    ("gold_fact_reviews_powerbi_enriched", "review_creation_date_key",
     "gold_dim_date", "date_key")
]

for fact_table, fact_key, dim_table, dim_key in foreign_key_checks:

    fact_df = spark.table(fact_table)
    dim_df = spark.table(dim_table)

    unmatched = (
        fact_df
        .filter(F.col(fact_key).isNotNull())
        .select(fact_key)
        .distinct()
        .join(
            dim_df.select(F.col(dim_key).alias("dimension_key")),
            F.col(fact_key) == F.col("dimension_key"),
            "left_anti"
        )
        .count()
    )

    null_keys = fact_df.filter(
        F.col(fact_key).isNull()
    ).count()

    print(
        f"{fact_table}.{fact_key} -> "
        f"{dim_table}.{dim_key} | "
        f"Unmatched: {unmatched} | "
        f"Nulls: {null_keys}"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

date_relationships = [
    ("gold_fact_orders_powerbi", "purchase_date_key"),
    ("gold_fact_orders_powerbi", "approval_date_key"),
    ("gold_fact_orders_powerbi", "carrier_delivery_date_key"),
    ("gold_fact_orders_powerbi", "customer_delivery_date_key"),
    ("gold_fact_orders_powerbi", "estimated_delivery_date_key"),

    ("gold_fact_order_items_powerbi_enriched", "purchase_date_key"),
    ("gold_fact_order_items_powerbi_enriched", "shipping_limit_date_key"),

    ("gold_fact_payments_powerbi_enriched", "purchase_date_key"),

    ("gold_fact_reviews_powerbi_enriched", "review_creation_date_key"),
    ("gold_fact_reviews_powerbi_enriched", "review_answer_date_key")
]

date_dim = spark.table("gold_dim_date").select(
    F.col("date_key").alias("dimension_date_key")
).distinct()

for table_name, date_column in date_relationships:

    fact_df = spark.table(table_name)

    non_null_keys = fact_df.filter(
        F.col(date_column).isNotNull()
    ).select(date_column).distinct()

    unmatched = non_null_keys.join(
        date_dim,
        non_null_keys[date_column] == date_dim["dimension_date_key"],
        "left_anti"
    ).count()

    null_count = fact_df.filter(
        F.col(date_column).isNull()
    ).count()

    print(
        f"{table_name}.{date_column} | "
        f"Unmatched: {unmatched} | "
        f"Null dates: {null_count}"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

items = spark.table("gold_fact_order_items_powerbi_enriched")
payments = spark.table("gold_fact_payments_powerbi_enriched")

item_metrics = items.agg(
    F.count("*").alias("item_rows"),
    F.sum("price").alias("product_revenue"),
    F.sum("freight_value").alias("total_freight"),
    F.sum("total_item_value").alias("total_sales_value")
).first()

payment_total = payments.agg(
    F.sum("payment_value").alias("total_payment_value")
).first()["total_payment_value"]

expected_sales = (
    item_metrics["product_revenue"]
    + item_metrics["total_freight"]
)

difference = (
    item_metrics["total_sales_value"] - expected_sales
)

print("ORDER ITEM ROWS:", item_metrics["item_rows"])
print("PRODUCT REVENUE:", item_metrics["product_revenue"])
print("TOTAL FREIGHT:", item_metrics["total_freight"])
print("TOTAL SALES VALUE:", item_metrics["total_sales_value"])
print("RECONCILIATION DIFFERENCE:", difference)
print("TOTAL PAYMENT VALUE:", payment_total)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

# Aggregate order-item values by order
item_totals = (
    spark.table("gold_fact_order_items_powerbi_enriched")
    .groupBy("order_id")
    .agg(
        F.sum("total_item_value").alias("item_total")
    )
)

# Aggregate multiple payment records by order
payment_totals = (
    spark.table("gold_fact_payments_powerbi_enriched")
    .groupBy("order_id")
    .agg(
        F.sum("payment_value").alias("payment_total")
    )
)

# Compare both amounts at order level
reconciliation = (
    item_totals
    .join(payment_totals, "order_id", "full_outer")
    .fillna(0, subset=["item_total", "payment_total"])
    .withColumn(
        "difference",
        F.col("payment_total") - F.col("item_total")
    )
)

# Summarize reconciliation
reconciliation.select(
    F.count("*").alias("compared_orders"),

    F.sum(
        F.when(F.abs(F.col("difference")) <= 0.01, 1)
        .otherwise(0)
    ).alias("matched_orders"),

    F.sum(
        F.when(F.col("difference") > 0.01, 1)
        .otherwise(0)
    ).alias("payment_higher"),

    F.sum(
        F.when(F.col("difference") < -0.01, 1)
        .otherwise(0)
    ).alias("payment_lower")
).show()

# Inspect largest discrepancies
reconciliation.orderBy(
    F.abs(F.col("difference")).desc()
).show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

# Aggregate order items
item_totals = (
    spark.table("gold_fact_order_items_powerbi_enriched")
    .groupBy("order_id")
    .agg(
        F.sum("total_item_value").alias("item_total"),
        F.count("*").alias("item_rows")
    )
)

# Aggregate payments
payment_totals = (
    spark.table("gold_fact_payments_powerbi_enriched")
    .groupBy("order_id")
    .agg(
        F.sum("payment_value").alias("payment_total"),
        F.count("*").alias("payment_rows")
    )
)

# Include every order from the order header
orders = spark.table("gold_fact_orders_powerbi").select(
    "order_id", "order_status"
)

reconciliation = (
    orders
    .join(item_totals, "order_id", "left")
    .join(payment_totals, "order_id", "left")
    .withColumn(
        "difference",
        F.col("payment_total") - F.col("item_total")
    )
    .withColumn(
        "reconciliation_status",
        F.when(F.col("item_rows").isNull(), "NO_ORDER_ITEMS")
        .when(F.col("payment_rows").isNull(), "NO_PAYMENT_RECORD")
        .when(F.abs(F.col("difference")) <= 0.01, "MATCHED")
        .when(F.col("difference") > 0.01, "PAYMENT_HIGHER")
        .otherwise("PAYMENT_LOWER")
    )
)

# Classification summary
reconciliation.groupBy(
    "reconciliation_status"
).agg(
    F.count("*").alias("orders")
).orderBy(
    "reconciliation_status"
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

reconciliation.filter(
    F.col("reconciliation_status").isin(
        "PAYMENT_HIGHER",
        "PAYMENT_LOWER"
    )
).groupBy(
    "reconciliation_status",
    "order_status"
).agg(
    F.count("*").alias("orders"),
    F.round(F.sum("item_total"), 2).alias("item_value"),
    F.round(F.sum("payment_total"), 2).alias("payment_value"),
    F.round(F.sum("difference"), 2).alias("net_difference")
).orderBy(
    "reconciliation_status",
    "order_status"
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

# Aggregate product and freight amounts by order
item_detail = (
    spark.table("gold_fact_order_items_powerbi_enriched")
    .groupBy("order_id")
    .agg(
        F.sum("price").alias("product_total"),
        F.sum("freight_value").alias("freight_total"),
        F.sum("total_item_value").alias("item_total"),
        F.count("*").alias("item_count")
    )
)

# Aggregate payment information by order
payment_detail = (
    spark.table("gold_fact_payments_powerbi_enriched")
    .groupBy("order_id")
    .agg(
        F.sum("payment_value").alias("payment_total"),
        F.count("*").alias("payment_count"),
        F.concat_ws(
            ", ",
            F.collect_set("payment_type")
        ).alias("payment_types"),
        F.concat_ws(
            ", ",
            F.collect_set("payment_quality_flag")
        ).alias("payment_quality_flags")
    )
)

# Combine with order status
order_detail = (
    spark.table("gold_fact_orders_powerbi")
    .select("order_id", "order_status")
)

# Build detailed reconciliation
detailed_reconciliation = (
    order_detail
    .join(item_detail, "order_id", "inner")
    .join(payment_detail, "order_id", "inner")
    .withColumn(
        "difference",
        F.round(
            F.col("payment_total") - F.col("item_total"), 2
        )
    )
    .filter(F.abs(F.col("difference")) > 0.01)
)

# Show the largest mismatches
detailed_reconciliation.select(
    "order_id",
    "order_status",
    "item_count",
    "product_total",
    "freight_total",
    "item_total",
    "payment_count",
    "payment_types",
    "payment_total",
    "difference",
    "payment_quality_flags"
).orderBy(
    F.abs(F.col("difference")).desc()
).show(25, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

sample_orders = [
    "ce6d150fb29ada17d2082f4847107665",
    "6e5fe7366a2e1bfbf3257dba0af1267f",
    "262118ce178bb3e4590a3adcf6d62e6b"
]

# Original Bronze order items
bronze_items = spark.table("bronze_order_items")

print("BRONZE ORDER ITEMS")
bronze_items.filter(
    F.col("order_id").isin(sample_orders)
).show(50, truncate=False)

# Original Bronze payments
bronze_payments = spark.table("bronze_payments")

print("BRONZE PAYMENTS")
bronze_payments.filter(
    F.col("order_id").isin(sample_orders)
).show(50, truncate=False)

# Recalculate amounts directly from Bronze
raw_item_totals = (
    bronze_items
    .filter(F.col("order_id").isin(sample_orders))
    .groupBy("order_id")
    .agg(
        F.sum(
            F.col("price").cast("decimal(12,2)")
            + F.col("freight_value").cast("decimal(12,2)")
        ).alias("bronze_item_total")
    )
)

raw_payment_totals = (
    bronze_payments
    .filter(F.col("order_id").isin(sample_orders))
    .groupBy("order_id")
    .agg(
        F.sum(
            F.col("payment_value").cast("decimal(12,2)")
        ).alias("bronze_payment_total")
    )
)

print("BRONZE RECONCILIATION")

raw_item_totals.join(
    raw_payment_totals,
    "order_id",
    "full_outer"
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

# 1. Compare Bronze and Gold order-item totals

bronze_items = (
    spark.table("bronze_order_items")
    .groupBy("order_id")
    .agg(
        F.sum(
            F.col("price").cast("decimal(12,2)") +
            F.col("freight_value").cast("decimal(12,2)")
        ).alias("source_total")
    )
)

gold_items = (
    spark.table("gold_fact_order_items_powerbi_enriched")
    .groupBy("order_id")
    .agg(
        F.sum("total_item_value").alias("gold_total")
    )
)

item_comparison = bronze_items.join(
    gold_items, "order_id", "full_outer"
)

# 2. Compare Bronze and Gold payment totals

bronze_payments = (
    spark.table("bronze_payments")
    .groupBy("order_id")
    .agg(
        F.sum(
            F.col("payment_value").cast("decimal(12,2)")
        ).alias("source_total")
    )
)

gold_payments = (
    spark.table("gold_fact_payments_powerbi_enriched")
    .groupBy("order_id")
    .agg(
        F.sum("payment_value").alias("gold_total")
    )
)

payment_comparison = bronze_payments.join(
    gold_payments, "order_id", "full_outer"
)

# 3. Print source-to-Gold discrepancies

def audit_comparison(df, name):
    result = df.withColumn(
        "difference",
        F.col("gold_total") - F.col("source_total")
    )

    summary = result.agg(
        F.count("*").alias("orders"),
        F.sum(
            F.when(
                F.abs(F.col("difference")) <= 0.01, 1
            ).otherwise(0)
        ).alias("matched"),
        F.sum(
            F.when(
                (F.col("source_total").isNull()) |
                (F.col("gold_total").isNull()) |
                (F.abs(F.col("difference")) > 0.01),
                1
            ).otherwise(0)
        ).alias("discrepancies")
    )

    print(name)
    summary.show()

audit_comparison(item_comparison, "ORDER ITEMS")
audit_comparison(payment_comparison, "PAYMENTS")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

# Aggregate order item totals
item_totals = (
    spark.table("gold_fact_order_items_powerbi_enriched")
    .groupBy("order_id")
    .agg(
        F.sum("total_item_value").alias("item_total")
    )
)

# Aggregate payment totals
payment_totals = (
    spark.table("gold_fact_payments_powerbi_enriched")
    .groupBy("order_id")
    .agg(
        F.sum("payment_value").alias("payment_total")
    )
)

# Compare orders that have both item and payment records
financial_audit = (
    item_totals
    .join(payment_totals, on="order_id", how="inner")
    .join(
        spark.table("gold_fact_orders_powerbi")
        .select("order_id", "order_status"),
        on="order_id",
        how="left"
    )
    .withColumn(
        "payment_difference",
        F.round(F.col("payment_total") - F.col("item_total"), 2)
    )
    .filter(F.abs(F.col("payment_difference")) > F.lit(0.01))
    .withColumn(
        "reconciliation_status",
        F.when(
            F.col("payment_difference") > 0,
            "PAYMENT_HIGHER"
        ).otherwise("PAYMENT_LOWER")
    )
    .select(
        "order_id",
        "order_status",
        "item_total",
        "payment_total",
        "payment_difference",
        "reconciliation_status"
    )
)

# Save the audit table
(
    financial_audit.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_audit_order_financial_reconciliation")
)

# Validate the audit table
audit_table = spark.table("gold_audit_order_financial_reconciliation")

print("Financial reconciliation audit records:", audit_table.count())

display(
    audit_table
    .groupBy("reconciliation_status", "order_status")
    .count()
    .orderBy("reconciliation_status", "order_status")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

# Gold tables, their expected row counts, and their primary keys
gold_checks = [
    ("gold_fact_orders_powerbi", 99441, ["order_id"]),
    ("gold_fact_order_items_powerbi_enriched", 112650, ["order_id", "order_item_id"]),
    ("gold_fact_payments_powerbi_enriched", 103886, ["order_id", "payment_sequential"]),
    ("gold_fact_reviews_powerbi_enriched", 99224, ["review_id", "order_id"]),
    ("gold_dim_customers", 99441, ["customer_id"]),
    ("gold_dim_products", 32951, ["product_id"]),
    ("gold_dim_sellers", 3095, ["seller_id"])
]

results = []

for table_name, expected_count, keys in gold_checks:
    df = spark.table(table_name)

    row_count = df.count()

    null_key_rows = df.filter(
        F.expr(
            " OR ".join([f"`{key}` IS NULL" for key in keys])
        )
    ).count()

    duplicate_key_groups = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    results.append((
        table_name,
        expected_count,
        row_count,
        null_key_rows,
        duplicate_key_groups,
        "PASS" if (
            row_count == expected_count
            and null_key_rows == 0
            and duplicate_key_groups == 0
        ) else "CHECK"
    ))

# Display the consolidated results
result_df = spark.createDataFrame(
    results,
    [
        "table_name",
        "expected_rows",
        "actual_rows",
        "null_key_rows",
        "duplicate_key_groups",
        "audit_status"
    ]
)

display(result_df.orderBy("table_name"))

# Confirm reconciliation audit table remains populated
audit_count = spark.table(
    "gold_audit_order_financial_reconciliation"
).count()

print("Financial reconciliation exceptions:", audit_count)

print(
    "OVERALL RESULT:",
    "PASS" if all(r[5] == "PASS" for r in results)
    and audit_count == 303
    else "CHECK REQUIRED"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

audit = spark.table("gold_audit_order_financial_reconciliation")

print("Total exceptions:", audit.count())
print("Distinct orders:", audit.select("order_id").distinct().count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
