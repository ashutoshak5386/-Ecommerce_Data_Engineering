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


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

# Read Bronze tables
orders_df = spark.read.table("bronze_orders")

customers_df = spark.read.table("bronze_customers")

products_df = spark.read.table("bronze_products")

# Display schemas
orders_df.printSchema()

customers_df.printSchema()

products_df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def profile_data(df, table_name):

    print(f"\n--- {table_name} ---")

    print("Total records:", df.count())

    print("Total columns:", len(df.columns))

    print("Duplicate records:",
          df.count() - df.dropDuplicates().count())

    print("Null values:")

    df.select([
        F.count(
            F.when(F.col(c).isNull(), c)
        ).alias(c)
        for c in df.columns
    ]).show()

profile_data(orders_df, "Orders")
profile_data(customers_df, "Customers")
profile_data(products_df, "Products")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

products_df = spark.read.table("bronze_products")

# Inspect products with missing categories
missing_category = products_df.filter(
    F.col("product_category_name").isNull()
)

print("Products with missing categories:",
      missing_category.count())

missing_category.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

missing_dimensions = products_df.filter(
    F.col("product_weight_g").isNull() |
    F.col("product_length_cm").isNull() |
    F.col("product_height_cm").isNull() |
    F.col("product_width_cm").isNull()
)

print("Products with missing dimensions:",
      missing_dimensions.count())

missing_dimensions.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

products_df.select(
    "product_id",
    "product_category_name",
    "product_weight_g",
    "product_length_cm",
    "product_height_cm",
    "product_width_cm"
).filter(
    F.col("product_weight_g").isNull() |
    F.col("product_length_cm").isNull() |
    F.col("product_height_cm").isNull() |
    F.col("product_width_cm").isNull()
).show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

total = products_df.count()

null_summary = products_df.select([
    F.count(
        F.when(F.col(c).isNull(), 1)
    ).alias(c)
    for c in products_df.columns
])

null_summary.show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("Total products:", products_df.count())

print("Unique product IDs:",
      products_df.select("product_id").distinct().count())

print("Duplicate product IDs:",
      products_df.count() -
      products_df.select("product_id").distinct().count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql import functions as F

# Read Bronze products
products_df = spark.read.table("bronze_products")

# Standardize category values
silver_products = (
    products_df
    .withColumn(
        "product_category_name",
        F.when(
            F.col("product_category_name").isNull() |
            (F.trim(F.col("product_category_name")) == ""),
            F.lit("unknown")
        ).otherwise(F.trim(F.col("product_category_name")))
    )
)

# Validate product IDs
null_ids = silver_products.filter(
    F.col("product_id").isNull()
).count()

if null_ids > 0:
    raise ValueError(
        f"Found {null_ids} products without product IDs"
    )

# Verify uniqueness
duplicate_ids = (
    silver_products.count()
    - silver_products.select("product_id").distinct().count()
)

if duplicate_ids > 0:
    raise ValueError(
        f"Found {duplicate_ids} duplicate product IDs"
    )

# Write Silver Delta table
silver_products.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver_products")

print("SILVER PRODUCTS TRANSFORMATION COMPLETED")

print("Total Silver products:", silver_products.count())

print("Null product IDs:", null_ids)

print("Duplicate product IDs:", duplicate_ids)

print("Silver table: silver_products")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.read.table("silver_products").show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_products = spark.read.table("silver_products")

print("Silver product count:", silver_products.count())

print("Unique product IDs:",
      silver_products.select("product_id").distinct().count())

print("Missing categories:",
      silver_products.filter(
          F.col("product_category_name") == "unknown"
      ).count())

print("Null product IDs:",
      silver_products.filter(
          F.col("product_id").isNull()
      ).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

customers_df = spark.read.table("bronze_customers")

customers_df.printSchema()

customers_df.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Customer data quality validation

# CELL ********************

from pyspark.sql import functions as F

customers_df = spark.read.table("bronze_customers")

print("Total customers:", customers_df.count())

print(
    "Unique customer IDs:",
    customers_df.select("customer_id").distinct().count()
)

print(
    "Duplicate customer IDs:",
    customers_df.count()
    - customers_df.select("customer_id").distinct().count()
)

print(
    "Null customer IDs:",
    customers_df.filter(F.col("customer_id").isNull()).count()
)

print(
    "Null customer unique IDs:",
    customers_df.filter(F.col("customer_unique_id").isNull()).count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Geolocation validation

# CELL ********************

geolocation_df = spark.read.table("bronze_geolocation")

geolocation_df.printSchema()

print("Total geolocation records:", geolocation_df.count())

print(
    "Null ZIP codes:",
    geolocation_df.filter(
        F.col("geolocation_zip_code_prefix").isNull()
    ).count()
)

print(
    "Null latitude:",
    geolocation_df.filter(
        F.col("geolocation_lat").isNull()
    ).count()
)

print(
    "Null longitude:",
    geolocation_df.filter(
        F.col("geolocation_lng").isNull()
    ).count()
)

print(
    "Duplicate ZIP codes:",
    geolocation_df.count()
    - geolocation_df.select(
        "geolocation_zip_code_prefix"
    ).distinct().count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Count distinct ZIP prefixes
distinct_zip_count = (
    geolocation_df
    .select("geolocation_zip_code_prefix")
    .distinct()
    .count()
)

print("Distinct ZIP prefixes:", distinct_zip_count)

# Find ZIP prefixes occurring multiple times
duplicate_zip_df = (
    geolocation_df
    .groupBy("geolocation_zip_code_prefix")
    .count()
    .filter(F.col("count") > 1)
    .orderBy(F.col("count").desc())
)

print("Duplicate ZIP groups:", duplicate_zip_df.count())

display(duplicate_zip_df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

geolocation_df.groupBy(
    "geolocation_zip_code_prefix"
).agg(
    F.countDistinct("geolocation_city").alias("city_count"),
    F.countDistinct("geolocation_state").alias("state_count")
).filter(
    (F.col("city_count") > 1) |
    (F.col("state_count") > 1)
).show(20, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Investigate the city names

# CELL ********************

city_conflicts = (
    geolocation_df
    .groupBy("geolocation_zip_code_prefix")
    .agg(
        F.collect_set("geolocation_city").alias("cities"),
        F.collect_set("geolocation_state").alias("states"),
        F.count("*").alias("record_count")
    )
    .filter(F.size("cities") > 1)
)

display(city_conflicts.limit(20))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Inspect the actual city names

# CELL ********************

geolocation_df.filter(
    F.col("geolocation_zip_code_prefix") == "01001"
).select(
    "geolocation_zip_code_prefix",
    "geolocation_city",
    "geolocation_state",
    "geolocation_lat",
    "geolocation_lng"
).distinct().show(100, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

geolocation_df.select(
    "geolocation_city",
    F.lower(
        F.trim(F.col("geolocation_city"))
    ).alias("normalized_city")
).distinct().show(50, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

geolocation_df.filter(
    F.col("geolocation_zip_code_prefix") == "01001"
).select(
    "geolocation_zip_code_prefix",
    "geolocation_city",
    "geolocation_state"
).distinct().show(100, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

geolocation_df = (
    geolocation_df
    .withColumn(
        "geolocation_lat",
        F.col("geolocation_lat").cast("double")
    )
    .withColumn(
        "geolocation_lng",
        F.col("geolocation_lng").cast("double")
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

geolocation_df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

geolocation_df.select(
    F.min("geolocation_lat").alias("min_lat"),
    F.max("geolocation_lat").alias("max_lat"),
    F.min("geolocation_lng").alias("min_lng"),
    F.max("geolocation_lng").alias("max_lng")
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

geolocation_silver = (
    geolocation_df
    .groupBy("geolocation_zip_code_prefix")
    .agg(
        F.avg("geolocation_lat").alias("latitude"),
        F.avg("geolocation_lng").alias("longitude"),
        F.first("geolocation_city").alias("city"),
        F.first("geolocation_state").alias("state")
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("Original records:", geolocation_df.count())

print("Silver records:", geolocation_silver.count())

print(
    "Unique ZIP prefixes:",
    geolocation_silver.select(
        "geolocation_zip_code_prefix"
    ).distinct().count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Check null values
from pyspark.sql.functions import col, count, when

geolocation_silver.select([
    count(when(col(c).isNull(), c)).alias(c)
    for c in geolocation_silver.columns
]).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

geolocation_silver.groupBy(
    "geolocation_zip_code_prefix"
).count().filter(
    col("count") > 1
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

invalid_coordinates = geolocation_silver.filter(
    (col("latitude") < -90) |
    (col("latitude") > 90) |
    (col("longitude") < -180) |
    (col("longitude") > 180)
)

print("Invalid coordinate records:", invalid_coordinates.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

geolocation_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("silver_geolocation")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Read the Silver Geolocation table

silver_df = spark.read.table("silver_geolocation")

# Check schema
silver_df.printSchema()

# Display first 10 records
silver_df.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("Silver record count:", silver_df.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

silver_df.groupBy("geolocation_zip_code_prefix") \
    .count() \
    .filter(F.col("count") > 1) \
    .show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_df.select([
    F.count(
        F.when(F.col(c).isNull(), c)
    ).alias(c)
    for c in silver_df.columns
]).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_df.filter(
    (F.col("latitude") < -90) |
    (F.col("latitude") > 90) |
    (F.col("longitude") < -180) |
    (F.col("longitude") > 180)
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Create the Gold Geolocation table

# CELL ********************

from pyspark.sql import functions as F

gold_geolocation = (
    silver_df
    .select(
        F.col("geolocation_zip_code_prefix"),
        F.round(F.col("latitude"), 6).alias("latitude"),
        F.round(F.col("longitude"), 6).alias("longitude"),
        F.initcap(F.col("city")).alias("city"),
        F.upper(F.col("state")).alias("state")
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_geolocation.show(10, truncate=False)

print("Gold records:", gold_geolocation.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_geolocation.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("gold_geolocation")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.read.table("gold_geolocation").show(10)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Load Gold table

# CELL ********************

gold_df = spark.read.table("gold_geolocation")

gold_df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("Gold records:", gold_df.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_df.groupBy("geolocation_zip_code_prefix") \
    .count() \
    .filter(F.col("count") > 1) \
    .show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql.functions import col, sum, when

gold_df.select([
    sum(
        when(col(c).isNull(), 1).otherwise(0)
    ).alias(c)
    for c in gold_df.columns
]).show()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_df.groupBy(
    "geolocation_zip_code_prefix"
).count().filter(
    col("count") > 1
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, sum, when

gold_df.select([
    sum(
        when(col(c).isNull(), 1).otherwise(0)
    ).alias(c)
    for c in gold_df.columns
]).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Read Bronze customers table

customers_df = spark.read.table("bronze_customers")

# Display schema
customers_df.printSchema()

# Display first 10 records
customers_df.show(10, truncate=False)

# Count total records
print("Total customer records:", customers_df.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("Total customer records:", customers_df.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

customers_df.groupBy("customer_id") \
    .count() \
    .filter(F.col("count") > 1) \
    .show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, sum, when

customers_df.select([
    sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
    for c in customers_df.columns
]).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

customers_df.groupBy("customer_unique_id") \
    .count() \
    .filter(F.col("count") > 1) \
    .show(10)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

duplicate_customers = customers_df.groupBy(
    "customer_unique_id"
).count().filter(
    F.col("count") > 1
)

print("Duplicate customer groups:",
      duplicate_customers.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import sum

duplicate_customers.select(
    sum(F.col("count") - 1).alias("extra_records")
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

customers_df.join(
    duplicate_customers.select("customer_unique_id"),
    on="customer_unique_id",
    how="inner"
).orderBy(
    "customer_unique_id"
).show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("Total records:", customers_df.count())

print(
    "Distinct customer IDs:",
    customers_df.select("customer_id").distinct().count()
)

print(
    "Distinct unique customer IDs:",
    customers_df.select("customer_unique_id").distinct().count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Check exact duplicate customer records

exact_duplicates = (
    customers_df
    .groupBy(
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state"
    )
    .count()
    .filter(col("count") > 1)
)

print(
    "Exact duplicate groups:",
    exact_duplicates.count()
)

exact_duplicates.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Data standardization

# CELL ********************

customers_df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, trim, lower, upper

customers_clean_df = (
    customers_df
    .withColumn(
        "customer_city",
        lower(trim(col("customer_city")))
    )
    .withColumn(
        "customer_state",
        upper(trim(col("customer_state")))
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

customers_clean_df.select(
    "customer_city",
    "customer_state"
).show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import sum, when, col, trim

customers_clean_df.select([
    sum(
        when(
            col(c).isNull() | (trim(col(c)) == ""),
            1
        ).otherwise(0)
    ).alias(c)
    for c in customers_clean_df.columns
]).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, length

customers_clean_df.select(
    "customer_id",
    "customer_unique_id",
    length(col("customer_id")).alias("customer_id_length"),
    length(col("customer_unique_id")).alias("unique_id_length")
).show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, length

customers_clean_df.select(
    (length(col("customer_id")) != 32)
        .cast("int").alias("invalid_customer_id"),

    (length(col("customer_unique_id")) != 32)
        .cast("int").alias("invalid_unique_id")
).agg(
    {"invalid_customer_id": "sum",
     "invalid_unique_id": "sum"}
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

invalid_id_format = customers_clean_df.filter(
    (~col("customer_id").rlike("^[0-9a-fA-F]{32}$")) |
    (~col("customer_unique_id").rlike("^[0-9a-fA-F]{32}$"))
)

print("Invalid ID format records:", invalid_id_format.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Check duplicate unique customers

# CELL ********************

from pyspark.sql.functions import count

unique_customer_frequency = (
    customers_clean_df
    .groupBy("customer_unique_id")
    .agg(count("*").alias("record_count"))
)

unique_customer_frequency.orderBy(
    col("record_count").desc()
).show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import count

customer_distribution = (
    unique_customer_frequency
    .groupBy("record_count")
    .agg(count("*").alias("number_of_customers"))
    .orderBy("record_count")
)

customer_distribution.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, sum, count, round, when
)

customer_metrics = customer_distribution.agg(
    sum("number_of_customers").alias("total_customers"),

    sum(
        when(
            col("record_count") > 1,
            col("number_of_customers")
        ).otherwise(0)
    ).alias("repeat_customers")
)

customer_metrics = customer_metrics.withColumn(
    "repeat_customer_percentage",
    round(
        col("repeat_customers") /
        col("total_customers") * 100, 2
    )
)

customer_metrics.show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, count, when, sum, length
)

quality_summary = customers_clean_df.agg(

    count("*").alias("total_records"),

    count(when(
        col("customer_id").isNull(), 1
    )).alias("null_customer_id"),

    count(when(
        col("customer_unique_id").isNull(), 1
    )).alias("null_unique_id"),

    count(when(
        length(col("customer_id")) != 32, 1
    )).alias("invalid_customer_id_length"),

    count(when(
        length(col("customer_unique_id")) != 32, 1
    )).alias("invalid_unique_id_length")

)

quality_summary.show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

customers_clean_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("silver_customers")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
    SELECT COUNT(*) AS total_records
    FROM silver_customers
""").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql.functions import col, length, count, when, trim

# Validate ZIP code prefix and state

customers_clean_df.select(
    count("*").alias("total_records"),

    count(
        when(
            col("customer_zip_code_prefix").isNull() |
            (trim(col("customer_zip_code_prefix")) == ""),
            1
        )
    ).alias("invalid_zip_codes"),

    count(
        when(
            col("customer_state").isNull() |
            (trim(col("customer_state")) == ""),
            1
        )
    ).alias("invalid_states"),

    count(
        when(
            length(trim(col("customer_zip_code_prefix"))) != 5,
            1
        )
    ).alias("invalid_zip_length"),

    count(
        when(
            length(trim(col("customer_state"))) != 2,
            1
        )
    ).alias("invalid_state_length")

).show(truncate=False)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


customers_clean_df.select(
    "customer_state"
).distinct().orderBy(
    "customer_state"
).show(100, truncate=False)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, trim, when, count

valid_brazilian_states = [
    "AC", "AL", "AP", "AM", "BA", "CE", "DF",
    "ES", "GO", "MA", "MT", "MS", "MG", "PA",
    "PB", "PR", "PE", "PI", "RJ", "RN", "RS",
    "RO", "RR", "SC", "SP", "SE", "TO"
]

customer_validation = customers_clean_df.agg(
    count("*").alias("total_records"),

    count(when(
        ~col("customer_state").isin(valid_brazilian_states),
        1
    )).alias("invalid_state_codes"),

    count(when(
        ~trim(col("customer_zip_code_prefix").cast("string"))
            .rlike("^[0-9]{5}$"),
        1
    )).alias("invalid_zip_prefixes")
)

customer_validation.show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

silver_customers_df = customers_clean_df.select(
    col("customer_id").cast("string"),
    col("customer_unique_id").cast("string"),
    col("customer_zip_code_prefix").cast("string"),
    col("customer_city"),
    col("customer_state")
)

silver_customers_df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_customers_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("silver_customers")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_customers = spark.read.table("silver_customers")

print("Silver customer records:", silver_customers.count())

silver_customers.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("SHOW TABLES").show(100, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

orders_df = spark.read.table("bronze_orders")

print("Total records:", orders_df.count())

print("\nSchema:")
orders_df.printSchema()

print("\nSample records:")
orders_df.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, count, countDistinct, when, trim, lower
)

orders_df.agg(
    count("*").alias("total_records"),
    countDistinct("order_id").alias("unique_order_ids"),
    countDistinct("customer_id").alias("unique_customer_ids"),
    count(when(col("order_id").isNull(), 1)).alias("null_order_ids"),
    count(when(col("customer_id").isNull(), 1)).alias("null_customer_ids")
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

orders_df.groupBy(
    lower(trim(col("order_status"))).alias("order_status")
).count().orderBy("order_status").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

timestamp_columns = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date"
]

orders_df.select([
    count(when(col(c).isNull(), 1)).alias(c)
    for c in timestamp_columns
]).show(truncate=False)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql.functions import (
    col, lower, trim, when, sum, count
)

timestamp_columns = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date"
]

orders_df.groupBy(
    lower(trim(col("order_status"))).alias("order_status")
).agg(
    count("*").alias("total_orders"),
    *[
        sum(
            when(col(c).isNull(), 1).otherwise(0)
        ).alias(f"null_{c}")
        for c in timestamp_columns
    ]
).orderBy("order_status").show(
    truncate=False
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql.functions import col, lower, trim

delivered_timestamp_issues = orders_df.filter(
    (lower(trim(col("order_status"))) == "delivered") &
    (
        col("order_delivered_customer_date").isNull() |
        col("order_delivered_carrier_date").isNull() |
        col("order_approved_at").isNull()
    )
)

delivered_timestamp_issues.select(
    "order_id",
    "customer_id",
    "order_status",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date"
).show(30, truncate=False)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql.functions import col, lower, trim, when, count

delivered_quality_df = (
    orders_df
    .filter(
        lower(trim(col("order_status"))) == "delivered"
    )
    .withColumn(
        "missing_approval",
        col("order_approved_at").isNull().cast("int")
    )
    .withColumn(
        "missing_carrier",
        col("order_delivered_carrier_date").isNull().cast("int")
    )
    .withColumn(
        "missing_delivery",
        col("order_delivered_customer_date").isNull().cast("int")
    )
)

delivered_quality_df.groupBy(
    "missing_approval",
    "missing_carrier",
    "missing_delivery"
).agg(
    count("*").alias("total_orders")
).orderBy(
    "missing_approval",
    "missing_carrier",
    "missing_delivery"
).show(truncate=False)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, when, sum

delivered_df = orders_df.filter(
    col("order_status") == "delivered"
)

timestamp_issues = delivered_df.agg(
    sum(
        when(
            (col("order_approved_at").isNotNull()) &
            (col("order_approved_at") <
             col("order_purchase_timestamp")), 1
        ).otherwise(0)
    ).alias("approval_before_purchase"),

    sum(
        when(
            (col("order_delivered_carrier_date").isNotNull()) &
            (col("order_approved_at").isNotNull()) &
            (col("order_delivered_carrier_date") <
             col("order_approved_at")), 1
        ).otherwise(0)
    ).alias("carrier_before_approval"),

    sum(
        when(
            (col("order_delivered_customer_date").isNotNull()) &
            (col("order_delivered_carrier_date").isNotNull()) &
            (col("order_delivered_customer_date") <
             col("order_delivered_carrier_date")), 1
        ).otherwise(0)
    ).alias("delivery_before_carrier")
)

timestamp_issues.show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

invalid_carrier_df = delivered_df.filter(
    (col("order_delivered_carrier_date").isNotNull()) &
    (col("order_approved_at").isNotNull()) &
    (
        col("order_delivered_carrier_date") <
        col("order_approved_at")
    )
)

invalid_carrier_df.select(
    "order_id",
    "order_status",
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date"
).show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

invalid_delivery_df = delivered_df.filter(
    (col("order_delivered_customer_date").isNotNull()) &
    (col("order_delivered_carrier_date").isNotNull()) &
    (
        col("order_delivered_customer_date") <
        col("order_delivered_carrier_date")
    )
)

invalid_delivery_df.select(
    "order_id",
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date"
).show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql.functions import col, when, lit

orders_quality_df = orders_df.withColumn(
    "timestamp_quality_flag",
    when(
        col("order_approved_at").isNotNull() &
        (col("order_approved_at") < col("order_purchase_timestamp")),
        "APPROVAL_BEFORE_PURCHASE"
    ).when(
        col("order_delivered_carrier_date").isNotNull() &
        col("order_approved_at").isNotNull() &
        (col("order_delivered_carrier_date") < col("order_approved_at")),
        "CARRIER_BEFORE_APPROVAL"
    ).when(
        col("order_delivered_customer_date").isNotNull() &
        col("order_delivered_carrier_date").isNotNull() &
        (col("order_delivered_customer_date") < col("order_delivered_carrier_date")),
        "DELIVERY_BEFORE_CARRIER"
    ).otherwise("VALID")
)

orders_quality_df.groupBy(
    "timestamp_quality_flag"
).count().show()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

orders_quality_df.filter(
    col("timestamp_quality_flag") == "CARRIER_BEFORE_APPROVAL"
).groupBy(
    "order_status"
).count().orderBy(
    col("count").desc()
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, when

orders_quality_df = (
    orders_df
    .withColumn(
        "approval_before_purchase_flag",
        when(
            col("order_approved_at").isNotNull() &
            (col("order_approved_at") < col("order_purchase_timestamp")),
            1
        ).otherwise(0)
    )
    .withColumn(
        "carrier_before_approval_flag",
        when(
            col("order_delivered_carrier_date").isNotNull() &
            col("order_approved_at").isNotNull() &
            (col("order_delivered_carrier_date") < col("order_approved_at")),
            1
        ).otherwise(0)
    )
    .withColumn(
        "delivery_before_carrier_flag",
        when(
            col("order_delivered_customer_date").isNotNull() &
            col("order_delivered_carrier_date").isNotNull() &
            (col("order_delivered_customer_date") < col("order_delivered_carrier_date")),
            1
        ).otherwise(0)
    )
)

orders_quality_df.select(
    "approval_before_purchase_flag",
    "carrier_before_approval_flag",
    "delivery_before_carrier_flag"
).groupBy(
    "approval_before_purchase_flag",
    "carrier_before_approval_flag",
    "delivery_before_carrier_flag"
).count().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, trim, lower

silver_orders_df = (
    orders_quality_df
    .withColumn(
        "order_status",
        lower(trim(col("order_status")))
    )
    .select(
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
        "approval_before_purchase_flag",
        "carrier_before_approval_flag",
        "delivery_before_carrier_flag"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("Total records:", silver_orders_df.count())

print(
    "Unique order IDs:",
    silver_orders_df.select("order_id").distinct().count()
)

silver_orders_df.groupBy("order_status").count().show()

silver_orders_df.printSchema()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, to_timestamp

timestamp_columns = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date"
]

silver_orders_typed_df = silver_orders_df

for c in timestamp_columns:
    silver_orders_typed_df = silver_orders_typed_df.withColumn(
        c,
        to_timestamp(col(c), "yyyy-MM-dd HH:mm:ss")
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_orders_typed_df.printSchema()

for c in timestamp_columns:
    original_non_null = silver_orders_df.filter(
        col(c).isNotNull()
    ).count()

    converted_non_null = silver_orders_typed_df.filter(
        col(c).isNotNull()
    ).count()

    print(
        c,
        "| Original non-null:", original_non_null,
        "| Converted non-null:", converted_non_null,
        "| Parse failures:", original_non_null - converted_non_null
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_orders_typed_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver_orders")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

saved_orders_df = spark.read.table("silver_orders")

print("Saved records:", saved_orders_df.count())

print(
    "Unique order IDs:",
    saved_orders_df.select("order_id").distinct().count()
)

saved_orders_df.printSchema()

display(saved_orders_df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, sum, when

saved_orders_df.select([
    sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
    for c in [
        "approval_before_purchase_flag",
        "carrier_before_approval_flag",
        "delivery_before_carrier_flag"
    ]
]).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

customers_clean_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("silver_customers")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

saved_customers_df = spark.read.table("silver_customers")

print("Total records:", saved_customers_df.count())

print(
    "Unique customer IDs:",
    saved_customers_df.select("customer_id").distinct().count()
)

print(
    "Unique customer identities:",
    saved_customers_df.select("customer_unique_id").distinct().count()
)

saved_customers_df.printSchema()

display(saved_customers_df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

unmatched_orders_df = (
    saved_orders_df.alias("o")
    .join(
        saved_customers_df.select("customer_id").alias("c"),
        col("o.customer_id") == col("c.customer_id"),
        "left_anti"
    )
)

print("Orders without matching customers:", unmatched_orders_df.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

gold_orders_customers_df = (
    saved_orders_df.alias("o")
    .join(
        saved_customers_df.alias("c"),
        col("o.customer_id") == col("c.customer_id"),
        "inner"
    )
    .select(
        col("o.order_id"),
        col("o.customer_id"),
        col("c.customer_unique_id"),
        col("o.order_status"),
        col("o.order_purchase_timestamp"),
        col("o.order_approved_at"),
        col("o.order_delivered_carrier_date"),
        col("o.order_delivered_customer_date"),
        col("o.order_estimated_delivery_date"),
        col("c.customer_zip_code_prefix"),
        col("c.customer_city"),
        col("c.customer_state"),
        col("o.approval_before_purchase_flag"),
        col("o.carrier_before_approval_flag"),
        col("o.delivery_before_carrier_flag")
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("Total records:", gold_orders_customers_df.count())

print(
    "Unique orders:",
    gold_orders_customers_df.select("order_id").distinct().count()
)

gold_orders_customers_df.printSchema()

display(gold_orders_customers_df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_orders_customers_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("gold_orders_customers")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

order_items_df = spark.read.table("bronze_order_items")

print("Total records:", order_items_df.count())

order_items_df.printSchema()

display(order_items_df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, count, when, sum, trim
)

# 1. Check null values
order_items_df.select([
    count(when(col(c).isNull(), 1)).alias(c)
    for c in order_items_df.columns
]).show()

# 2. Check blank values
order_items_df.select([
    count(
        when(trim(col(c)) == "", 1)
    ).alias(c)
    for c in order_items_df.columns
]).show()

# 3. Check duplicate order-item combinations
print(
    "Duplicate order-item combinations:",
    order_items_df.groupBy("order_id", "order_item_id")
    .count()
    .filter(col("count") > 1)
    .count()
)

# 4. Check numeric columns
order_items_df.select(
    "price", "freight_value"
).describe().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Create Silver Order Items

# CELL ********************

from pyspark.sql.functions import (
    col, trim, to_timestamp
)

silver_order_items_df = (
    order_items_df
    .withColumn(
        "order_item_id",
        trim(col("order_item_id")).cast("integer")
    )
    .withColumn(
        "price",
        trim(col("price")).cast("decimal(12,2)")
    )
    .withColumn(
        "freight_value",
        trim(col("freight_value")).cast("decimal(12,2)")
    )
    .withColumn(
        "shipping_limit_date",
        to_timestamp(
            trim(col("shipping_limit_date")),
            "yyyy-MM-dd HH:mm:ss"
        )
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_order_items_df.printSchema()

print("Total records:", silver_order_items_df.count())

silver_order_items_df.select(
    "price", "freight_value"
).describe().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, sum, when

conversion_checks = [
    ("order_item_id", "integer"),
    ("price", "decimal"),
    ("freight_value", "decimal"),
    ("shipping_limit_date", "timestamp")
]

for column_name, data_type in conversion_checks:

    failures = (
        order_items_df
        .filter(col(column_name).isNotNull())
        .count()
        -
        silver_order_items_df
        .filter(col(column_name).isNotNull())
        .count()
    )

    print(f"{column_name} conversion failures: {failures}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_order_items_df.printSchema()

print("Total records:", silver_order_items_df.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

print("Total records:", silver_order_items_df.count())

print(
    "Duplicate order-item keys:",
    silver_order_items_df
    .groupBy("order_id", "order_item_id")
    .count()
    .filter(col("count") > 1)
    .count()
)

for c in [
    "order_item_id",
    "price",
    "freight_value",
    "shipping_limit_date"
]:
    source_count = order_items_df.filter(
        col(c).isNotNull()
    ).count()

    target_count = silver_order_items_df.filter(
        col(c).isNotNull()
    ).count()

    print(f"{c}: conversion failures = {source_count - target_count}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_order_items_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("silver_order_items")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

saved_order_items_df = spark.read.table("silver_order_items")

print("Saved records:", saved_order_items_df.count())
saved_order_items_df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


payments_df = spark.table("bronze_payments")

print("Total records:", payments_df.count())

payments_df.printSchema()

display(payments_df)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql.functions import (
    col, count, when, trim
)

# Check NULL and blank values
payments_df.select([
    count(
        when(
            col(c).isNull() | (trim(col(c)) == ""),
            1
        )
    ).alias(c)
    for c in payments_df.columns
]).show(truncate=False)

# Check payment types
payments_df.groupBy("payment_type") \
    .count() \
    .orderBy(col("count").desc()) \
    .show(truncate=False)

# Check payment sequential distribution
payments_df.groupBy("payment_sequential") \
    .count() \
    .orderBy("payment_sequential") \
    .show(truncate=False)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql.functions import (
    col, trim, lower, count, sum as spark_sum
)
from pyspark.sql.types import DecimalType

payments_clean_df = (
    payments_df
    .withColumn(
        "order_id",
        trim(col("order_id"))
    )
    .withColumn(
        "payment_type",
        lower(trim(col("payment_type")))
    )
    .withColumn(
        "payment_sequential",
        col("payment_sequential").cast("int")
    )
    .withColumn(
        "payment_installments",
        col("payment_installments").cast("int")
    )
    .withColumn(
        "payment_value",
        col("payment_value").cast(DecimalType(12, 2))
    )
)

payments_clean_df.printSchema()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql.functions import when

payments_clean_df.select(
    count(
        when(
            col("payment_sequential").isNull(), 1
        )
    ).alias("invalid_payment_sequential"),

    count(
        when(
            col("payment_installments").isNull(), 1
        )
    ).alias("invalid_payment_installments"),

    count(
        when(
            col("payment_value").isNull(), 1
        )
    ).alias("invalid_payment_value")
).show()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


payments_clean_df.filter(
    col("payment_type") == "not_defined"
).show(truncate=False)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


payments_clean_df.groupBy(
    "order_id",
    "payment_sequential"
).count().filter(
    col("count") > 1
).show(20, truncate=False)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

payments_clean_df.groupBy(
    "payment_type"
).count().orderBy(
    col("count").desc()
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

payments_clean_df.filter(
    lower(trim(col("payment_type"))) == "not_defined"
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

undefined_payments = payments_clean_df.filter(
    col("payment_type") == "not_defined"
)

undefined_payments.join(
    orders_df.select("order_id", "order_status"),
    on="order_id",
    how="left"
).select(
    "order_id",
    "payment_type",
    "payment_value",
    "order_status"
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import when, col

payments_clean_df = payments_clean_df.withColumn(
    "payment_quality_flag",
    when(
        (col("payment_type") == "not_defined") &
        (col("payment_value") == 0),
        "CANCELED_ZERO_PAYMENT"
    ).otherwise("VALID")
)

payments_clean_df.groupBy(
    "payment_quality_flag"
).count().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, count, when, min, max, avg, sum
)

payments_clean_df.agg(
    count("*").alias("total_records"),

    min("payment_value").alias("minimum_payment"),

    max("payment_value").alias("maximum_payment"),

    avg("payment_value").alias("average_payment"),

    sum("payment_value").alias("total_payment_value"),

    count(
        when(col("payment_value") < 0, 1)
    ).alias("negative_payments"),

    count(
        when(col("payment_value") == 0, 1)
    ).alias("zero_payments")
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

zero_payments_df = payments_clean_df.filter(
    col("payment_value") == 0
)

print("Zero payment records:", zero_payments_df.count())

zero_payments_df.show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

zero_payments_analysis = zero_payments_df.join(
    orders_df.select("order_id", "order_status"),
    on="order_id",
    how="left"
)

zero_payments_analysis.select(
    "order_id",
    "payment_type",
    "payment_installments",
    "payment_value",
    "order_status"
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

zero_order_ids = [
    row["order_id"]
    for row in zero_payments_df.select("order_id").distinct().collect()
]

payments_clean_df.filter(
    col("order_id").isin(zero_order_ids)
).orderBy(
    "order_id", "payment_sequential"
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, when

payments_clean_df = payments_clean_df.withColumn(
    "payment_quality_flag",
    when(
        (col("payment_type") == "not_defined") &
        (col("payment_value") == 0),
        "CANCELED_ZERO_PAYMENT"
    ).when(
        (col("payment_type") == "voucher") &
        (col("payment_value") == 0),
        "ZERO_VALUE_VOUCHER"
    ).otherwise(
        "NO_FLAG"
    )
)

payments_clean_df.groupBy(
    "payment_quality_flag"
).count().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import sum, count, when

payments_clean_df.select(
    count("*").alias("total_records"),
    sum(when(col("order_id").isNull(), 1).otherwise(0)).alias("null_order_id"),
    sum(when(col("payment_sequential").isNull(), 1).otherwise(0)).alias("null_payment_sequential"),
    sum(when(col("payment_type").isNull(), 1).otherwise(0)).alias("null_payment_type"),
    sum(when(col("payment_installments").isNull(), 1).otherwise(0)).alias("null_payment_installments"),
    sum(when(col("payment_value").isNull(), 1).otherwise(0)).alias("null_payment_value"),
    sum(when(col("payment_installments") < 1, 1).otherwise(0)).alias("invalid_installments"),
    sum(when(col("payment_value") < 0, 1).otherwise(0)).alias("negative_payments")
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

invalid_installments_df = payments_clean_df.filter(
    col("payment_installments") < 1
)

print("Invalid installment records:", invalid_installments_df.count())

invalid_installments_df.join(
    orders_df.select("order_id", "order_status"),
    on="order_id",
    how="left"
).select(
    "order_id",
    "payment_sequential",
    "payment_type",
    "payment_installments",
    "payment_value",
    "payment_quality_flag",
    "order_status"
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, when

payments_clean_df = payments_clean_df.withColumn(
    "payment_quality_flag",
    when(
        (col("payment_type") == "not_defined") &
        (col("payment_value") == 0),
        "CANCELED_ZERO_PAYMENT"
    ).when(
        (col("payment_type") == "voucher") &
        (col("payment_value") == 0),
        "ZERO_VALUE_VOUCHER"
    ).when(
        col("payment_installments") < 1,
        "INVALID_INSTALLMENTS"
    ).otherwise(
        "NO_FLAG"
    )
)

payments_clean_df.groupBy(
    "payment_quality_flag"
).count().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

payments_clean_df.write.format("delta").mode("overwrite").saveAsTable(
    "silver_payments"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_payments_df = spark.table("silver_payments")

print("Silver payment records:", silver_payments_df.count())

silver_payments_df.groupBy(
    "payment_quality_flag"
).count().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# clean the order items dataset

# CELL ********************

order_items_df = spark.table("bronze_order_items")

print("Total order item records:", order_items_df.count())

order_items_df.printSchema()

order_items_df.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, count, countDistinct, sum, min, max,
    when, trim
)

print("Total records:", order_items_df.count())

print("Distinct orders:",
      order_items_df.select("order_id").distinct().count())

print("Distinct products:",
      order_items_df.select("product_id").distinct().count())

print("Distinct sellers:",
      order_items_df.select("seller_id").distinct().count())

print("Duplicate order-item keys:")

order_items_df.groupBy(
    "order_id", "order_item_id"
).count().filter(
    col("count") > 1
).show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

columns_to_check = [
    "order_id",
    "order_item_id",
    "product_id",
    "seller_id",
    "shipping_limit_date",
    "price",
    "freight_value"
]

order_items_df.select([
    sum(
        when(
            col(c).isNull() | (trim(col(c).cast("string")) == ""),
            1
        ).otherwise(0)
    ).alias(c)
    for c in columns_to_check
]).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, count, sum, when, to_timestamp
)

order_items_df.select(
    count("*").alias("total_records"),

    sum(
        when(col("price").cast("double").isNull(), 1).otherwise(0)
    ).alias("invalid_price"),

    sum(
        when(col("freight_value").cast("double").isNull(), 1).otherwise(0)
    ).alias("invalid_freight"),

    sum(
        when(col("price").cast("double") < 0, 1).otherwise(0)
    ).alias("negative_price"),

    sum(
        when(col("freight_value").cast("double") < 0, 1).otherwise(0)
    ).alias("negative_freight"),

    sum(
        when(
            to_timestamp(col("shipping_limit_date")).isNull(),
            1
        ).otherwise(0)
    ).alias("invalid_shipping_timestamp")
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import min, max, avg, round

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

order_items_df.select(
    min(col("price").cast("double")).alias("minimum_price"),
    max(col("price").cast("double")).alias("maximum_price"),
    round(avg(col("price").cast("double")), 2).alias("average_price"),
    min(col("freight_value").cast("double")).alias("minimum_freight"),
    max(col("freight_value").cast("double")).alias("maximum_freight"),
    round(avg(col("freight_value").cast("double")), 2).alias("average_freight")
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, trim, to_timestamp

order_items_df = spark.table("bronze_order_items")

order_items_clean_df = (
    order_items_df
    .withColumn("order_id", trim(col("order_id")))
    .withColumn("product_id", trim(col("product_id")))
    .withColumn("seller_id", trim(col("seller_id")))
    .withColumn("order_item_id", col("order_item_id").cast("int"))
    .withColumn("shipping_limit_date", to_timestamp(col("shipping_limit_date")))
    .withColumn("price", col("price").cast("decimal(12,2)"))
    .withColumn("freight_value", col("freight_value").cast("decimal(12,2)"))
)

order_items_clean_df.printSchema()

print("Cleaned records:", order_items_clean_df.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

order_items_clean_df.write.format("delta").mode("overwrite").saveAsTable(
    "silver_order_items"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

saved_items = spark.table("silver_order_items")

print("Records:", saved_items.count())
saved_items.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if spark.catalog.tableExists("silver_order_items"):
    print("Existing table found")

    existing_df = spark.table("silver_order_items")
    existing_df.printSchema()

    print("Existing records:", existing_df.count())
else:
    print("silver_order_items does not exist")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("New DataFrame schema:")
order_items_clean_df.printSchema()

if spark.catalog.tableExists("silver_order_items"):
    print("Existing Delta table schema:")
    spark.table("silver_order_items").printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

from pyspark.sql.types import DecimalType

order_items_clean_df = (
    order_items_clean_df
    .withColumn("price", col("price").cast(DecimalType(12, 2)))
    .withColumn("freight_value", col("freight_value").cast(DecimalType(12, 2)))
)

order_items_clean_df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

order_items_clean_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver_order_items")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_order_items_df = spark.table("silver_order_items")

print("Silver records:", silver_order_items_df.count())

silver_order_items_df.printSchema()

print(
    "Distinct order-item keys:",
    silver_order_items_df.select(
        "order_id", "order_item_id"
    ).distinct().count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, count, sum, when

# Load the cleaned Silver table
silver_order_items_df = spark.table("silver_order_items")

# Basic business-rule checks
silver_order_items_df.select(
    count("*").alias("total_records"),
    sum(when(col("order_id").isNull(), 1).otherwise(0)).alias("null_order_id"),
    sum(when(col("product_id").isNull(), 1).otherwise(0)).alias("null_product_id"),
    sum(when(col("seller_id").isNull(), 1).otherwise(0)).alias("null_seller_id"),
    sum(when(col("price") < 0, 1).otherwise(0)).alias("negative_price"),
    sum(when(col("freight_value") < 0, 1).otherwise(0)).alias("negative_freight"),
    sum(when(col("order_item_id") < 1, 1).otherwise(0)).alias("invalid_item_id")
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Load Bronze products
products_df = spark.table("bronze_products")

# Inspect structure
products_df.printSchema()

# Record count
print("Total product records:", products_df.count())

# Preview
products_df.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, count, sum, when, trim
)

# 1. Count null values in every column
products_df.select([
    sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
    for c in products_df.columns
]).show(truncate=False)

# 2. Check duplicate product IDs
print(
    "Distinct product IDs:",
    products_df.select("product_id").distinct().count()
)

# 3. Check blank categories
print(
    "Blank categories:",
    products_df.filter(
        col("product_category_name").isNull() |
        (trim(col("product_category_name")) == "")
    ).count()
)

# 4. Check invalid numeric values
products_df.select(
    sum(when(col("product_weight_g") <= 0, 1).otherwise(0)).alias("invalid_weight"),
    sum(when(col("product_length_cm") <= 0, 1).otherwise(0)).alias("invalid_length"),
    sum(when(col("product_height_cm") <= 0, 1).otherwise(0)).alias("invalid_height"),
    sum(when(col("product_width_cm") <= 0, 1).otherwise(0)).alias("invalid_width"),
    sum(when(col("product_photos_qty") < 0, 1).otherwise(0)).alias("invalid_photos")
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

# Products with missing or non-positive weight
products_df.filter(
    col("product_weight_g").isNull() |
    (col("product_weight_g") <= 0)
).select(
    "product_id",
    "product_category_name",
    "product_weight_g",
    "product_length_cm",
    "product_height_cm",
    "product_width_cm"
).show(20, truncate=False)

# Inspect products with missing categories
products_df.filter(
    col("product_category_name").isNull()
).show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, trim, when, lower
)

# Transform Bronze products into Silver
products_clean_df = (
    products_df

    # Standardize product identifiers and categories
    .withColumn("product_id", trim(col("product_id")))
    .withColumn(
        "product_category_name",
        lower(trim(col("product_category_name")))
    )

    # Correct column naming and data types
    .withColumnRenamed(
        "product_name_lenght",
        "product_name_length"
    )
    .withColumnRenamed(
        "product_description_lenght",
        "product_description_length"
    )

    # Cast numeric columns
    .withColumn("product_name_length", col("product_name_length").cast("int"))
    .withColumn("product_description_length", col("product_description_length").cast("int"))
    .withColumn("product_photos_qty", col("product_photos_qty").cast("int"))
    .withColumn("product_weight_g", col("product_weight_g").cast("int"))
    .withColumn("product_length_cm", col("product_length_cm").cast("int"))
    .withColumn("product_height_cm", col("product_height_cm").cast("int"))
    .withColumn("product_width_cm", col("product_width_cm").cast("int"))

    # Convert zero or negative weights to NULL
    .withColumn(
        "product_weight_g",
        when(col("product_weight_g") <= 0, None)
        .otherwise(col("product_weight_g"))
    )

    # Add a data-quality flag
    .withColumn(
        "product_quality_flag",
        when(col("product_weight_g").isNull(), "MISSING_OR_INVALID_WEIGHT")
        .otherwise("NO_FLAG")
    )
)

# Inspect transformed data
products_clean_df.printSchema()
products_clean_df.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

products_clean_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver_products")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_products_df = spark.table("silver_products")

print("Silver products records:", silver_products_df.count())

silver_products_df.groupBy(
    "product_quality_flag"
).count().show()

silver_products_df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Load Bronze sellers
sellers_df = spark.table("bronze_sellers")

# Inspect schema
sellers_df.printSchema()

# Count records
print("Total seller records:", sellers_df.count())

# Preview records
sellers_df.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, trim, sum, when

# 1. Check NULL values
sellers_df.select([
    sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
    for c in sellers_df.columns
]).show(truncate=False)

# 2. Check unique seller IDs
print(
    "Distinct seller IDs:",
    sellers_df.select("seller_id").distinct().count()
)

# 3. Check duplicate seller IDs
print(
    "Duplicate seller IDs:",
    sellers_df.groupBy("seller_id")
    .count()
    .filter(col("count") > 1)
    .count()
)

# 4. Check blank city and state values
print(
    "Blank cities:",
    sellers_df.filter(
        trim(col("seller_city")) == ""
    ).count()
)

print(
    "Blank states:",
    sellers_df.filter(
        trim(col("seller_state")) == ""
    ).count()
)

# 5. Check postal code length
print(
    "Invalid ZIP prefix length:",
    sellers_df.filter(
        col("seller_zip_code_prefix").isNull() |
        (trim(col("seller_zip_code_prefix")).rlike("^[0-9]{5}$") == False)
    ).count()
)

# 6. Check state distribution
sellers_df.groupBy("seller_state") \
    .count() \
    .orderBy(col("count").desc()) \
    .show(30, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, trim, lower, upper

sellers_clean_df = (
    sellers_df
    .withColumn("seller_id", trim(col("seller_id")))
    .withColumn(
        "seller_zip_code_prefix",
        trim(col("seller_zip_code_prefix"))
    )
    .withColumn("seller_city", lower(trim(col("seller_city"))))
    .withColumn("seller_state", upper(trim(col("seller_state"))))
)

# Inspect schema and records
sellers_clean_df.printSchema()
sellers_clean_df.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

sellers_clean_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver_sellers")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_sellers_df = spark.table("silver_sellers")

print("Silver sellers:", silver_sellers_df.count())

print(
    "Distinct seller IDs:",
    silver_sellers_df.select("seller_id").distinct().count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Order reviews

# CELL ********************

# Load Bronze reviews
reviews_df = spark.table("bronze_reviews")

# Inspect schema
reviews_df.printSchema()

# Count records
print("Total review records:", reviews_df.count())

# Preview records
reviews_df.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, trim, sum, when, count
)

# 1. Null counts
reviews_df.select([
    sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
    for c in reviews_df.columns
]).show(truncate=False)

# 2. Unique review IDs
print(
    "Distinct review IDs:",
    reviews_df.select("review_id").distinct().count()
)

# 3. Duplicate review IDs
print(
    "Duplicate review IDs:",
    reviews_df.groupBy("review_id")
    .count()
    .filter(col("count") > 1)
    .count()
)

# 4. Multiple reviews per order
print(
    "Orders with multiple review records:",
    reviews_df.groupBy("order_id")
    .count()
    .filter(col("count") > 1)
    .count()
)

# 5. Review score distribution
reviews_df.groupBy("review_score") \
    .count() \
    .orderBy("review_score") \
    .show()

# 6. Blank comment counts
reviews_df.select(
    sum(
        when(
            col("review_comment_title").isNull() |
            (trim(col("review_comment_title")) == ""),
            1
        ).otherwise(0)
    ).alias("missing_comment_titles"),

    sum(
        when(
            col("review_comment_message").isNull() |
            (trim(col("review_comment_message")) == ""),
            1
        ).otherwise(0)
    ).alias("missing_comment_messages")
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, trim, count, when

# Convert review_score temporarily to integer for validation
reviews_profile_df = reviews_df.withColumn(
    "review_score_numeric",
    col("review_score").cast("int")
)

# Count valid, missing and invalid scores
reviews_profile_df.select(
    count("*").alias("total_records"),

    sum(when(col("review_score").isNull(), 1).otherwise(0))
        .alias("null_scores"),

    sum(
        when(
            col("review_score").isNotNull() &
            col("review_score_numeric").isNull(),
            1
        ).otherwise(0)
    ).alias("non_numeric_scores"),

    sum(
        when(
            col("review_score_numeric").between(1, 5),
            1
        ).otherwise(0)
    ).alias("valid_scores"),

    sum(
        when(
            col("review_score_numeric").isNotNull() &
            ~col("review_score_numeric").between(1, 5),
            1
        ).otherwise(0)
    ).alias("out_of_range_scores")
).show()

# Inspect suspicious records with all original columns
reviews_profile_df.filter(
    col("review_score").isNotNull() &
    col("review_score_numeric").isNull()
).select(
    "review_id",
    "order_id",
    "review_score",
    "review_comment_title",
    "review_comment_message",
    "review_creation_date",
    "review_answer_timestamp"
).show(15, truncate=False)

# Calculate actual duplicate rows beyond the first occurrence
duplicate_review_groups = (
    reviews_df.groupBy("review_id")
    .count()
    .filter(col("count") > 1)
)

duplicate_review_groups.select(
    sum(col("count") - 1).alias("extra_duplicate_rows"),
    count("*").alias("duplicate_groups")
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

# Inspect records where review_score is not a valid integer
reviews_df.filter(
    col("review_score").cast("int").isNull() &
    col("review_score").isNotNull()
).select(
    "review_id",
    "order_id",
    "review_score",
    "review_comment_title",
    "review_comment_message",
    "review_creation_date",
    "review_answer_timestamp"
).show(5, truncate=False)

# Inspect the Bronze table's schema and storage details
spark.sql("DESCRIBE EXTENDED bronze_reviews").show(
    50, truncate=False
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, trim, to_timestamp, when, length
)

# Load corrected Bronze reviews
reviews_df = spark.table("bronze_reviews")

# Standardize and transform
reviews_clean_df = (
    reviews_df
    .withColumn("review_id", trim(col("review_id")))
    .withColumn("order_id", trim(col("order_id")))
    .withColumn("review_score", col("review_score").cast("int"))
    .withColumn(
        "review_comment_title",
        trim(col("review_comment_title"))
    )
    .withColumn(
        "review_comment_message",
        trim(col("review_comment_message"))
    )
    .withColumn(
        "review_creation_date",
        to_timestamp(col("review_creation_date"))
    )
    .withColumn(
        "review_answer_timestamp",
        to_timestamp(col("review_answer_timestamp"))
    )
)

print("Silver candidate records:", reviews_clean_df.count())

reviews_clean_df.printSchema()

reviews_clean_df.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, count, sum, when

# 1. Record count
print("Total records:", reviews_clean_df.count())

# 2. Null checks
null_checks = reviews_clean_df.select([
    sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
    for c in reviews_clean_df.columns
])

print("Null counts:")
null_checks.show(truncate=False)

# 3. Validate review scores
print("Invalid scores:")
reviews_clean_df.filter(
    (col("review_score") < 1) |
    (col("review_score") > 5) |
    col("review_score").isNull()
).show(truncate=False)

# 4. Check duplicate review IDs
duplicate_reviews = (
    reviews_clean_df
    .groupBy("review_id")
    .count()
    .filter(col("count") > 1)
)

print("Duplicate review ID groups:", duplicate_reviews.count())

duplicate_reviews.orderBy(
    col("count").desc()
).show(20, truncate=False)

# 5. Check duplicate order IDs
multiple_reviews = (
    reviews_clean_df
    .groupBy("order_id")
    .count()
    .filter(col("count") > 1)
)

print("Orders with multiple review records:", multiple_reviews.count())

# 6. Check date logic
invalid_date_sequence = reviews_clean_df.filter(
    col("review_answer_timestamp") < col("review_creation_date")
)

print("Answer timestamps before creation dates:",
      invalid_date_sequence.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, count, countDistinct
)

# Find duplicate review IDs
duplicate_review_ids = (
    reviews_clean_df
    .groupBy("review_id")
    .agg(
        count("*").alias("record_count"),
        countDistinct("order_id").alias("distinct_orders"),
        countDistinct("review_score").alias("distinct_scores"),
        countDistinct("review_creation_date").alias("distinct_creation_dates")
    )
    .filter(col("record_count") > 1)
)

print("Duplicate review ID groups:", duplicate_review_ids.count())

# Inspect the duplicate records
duplicate_review_records = reviews_clean_df.join(
    duplicate_review_ids.select("review_id"),
    on="review_id",
    how="inner"
)

duplicate_review_records.orderBy("review_id").show(
    50, truncate=False
)

# Count exact duplicate rows
exact_duplicate_count = (
    reviews_clean_df.count() -
    reviews_clean_df.dropDuplicates().count()
)

print("Exact duplicate rows:", exact_duplicate_count)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, count, countDistinct

# Check whether one review ID is associated with multiple orders
review_id_analysis = (
    reviews_clean_df
    .groupBy("review_id")
    .agg(
        count("*").alias("record_count"),
        countDistinct("order_id").alias("distinct_orders"),
        countDistinct("review_score").alias("distinct_scores")
    )
    .filter(col("record_count") > 1)
)

print("Duplicate review ID groups:", review_id_analysis.count())

print("Groups associated with multiple orders:",
      review_id_analysis.filter(
          col("distinct_orders") > 1
      ).count())

print("Groups with different scores:",
      review_id_analysis.filter(
          col("distinct_scores") > 1
      ).count())

# Test composite key
duplicate_composite_keys = (
    reviews_clean_df
    .groupBy("review_id", "order_id")
    .count()
    .filter(col("count") > 1)
)

print("Duplicate review_id + order_id groups:",
      duplicate_composite_keys.count())

# Count records beyond the first occurrence of each composite key
print(
    "Distinct composite keys:",
    reviews_clean_df.select("review_id", "order_id").distinct().count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Save validated Silver reviews as Delta

(
    reviews_clean_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver_reviews")
)

print("silver_reviews saved successfully!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_reviews = spark.table("silver_reviews")

print("Total Silver records:", silver_reviews.count())

print(
    "Distinct composite keys:",
    silver_reviews.select(
        "review_id", "order_id"
    ).distinct().count()
)

print("Schema:")
silver_reviews.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import when

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, count, trim

# Load Bronze category translation
category_translation_df = spark.table(
    "bronze_category_translation"
)

print("Total records:", category_translation_df.count())

print("\nSchema:")
category_translation_df.printSchema()

print("\nSample records:")
category_translation_df.show(20, truncate=False)

# Check null and blank values
category_translation_df.select(
    [
        count(
            when(
                col(c).isNull() | (trim(col(c)) == ""),
                True
            )
        ).alias(c)
        for c in category_translation_df.columns
    ]
).show()

# Check duplicate Portuguese category names
category_translation_df.groupBy(
    "product_category_name"
).count().filter(
    col("count") > 1
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, trim, lower

category_translation_clean_df = (
    category_translation_df
    .withColumn(
        "product_category_name",
        lower(trim(col("product_category_name")))
    )
    .withColumn(
        "product_category_name_english",
        lower(trim(col("product_category_name_english")))
    )
)

print("Silver candidate records:",
      category_translation_clean_df.count())

category_translation_clean_df.printSchema()
category_translation_clean_df.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    category_translation_clean_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver_category_translation")
)

print("silver_category_translation saved successfully!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_category_translation = spark.table(
    "silver_category_translation"
)

print("Final records:", silver_category_translation.count())

print(
    "Distinct Portuguese categories:",
    silver_category_translation
    .select("product_category_name")
    .distinct()
    .count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

orders_df = spark.table("bronze_orders")

print("Total records:", orders_df.count())
print("Distinct order IDs:", orders_df.select("order_id").distinct().count())

orders_df.printSchema()
orders_df.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, lower, trim, when, sum, count
)

timestamp_columns = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date"
]

orders_df.groupBy(
    lower(trim(col("order_status"))).alias("order_status")
).agg(
    count("*").alias("total_orders"),
    *[
        sum(
            when(col(c).isNull(), 1).otherwise(0)
        ).alias(f"null_{c}")
        for c in timestamp_columns
    ]
).orderBy("order_status").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

delivered_anomalies_df = orders_df.filter(
    (col("order_status") == "delivered") &
    (
        col("order_approved_at").isNull() |
        col("order_delivered_carrier_date").isNull() |
        col("order_delivered_customer_date").isNull()
    )
)

print("Delivered orders with missing timestamps:",
      delivered_anomalies_df.count())

delivered_anomalies_df.select(
    "order_id",
    "order_status",
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date"
).show(30, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, to_timestamp, when, sum
)

orders_timestamp_check_df = orders_df

timestamp_cols = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date"
]

for c in timestamp_cols:
    orders_timestamp_check_df = orders_timestamp_check_df.withColumn(
        c, to_timestamp(col(c))
    )

orders_timestamp_check_df.select(
    sum(when(
        col("order_approved_at") < col("order_purchase_timestamp"), 1
    ).otherwise(0)).alias("approval_before_purchase"),

    sum(when(
        col("order_delivered_carrier_date") < col("order_approved_at"), 1
    ).otherwise(0)).alias("carrier_before_approval"),

    sum(when(
        col("order_delivered_customer_date") < col("order_delivered_carrier_date"), 1
    ).otherwise(0)).alias("customer_delivery_before_carrier"),

    sum(when(
        col("order_delivered_customer_date") < col("order_purchase_timestamp"), 1
    ).otherwise(0)).alias("delivery_before_purchase")
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

carrier_sequence_issues_df = orders_timestamp_check_df.filter(
    col("order_delivered_carrier_date") < col("order_approved_at")
)

print("Carrier sequence violations:", carrier_sequence_issues_df.count())

carrier_sequence_issues_df.select(
    "order_id",
    "order_status",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date"
).show(20, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, count, to_date
)

carrier_sequence_issues_df.groupBy(
    "order_status"
).agg(
    count("*").alias("violation_count")
).orderBy(
    col("violation_count").desc()
).show(truncate=False)

carrier_sequence_issues_df.groupBy(
    to_date("order_approved_at").alias("approval_date")
).agg(
    count("*").alias("violation_count")
).orderBy(
    col("violation_count").desc()
).show(20, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql.functions import (
    col, trim, lower, to_timestamp, when
)

orders_clean_df = (
    orders_df
    .withColumn("order_id", trim(col("order_id")))
    .withColumn("customer_id", trim(col("customer_id")))
    .withColumn("order_status", lower(trim(col("order_status"))))

    .withColumn("order_purchase_timestamp",
                to_timestamp(col("order_purchase_timestamp")))
    .withColumn("order_approved_at",
                to_timestamp(col("order_approved_at")))
    .withColumn("order_delivered_carrier_date",
                to_timestamp(col("order_delivered_carrier_date")))
    .withColumn("order_delivered_customer_date",
                to_timestamp(col("order_delivered_customer_date")))
    .withColumn("order_estimated_delivery_date",
                to_timestamp(col("order_estimated_delivery_date")))

    .withColumn(
        "order_quality_flag",
        when(
            (col("order_status").isNull()) |
            (col("order_status") == ""),
            "MISSING_ORDER_STATUS"
        )
        .when(
            col("order_purchase_timestamp").isNull(),
            "MISSING_PURCHASE_TIMESTAMP"
        )
        .when(
            (col("order_approved_at").isNull()) &
            (~col("order_status").isin("created", "canceled")),
            "MISSING_APPROVAL_TIMESTAMP"
        )
        .when(
            (col("order_status") == "delivered") &
            col("order_delivered_customer_date").isNull(),
            "DELIVERED_MISSING_CUSTOMER_DATE"
        )
        .when(
            (col("order_status") == "delivered") &
            col("order_delivered_carrier_date").isNull(),
            "DELIVERED_MISSING_CARRIER_DATE"
        )
        .when(
            col("order_delivered_carrier_date") <
            col("order_approved_at"),
            "CARRIER_BEFORE_APPROVAL"
        )
        .when(
            col("order_delivered_customer_date") <
            col("order_delivered_carrier_date"),
            "CUSTOMER_DELIVERY_BEFORE_CARRIER"
        )
        .otherwise("NO_FLAG")
    )
)

print("Silver candidate records:", orders_clean_df.count())
orders_clean_df.printSchema()

orders_clean_df.groupBy(
    "order_quality_flag"
).count().orderBy(
    col("count").desc()
).show(truncate=False)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, count, when, sum

print("Total records:", orders_clean_df.count())

print(
    "Distinct order IDs:",
    orders_clean_df.select("order_id").distinct().count()
)

orders_clean_df.select(
    sum(when(col("order_id").isNull(), 1).otherwise(0)).alias("null_order_id"),
    sum(when(col("customer_id").isNull(), 1).otherwise(0)).alias("null_customer_id"),
    sum(when(col("order_status").isNull(), 1).otherwise(0)).alias("null_order_status"),
    sum(when(col("order_purchase_timestamp").isNull(), 1).otherwise(0)).alias("null_purchase_timestamp"),
    sum(when(col("order_estimated_delivery_date").isNull(), 1).otherwise(0)).alias("null_estimated_delivery_date")
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    orders_clean_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver_orders")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_orders = spark.table("silver_orders")

print("Final Silver Orders records:", silver_orders.count())

silver_orders.groupBy(
    "order_quality_flag"
).count().orderBy(
    col("count").desc()
).show(truncate=False)

silver_orders.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

orders = spark.table("silver_orders")
customers = spark.table("silver_customers")

orphan_customers = orders.join(
    customers.select("customer_id"),
    on="customer_id",
    how="left_anti"
)

print("Total orders:", orders.count())
print("Orders with missing customer references:", orphan_customers.count())

orphan_customers.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("Spark version:", spark.version)
print("Spark session:", spark.sparkContext.applicationId)

spark.sql("SHOW TABLES").show(20, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

order_items = spark.table("silver_order_items").select(
    "order_id", "order_item_id"
)

orders = spark.table("silver_orders").select("order_id")

orphan_order_items = order_items.join(
    orders,
    on="order_id",
    how="left_anti"
)

print("Total order items:", order_items.count())

print(
    "Order items with missing order references:",
    orphan_order_items.count()
)

orphan_order_items.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

order_items = spark.table("silver_order_items").select(
    "product_id"
)

products = spark.table("silver_products").select(
    "product_id"
)

orphan_products = order_items.join(
    products,
    on="product_id",
    how="left_anti"
)

print("Total order items:", order_items.count())
print("Missing product references:", orphan_products.count())

orphan_products.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

order_items = spark.table("silver_order_items").select(
    "seller_id"
)

sellers = spark.table("silver_sellers").select(
    "seller_id"
)

orphan_sellers = order_items.join(
    sellers,
    on="seller_id",
    how="left_anti"
)

print("Total order items:", order_items.count())
print("Missing seller references:", orphan_sellers.count())

orphan_sellers.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

payments = spark.table("silver_payments").select(
    "order_id"
)

orders = spark.table("silver_orders").select(
    "order_id"
)

orphan_payments = payments.join(
    orders,
    on="order_id",
    how="left_anti"
)

print("Total payment records:", payments.count())
print("Payments with missing order references:", orphan_payments.count())

orphan_payments.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

reviews = spark.table("silver_reviews").select("order_id")
orders = spark.table("silver_orders").select("order_id")

orphan_reviews = reviews.join(
    orders,
    on="order_id",
    how="left_anti"
)

print("Total review records:", reviews.count())
print("Reviews with missing order references:", orphan_reviews.count())

orphan_reviews.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

products = spark.table("silver_products").select(
    "product_category_name"
)

categories = spark.table("silver_category_translation").select(
    "product_category_name"
)

unmapped_categories = products.filter(
    col("product_category_name").isNotNull()
).join(
    categories,
    on="product_category_name",
    how="left_anti"
)

print("Products with unmapped categories:", unmapped_categories.count())

unmapped_categories.distinct().show(100, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, count

unmapped_categories.groupBy(
    "product_category_name"
).agg(
    count("*").alias("product_count")
).orderBy(
    col("product_count").desc()
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

customers = spark.table("silver_customers").select(
    "customer_zip_code_prefix"
)

geolocation = spark.table("silver_geolocation").select(
    col("geolocation_zip_code_prefix").alias("customer_zip_code_prefix")
)

unmapped_customer_zip = customers.join(
    geolocation,
    on="customer_zip_code_prefix",
    how="left_anti"
)

print("Customer records:", customers.count())
print("Customer ZIP prefixes without geolocation:",
      unmapped_customer_zip.count())

unmapped_customer_zip.distinct().show(20, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, countDistinct

print(
    "Distinct unmatched customer ZIP prefixes:",
    unmapped_customer_zip.select(
        "customer_zip_code_prefix"
    ).distinct().count()
)

print(
    "Total unmatched customer records:",
    unmapped_customer_zip.count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

sellers = spark.table("silver_sellers").select(
    "seller_zip_code_prefix"
)

geolocation = spark.table("silver_geolocation").select(
    col("geolocation_zip_code_prefix").alias("seller_zip_code_prefix")
)

unmapped_seller_zip = sellers.join(
    geolocation,
    on="seller_zip_code_prefix",
    how="left_anti"
)

print("Seller records:", sellers.count())

print(
    "Seller records without geolocation:",
    unmapped_seller_zip.count()
)

print(
    "Distinct unmatched seller ZIP prefixes:",
    unmapped_seller_zip.select(
        "seller_zip_code_prefix"
    ).distinct().count()
)

unmapped_seller_zip.distinct().show(30, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("Customer ZIP schema:")
spark.table("silver_customers").select(
    "customer_zip_code_prefix"
).printSchema()

print("Seller ZIP schema:")
spark.table("silver_sellers").select(
    "seller_zip_code_prefix"
).printSchema()

print("Geolocation ZIP schema:")
spark.table("silver_geolocation").select(
    "geolocation_zip_code_prefix"
).printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_order_items = spark.table("silver_order_items")

silver_order_items.printSchema()
silver_order_items.show(5, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, lit
)

silver_order_items = spark.table("silver_order_items")

fact_order_items = (
    silver_order_items
    .select(
        col("order_id"),
        col("order_item_id"),
        col("product_id"),
        col("seller_id"),
        col("shipping_limit_date"),
        col("price"),
        col("freight_value")
    )
    .withColumn(
        "total_item_value",
        (col("price") + col("freight_value")).cast("decimal(12,2)")
    )
    .withColumn(
        "item_quantity",
        lit(1).cast("integer")
    )
)

print("Fact candidate records:", fact_order_items.count())

fact_order_items.printSchema()

fact_order_items.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, count, countDistinct, sum, when
)

fact_order_items.select(
    count("*").alias("total_records"),

    countDistinct(
        col("order_id"),
        col("order_item_id")
    ).alias("unique_order_items"),

    sum(when(col("order_id").isNull(), 1).otherwise(0))
        .alias("null_order_ids"),

    sum(when(col("product_id").isNull(), 1).otherwise(0))
        .alias("null_product_ids"),

    sum(when(col("seller_id").isNull(), 1).otherwise(0))
        .alias("null_seller_ids"),

    sum(when(col("price") < 0, 1).otherwise(0))
        .alias("negative_prices"),

    sum(when(col("freight_value") < 0, 1).otherwise(0))
        .alias("negative_freight"),

    sum(when(
        col("total_item_value") != col("price") + col("freight_value"),
        1
    ).otherwise(0)).alias("incorrect_total_values")
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    fact_order_items.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_fact_order_items")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_fact_order_items = spark.table("gold_fact_order_items")

print("Saved records:", gold_fact_order_items.count())
gold_fact_order_items.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
