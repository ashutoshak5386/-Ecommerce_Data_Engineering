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
files = notebookutils.fs.ls("Files/raw")
for file in files:
    print(file.name,file.size)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Import PySpark functions

from pyspark.sql import functions as F

# Read customers dataset

customers_df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "false")
    .load("Files/raw/olist_customers_dataset.csv")
)

# Display first 10 records

display(customers_df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Check number of records

print("Total customers:", customers_df.count())

# Check column names and data types

customers_df.printSchema()

# Check missing values

customers_df.select([
    F.count(
        F.when(F.col(c).isNull(), c)
    ).alias(c)
    for c in customers_df.columns
]).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Define source files and destination table names

datasets = {
    "customers": "olist_customers_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "reviews": "olist_order_reviews_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "category_translation": "product_category_name_translation.csv"
}

# Bronze ingestion

for table_name, file_name in datasets.items():

    print(f"Processing: {file_name}")

    file_path = f"Files/raw/{file_name}"

    reader = (
        spark.read
        .format("csv")
        .option("header", "true")
        .option("inferSchema", "false")
    )

    # Special parsing for reviews CSV
    if table_name == "reviews":
        df = (
            reader
            .option("multiLine", "true")
            .option("quote", '"')
            .option("escape", '"')
            .option("mode", "PERMISSIVE")
            .load(file_path)
        )
    else:
        df = reader.load(file_path)

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"bronze_{table_name}")
    )

    print(f"Successfully loaded: bronze_{table_name}")
    print(f"Records: {df.count()}")

print("BRONZE INGESTION COMPLETED!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# TEST: Read Olist reviews with multiline CSV parsing
# This does NOT overwrite or create any Lakehouse table.

reviews_test_df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "false")
    .option("multiLine", "true")
    .option("mode", "PERMISSIVE")
    .load("Files/raw/olist_order_reviews_dataset.csv")
)

print("Total records:", reviews_test_df.count())

print("\nSchema:")
reviews_test_df.printSchema()

print("\nFirst 10 records:")
reviews_test_df.show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

print("Invalid review scores:")

invalid_scores = reviews_test_df.filter(
    col("review_score").cast("int").isNull() &
    col("review_score").isNotNull()
)

print("Invalid score records:", invalid_scores.count())

invalid_scores.show(10, truncate=False)

print("Review score distribution:")

reviews_test_df.groupBy("review_score").count().orderBy(
    "review_score"
).show(20, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

invalid_scores = reviews_test_df.filter(
    col("review_score").cast("int").isNull() &
    col("review_score").isNotNull()
)

print("Total malformed records:", invalid_scores.count())

invalid_scores.select(
    "review_id",
    "order_id",
    "review_score",
    "review_comment_title",
    "review_comment_message",
    "review_creation_date",
    "review_answer_timestamp"
).show(50, truncate=False)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("Total records:", reviews_test_df.count())

print("Review score distribution:")
reviews_test_df.groupBy("review_score").count().orderBy(
    "review_score"
).show(30, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# TEST 2: Multiline CSV with explicit quote and escape handling
# No Lakehouse table will be created or overwritten.

reviews_test_v2_df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "false")
    .option("multiLine", "true")
    .option("quote", '"')
    .option("escape", '"')
    .option("mode", "PERMISSIVE")
    .load("Files/raw/olist_order_reviews_dataset.csv")
)

print("Total records:", reviews_test_v2_df.count())

from pyspark.sql.functions import col

invalid_scores_v2 = reviews_test_v2_df.filter(
    col("review_score").cast("int").isNull() &
    col("review_score").isNotNull()
)

print("Invalid review scores:", invalid_scores_v2.count())

print("Score distribution:")
reviews_test_v2_df.groupBy("review_score").count().orderBy(
    "review_score"
).show(20, truncate=False)

print("Sample malformed records:")
invalid_scores_v2.show(20, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, count, sum, when, to_timestamp
)

# 1. Total and distinct records
print("Total records:", reviews_test_v2_df.count())
print("Distinct review IDs:", reviews_test_v2_df.select("review_id").distinct().count())
print("Distinct order IDs:", reviews_test_v2_df.select("order_id").distinct().count())

# 2. Null checks
null_checks = reviews_test_v2_df.select([
    sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
    for c in reviews_test_v2_df.columns
])

print("Null counts:")
null_checks.show(truncate=False)

# 3. Validate review scores
reviews_test_v2_df.groupBy("review_score").count().orderBy(
    "review_score"
).show()

# 4. Validate date formats
for c in ["review_creation_date", "review_answer_timestamp"]:
    invalid_dates = reviews_test_v2_df.filter(
        col(c).isNotNull() &
        to_timestamp(col(c)).isNull()
    ).count()

    print(f"Invalid {c} values:", invalid_dates)

# 5. Check duplicate review IDs
duplicate_review_ids = (
    reviews_test_v2_df
    .groupBy("review_id")
    .count()
    .filter(col("count") > 1)
)

print("Duplicate review ID groups:", duplicate_review_ids.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Check whether a backup table already exists
backup_exists = spark.catalog.tableExists("bronze_reviews_backup")

if backup_exists:
    print("Backup already exists. No changes made.")
else:
    (
        spark.table("bronze_reviews")
        .write
        .format("delta")
        .mode("errorifexists")
        .saveAsTable("bronze_reviews_backup")
    )
    print("Bronze reviews backup created successfully.")

print("Original Bronze records:",
      spark.table("bronze_reviews").count())

print("Backup records:",
      spark.table("bronze_reviews_backup").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Replace Bronze reviews with the validated DataFrame

(
    reviews_test_v2_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("bronze_reviews")
)

print("Corrected bronze_reviews table saved successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

bronze_reviews_final = spark.table("bronze_reviews")

print("Final Bronze records:", bronze_reviews_final.count())

print("Invalid review scores:",
      bronze_reviews_final.filter(
          col("review_score").cast("int").isNull()
      ).count())

bronze_reviews_final.printSchema()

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
