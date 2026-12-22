# Olist Brazilian E-Commerce Data Engineering Project

An end-to-end data engineering and analytics project built with **Microsoft Fabric**, **PySpark**, **Delta Lake**, and **Power BI**. The project transforms Olist's Brazilian e-commerce data through a Bronze → Silver → Gold architecture, orchestrates the workloads with a Fabric pipeline, and exposes curated data through a Direct Lake semantic model and Power BI report.

<p align="center">
 <img src="docs/report.png" alt="Olist Microsoft Fabric architecture" width="100%" />
</p>

> **Project status:** Core ETL implementation, orchestration, semantic model, report, financial reconciliation, and Gold-layer primary-key QA have been completed and validated in Microsoft Fabric.

## Table of contents

- [Business problem](#business-problem)
- [Architecture](#architecture)
- [Technology stack](#technology-stack)
- [Dataset](#dataset)
- [Data engineering workflow](#data-engineering-workflow)
- [Gold data model](#gold-data-model)
- [Power BI semantic model and report](#power-bi-semantic-model-and-report)
- [Data quality and validation](#data-quality-and-validation)
- [Repository structure](#repository-structure)
- [Reproducing the project](#reproducing-the-project)
- [Limitations and data caveats](#limitations-and-data-caveats)
- [Future improvements](#future-improvements)
- [Acknowledgements and data license](#acknowledgements-and-data-license)

## Business problem

E-commerce operations generate data across orders, customers, products, sellers, payments, delivery events, reviews, and locations. Those datasets need to be ingested, cleaned, modelled, reconciled, and made available for reporting.

This project demonstrates a practical lakehouse workflow that:

1. Ingests the source CSV datasets into a Bronze layer.
2. Applies cleaning, type standardization, and data-quality handling in Silver.
3. Builds analytics-ready fact and dimension tables in Gold.
4. Orchestrates the three transformation notebooks through a Fabric pipeline.
5. Serves the curated data through a Direct Lake semantic model and Power BI report.
6. Validates key integrity and preserves financial reconciliation exceptions for investigation.

## Architecture

The architecture separates **pipeline orchestration** from the **Lakehouse data flow**. The pipeline runs the three notebooks sequentially, with each downstream activity dependent on the previous activity succeeding.

<p align="center">
 <img src="docs/olist_ecommerce_fabric_architecture.png" alt="Olist Microsoft Fabric architecture" width="100%" />
</p>

<details>
<summary>View editable Mermaid source</summary>

```mermaid
flowchart LR
    subgraph ORCH["Fabric orchestration pipeline"]
        direction LR
        BN["01 · Bronze ingestion"] -->|"On success"| SN["02 · Silver transformation"]
        SN -->|"On success"| GN["03 · Gold transformation"]
    end

    subgraph LAKE["Lakehouse data flow"]
        direction LR
        SRC["Olist source CSV files"] --> BR["Bronze · raw Delta tables"]
        BR --> SI["Silver · cleaned Delta tables"]
        SI --> GO["Gold · fact and dimension tables"]
        GO --> SEM["Direct Lake semantic model"]
        SEM --> PBI["Power BI analytics report"]
        GO --> AUD["Financial reconciliation audit"]
    end

    BN -. "ingests into" .-> BR
    SN -. "transforms into" .-> SI
    GN -. "builds" .-> GO

    classDef source fill:#EAF2FF,stroke:#2563EB,color:#1E3A8A,stroke-width:1.5px
    classDef bronze fill:#E0F2FE,stroke:#0284C7,color:#0C4A6E,stroke-width:1.5px
    classDef silver fill:#E8F7F0,stroke:#059669,color:#064E3B,stroke-width:1.5px
    classDef gold fill:#FFF3E0,stroke:#D97706,color:#78350F,stroke-width:1.5px
    classDef analytics fill:#EEF2FF,stroke:#6366F1,color:#312E81,stroke-width:1.5px
    classDef audit fill:#FEF2F2,stroke:#DC2626,color:#7F1D1D,stroke-width:1.5px
    classDef orchestration fill:#F1F5F9,stroke:#64748B,color:#0F172A,stroke-width:1.5px

    class SRC source
    class BR bronze
    class SI silver
    class GO gold
    class SEM,PBI analytics
    class AUD audit
    class BN,SN,GN orchestration
```

</details>

The Fabric pipeline `Olist_ETL_Orchestration_Pipeline` contains three notebook activities:

| Activity | Notebook | Dependency |
|---|---|---|
| `Run_Bronze_Ingestion` | `01_Bronze_Data_Ingestion` | First activity |
| `Run_Silver_Transformation` | `02_Silver_Data_Transformation` | Runs after Bronze succeeds |
| `Run_Gold_Transformation` | `03_Gold_Data` | Runs after Silver succeeds |

The pipeline was validated and successfully executed end to end.

## Technology stack

| Area | Technology |
|---|---|
| Lakehouse platform | Microsoft Fabric Lakehouse / OneLake |
| Processing | Apache Spark with PySpark |
| Storage format | Delta Lake |
| Architecture | Medallion (Bronze, Silver, Gold) |
| Orchestration | Microsoft Fabric Data Factory pipeline |
| Analytics model | Power BI semantic model, Direct Lake storage mode |
| Reporting | Power BI, DAX |
| Source control target | GitHub (workspace Git integration or manual upload) |

## Dataset

**Brazilian E-Commerce Public Dataset by Olist**: [Kaggle dataset page](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce).

The dataset describes approximately 100,000 orders made between 2016 and 2018 across Brazilian marketplaces. It includes order lifecycle timestamps, line items, payments, customers, sellers, products, reviews, and Brazilian ZIP-code geolocation data.

The source files used in the project are:

- `olist_orders_dataset.csv`
- `olist_order_items_dataset.csv`
- `olist_order_payments_dataset.csv`
- `olist_order_reviews_dataset.csv`
- `olist_customers_dataset.csv`
- `olist_products_dataset.csv`
- `olist_sellers_dataset.csv`
- `olist_geolocation_dataset.csv`
- `product_category_name_translation.csv`

**Do not commit the raw CSV dataset to this repository by default.** Download it from the original source and follow its license terms. The Kaggle dataset page identifies the dataset license as **CC BY-NC-SA 4.0**; review that license before redistributing the data or using it commercially.

## Data engineering workflow

### 1. Bronze — ingestion

The ingestion notebook loads the nine source datasets into Delta tables:

- `bronze_orders`
- `bronze_order_items`
- `bronze_payments`
- `bronze_reviews`
- `bronze_customers`
- `bronze_products`
- `bronze_sellers`
- `bronze_geolocation`
- `bronze_category_translation`

The review CSV required multiline and quote/escape handling. The ingestion logic was adjusted and the resulting review data was validated.

### 2. Silver — cleaning and standardization

The Silver layer applies data type standardization and quality handling while retaining the source business keys. Examples include:

- Standardizing monetary columns in order items to `DECIMAL(12,2)`.
- Preserving nullable order lifecycle timestamps instead of fabricating missing dates.
- Retaining customer records at the order-customer key level; `customer_unique_id` is used for customer-level repeat-purchase analysis rather than as a replacement primary key.
- Aggregating geolocation records to ZIP-code-prefix level for downstream joins.
- Preserving source category values when an English translation is unavailable.

Silver tables are named with the `silver_` prefix and include the nine source subject areas.

### 3. Gold — analytics-ready model

The Gold layer creates order-, order-item-, payment-, and review-level facts, along with customer, product, seller, date, and geography dimensions. Power BI-ready tables add date keys and customer/date attributes needed by the semantic model.

A dedicated table, `gold_audit_order_financial_reconciliation`, stores orders whose payment total differs from their item-plus-freight total. These records are preserved for investigation; the pipeline does not overwrite source financial values to force a match.

## Gold data model

### Core fact tables

| Table | Grain | Validated rows |
|---|---|---:|
| `gold_fact_orders` | One row per order | 99,441 |
| `gold_fact_order_items` | One row per order item (`order_id`, `order_item_id`) | 112,650 |
| `gold_fact_payments` | One row per payment sequence (`order_id`, `payment_sequential`) | 103,886 |
| `gold_fact_reviews` | One row per (`review_id`, `order_id`) | 99,224 |

### Core dimensions

| Table | Description | Validated rows |
|---|---|---:|
| `gold_dim_customers` | Order-level customer records | 99,441 |
| `gold_dim_products` | Product attributes | 32,951 |
| `gold_dim_sellers` | Seller attributes | 3,095 |
| `gold_dim_date` | Calendar/date dimension | 1,314 |
| `gold_dim_geolocation` | ZIP-prefix geolocation aggregates | 19,015 |

The model also includes role-specific customer and seller geography dimensions, plus Power BI-ready fact tables. The semantic model uses these Power BI-ready tables:

- `gold_fact_orders_powerbi`
- `gold_fact_order_items_powerbi_enriched`
- `gold_fact_payments_powerbi_enriched`
- `gold_fact_reviews_powerbi_enriched`
- `gold_dim_customers`
- `gold_dim_products`
- `gold_dim_sellers`
- `gold_dim_date`
- `gold_dim_customer_geolocation`
- `gold_dim_seller_geolocation`

## Power BI semantic model and report

The semantic model, `Olist_Ecommerce_Semantic_Model`, uses **Direct Lake** and contains 10 tables. It has 19 relationships: 12 active and 7 inactive. The inactive relationships support alternate date roles, such as approval, delivery, review, and shipping-limit dates.

DAX measures include:

- Product revenue, freight, and total sales value
- Total orders and order-item count
- Average order value
- Total payment value and average payment per order
- Average review score and review-response time
- Delivered, late, and on-time/early orders and delivery rates
- Unique customers, repeat customers, and repeat-customer rate
- Orders without a recorded delivery date

The Power BI report includes an executive overview with KPI cards, monthly revenue trend, delivery performance, order status, product categories, customer geography, and report slicers.

## Data quality and validation

The following checks were completed in Fabric.

### Gold primary-key audit

All seven core Gold tables below matched their expected row counts and passed null-key and duplicate-key checks:

| Table | Rows checked | Null primary-key rows | Duplicate key groups | Result |
|---|---:|---:|---:|---|
| `gold_dim_customers` | 99,441 | 0 | 0 | PASS |
| `gold_dim_products` | 32,951 | 0 | 0 | PASS |
| `gold_dim_sellers` | 3,095 | 0 | 0 | PASS |
| `gold_fact_order_items_powerbi_enriched` | 112,650 | 0 | 0 | PASS |
| `gold_fact_orders_powerbi` | 99,441 | 0 | 0 | PASS |
| `gold_fact_payments_powerbi_enriched` | 103,886 | 0 | 0 | PASS |
| `gold_fact_reviews_powerbi_enriched` | 99,224 | 0 | 0 | PASS |

### Bronze-to-Gold financial parity

Per-order monetary totals were independently aggregated from Bronze and Gold and compared:

| Validation | Order IDs compared | Matched | Differences |
|---|---:|---:|---:|
| Order items (price + freight) | 98,666 | 98,666 | 0 |
| Payments | 99,440 | 99,440 | 0 |

This confirms that the tested Bronze monetary totals were preserved in Gold.

### Source-level payment reconciliation exceptions

For orders with both item and payment records, the project compared:

`payment_difference = payment_total - SUM(price + freight_value)` (calculated per order)

The audit table contains **303 distinct orders** with a non-zero difference greater than the configured tolerance:

| Classification | Order status | Orders |
|---|---|---:|
| Payment higher | Canceled | 2 |
| Payment higher | Delivered | 260 |
| Payment higher | Shipped | 2 |
| Payment lower | Delivered | 39 |
| **Total** | | **303** |

Three sample orders were traced back to the original Bronze records, confirming that those examples already differed in the source layer. The Bronze-to-Gold parity checks show that the transformations preserved those differences. The source dataset does not establish the root cause for every exception, so the project flags and documents them rather than silently modifying amounts.

## Repository structure

The suggested repository layout is:

```text
olist-ecommerce-fabric/
├── README.md
├── .gitignore
├── notebooks/
│   ├── 01_Bronze_Data_Ingestion.ipynb
│   ├── 02_Silver_Data_Transformation.ipynb
│   └── 03_Gold_Data.ipynb
├── docs/
│   ├── architecture.png
│   └── data-model.png
├── reports/
│   ├── executive-overview.png
│   └── report-notes.md
└── data/
    └── (raw source files are not committed)
```

The three sanitized Fabric notebooks are included under `notebooks/`. The architecture and report images are placeholders to add when final screenshots are ready.

## Reproducing the project

1. Create or select a Microsoft Fabric workspace and create a Lakehouse named `Ecommerce_Lakehouse`.
2. Download the Olist dataset from the [original Kaggle page](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) and place the CSV files in the Lakehouse location expected by the Bronze ingestion notebook.
3. Import the three notebooks from the `notebooks/` folder and attach them to the Lakehouse. Review and update any workspace-specific paths or settings before running.
4. Run the notebooks in order: Bronze ingestion, Silver transformation, then Gold transformation.
5. Create or run the orchestration pipeline with the same success dependencies: Bronze → Silver → Gold.
6. Create the Direct Lake semantic model using the Power BI-ready Gold tables and build the report.

Exact source paths, workspace configuration, and tenant settings can vary between Fabric environments; keep these environment-specific values out of the committed notebooks where possible.

## Limitations and data caveats

- Some order lifecycle timestamps are null in the source. They are retained as nulls rather than imputed.
- `customer_unique_id` can occur across multiple order-level `customer_id` records; it is used for repeat-customer analysis, not as the row key for the customer dimension.
- Geolocation is aggregated to ZIP-code-prefix level. Customer and seller records without a corresponding geolocation match are retained, with geography left null.
- Thirteen product records in two source categories did not have a translation in the supplied category-translation file. Their original category names are retained.
- Financial reconciliation exceptions are preserved in the audit table. No unsupported explanation is assigned to their causes.
- This repository documents the implementation and validation results. Reproduction requires the source data and a separately configured Fabric workspace.

## Future improvements

- Add a versioned architecture/data-model diagram.
- Add representative screenshots of the Fabric pipeline and Power BI report.
- Add automated regression checks for row counts, keys, date relationships, and financial parity.
- Parameterize source paths and environment-specific Lakehouse settings.
- Add a short data dictionary for the Gold facts, dimensions, and DAX measures.

## Acknowledgements and data license

Thanks to **Olist** for making the Brazilian E-Commerce Public Dataset available through Kaggle.

- Dataset: [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
- Dataset license shown on Kaggle: **CC BY-NC-SA 4.0**. See the [Creative Commons license summary](https://creativecommons.org/licenses/by-nc-sa/4.0/) and the dataset page for the applicable terms.
- No license is assigned here to the project code. Add a separate code license only after deciding how you want others to reuse it.
