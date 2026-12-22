# Gold-layer relationship model

This diagram documents the 10-table Power BI semantic model for the Olist E-commerce project. Relationship endpoints and statuses are transcribed from the supplied Power BI **Manage relationships** screenshots and cross-checked against the Gold notebook.

- **Tables:** 10
- **Relationships:** 19
- **Active:** 12 (solid blue/teal lines)
- **Inactive:** 7 (dashed amber lines)
- **Cardinality:** one-to-many
- **Filter direction:** single direction, from the 1-side dimension to the many-side table

\`\`\`mermaid
flowchart LR
  subgraph GEO["GEOGRAPHY DIMENSIONS"]
    CG["gold_dim_customer_geolocation<br/>1-side key: geolocation_zip_code_prefix"]
    SG["gold_dim_seller_geolocation<br/>1-side key: geolocation_zip_code_prefix"]
  end

  subgraph DIM["BUSINESS DIMENSIONS"]
    C["gold_dim_customers<br/>PK customer_id<br/>FK customer_zip_code_prefix"]
    S["gold_dim_sellers<br/>PK seller_id<br/>FK seller_zip_code_prefix"]
    P["gold_dim_products<br/>PK product_id"]
    D["gold_dim_date<br/>PK date_key"]
  end

  subgraph FACT["POWER BI FACT TABLES"]
    O["gold_fact_orders_powerbi<br/>PK order_id<br/>FK customer_id<br/>FK purchase_date_key<br/>Inactive: approval, carrier delivery,<br/>customer delivery, estimated delivery"]
    I["gold_fact_order_items_powerbi_enriched<br/>PK order_id + order_item_id<br/>FK customer_id, product_id, seller_id<br/>FK purchase_date_key<br/>Inactive: shipping_limit_date_key"]
    PAY["gold_fact_payments_powerbi_enriched<br/>PK order_id + payment_sequential<br/>FK customer_id<br/>FK purchase_date_key"]
    R["gold_fact_reviews_powerbi_enriched<br/>PK review_id + order_id<br/>FK customer_id<br/>FK review_creation_date_key<br/>Inactive: purchase_date_key,<br/>review_answer_date_key"]
  end

  CG -->|"1 : many · customer ZIP prefix · ACTIVE"| C
  SG -->|"1 : many · seller ZIP prefix · ACTIVE"| S
  C -->|"1 : many · customer_id · ACTIVE"| O
  C -->|"1 : many · customer_id · ACTIVE"| I
  C -->|"1 : many · customer_id · ACTIVE"| PAY
  C -->|"1 : many · customer_id · ACTIVE"| R
  P -->|"1 : many · product_id · ACTIVE"| I
  S -->|"1 : many · seller_id · ACTIVE"| I
  D -->|"1 : many · purchase_date_key · ACTIVE"| O
  D -->|"1 : many · purchase_date_key · ACTIVE"| I
  D -->|"1 : many · purchase_date_key · ACTIVE"| PAY
  D -->|"1 : many · review_creation_date_key · ACTIVE"| R

  D -.->|"1 : many · shipping_limit_date_key · INACTIVE"| I
  D -.->|"1 : many · approval_date_key · INACTIVE"| O
  D -.->|"1 : many · carrier_delivery_date_key · INACTIVE"| O
  D -.->|"1 : many · customer_delivery_date_key · INACTIVE"| O
  D -.->|"1 : many · estimated_delivery_date_key · INACTIVE"| O
  D -.->|"1 : many · purchase_date_key · INACTIVE"| R
  D -.->|"1 : many · review_answer_date_key · INACTIVE"| R

  classDef geo fill:#F0FDFA,stroke:#0F766E,color:#134E4A
  classDef dim fill:#EEF2FF,stroke:#4F46E5,color:#312E81
  classDef fact fill:#FFF7ED,stroke:#C2410C,color:#7C2D12
  class CG,SG geo
  class C,S,P,D dim
  class O,I,PAY,R fact
  linkStyle 0,1 stroke:#0F766E,stroke-width:2px
  linkStyle 12,13,14,15,16,17,18 stroke:#D97706,stroke-width:2px,stroke-dasharray:5 5
\`\`\`

## Relationship inventory

| From table | From column | To table | To column | Status |
|---|---|---|---|---|
| gold_dim_customer_geolocation | geolocation_zip_code_prefix | gold_dim_customers | customer_zip_code_prefix | Active |
| gold_dim_seller_geolocation | geolocation_zip_code_prefix | gold_dim_sellers | seller_zip_code_prefix | Active |
| gold_dim_customers | customer_id | gold_fact_orders_powerbi | customer_id | Active |
| gold_dim_customers | customer_id | gold_fact_order_items_powerbi_enriched | customer_id | Active |
| gold_dim_customers | customer_id | gold_fact_payments_powerbi_enriched | customer_id | Active |
| gold_dim_customers | customer_id | gold_fact_reviews_powerbi_enriched | customer_id | Active |
| gold_dim_products | product_id | gold_fact_order_items_powerbi_enriched | product_id | Active |
| gold_dim_sellers | seller_id | gold_fact_order_items_powerbi_enriched | seller_id | Active |
| gold_dim_date | date_key | gold_fact_orders_powerbi | purchase_date_key | Active |
| gold_dim_date | date_key | gold_fact_order_items_powerbi_enriched | purchase_date_key | Active |
| gold_dim_date | date_key | gold_fact_payments_powerbi_enriched | purchase_date_key | Active |
| gold_dim_date | date_key | gold_fact_reviews_powerbi_enriched | review_creation_date_key | Active |
| gold_dim_date | date_key | gold_fact_order_items_powerbi_enriched | shipping_limit_date_key | Inactive |
| gold_dim_date | date_key | gold_fact_orders_powerbi | approval_date_key | Inactive |
| gold_dim_date | date_key | gold_fact_orders_powerbi | carrier_delivery_date_key | Inactive |
| gold_dim_date | date_key | gold_fact_orders_powerbi | customer_delivery_date_key | Inactive |
| gold_dim_date | date_key | gold_fact_orders_powerbi | estimated_delivery_date_key | Inactive |
| gold_dim_date | date_key | gold_fact_reviews_powerbi_enriched | purchase_date_key | Inactive |
| gold_dim_date | date_key | gold_fact_reviews_powerbi_enriched | review_answer_date_key | Inactive |

Inactive relationships are alternate date roles and do not participate in default filter propagation. They can be activated in a measure when analysis needs that date perspective.
