# E-Commerce Sales Analytics ETL

ETL pipeline on Databricks that transforms raw e-commerce orders into gold-layer tables powering a sales analytics dashboard.

![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD8?style=for-the-badge&logo=delta&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)

![E-Commerce Sales Analytics dashboard](images/dashboard_full.png)

*Gold-layer dashboard built on the pipeline output.*

---

## At a Glance

| | |
|---|---|
| **Goal** | Turn daily order-export CSVs into trustworthy sales metrics |
| **Architecture** | Medallion (Bronze → Silver → Gold) |
| **Platform** | Databricks Free Edition, Unity Catalog |
| **Pipeline framework** | Lakeflow Spark Declarative Pipelines (SDP) |
| **Language** | Python / PySpark |
| **Ingestion** | Auto Loader (incremental, file-based) |
| **Output** | Gold tables plus an AI/BI dashboard |

**Key design choice:** revenue uses **Delivered orders only**. Cancelled, returned, pending, and shipped orders stay in Silver for lifecycle reporting, so they never inflate sales.

## Business Questions Answered

- Which cities, categories, and products generate the most revenue?
- How does revenue trend month over month?
- Which payment modes do customers prefer, and which carry the highest transaction value?
- What share of orders is delivered, cancelled, or still in progress?

## Architecture

![End-to-end Medallion architecture](images/architecture_medallion.png)

*End-to-end Medallion pipeline. Dashed boxes are planned and not yet in this repository.*

## Tech Stack

| Component | Used for |
|---|---|
| Databricks Free Edition | Development and execution platform |
| Lakeflow Spark Declarative Pipelines | Declarative definition of pipeline tables |
| Apache Spark / PySpark | Transformation logic |
| Auto Loader (`cloudFiles`) | Incremental CSV ingestion |
| Delta tables | Storage, managed by the pipeline |
| Unity Catalog volume | Landing location for source files |

## Project Structure

```
E-Commerce_Sales_Analytics_ETL/
├── transformations/
│   ├── bronze_orders_sdp.py        # Bronze: Auto Loader ingestion
│   ├── silver_orders_cleaned.py    # Silver: trim, normalize whitespace, standardize text
│   ├── silver_orders_typed.py      # Silver: blank-to-NULL, type conversion, order_amount
│   ├── gold_delivered_orders.py    # Gold: Delivered-only records (reusable input)
│   ├── gold_city_sales.py          # Gold: city aggregation
│   ├── gold_category_sales.py      # Gold: category aggregation
│   ├── gold_product_sales.py       # Gold: product aggregation
│   └── gold_payment_analysis.py    # Gold: payment mode aggregation
├── docs/
│   └── images/                     # Diagrams and dashboard screenshots
└── README.md
```

## Pipeline Layers

### 🟤 Bronze: raw ingestion

`bronze_orders_sdp` reads CSV files from the landing folder with Auto Loader, keeps every field as a string, and adds `ingestion_timestamp` and `source_file_name`. No business cleaning is applied, so the raw data is always recoverable.

### ⚪ Silver: clean, typed, validated

![Silver processing flow](images/silver_processing_flow.png)

*Silver processing flow from Bronze to valid and rejected outputs.*

| Table | What it does |
|---|---|
| `silver_orders_cleaned` | Trims spaces, collapses repeated whitespace, applies `initcap` to names, city, product, category and status, and `upper` to payment mode |
| `silver_orders_typed` | Converts blanks to NULL, parses `order_date` (`dd/MM/yyyy` or `yyyy-MM-dd`), casts `quantity` and `unit_price` safely with `try_cast`, and derives `order_amount` |
| `silver_orders` / `silver_orders_rejected` | Valid vs rejected records with rejection reasons. Created in the workspace, code not yet in this repo |

### 🟡 Gold: business-ready analytics

| Table | Type | Metrics |
|---|---|---|
| `gold_delivered_orders` | Streaming table | Delivered records only |
| `gold_city_sales` | Materialized view | Order count, revenue, average order value, rank |
| `gold_category_sales` | Materialized view | Order count, units sold, revenue, average order value, rank |
| `gold_product_sales` | Materialized view | Order records, units sold, revenue, average selling price, rank |
| `gold_payment_analysis` | Materialized view | Order count, revenue, average transaction value, rank |
| `gold_order_summary` | Planned | Order lifecycle and status distribution |
| `gold_sales_summary` | Planned | Overall sales KPIs |

## Data Quality Rules

Records failing any rule go to `silver_orders_rejected` with a rejection reason.

| Rule | Field | Requirement |
|---|---|---|
| R1 | `order_id` | Not NULL or empty |
| R2 | `order_date` | Valid date |
| R3 | `quantity` | Greater than zero |
| R4 | `unit_price` | Greater than zero |
| R5 | `customer_id`, `product_name`, `category`, `city`, `payment_mode` | Not empty |
| R6 | `order_status` | One of Delivered, Shipped, Pending, Cancelled, Returned |

`customer_name` is allowed to be empty.

## Data Model

Expected columns in the source CSV (all read as strings in Bronze):

| Column | Bronze type | Silver type |
|---|---|---|
| `order_id` | String | String |
| `order_date` | String | Date |
| `customer_id` | String | String |
| `customer_name` | String | String |
| `city` | String | String |
| `product_name` | String | String |
| `category` | String | String |
| `quantity` | String | Integer |
| `unit_price` | String | Decimal(12,2) |
| `payment_mode` | String | String |
| `order_status` | String | String |

Silver adds the derived `order_amount` (`quantity × unit_price`, Decimal(18,2)).

## Dashboard

A Databricks AI/BI dashboard sits on top of the Gold layer.

### Executive KPIs

![Executive KPIs](images/dashboard_kpis.png)

*Executive KPIs: about 2K total orders, 1.25K delivered (62.5% delivery rate), 3,772 units sold, roughly $6.02M in delivered revenue, and a 9.3% cancellation rate.*

### Sales Analysis

![Sales analysis](images/dashboard_sales.png)

*Revenue by city, monthly revenue trend, and revenue by category.*

### Product Analysis

![Product analysis](images/dashboard_products.png)

*Top and bottom 10 products, units sold by category, and product revenue ranking.*

### Payment Analysis

![Payment analysis](images/dashboard_payments.png)

*Revenue share, order volume, and average transaction value by payment mode.*

### Order Lifecycle

![Order lifecycle](images/dashboard_order_lifecycle.png)

*Distribution of orders across Delivered, Shipped, Processing, Cancelled, and Returned.*

## Setup and Run

1. **Create a Databricks workspace** (Free Edition works) with Unity Catalog enabled.
2. **Create the volume** and landing folder: `/Volumes/ecommerce_sdp/ecommerce_data/landing`
3. **Upload the source file** `ecommerce_orders.csv` into the landing folder. Do not put checkpoint or schema folders inside it.
4. **Import the `transformations/` folder** into your workspace (for example via a Git folder).
5. **Create a Lakeflow pipeline** with `transformations/` as the source code and a target catalog and schema of your choice (the original used `workspace.default`).
6. **Check the table references** in the Silver and Gold files. They currently mix catalog names (`ecommerce_sdp`, `ecommerence_sdp`, `workspace`), so update them to match your target.
7. **Run the pipeline.** To test incremental ingestion, drop a second CSV into the landing folder and run another update.

Quick validation:

```python
spark.read.table("workspace.default.gold_city_sales").orderBy("revenue_rank").display()
spark.read.table("workspace.default.gold_product_sales").orderBy("revenue_rank").display()
```

Revenue totals across the city, category, product, and payment tables should reconcile to the total `order_amount` in `gold_delivered_orders`, provided every delivered record has all grouping fields populated.

## Skills Demonstrated

- Medallion architecture design and layered data modeling
- Incremental ingestion with Auto Loader
- Declarative pipelines with Lakeflow SDP (streaming tables and materialized views)
- Data cleaning, standardization, and safe type conversion in PySpark
- Rule-based data validation with a rejected-records pattern
- Window functions and aggregations for business metrics
- Dashboarding on top of a gold layer

## Project Status

| Layer | Item | Status |
|---|---|---|
| Bronze | Auto Loader ingestion + metadata | ✅ Implemented |
| Silver | Cleaning, standardization, typing | ✅ Implemented |
| Silver | Validation rules R1–R6 | 🟡 Rules defined, code not in repo |
| Silver | `silver_orders`, `silver_orders_rejected` | 🟡 Created in workspace, code not in repo |
| Silver | Duplicate handling | ⏳ Pending |
| Gold | Delivered orders, city, category, product, payment | ✅ Implemented |
| Gold | `gold_order_summary`, `gold_sales_summary` | ⏳ Not in repo |
| Dashboard | Executive KPIs, sales, product, payment, lifecycle | ✅ Built |

## Known Issues

- **`gold_category_sales.py`** sums and averages `order_id` for revenue. It should use `order_amount`.
- **`gold_city_sales.py`** uses `unit_price` for revenue, which ignores quantity. It should use `order_amount`.
- **`gold_delivered_orders.py`** reads from `silver_orders_cleaned`, so it skips typing and validation. It should read from `silver_orders`.
- **Catalog names** are inconsistent across files.
- **Order counts** use `count("*")` (records, not distinct orders). Use `countDistinct("order_id")` if one order can have multiple lines.

## Next Steps

- Add validation code to produce `silver_orders` and `silver_orders_rejected` with rejection reasons
- Confirm the order grain, then add safe deduplication
- Reconcile Bronze counts against valid, rejected, and duplicate counts
- Build `gold_order_summary` and `gold_sales_summary`
- Fix the Gold issues above and re-validate revenue totals
