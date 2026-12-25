# Zomato Food Delivery: End-to-End Data Engineering & AI Pipeline

![AWS S3](https://img.shields.io/badge/AWS_S3-FF9900?logo=amazons3&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-29B5E8?logo=snowflake&logoColor=white)
![dbt](https://img.shields.io/badge/dbt_Core-FF694B?logo=dbt&logoColor=white)
![Airflow](https://img.shields.io/badge/Apache_Airflow_3-017CEE?logo=apacheairflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)
![OpenAI](https://img.shields.io/badge/OpenAI-412991?logo=openai&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-FF4B4B?logo=streamlit&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)

A complete modern data stack built on one food-delivery dataset. Raw CSVs land in **Amazon S3** and are bulk-loaded into **Snowflake**. **dbt** turns them into a tested star schema using a Bronze → Silver → Gold (medallion) layout, and **Apache Airflow** running in **Docker** orchestrates the whole thing on a daily schedule.

On top of the warehouse sits an **AI layer**. An LLM classifies free-text reviews into queryable columns. A RAG app lets you chat with customer reviews, and a text-to-SQL app lets anyone question the warehouse in plain English.

<p align="center">
  <img src="docs/images/architecture.svg" alt="End-to-end architecture: CSVs to S3 to Snowflake RAW, STAGING and MARTS via dbt, orchestrated by Airflow, with an OpenAI-powered AI layer and Streamlit apps" width="100%">
</p>

### Highlights

| | |
| --- | --- |
| ✅ **Pipeline runs end-to-end** | Airflow DAG `zomato_batch` succeeded: `reload_raw` → `dbt_build_core` |
| ✅ **32 / 32 dbt nodes pass** | 7 staging views, 7 mart tables, 2 incremental facts, 16 data tests: `PASS=32 WARN=0 ERROR=0` |
| ✅ **ELT, not ETL** | Raw data lands untouched; every transformation runs inside Snowflake and is version-controlled |
| ✅ **Idempotent by design** | Incremental `MERGE` on keys; LLM enrichment only touches reviews that aren't enriched yet |
| ✅ **AI as just another transformation** | LLM output lands in `ZOMATO.AI.REVIEW_ENRICHED`, a normal table that dbt and SQL can use |
| ✅ **Guard-railed text-to-SQL** | SELECT-only validation, a forbidden-keyword list, and a least-privilege role |

---

## Table of contents

1. [Why this project](#1-why-this-project)
2. [Architecture](#2-architecture)
3. [Technology stack](#3-technology-stack)
4. [The dataset](#4-the-dataset)
5. [Repository structure](#5-repository-structure)
6. [Stage 1: Landing data in S3](#6-stage-1-landing-data-in-s3)
7. [Stage 2: Loading into Snowflake](#7-stage-2-loading-into-snowflake)
8. [Stage 3: Transforming with dbt](#8-stage-3-transforming-with-dbt)
9. [Stage 4: Orchestrating with Airflow](#9-stage-4-orchestrating-with-airflow)
10. [Stage 5: The AI layer](#10-stage-5-the-ai-layer)
11. [Business questions answered](#11-business-questions-answered)
12. [Running it yourself](#12-running-it-yourself)
13. [Configuration reference](#13-configuration-reference)
14. [Security and cost control](#14-security-and-cost-control)
15. [Troubleshooting](#15-troubleshooting)
16. [Project status and roadmap](#16-project-status-and-roadmap)
17. [What I learned](#17-what-i-learned)
18. [Acknowledgements](#18-acknowledgements)

---

## 1. Why this project

A food-delivery platform generates data about **who orders** (users), **who sells** (restaurants), **what's sold** (food and menus), **what happened** (orders and line items) and **how customers felt** (free-text reviews). Separately, these tables don't tell you much. Combined into trusted, tested models, they answer the questions a business actually asks:

- Where is revenue growing, and what is the average order value per city?
- Where and when do orders get cancelled?
- How fast are deliveries really? Medians and p90s, not misleading averages.
- Which restaurants drive volume, and how are they rated?
- What are customers complaining about? SQL can count reviews but can't read them. That's the gap the LLM layer closes.

The project demonstrates the full path a data engineer owns: **storage → warehouse → modelling → testing → orchestration → AI serving**.

---

## 2. Architecture

### 2.1 Data flow

```mermaid
flowchart LR
    CSV["7 CSV files"] -->|aws s3 sync| S3[("Amazon S3<br/>raw/&lt;table&gt;/")]
    S3 -->|"Storage integration<br/>+ external stage<br/>COPY INTO"| RAW
    subgraph SF["Snowflake · ZOMATO"]
        RAW["RAW<br/>(Bronze)"] -->|dbt views| STG["STAGING<br/>(Silver)"]
        STG -->|dbt tables + incremental| MARTS["MARTS<br/>(Gold)"]
        RAW -.->|enrich_reviews.py| AI["AI.REVIEW_ENRICHED"]
    end
    MARTS --> BI["SQL / BI"]
    STG --> RAG["Streamlit<br/>RAG review chat"]
    MARTS --> T2S["Streamlit<br/>Text-to-SQL"]
    OAI(["OpenAI API"]) -.- AI
    OAI -.- RAG
    OAI -.- T2S
    AF{{"Airflow 3 in Docker<br/>@daily"}} ==>|reload_raw| RAW
    AF ==>|dbt_build_core| MARTS
```

**Who does what:**

| Component | Responsibility | What it is *not* |
| --- | --- | --- |
| **S3** | Durable, cheap landing zone ("the lake"). One prefix per table. | Not queried directly |
| **Snowflake** | Stores every layer and runs **all** compute (loads, transforms, queries) | |
| **dbt** | Compiles `SELECT` statements into tables/views, works out dependency order, runs tests, generates docs and lineage | Stores no data |
| **Airflow** | Schedules tasks, enforces order, retries, keeps run history and logs | Does no transformation itself |
| **OpenAI** | Classifies reviews, embeds text, writes SQL, generates grounded answers | Never writes to the warehouse directly |
| **Streamlit** | Thin serving layer: read-only apps on top of the warehouse | Never loads data |

### 2.2 ELT and the medallion architecture

This is an **ELT** pipeline (Extract → Load → Transform). Data is loaded first, exactly as it arrived, and transformed inside the warehouse afterwards. Raw data is never thrown away, so any downstream layer can be rebuilt at any time.

<p align="center">
  <img src="docs/images/medallion.svg" alt="Medallion layers: RAW bronze tables, STAGING silver dbt views, MARTS gold dbt tables, with the models in each" width="100%">
</p>

| Layer | Schema | Built by | Materialization | Purpose |
| --- | --- | --- | --- | --- |
| Bronze | `ZOMATO.RAW` | `COPY INTO` | Tables | Data exactly as landed. Tolerant loading, no business logic |
| Silver | `ZOMATO.STAGING` | dbt | Views | One model per source: types cast, strings cleaned, columns renamed |
| Gold | `ZOMATO.MARTS` | dbt | Tables / incremental | Star schema and business aggregates. What BI and AI consume |
| AI | `ZOMATO.AI` | Python + LLM | Table | Structured sentiment/topic labels derived from review text |

**Why layers?** *Debuggability*: you can trace any number back to the raw row it came from. *Safety*: a bad transformation never means lost data.

---

## 3. Technology stack

| Area | Technology | Used for |
| --- | --- | --- |
| Storage | **Amazon S3** | Landing zone for raw CSVs |
| Access | **AWS IAM** | Least-privilege role Snowflake assumes via a storage integration |
| Warehouse | **Snowflake** | Columnar storage, elastic compute (`ZOMATO_WH`), RBAC (`DBT_ROLE`) |
| Transformation | **dbt Core + dbt-snowflake** | SQL models, Jinja, incremental merges, tests, docs, lineage |
| Orchestration | **Apache Airflow 3.0** | DAG scheduling with `SQLExecuteQueryOperator` and `BashOperator` |
| Runtime | **Docker / Docker Compose** | Postgres metadata DB, api-server, scheduler, dag-processor |
| AI | **OpenAI** `gpt-4o-mini`, `text-embedding-3-small` | Classification, embeddings, SQL generation, grounded answers |
| Apps | **Streamlit** | RAG review chat and text-to-SQL interfaces |
| Language | **SQL, Python** | Models, DAG, AI scripts |
| Source control | **Git / GitHub** | Versioning and documentation |

---

## 4. The dataset

A Zomato/Swiggy-style food-delivery dataset of seven related tables. The full tutorial dataset contains roughly **10M orders, 23M order line items and 300K free-text reviews**. That volume is why it belongs in a columnar warehouse rather than a spreadsheet or app database.

| Table | Grain | Key columns |
| --- | --- | --- |
| `users` | one row per customer | `user_id`, name, email, age, gender, marital_status, occupation, monthly_income, education, family_size |
| `restaurants` | one row per restaurant | `id`, name, city, rating, rating_count, cost, cuisine, lic_no |
| `food` | one row per food item | `f_id`, item, veg_or_non_veg |
| `menu` | one restaurant × food offering | `menu_id`, `r_id`, `f_id`, cuisine, price |
| `orders` | one row per order (core fact) | `order_id`, order_timestamp, `user_id`, `r_id`, restaurant_city, payment_method, order_status, subtotal, discount, delivery_fee, gst, sales_amount, customer_rating, delivery_time_min |
| `order_items` | one row per order line | `order_item_id`, `order_id`, `r_id`, `f_id`, price, quantity, line_amount |
| `reviews` | one row per review (AI fuel) | `review_id`, `order_id`, `user_id`, `restaurant_id`, rating (1–5), comment, review_date |

### Source data model

```mermaid
erDiagram
    USERS ||--o{ ORDERS : places
    RESTAURANTS ||--o{ ORDERS : fulfils
    RESTAURANTS ||--o{ MENU : offers
    FOOD ||--o{ MENU : "listed in"
    ORDERS ||--|{ ORDER_ITEMS : contains
    FOOD ||--o{ ORDER_ITEMS : "ordered as"
    ORDERS ||--o| REVIEWS : "may get"
    USERS ||--o{ REVIEWS : writes
    RESTAURANTS ||--o{ REVIEWS : receives

    USERS {
        int user_id PK
        string name
        string email
        int age
        string gender
        string monthly_income
    }
    RESTAURANTS {
        int id PK
        string name
        string city
        string rating
        string cost
        string cuisine
    }
    FOOD {
        string f_id PK
        string item
        string veg_or_non_veg
    }
    MENU {
        string menu_id PK
        int r_id FK
        string f_id FK
        float price
    }
    ORDERS {
        int order_id PK
        timestamp order_timestamp
        int user_id FK
        int r_id FK
        string order_status
        float sales_amount
        float delivery_time_min
    }
    ORDER_ITEMS {
        int order_item_id PK
        int order_id FK
        string f_id FK
        int quantity
        float line_amount
    }
    REVIEWS {
        int review_id PK
        int order_id FK
        int user_id FK
        int restaurant_id FK
        int rating
        string comment
    }
```

> **The data is deliberately messy.** Ratings stored as `"--"`, costs as `"₹ 200"`, cities as `"Area, City"`, and numbers stored as text. Cleaning this is the Silver layer's job (see [§8.3](#83-silver-layer-cleaning-in-sql)).

---

## 5. Repository structure

```text
Zomato-End-To-End-Pipeline/
├── README.md
├── docs/images/                  # Diagrams used in this README
├── ai/
│   ├── enrich_reviews.py         # LLM sentiment/topic enrichment → ZOMATO.AI.REVIEW_ENRICHED
│   ├── rag_chat.py               # Streamlit: chat with reviews (embeddings + retrieval + LLM)
│   └── text_to_sql.py            # Streamlit: English → guarded Snowflake SELECT
├── airflow/
│   ├── Dockerfile                # Airflow 3.0.3 + Snowflake/FAB providers + isolated dbt venv
│   ├── docker-compose.yaml       # postgres, airflow-init, apiserver, scheduler, dag-processor
│   └── dags/
│       └── zomato_batch.py       # reload_raw >> dbt_build_core
└── zomato/                       # dbt project
    ├── dbt_project.yml           # staging → views, marts → tables, custom schemas
    ├── macros/
    │   └── generate_schema_name.sql
    └── models/
        ├── staging/
        │   ├── _sources.yml      # declares ZOMATO.RAW tables as source('raw', …)
        │   ├── _staging.yml      # uniqueness / not-null tests
        │   └── stg_*.sql         # 7 cleaning views
        └── marts/
            ├── _marts.yml        # unique, not_null, relationships, accepted_values
            ├── dim_*.sql         # customer, restaurants, food, date
            ├── fct_orders.sql    # incremental
            ├── fact_order_items.sql  # incremental
            └── mart_*.sql        # daily city revenue, delivery SLA, restaurant performance
```

---

## 6. Stage 1: Landing data in S3

S3 is the data lake. It's flat object storage, but key prefixes behave like folders, so the layout is **one prefix per table**. That keeps each `COPY INTO` pointed at exactly one dataset.

```text
s3://<your-bucket>/raw/
├── restaurants/   restaurant.csv
├── users/         users.csv
├── food/          food.csv
├── menu/          menu.csv
├── orders/        orders_0001.csv, orders_0002.csv, …
├── order_items/   order_items_0001.csv, …
└── reviews/       reviews_0001.csv, …
```

```bash
aws s3 sync ./data s3://<your-bucket>/raw
```

**Access is least-privilege.** An IAM policy grants only `s3:ListBucket` on the bucket ARN and `s3:GetObject` on `arn:aws:s3:::<your-bucket>/raw/*`. An IAM role carries that policy, and Snowflake assumes the role through a storage integration, so no AWS access keys ever live in Snowflake. Block Public Access stays on.

---

## 7. Stage 2: Loading into Snowflake

### 7.1 Warehouse setup and RBAC

```sql
CREATE WAREHOUSE IF NOT EXISTS ZOMATO_WH
  WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE;

CREATE DATABASE IF NOT EXISTS ZOMATO;
CREATE SCHEMA IF NOT EXISTS ZOMATO.RAW;
CREATE SCHEMA IF NOT EXISTS ZOMATO.STAGING;
CREATE SCHEMA IF NOT EXISTS ZOMATO.MARTS;
CREATE SCHEMA IF NOT EXISTS ZOMATO.AI;

-- dbt, Airflow and the apps run as DBT_ROLE, never ACCOUNTADMIN
CREATE ROLE IF NOT EXISTS DBT_ROLE;
GRANT USAGE ON WAREHOUSE ZOMATO_WH TO ROLE DBT_ROLE;
GRANT ALL ON DATABASE ZOMATO TO ROLE DBT_ROLE;
GRANT ALL ON ALL SCHEMAS IN DATABASE ZOMATO TO ROLE DBT_ROLE;
```

Storage and compute are separate in Snowflake. An X-Small warehouse with a 60-second auto-suspend costs almost nothing while idle.

### 7.2 Storage integration → stage → file format → `COPY INTO`

```sql
CREATE STORAGE INTEGRATION ZOMATO_S3_INT
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::<account-id>:role/<snowflake-role>'
  STORAGE_ALLOWED_LOCATIONS = ('s3://<your-bucket>/raw/');

DESC INTEGRATION ZOMATO_S3_INT;  -- copy STORAGE_AWS_IAM_USER_ARN + EXTERNAL_ID into the role's trust policy

CREATE FILE FORMAT ZOMATO.RAW.CSV_FMT
  TYPE = 'CSV' SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"'
  ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE;

CREATE STAGE ZOMATO.RAW.ZOMATO_RAW_STAGE
  STORAGE_INTEGRATION = ZOMATO_S3_INT
  URL = 's3://<your-bucket>/raw/'
  FILE_FORMAT = ZOMATO.RAW.CSV_FMT;

LIST @ZOMATO.RAW.ZOMATO_RAW_STAGE;
```

The load itself runs from Airflow (see [§9](#9-stage-4-orchestrating-with-airflow)):

```sql
COPY INTO ZOMATO.RAW.restaurants FROM @ZOMATO.RAW.ZOMATO_RAW_STAGE/restaurants/ ON_ERROR = 'CONTINUE';
COPY INTO ZOMATO.RAW.orders      FROM @ZOMATO.RAW.ZOMATO_RAW_STAGE/orders/;
-- … one statement per table
```

**Loading philosophy:** land data *tolerantly* in RAW as text, then enforce types and quality *downstream in dbt*, where failures are visible and testable. The messy dimension files (`restaurants`, `users`, `food`, `menu`) use `ON_ERROR = 'CONTINUE'` so a few ragged rows can't block the load. The fact tables use the strict default.

Snowflake tracks load metadata per file, so re-running `COPY INTO` skips files it has already loaded. That's what makes the daily `reload_raw` task safe to repeat.

---

## 8. Stage 3: Transforming with dbt

dbt turns plain `SELECT` statements into managed tables and views, works out the order to build them in from `source()` and `ref()` calls, and runs data tests against the warehouse. It stores nothing itself. All data and compute stay in Snowflake.

### 8.1 Project configuration

```yaml
# zomato/dbt_project.yml (excerpt)
name: 'zomato'
profile: 'zomato'
models:
  zomato:
    staging: { +materialized: view,  +schema: staging }
    marts:   { +materialized: table, +schema: marts }
```

By default dbt names custom schemas `<target_schema>_<custom>`, for example `STAGING_MARTS`. A small macro override makes models land in exactly `STAGING` and `MARTS`:

```sql
-- zomato/macros/generate_schema_name.sql
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}{{ target.schema }}
    {%- else -%}{{ custom_schema_name | trim }}{%- endif -%}
{%- endmacro %}
```

### 8.2 Sources

```yaml
# zomato/models/staging/_sources.yml
sources:
  - name: raw
    database: ZOMATO
    schema: RAW
    tables: [restaurants, users, food, menu, orders, order_items, reviews]
```

Models refer to `{{ source('raw', 'orders') }}`, never a hard-coded table name. That's where lineage starts.

### 8.3 Silver layer: cleaning in SQL

Each staging view fixes the quirks of one source table:

```sql
-- stg_restaurants.sql: parse the messy dimension
select
    id::number                                                   as restaurant_id,
    name                                                         as restaurant_name,
    trim(coalesce(regexp_substr(city, '[^,]+$'), city))          as city,          -- "Area, City" → "City"
    try_to_decimal(nullif(rating, '--'), 3, 1)                   as rating,        -- "--" → NULL
    try_to_number(regexp_substr(rating_count, '[0-9]+'))         as rating_count,  -- "50+ ratings" → 50
    try_to_number(regexp_substr(cost, '[0-9]+'))                 as cost_for_two,  -- "₹ 200" → 200
    cuisine,
    lic_no                                                       as license_no
from {{ source('raw', 'restaurants') }}
where try_to_number(id) is not null
```

| Model | Key cleaning |
| --- | --- |
| `stg_restaurants` | Rating `--` → NULL, digits pulled from rating count and cost, city after last comma, non-numeric IDs dropped |
| `stg_users` | `user_id` → `customer_id`, `lower(email)`, safe casts on age and family size, `monthly_income` → `income_band` |
| `stg_food` | `initcap(veg_or_non_veg)`, null IDs removed |
| `stg_menu` | Safe numeric `restaurant_id`, `try_to_decimal(price)`, non-positive prices filtered |
| `stg_orders` | Clean city, `is_delivered` boolean flag, consistent ID names |
| `stg_order_items` | Typed price, quantity and line amount |
| `stg_reviews` | Typed IDs, rating and date. Joined to restaurants for `city`; empty comments removed |

`try_to_*` functions turn garbage into `NULL` instead of crashing the query, so bad values show up in tests rather than as failed runs.

### 8.4 Gold layer: star schema

<p align="center">
  <img src="docs/images/star_schema.svg" alt="Star schema with fct_orders at the centre joined to dim_customer, dim_restaurants, dim_date, plus fact_order_items and dim_food" width="100%">
</p>

| Model | Type | Grain / logic |
| --- | --- | --- |
| `dim_customer` | Dimension | One row per customer. `age_segment` derived with `CASE` (Gen Z / Millennial / Gen X / Boomer / Unknown) |
| `dim_restaurants` | Dimension | One row per restaurant, with rating, rating count and cost for two |
| `dim_food` | Dimension | One row per food item, veg / non-veg |
| `dim_date` | Dimension | **Date spine** built from nothing with `generator()` + `seq4()`, 2024-01-01 → 2026-12-31, with weekday/weekend flags. Days with zero orders still appear in charts |
| `fct_orders` | Fact (incremental) | One row per order: amounts, status, rating, delivery time |
| `fact_order_items` | Fact (incremental) | One row per order line, joined to its order for timestamp and city |
| `mart_daily_city_revenune` | Aggregate | Orders, delivered orders, **cancel rate**, **GMV**, **AOV** per day × city |
| `mart_delivery_sla` | Aggregate | **p50** (median) and **p90** delivery minutes per city × hour of day |
| `mart_restaurant_performance` | Aggregate | Orders, revenue, average rating and delivery time per restaurant |

> The two facts have different grains (order vs. order line). Joining them carelessly double-counts order-level amounts, so marts aggregate from `fct_orders` only.

### 8.5 Incremental models: no rebuilding 10M rows

```sql
-- fct_orders.sql
{{ config(materialized='incremental', unique_key='order_id',
          incremental_strategy='merge', on_schema_change='append_new_columns') }}

select order_id, order_timestamp, order_date, customer_id, restaurant_id, city, cuisine,
       payment_method, order_status, is_delivered, items_count, sales_qty, subtotal, discount,
       delivery_fee, gst, sales_amount, customer_rating, delivery_time_min
from {{ ref('stg_orders') }}
{% if is_incremental() %}
  where order_timestamp > (select coalesce(max(order_timestamp), '1900-01-01'::timestamp) from {{ this }})
{% endif %}
```

The first run builds the full table. Every run after that selects only rows newer than what's already there and **MERGEs** them on `order_id`, so re-runs never create duplicates. If the logic changes, `dbt build --full-refresh` rebuilds from scratch.

### 8.6 Business metrics with Snowflake helpers

```sql
-- mart_daily_city_revenune.sql
select order_date, city,
       count(*)                                                                 as orders,
       count_if(is_delivered)                                                   as delivered_orders,
       round(div0(count_if(order_status = 'Cancelled'), count(*)), 4)           as cancel_rate,
       sum(iff(is_delivered, sales_amount, 0))                                  as gmv,
       round(div0(sum(iff(is_delivered, sales_amount, 0)), count_if(is_delivered)), 2) as aov
from {{ ref('fct_orders') }}
group by 1, 2
```

```sql
-- mart_delivery_sla.sql: medians and percentiles, because averages hide the pain
select city, hour(order_timestamp) as order_hour,
       count_if(is_delivered)                                                   as delivered_orders,
       round(median(delivery_time_min), 1)                                      as p50,
       round(percentile_cont(0.9) within group (order by delivery_time_min), 1) as p90
from {{ ref('fct_orders') }}
where is_delivered
group by 1, 2
```

`div0` avoids divide-by-zero errors, and GMV and AOV use the same *delivered* population for numerator and denominator.

### 8.7 Data quality tests

Tests run inside the warehouse on every `dbt build`. If a staging test fails, the marts downstream of it are skipped, so bad data never reaches the Gold layer.

| Model | Column | Tests |
| --- | --- | --- |
| `stg_orders` | `order_id` | `unique`, `not_null` |
| `stg_orders` | `customer_id`, `restaurant_id` | `not_null` |
| `stg_order_items` | `order_item_id` | `unique`, `not_null` |
| `stg_restaurants` | `restaurant_id` | `unique`, `not_null` |
| `stg_users` | `customer_id` | `unique`, `not_null` |
| `stg_reviews` | `review_id` | `unique`, `not_null` |
| `fct_orders` | `order_id` | `unique`, `not_null` |
| `fct_orders` | `customer_id` | `relationships` → `dim_customer.customer_id` |
| `fct_orders` | `order_status` | `accepted_values`: `Delivered`, `Cancelled`, `Refunded` |

**Latest result:** 16 data tests plus 16 models, `PASS=32 WARN=0 ERROR=0`, in about 13 seconds.

### 8.8 Lineage

```mermaid
flowchart LR
    classDef src fill:#fbefe4,stroke:#b8732f,color:#1f2937
    classDef stg fill:#f1f3f6,stroke:#7c8794,color:#1f2937
    classDef mart fill:#fdf6dc,stroke:#c99a06,color:#1f2937

    r_rest[raw.restaurants]:::src --> stg_restaurants:::stg
    r_users[raw.users]:::src --> stg_users:::stg
    r_food[raw.food]:::src --> stg_food:::stg
    r_menu[raw.menu]:::src --> stg_menu:::stg
    r_orders[raw.orders]:::src --> stg_orders:::stg
    r_oi[raw.order_items]:::src --> stg_order_items:::stg
    r_rev[raw.reviews]:::src --> stg_reviews:::stg
    stg_restaurants --> stg_reviews

    stg_users --> dim_customer:::mart
    stg_restaurants --> dim_restaurants:::mart
    stg_food --> dim_food:::mart
    dim_date:::mart
    stg_orders --> fct_orders:::mart
    stg_orders --> fact_order_items:::mart
    stg_order_items --> fact_order_items

    fct_orders --> mart_daily_city_revenune:::mart
    fct_orders --> mart_delivery_sla:::mart
    fct_orders --> mart_restaurant_performance:::mart
    dim_restaurants --> mart_restaurant_performance
```

Generate the interactive version with `dbt docs generate && dbt docs serve --port 8081`.

### 8.9 Selection with tags

Core models are untagged. AI-dependent models get `tags: ['ai']`, so the DAG can build each slice separately:

```bash
dbt build --exclude tag:ai     # core warehouse  (dbt_build_core)
dbt build --select  tag:ai     # AI marts        (dbt_build_ai)
dbt build --select  stg_orders+  # one model and everything downstream
```

---

## 9. Stage 4: Orchestrating with Airflow

Cron can run things on a timer, but it can't express "run dbt only after the load succeeds", retry when the network blips, or show you why Tuesday's mart is stale. Airflow does all three.

<p align="center">
  <img src="docs/images/airflow_dag.svg" alt="Airflow DAG zomato_batch: reload_raw then dbt_build_core, with enrich_reviews and dbt_build_ai as the next phase" width="100%">
</p>

```python
# airflow/dags/zomato_batch.py (excerpt)
with DAG(dag_id="zomato_batch", start_date=datetime(2024, 1, 1),
         schedule="@daily", catchup=False, tags=["zomato", "dbt", "snowflake"]) as dag:

    reload_raw = SQLExecuteQueryOperator(
        task_id="reload_raw", conn_id="snowflake_default",
        sql=COPY_RAW, split_statements=True, autocommit=True)

    dbt_build_core = BashOperator(
        task_id="dbt_build_core",
        bash_command=f"{DBT} build --exclude tag:ai --project-dir {DBT_PROJECT} --profiles-dir {DBT_PROJECT}")

    reload_raw >> dbt_build_core
```

### 9.1 Docker setup (Airflow 3)

| Service | Role |
| --- | --- |
| `postgres` | Airflow metadata database (with a health check) |
| `airflow-init` | Migrates the DB and creates the admin user, then exits |
| `apiserver` | UI and REST API on `localhost:8080` (Airflow 3 replaces `webserver`) |
| `scheduler` | Watches the clock, resolves dependencies, runs tasks (LocalExecutor) |
| `dag-processor` | Parses DAG files. A separate component in Airflow 3 |

Engineering decisions worth calling out:

- **dbt lives in its own virtualenv** inside the image (`/opt/airflow/dbt_venv`). Airflow and dbt pin conflicting Python libraries, so Airflow never imports dbt. It just shells out to it with `BashOperator`.
- **Code is mounted, not baked in.** `./dags`, `../zomato` (dbt project) and `../ai` are bind-mounted, so editing a DAG or model takes effect without rebuilding the image.
- **Connections come from the environment.** `AIRFLOW_CONN_SNOWFLAKE_DEFAULT` is built from `.env` variables, so no credentials appear in DAG code.
- **Airflow 3 networking gotcha:** tasks reach the execution API by *service name*, so `AIRFLOW__CORE__EXECUTION_API_SERVER_URL=http://apiserver:8080/execution/` is required. Without it, tasks fail with a state-mismatch error.

### 9.2 Idempotency

Airflow retries failed tasks, and retries are only safe if running a task twice gives the same result as running it once:

- `COPY INTO` skips files it has already loaded.
- Incremental facts `MERGE` on their unique keys.
- LLM enrichment only selects reviews not already in `AI.REVIEW_ENRICHED`, so no review is paid for twice.

---

## 10. Stage 5: The AI layer

SQL handles numbers, categories and timestamps well. It can count reviews but can't tell you that one is an angry complaint about late delivery. The AI layer adds an LLM to the pipeline as just another transformation, plus two apps that serve the warehouse to non-technical users.

<p align="center">
  <img src="docs/images/ai_layer.svg" alt="Three AI capabilities: review enrichment into Snowflake, RAG chat over review embeddings, and guarded text-to-SQL on the marts" width="100%">
</p>

### 10.1 Review enrichment: `ai/enrich_reviews.py`

```mermaid
sequenceDiagram
    participant S as Snowflake
    participant P as enrich_reviews.py
    participant O as OpenAI gpt-4o-mini
    P->>S: CREATE TABLE IF NOT EXISTS AI.REVIEW_ENRICHED
    P->>S: SELECT reviews NOT IN enriched LIMIT SAMPLE_N
    loop each review
        P->>O: system prompt + comment (temperature 0, JSON mode)
        O-->>P: {"sentiment_label","sentiment_score","topic","key_issue"}
    end
    P->>S: executemany INSERT INTO AI.REVIEW_ENRICHED
```

- **Structured output:** `response_format={"type": "json_object"}` plus a system prompt that names the exact fields, so every reply parses straight into columns.
- **Fixed vocabulary:** `topic` must be one of `food quality, delivery, pricing, service, packaging, other`. `sentiment_score` is in −1.0 to 1.0, and `key_issue` is at most 6 words.
- **Deterministic:** `temperature=0`, with the model name stored on every row for auditability.
- **Cost-capped and idempotent:** `SAMPLE_N` limits each run, and the `NOT IN` filter means only new reviews cost money. One bad reply is logged and skipped without failing the batch.

| Column | Example |
| --- | --- |
| `REVIEW_ID` | `10423` |
| `SENTIMENT_LABEL` | `negative` |
| `SENTIMENT_SCORE` | `-0.8` |
| `TOPIC` | `delivery` |
| `KEY_ISSUE` | `food arrived cold and late` |
| `MODEL` | `gpt-4o-mini` |

Once enriched, sentiment becomes queryable like any other data:

```sql
SELECT r.city, e.topic, COUNT(*) AS complaints
FROM ZOMATO.AI.REVIEW_ENRICHED e
JOIN ZOMATO.STAGING.STG_REVIEWS r USING (review_id)
WHERE e.sentiment_label = 'negative'
GROUP BY 1, 2
ORDER BY 3 DESC;
```

### 10.2 RAG: chat with your reviews, `ai/rag_chat.py`

An LLM's context window can't hold 300K reviews. **Retrieval-Augmented Generation** fetches only the few relevant ones and puts those in the prompt.

1. **Embed once:** sample 500 reviews from `STG_REVIEWS` and embed them with `text-embedding-3-small`. Embeddings are cached to `review_embeddings.parquet` so they're never recomputed or paid for twice.
2. **Retrieve:** embed the user's question, score every review by **cosine similarity**, and keep the top 5.
3. **Generate:** `gpt-4o-mini` answers *only* from those reviews (each labelled with city and star rating). If they don't cover the question, it says so.
4. **Show sources:** the app lists the exact reviews it used, so every claim can be checked.

> *"What are the most common complaints about delivery?"* → a concise answer and an expandable table of the 5 reviews behind it.

### 10.3 Text-to-SQL: chat with your warehouse, `ai/text_to_sql.py`

```mermaid
flowchart LR
    Q["English question"] --> P["Prompt = rules + mart schema"]
    P --> L["gpt-4o-mini<br/>JSON {sql}"]
    L --> C{"is_safe()?<br/>starts with SELECT/WITH<br/>no forbidden keywords"}
    C -- no --> X["Rejected, shown to user"]
    C -- yes --> R["Run on Snowflake<br/>as DBT_ROLE, schema MARTS"]
    R --> A["Table + SQL shown<br/>+ auto bar chart"]
```

- **Schema grounding:** the prompt lists the real mart tables and columns, so the model writes SQL against columns that exist instead of inventing them.
- **Guardrail 1, code check:** the query must start with `SELECT` or `WITH` and contain none of `drop, delete, truncate, alter, update, insert, create, replace, grant, revoke`.
- **Guardrail 2, limited role:** the connection uses `DBT_ROLE`, not an admin role, for defence in depth.
- **Readable output:** the generated SQL is always shown. Results come back as a table, with an automatic bar chart for two-column numeric answers.

Example questions: *Top 10 cities by GMV* · *Which cuisine has the most orders?* · *Average delivery time by city, worst first* · *Cancel rate by payment method*.

Lessons from real bugs: the model sometimes produced 2-part vs. 3-part table names (now stripped back to bare names), and guessed `'Negative'` where the data stores `'negative'`. The fix in both cases was grounding the prompt more precisely.

---

## 11. Business questions answered

```sql
-- Top cities by GMV and AOV
SELECT city, SUM(gmv) AS gmv, ROUND(SUM(gmv) / NULLIF(SUM(delivered_orders), 0), 2) AS aov
FROM ZOMATO.MARTS.MART_DAILY_CITY_REVENUNE
GROUP BY city ORDER BY gmv DESC LIMIT 10;

-- Worst delivery hours (p90) per city
SELECT city, order_hour, delivered_orders, p50, p90
FROM ZOMATO.MARTS.MART_DELIVERY_SLA
QUALIFY ROW_NUMBER() OVER (PARTITION BY city ORDER BY p90 DESC) = 1
ORDER BY p90 DESC;

-- Cancel rate by payment method
SELECT payment_method,
       ROUND(DIV0(COUNT_IF(order_status = 'Cancelled'), COUNT(*)), 4) AS cancel_rate
FROM ZOMATO.MARTS.FCT_ORDERS
GROUP BY 1 ORDER BY 2 DESC;

-- Top restaurants by revenue with ratings
SELECT restaurant_name, city, cuisine, orders, revenue, avg_customer_rating
FROM ZOMATO.MARTS.MART_RESTAURANT_PERFORMANCE
ORDER BY revenue DESC LIMIT 20;

-- Weekend vs weekday order volume (date spine)
SELECT d.is_weekend, COUNT(f.order_id) AS orders
FROM ZOMATO.MARTS.DIM_DATE d
LEFT JOIN ZOMATO.MARTS.FCT_ORDERS f ON f.order_date = d.date_day
GROUP BY 1;
```

| Area | Question | Model |
| --- | --- | --- |
| Revenue | GMV and AOV by day and city | `mart_daily_city_revenune` |
| Operations | Cancel rate by city, day, payment method | `mart_daily_city_revenune`, `fct_orders` |
| Delivery | Median and p90 delivery time by city and hour | `mart_delivery_sla` |
| Restaurants | Volume, revenue, rating, delivery speed | `mart_restaurant_performance` |
| Customers | Behaviour by age segment, income band, occupation | `dim_customer` + `fct_orders` |
| Sentiment | What customers complain about, per city | `AI.REVIEW_ENRICHED` + `stg_reviews` |

---

## 12. Running it yourself

### Prerequisites

- An AWS account (S3 + IAM), a Snowflake account (the free trial is enough), and an OpenAI API key for the AI layer
- Docker Desktop, Python 3.11, Git
- The tutorial dataset (see [Acknowledgements](#18-acknowledgements))

### Step 1: Clone

```bash
git clone https://github.com/Dheer08/Zomato-End-To-End-Pipeline.git
cd Zomato-End-To-End-Pipeline
```

### Step 2: S3 and Snowflake

Upload the CSVs to `s3://<your-bucket>/raw/<table>/`, then run the SQL in [§7](#7-stage-2-loading-into-snowflake) in Snowsight. Create the seven `ZOMATO.RAW.<table>` tables with text columns matching the CSV headers.

### Step 3: dbt locally

```bash
python3.11 -m venv .venv && source .venv/bin/activate
pip install dbt-snowflake
cd zomato
dbt debug                     # validates profile + connection, always run first
dbt build --exclude tag:ai    # models + tests in DAG order
dbt docs generate && dbt docs serve --port 8081
```

Create `~/.dbt/profiles.yml` that reads credentials from environment variables:

```yaml
zomato:
  target: dev
  outputs:
    dev:
      type: snowflake
      account:   "{{ env_var('SNOWFLAKE_ACCOUNT') }}"
      user:      "{{ env_var('SNOWFLAKE_USER') }}"
      password:  "{{ env_var('SNOWFLAKE_PASSWORD') }}"
      role: DBT_ROLE
      database: ZOMATO
      warehouse: ZOMATO_WH
      schema: STAGING
      threads: 8
```

### Step 4: Airflow in Docker

```bash
cd airflow
cp .env.example .env          # fill in SNOWFLAKE_* and OPENAI_API_KEY
docker compose build
docker compose up -d
docker compose ps
```

Open <http://localhost:8080> (local login `admin` / `admin`), unpause `zomato_batch` and trigger a run. The container reads the dbt profile from `/opt/airflow/dbt/zomato/profiles.yml`, so keep that file environment-variable-based like the example above.

### Step 5: AI layer

```bash
pip install openai "snowflake-connector-python[pandas]" python-dotenv streamlit numpy pandas pyarrow
cd ai
python enrich_reviews.py                 # enrich SAMPLE_N new reviews
streamlit run rag_chat.py                # chat with reviews
streamlit run text_to_sql.py             # chat with the warehouse
```

### Step 6: Shut down

```bash
docker compose stop           # keeps metadata; avoid `down -v` unless you want to wipe it
```

---

## 13. Configuration reference

All secrets are read from environment variables (`.env`, which is git-ignored).

| Variable | Used by | Purpose |
| --- | --- | --- |
| `SNOWFLAKE_ACCOUNT` | dbt, Airflow, AI scripts | Account identifier, e.g. `ORG-ACCOUNT` |
| `SNOWFLAKE_USER` | dbt, Airflow, AI scripts | Service user |
| `SNOWFLAKE_PASSWORD` | dbt, Airflow, AI scripts | Password (prefer key-pair auth for automation) |
| `SNOWFLAKE_WAREHOUSE` | AI scripts | `ZOMATO_WH` |
| `SNOWFLAKE_DATABASE` | AI scripts | `ZOMATO` |
| `SNOWFLAKE_SCHEMA` | AI scripts | `STAGING` |
| `OPENAI_API_KEY` | AI scripts, Airflow | OpenAI access |
| `SAMPLE_N` | Airflow / enrichment | Reviews enriched per run (default 5) |

Example `.env.example`:

```dotenv
SNOWFLAKE_ACCOUNT=
SNOWFLAKE_USER=
SNOWFLAKE_PASSWORD=
SNOWFLAKE_WAREHOUSE=ZOMATO_WH
SNOWFLAKE_DATABASE=ZOMATO
SNOWFLAKE_SCHEMA=STAGING
OPENAI_API_KEY=
SAMPLE_N=5
```

---

## 14. Security and cost control

**Security**
- Least privilege everywhere: an IAM role scoped to one bucket prefix, and `DBT_ROLE` for dbt, Airflow and the apps. Nothing runs as `ACCOUNTADMIN`.
- No AWS keys in Snowflake. Access goes through a storage integration and a trust policy with an external ID.
- Secrets only in environment variables. `.env`, `profiles.yml` with real values, `*.pem` and `*.p8` belong in `.gitignore`.
- Generated SQL is treated as untrusted: SELECT-only validation plus a restricted role.

**Cost**
- X-Small warehouse with `AUTO_SUSPEND = 60`, the single biggest saver.
- `gpt-4o-mini` for every LLM call. Enriching all 300K reviews is roughly 45M input tokens, about **$7–9**.
- `SAMPLE_N` caps each run, idempotent enrichment never re-pays, and embeddings are cached to parquet.
- `docker compose stop` when not developing. AWS billing alerts and the OpenAI usage dashboard catch surprises.

---

## 15. Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| dbt crashes with a `mashumaro` serialization error | dbt running on an unsupported global Python | Use the project's Python 3.11 venv: `../.venv/bin/dbt` |
| `Location … is not allowed by integration` | Stage URL doesn't match `STORAGE_ALLOWED_LOCATIONS` | Make the prefixes identical (watch trailing slashes and whitespace) |
| S3 `AccessDenied` on list | `s3:ListBucket` attached to the object ARN | `ListBucket` → bucket ARN; `GetObject` → `bucket/raw/*` |
| Integration suddenly stops working | Integration was re-created, so the external ID changed | Re-run `DESC INTEGRATION` and update the IAM trust policy |
| `No active warehouse selected` | Missing `warehouse` in profile or no `USAGE` grant | Add `warehouse: ZOMATO_WH`; grant usage to `DBT_ROLE` |
| Models land in `STAGING_MARTS` | Default schema naming | Add the `generate_schema_name` macro override |
| `MissingArgumentsPropertyInGenericTestDeprecation` | Old generic-test YAML style | Nest test parameters under `arguments:` |
| Airflow task dies with "state mismatch … failed" | Airflow 3 tasks can't reach the execution API | Set `AIRFLOW__CORE__EXECUTION_API_SERVER_URL=http://apiserver:8080/execution/` |
| Airflow can't find `dbt_project.yml` or the profile | Project not mounted, or profile only in `~/.dbt` | Mount `../zomato:/opt/airflow/dbt/zomato` and pass `--profiles-dir` |
| `dbt docs serve` port in use | 8080 is taken by Airflow | `dbt docs serve --port 8081` |
| Text-to-SQL "invalid identifier" | Prompt schema out of sync with mart columns | Update the `SCHEMA` string in `text_to_sql.py` to match the models |

---

## 16. Project status and roadmap

| Component | Status |
| --- | --- |
| S3 landing zone + IAM storage integration | ✅ Done |
| Snowflake RAW layer (7 tables) | ✅ Done |
| dbt Silver layer (7 views) | ✅ Done |
| dbt Gold layer (4 dims, 2 incremental facts, 3 marts) | ✅ Done |
| dbt tests (16) | ✅ All passing |
| Airflow 3 in Docker: `reload_raw` → `dbt_build_core` | ✅ Successful run |
| LLM review enrichment (`enrich_reviews.py`) | ✅ Working (manual run, capped by `SAMPLE_N`) |
| RAG review chat (Streamlit) | ✅ Working |
| Text-to-SQL with guardrails (Streamlit) | ✅ Working |
| `enrich_reviews` + `dbt_build_ai` tasks in the DAG | 🔜 Next |
| `mart_review_insights` (tag `ai`): sentiment × topic × city | 🔜 Next |
| Declare `AI.REVIEW_ENRICHED` as a dbt source + tests | 🔜 Next |
| Streamlit KPI dashboard on the Gold marts | 🔜 Planned |
| Cohort and retention mart | 🔜 Planned |
| Streaming version (Kafka + Spark + Iceberg) | 💡 Future project |

---

## 17. What I learned

- **ELT and medallion design:** land raw data tolerantly, enforce quality where it's testable, and keep every layer rebuildable.
- **Analytics engineering with dbt:** sources, `ref()` lineage, materializations, incremental `MERGE`, schema macros, generic tests and docs.
- **Snowflake fundamentals:** storage integrations, stages, file formats, `COPY INTO` load metadata, RBAC and cost controls.
- **Orchestration:** Airflow 3's architecture (api-server, dag-processor, execution API), connections from env vars, isolating dbt in its own venv, and why idempotency makes retries safe.
- **AI data engineering:** structured LLM output as table columns, embeddings and cosine similarity, RAG grounding, schema-grounded text-to-SQL, and guardrails plus cost control for LLM calls.

---

## 18. Acknowledgements

Built by **Rakshith Dheer Reddy** as a hands-on implementation of [Darshil Parmar's Zomato AI Data Engineering project](https://github.com/darshilparmar/zomato-ai-data-engineering-end-to-end-project) ([video](https://www.youtube.com/watch?v=kYwaNMQ3XT8)), which also provides the dataset. This is a learning project and is not affiliated with Zomato.

Documentation: [Amazon S3](https://docs.aws.amazon.com/s3/) · [Snowflake](https://docs.snowflake.com/) · [dbt](https://docs.getdbt.com/) · [Apache Airflow](https://airflow.apache.org/docs/) · [Docker Compose](https://docs.docker.com/compose/) · [OpenAI](https://platform.openai.com/docs) · [Streamlit](https://docs.streamlit.io/)
