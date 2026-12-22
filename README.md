# Zomato Food Delivery — End-to-End Data Engineering & AI Analytics

**AWS S3 · Snowflake · dbt Core · Apache Airflow · Docker · SQL · Python**

An end-to-end analytics engineering project that models a food delivery business using a Zomato-style dataset. The pipeline ingests transactional and reference data into cloud storage, loads it into Snowflake, transforms it into analytics-ready datasets with dbt, and orchestrates the workflow with Apache Airflow.

The next phase extends the warehouse with AI-assisted review analysis, retrieval-augmented generation (RAG), and natural-language SQL querying.

> **Project status:** Core data engineering implementation is near completion. The AI integration is in progress. Full end-to-end Airflow and data quality validation remain release checkpoints.

## Table of contents

- [Project objectives](#project-objectives)
- [Architecture](#architecture)
- [Technology stack](#technology-stack)
- [Dataset and data model](#dataset-and-data-model)
- [Repository structure](#repository-structure)
- [Getting started](#getting-started)
- [Data ingestion](#data-ingestion)
- [Transformations with dbt](#transformations-with-dbt)
- [Orchestration with Airflow](#orchestration-with-airflow)
- [Analytics and example queries](#analytics-and-example-queries)
- [AI enhancement roadmap](#ai-enhancement-roadmap)
- [Testing and validation](#testing-and-validation)
- [Troubleshooting](#troubleshooting)
- [Security and cost management](#security-and-cost-management)
- [Project progress](#project-progress)
- [Learning outcomes and acknowledgements](#learning-outcomes-and-acknowledgements)

## Project objectives

A food delivery platform generates data about customers, restaurants, menus, transactions, deliveries and customer feedback. These datasets are useful individually, but combining them into trustworthy analytical models makes it possible to measure business performance consistently.

This project demonstrates how to:

- Ingest structured CSV files from an object store into a cloud data warehouse.
- Establish secure AWS-to-Snowflake access using an IAM role and storage integration.
- Implement a layered data architecture that separates source data, cleaned data and business-facing models.
- Build a dimensional model with facts, dimensions and analytical marts.
- Manage SQL transformations, their dependencies and data quality checks as version-controlled code.
- Automate ingestion and transformation with a repeatable, containerized workflow.
- Prepare an analytical foundation for business intelligence and future AI applications.

### Business questions

| Business area | Example questions |
| --- | --- |
| Sales | Which cities and dates generate the most revenue? What is the average order value? |
| Restaurants | Which restaurants have the highest order volume or sales? |
| Customers | How do customer segments differ in ordering behavior? |
| Operations | How do delivery times and cancellation rates vary across locations? |
| Reviews | What topics and customer concerns appear most frequently? (AI phase) |

## Architecture

```mermaid
flowchart TD
    A["Food delivery CSV files"] --> B["Amazon S3: raw files"]
    B --> C["Snowflake external stage and COPY INTO"]
    C --> D["Bronze: ZOMATO.RAW"]
    D --> E["Silver: ZOMATO.STAGING"]
    E --> F["Gold: ZOMATO.MARTS"]
    F --> G["SQL analytics / BI-ready datasets"]
    H["Apache Airflow in Docker"] -.-> C
    H -.-> E
    H -.-> F
    D -.-> I["Planned: AI review enrichment"]
    I -.-> J["Planned: ZOMATO.AI"]
    J -.-> K["Planned: RAG and review insights"]
    F -.-> L["Planned: natural-language SQL"]
```

Snowflake is the storage and execution engine for warehouse transformations. dbt compiles and submits the SQL, manages model dependencies and tests the resulting data. Airflow schedules the tasks and coordinates their execution; it does not replace either Snowflake or dbt.

### Medallion architecture

| Layer | Snowflake schema | Responsibility | Model type |
| --- | --- | --- | --- |
| Bronze | `RAW` | Preserve ingested data close to its original format | Raw tables |
| Silver | `STAGING` | Normalize types, text, dates, nulls and source-specific inconsistencies | dbt views |
| Gold | `MARTS` | Apply business rules, combine entities and produce useful analytical datasets | Tables, incremental models and marts |
| AI extension | `AI` | Store derived review attributes and support AI applications | Planned |

This is an ELT pipeline: extract and load data first, then transform it inside Snowflake.

## Technology stack

| Technology | Purpose |
| --- | --- |
| Amazon S3 | Landing zone for incoming CSV files |
| AWS IAM | Controlled access to S3 using role-based permissions |
| Snowflake | Cloud data warehouse, SQL execution and schema management |
| dbt Core | SQL-based analytics engineering, testing and lineage |
| dbt-snowflake | Adapter connecting dbt to Snowflake |
| Apache Airflow | Task dependencies, scheduling, retries and monitoring |
| Docker / Docker Compose | Reproducible local Airflow runtime |
| Python | Development tooling and planned AI processing |
| Git / GitHub | Source control and project documentation |
| OpenAI / Streamlit | Planned AI enrichment and interactive applications |

The local dbt development environment uses Python 3.11. The Airflow containers maintain their own runtime and a separate dbt environment.

## Dataset and data model

The project uses seven related food-delivery datasets provided with the learning tutorial. Use the linked source in the acknowledgements to obtain the files and review their usage conditions. The dataset is for learning; this repository is not an official Zomato service or production system.

| Dataset | Grain / purpose | Key fields |
| --- | --- | --- |
| Restaurants | One row per restaurant | Restaurant ID, location, cuisine |
| Users | One row per customer | User ID and customer attributes |
| Food | One row per food item | Food ID, item name, category |
| Menu | One restaurant–food offering | Menu ID, restaurant ID, food ID, price |
| Orders | One row per order | Order ID, user ID, restaurant ID, amount, date, status |
| Order items | One row per order line | Order item ID, order ID, food ID, quantity, line amount |
| Reviews | One row per review | Review ID, order ID, customer, restaurant, rating, text |

```mermaid
erDiagram
    USERS ||--o{ ORDERS : places
    RESTAURANTS ||--o{ ORDERS : fulfills
    RESTAURANTS ||--o{ MENU : offers
    FOOD ||--o{ MENU : listed_in
    ORDERS ||--o{ ORDER_ITEMS : contains
    FOOD ||--o{ ORDER_ITEMS : referenced_by
    USERS ||--o{ REVIEWS : writes
    RESTAURANTS ||--o{ REVIEWS : receives
    ORDERS ||--o| REVIEWS : may_have
```

The diagram represents intended logical relationships. Validate the actual source keys and cardinalities before assuming referential integrity.

Store the files in S3 using one prefix per table. Keep the table-level prefixes consistent with the Snowflake loading scripts:

```text
s3://<your-bucket>/raw/
  restaurants/
  users/
  food/
  menu/
  orders/
  order_items/
  reviews/
```

For example, the downloaded restaurant CSV may be named `restaurant.csv`; place it in the `restaurants/` prefix expected by the load script. Do not commit raw personal information, plaintext password fields, or large CSV datasets into a public repository.

## Repository structure

The following is the intended project layout. Local filenames and optional AI files may differ while implementation is being finalized.

```text
Zomato-pipeline/
├── README.md
├── .gitignore
├── aws/
│   └── iam/                    # S3 access and role trust policy examples
├── snowflake/
│   ├── 01_setup.sql            # Warehouse, database, schemas, roles
│   ├── 02_storage_integration.sql
│   ├── 03_stage_and_formats.sql
│   ├── 04_raw_tables.sql
│   └── 05_copy_into.sql
├── zomato/                    # dbt project
│   ├── dbt_project.yml
│   ├── models/
│   │   ├── staging/
│   │   └── marts/
│   ├── macros/
│   ├── tests/
│   └── snapshots/              # Optional history tracking
├── airflow/
│   ├── Dockerfile
│   ├── docker-compose.yaml
│   ├── example.env
│   └── dags/
│       └── zomato_batch.py
├── ai/                         # Planned AI phase
└── .venv/                      # Local only; never commit
```

## Getting started

### Prerequisites

- Python 3.11, Git and a terminal
- Docker Desktop (or a compatible Docker Engine with Compose)
- An AWS account with permissions to create or manage the learning bucket and IAM role
- A Snowflake account with permission to configure a warehouse, storage integration and project roles
- The tutorial dataset and project scripts

Clone your own repository or open the local project directory. For the existing local setup:

```bash
cd ~/Github/Zomato-pipeline
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install "dbt-core==1.12.8" "dbt-snowflake==1.12.6"
python --version
./.venv/bin/dbt --version
```

These are the dbt versions observed in the local project execution logs. If a separate dependency lockfile exists, use that instead.

If the dbt project already exists, do not run `dbt init` again. The command creates a starter scaffold, not the project's custom transformation models.

## Data ingestion

### 1. Configure AWS S3

1. Create a private S3 bucket in an appropriate region.
2. Upload the seven CSV datasets using the prefixes above.
3. Create an IAM permission policy allowing the integration role to list the required bucket/prefix and read its objects.
4. Create an IAM role with a placeholder trust relationship for initial integration setup.
5. Keep S3 Block Public Access enabled.

Use the actual bucket name consistently. S3 bucket-level permissions such as `s3:ListBucket` apply to the bucket ARN; `s3:GetObject` applies to object ARNs.

### 2. Configure Snowflake

Run the SQL setup scripts in order from Snowsight, reviewing account-specific placeholders first.

| Script | Purpose |
| --- | --- |
| `01_setup.sql` | Prepare warehouse, database, schemas and dbt role |
| `02_storage_integration.sql` | Configure trusted access to the AWS IAM role |
| `03_stage_and_formats.sql` | Define external S3 stage and CSV parser settings |
| `04_raw_tables.sql` | Create the seven target raw tables |
| `05_copy_into.sql` | Load CSV objects into their corresponding raw tables |

Expected project objects are database `ZOMATO`, warehouse `ZOMATO_WH`, project role `DBT_ROLE`, and the schemas `RAW`, `STAGING`, `MARTS`, with `AI` and `SNAPSHOTS` reserved where needed.

After creating the storage integration, inspect its generated IAM identity and external ID:

```sql
DESC INTEGRATION ZOMATO_S3_INT;
```

Update the AWS role's trust policy with the returned identity and external ID. Verify that the allowed storage URL matches the real bucket and raw prefix exactly.

Avoid recreating an already-working integration unnecessarily: that can invalidate its existing trust configuration.

### 3. Validate files and load results

```sql
LIST @ZOMATO.RAW.ZOMATO_RAW_STAGE;

SHOW TABLES IN SCHEMA ZOMATO.RAW;

SELECT COUNT(*) AS order_count
FROM ZOMATO.RAW.ORDERS;

SELECT COUNT(*) AS restaurant_count
FROM ZOMATO.RAW.RESTAURANTS;
```

Review the COPY results for rejected records and unexpected row counts. Confirm that all seven source tables are loaded before building the analytical models.

For repeated ingestion, define whether the source is a full snapshot or an append-only feed. Use a consistent strategy that prevents duplicate loading when the same files are processed again.

## Transformations with dbt

### 1. Configure the Snowflake connection

For local development, create or update `~/.dbt/profiles.yml`. The top-level profile name must match the `profile` field in `zomato/dbt_project.yml`.

Example using environment variables and a password-based connection, if permitted by the Snowflake account:

```yaml
zomato:
  target: dev
  outputs:
    dev:
      type: snowflake
      account: "{{ env_var('SNOWFLAKE_ACCOUNT') }}"
      user: "{{ env_var('SNOWFLAKE_USER') }}"
      password: "{{ env_var('SNOWFLAKE_PASSWORD') }}"
      role: DBT_ROLE
      database: ZOMATO
      warehouse: ZOMATO_WH
      schema: STAGING
      threads: 8
```

Provide the environment variables securely in the shell or through an approved secret manager. Use the appropriate authentication method for the account; scheduled automation should use a supported non-interactive identity, such as key-pair or workload identity authentication where available.

Use an actual warehouse that exists and is granted to the dbt role. The profile's default schema and any custom schema-name macro determine the final model location.

### 2. Build the staging layer

Staging models read raw source tables using dbt's `source()` function. Their responsibility is to create a predictable representation of each input without mixing unrelated business calculations into the source-cleaning workflow.

The staging layer contains:

- `stg_restaurants`
- `stg_users`
- `stg_food`
- `stg_menu`
- `stg_orders`
- `stg_order_items`
- `stg_reviews`

Typical transformations include trimming text, converting numeric fields, standardizing order statuses and preparing dates. For instance, an illustrative orders model could use:

```sql
select
    order_id,
    cast(order_date as date) as order_date,
    restaurant_city,
    sales_amount,
    upper(trim(order_status)) as order_status
from {{ source('raw', 'orders') }}
```

Model SQL should match the actual columns and data types defined in the raw tables.

### 3. Build the Gold layer

Gold models consume cleaned data through `ref()`. This allows dbt to resolve database object names and infer dependencies automatically.

| Model group | Example models | Responsibility |
| --- | --- | --- |
| Dimensions | `dim_customer`, `dim_date`, `dim_food`, `dim_restaurants` | Descriptive attributes for reporting |
| Facts | `fct_orders`, `fact_order_items` | Order- and order-line-level measures |
| Business marts | Daily city revenue, delivery SLA, restaurant performance | Aggregations and business KPIs |

The two transaction facts have distinct grains. Avoid joining them in ways that count an order-level amount multiple times. Where incremental materialization is used, choose a reliable unique key and incremental filter or merge strategy, and handle updates and late-arriving rows explicitly.

### 4. Execute the dbt workflow

Run from the root of the local project:

```bash
cd zomato
../.venv/bin/dbt debug
../.venv/bin/dbt ls
../.venv/bin/dbt run --select staging
../.venv/bin/dbt run --select +marts --exclude tag:ai
../.venv/bin/dbt build --exclude tag:ai
```

The leading `+` selects upstream dependencies too. The full build executes models and data tests in dependency order. Excluding the AI tag allows the core analytics workflow to run independently, provided AI-only models are tagged accordingly.

### 5. Generate documentation and lineage

```bash
../.venv/bin/dbt docs generate
../.venv/bin/dbt docs serve --port 8081
```

Open [http://localhost:8081](http://localhost:8081) on the development machine. The documentation provides a browsable catalog of sources, models, SQL, metadata and dependency lineage. Stop the local server with Ctrl+C.

## Orchestration with Airflow

Airflow coordinates tasks once the standalone dbt workflow has been validated. The DAG `zomato_batch` is intended to run ingestion, core transformations and (when enabled) AI processing in sequence.

```mermaid
flowchart LR
    A["reload_raw"] --> B["dbt_build_core"]
    B -.-> C["enrich_reviews · planned"]
    C -.-> D["dbt_build_ai · planned"]
```

### Start the local Airflow environment

From the repository root:

```bash
cd airflow
# Create .env from example.env if it is not already configured.
docker compose up -d --build
docker compose ps
```

Configure the environment variables expected by the Compose file, including the Snowflake credentials and connection settings. Do not commit the real `.env` file.

Open the Airflow web UI on the port published by Docker Compose (commonly 8080). Follow the Compose project's initialization and authentication instructions.

### Container access to the dbt project

The local dbt files need to be mounted into the container executing the task. For a Compose file inside `airflow/`, a suitable volume mapping is:

```yaml
volumes:
  - ../zomato:/opt/airflow/dbt/zomato
```

Include the mapping in the relevant shared Airflow service configuration, preserving the existing mounts. When using separate workers, ensure the task-executing worker has access too.

The core dbt task runs a command equivalent to:

```bash
/opt/airflow/dbt_venv/bin/dbt build --exclude tag:ai \
  --project-dir /opt/airflow/dbt/zomato \
  --profiles-dir /opt/airflow/dbt/zomato
```

A container-readable `profiles.yml` with environment-variable-based configuration must be available at the specified profiles directory. The local home-directory profile is not automatically visible inside Docker.

Verify both files before triggering the DAG. Replace the service name below with the actual task-executing service reported by `docker compose ps`:

```bash
docker compose exec airflow-scheduler \
  ls -la /opt/airflow/dbt/zomato

docker compose exec airflow-scheduler \
  /opt/airflow/dbt_venv/bin/dbt debug \
  --project-dir /opt/airflow/dbt/zomato \
  --profiles-dir /opt/airflow/dbt/zomato
```

Unpause the DAG, trigger a manual run and inspect task logs in the Airflow UI. Until the AI phase is ready, run the core-only workflow or keep AI-dependent tasks disabled in accordance with the DAG configuration.

## Analytics and example queries

After the Gold models have been built, their outputs can be used by analysts or connected to reporting tools such as Power BI. A dashboard is an optional extension, not a delivered feature claimed by this README.

Example analytical query using known source columns (adjust for model-specific renamed fields):

```sql
SELECT
    restaurant_city,
    COUNT(*) AS delivered_orders,
    SUM(sales_amount) AS delivered_sales,
    AVG(sales_amount) AS average_order_value
FROM ZOMATO.STAGING.STG_ORDERS
WHERE UPPER(order_status) = 'DELIVERED'
GROUP BY restaurant_city
ORDER BY delivered_sales DESC;
```

Define each business KPI carefully. For example, delivered sales is not necessarily net platform revenue, and an average order value must use the same filtered order population as its sales numerator.

## AI enhancement roadmap

The AI layer is the next development phase rather than a completed deliverable.

| Planned capability | Description |
| --- | --- |
| Review enrichment | Classify review sentiment and extract useful feedback topics into structured Snowflake records |
| RAG assistant | Retrieve relevant review passages, then answer questions with supporting context |
| Natural-language SQL | Translate analytical questions into validated read-only SQL against approved marts |
| Application interface | Expose the AI capabilities through a lightweight interface such as Streamlit |
| Airflow integration | Add enrichment and AI-dependent model execution to the orchestrated workflow |

Before enabling these components, validate the core data pipeline, use privacy-safe text inputs, store API credentials securely, and set limits on batch size, token usage and query execution. Treat all generated SQL and AI output as untrusted until validated. The AI query identity should be separately restricted to read-only access to approved analytical datasets.

## Testing and validation

Data quality is part of the pipeline, not just a final manual review.

- **Source checks:** compare loaded records with expected inputs; investigate rejected CSV rows.
- **Uniqueness:** detect duplicate IDs at the declared model grain.
- **Completeness:** require key identifiers to be non-null.
- **Relationships:** verify foreign keys against related models when appropriate.
- **Accepted values:** enforce a known set of order or delivery statuses after standardization.
- **Reconciliation:** compare analytical totals with the relevant source/fact population.
- **Operational checks:** rerun the pipeline with the same inputs and confirm that the intended ingestion and incremental logic do not duplicate records.

Example generic dbt test definition (place within the appropriate model properties YAML):

```yaml
version: 2
models:
  - name: fct_orders
    columns:
      - name: order_id
        data_tests:
          - not_null
          - unique
```

Run the tests and inspect failures:

```bash
../.venv/bin/dbt test --exclude tag:ai
```

Record actual row counts, test results and Airflow run status after validation rather than assuming success based on code execution alone.

## Troubleshooting

| Symptom | Likely issue | Resolution |
| --- | --- | --- |
| dbt crashes with a `mashumaro` serialization error from Python 3.15 | Incompatible global Python environment | Use the project Python 3.11 virtual environment and its dbt executable |
| `which dbt` points outside `.venv` | Shell command resolution | Use `../.venv/bin/dbt` from the dbt project folder; check aliases and PATH |
| S3 stage location is not allowed | Integration URL differs from the stage path | Correct the allowed prefix and remove unintended whitespace |
| S3 `AccessDenied` on ListBucket | IAM permission policy missing or incorrect | Check bucket-level and object-level ARNs and the integration role |
| No active warehouse selected | Missing warehouse in dbt connection or insufficient permission | Verify `warehouse` in the profile and grant its usage to the dbt role |
| Generic-test arguments are deprecated | Older YAML test format | Nest test arguments inside `arguments:` |
| Docs server reports address already in use | Another app is listening on the port | Serve dbt docs on an alternate port, e.g. 8081 |
| Airflow cannot find `dbt_project.yml` | Incorrect container path or bind mount | Verify the mount and project path inside the task-executing container |
| Airflow cannot find a profile | Local profile is outside the container | Supply a container-readable environment-based profile |
| Downstream dbt models are skipped | An upstream dependency failed | Fix the first failure, then rerun the relevant models |

## Security and cost management

- Use least-privilege AWS IAM and Snowflake roles; do not use administrative credentials for ongoing tasks.
- Keep secrets out of source control, SQL scripts, screenshots and Airflow logs.
- Keep customer information private, remove unnecessary sensitive fields, and use only authorized datasets.
- Use small Snowflake warehouses for learning, with auto-suspend and auto-resume enabled as appropriate.
- Monitor cloud storage, compute credits and planned AI API expenses.
- Stop local containers when they are not needed: `docker compose stop`.
- Never use `docker compose down -v` unless you intentionally want to delete associated persistent Compose volumes.

Suggested `.gitignore` entries:

```gitignore
.venv/
.env
.env.*
!.env.example
!example.env
profiles.local.yml
*.pem
*.p8
*.key
target/
logs/
dbt_packages/
__pycache__/
data/
.DS_Store
```

A shared `profiles.yml` is suitable for the repository only when it contains no credentials (for example, environment variable references).

## Project progress

| Component | Status |
| --- | --- |
| S3 and Snowflake integration | Implemented; validate current load results |
| Python 3.11 and dbt environment | Verified |
| Seven staging views | Verified — all seven built successfully |
| Dimension, fact and business mart models | Implemented; final successful build and reconciliation to be recorded |
| dbt documentation and tests | Configured or in progress; final validation to be recorded |
| Airflow DAG and Docker environment | Implemented; full core DAG run requires final confirmation |
| AI review enrichment | Pending |
| RAG application | Pending |
| Natural-language SQL | Pending |

### Release checklist

- [ ] Record row counts for all seven raw tables.
- [ ] Confirm complete Silver and Gold builds.
- [ ] Validate model tests and reconcile business totals.
- [ ] Confirm a successful core DAG run and a repeat run.
- [ ] Add sanitized screenshots of Snowflake, dbt lineage and Airflow to the repository.
- [ ] Complete AI features and document their authentication, cost and validation controls.

## Learning outcomes and acknowledgements

This project brings together cloud object storage, warehouse access management, SQL transformations, dimensional modeling, data quality, containerization and workflow orchestration. It provides hands-on practice with each component of an ELT system and prepares the data layer for AI-enabled analytics.

**Author:** Rakshith Dheer Reddy

This is a hands-on learning implementation inspired by Darshil Parmar's tutorial, with the original project and dataset credited below. It is not affiliated with Zomato.

- [Original video — Zomato AI Data Analytics](https://www.youtube.com/watch?v=kYwaNMQ3XT8)
- [Original tutorial repository and project resources](https://github.com/darshilparmar/zomato-ai-data-engineering-end-to-end-project)
- [Amazon S3 documentation](https://docs.aws.amazon.com/s3/)
- [Snowflake documentation](https://docs.snowflake.com/)
- [dbt Developer Hub](https://docs.getdbt.com/)
- [Apache Airflow documentation](https://airflow.apache.org/docs/)
- [Docker Compose documentation](https://docs.docker.com/compose/)

Review the source repository and dataset terms before redistribution. No new license is asserted for third-party code or data.
