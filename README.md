# Olist E-commerce Analytics & Delivery Risk Prediction

**Which orders should a logistics team review first if it can check only 10% of purchases?** On a later test period, the highest-scoring 1,448 orders contained **19.35% of late deliveries**. Their late rate was **8.29%**, compared with **4.28%** across the test period, a **1.93× lift**.

The project connects marketplace sales analysis, delivery risk ranking and a PostgreSQL reporting warehouse. The ranking offers a way to prioritize a limited review queue. Most flagged orders still arrived on time, so a low-cost review is a more defensible first experiment than automatic compensation.

[Power BI dashboards](#power-bi-dashboards) · [Analysis and saved results](notebooks/Olist.ipynb) · [CSV loader](load_data.py) · [Airflow DAG](dags/olist_pipeline.py) · [SQL checks](sql/02_data_validation.sql)

## Architecture and scope

```mermaid
flowchart LR
    R[9 Olist CSV files] --> N[Colab notebook]
    N --> E[Sales and delivery analysis]
    N --> M[Feature engineering and model evaluation]
    M --> T[Test scores]
    N --> X[Manual dashboard export]
    T --> X
    X --> P[3 processed CSV files]
    R --> V
    P --> V
    subgraph A[Airflow · manual trigger]
        V[Check file counts] --> L[Run load_data.py]
        L --> Q[Check analytics row counts]
    end
    L -->|COPY and typed inserts| W[(PostgreSQL 16)]
    W --> Q
    W -->|analytics schema| B[Power BI Desktop]
    P -->|CSV version| B
```

The notebook handles analysis, training, scoring and CSV export interactively. The Airflow DAG orchestrates ingestion and validation of existing files. Power BI refresh is a separate step.

### Airflow pipeline

![Manual Airflow run with all three tasks successful: validate_source, load_data and validate_database](docs/images/airflow-pipeline.svg)

This diagram uses task states and timestamps from a recorded manual run of [olist_pipeline](dags/olist_pipeline.py). The loader can skip complete tables, so the elapsed time includes checks and does not measure a full reload. The final task checks row counts. The [additional SQL checks](sql/02_data_validation.sql) run separately.

## Dataset and integration

The [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) contains nine CSVs covering orders, customers, items, payments, reviews, products, sellers, geolocation and category translations. The repository excludes the source data and generated exports.

**Attribution and reuse.** Olist and its contributors publish the dataset on Kaggle under [Creative Commons Attribution–NonCommercial–ShareAlike 4.0 International](https://creativecommons.org/licenses/by-nc-sa/4.0/). For this noncommercial portfolio, I cleaned and joined the records, aggregated sales and shipping data, derived delay labels and generated historical risk scores. The resulting data adaptations, including the tables, charts and Power BI screenshots shared here, are distributed under the same license. Some screenshots show anonymized order and seller IDs. When sharing or adapting these materials, credit Olist and the contributors, link to the source and license, identify changes, keep use noncommercial and license adaptations under the same terms. This independent analysis has no affiliation with or endorsement from Olist.

The order is the unit of prediction. An order can have several items and several payments. Joining those tables directly would multiply rows and inflate totals. The notebook aggregates each separately before joining them to orders, preserving **99,441 orders with zero duplicate order IDs**.

- Parse order timestamps, mark missing categories as `Unknown` and treat nonpositive product weights as missing.
- Remove duplicate geolocation rows, take median coordinates per ZIP prefix and estimate seller-to-customer distance with the Haversine formula.
- Keep all order statuses for reporting. For modeling, require delivered status and both actual and estimated delivery dates. A delivery is late when its calendar date falls after the promised date.

### Exploratory analysis

The notebook plots monthly item sales, ranks states, categories and sellers by sales, and compares shipping distance across delivery outcomes. Of **96,470** eligible deliveries, **6,534 (6.77%)** were late. This imbalance makes average precision (AP) and the share of late orders found within a fixed review budget useful selection criteria.

## Modeling and evaluation

The first 15 features cover basket value, freight, item and seller counts, product dimensions, distance, purchase timing and promised delivery time. The 26-feature version adds seller history, state and category information, same-state share, weight and freight ratios. A backward as-of join restricts seller history to deliveries completed strictly before purchase. The notebook recorded zero future-history matches.

The final split uses purchase-time boundaries at the 70th and 85th percentiles. Training and validation also require the promised delivery day to have ended before the next boundary. This excludes some boundary orders, leaving **62,580 training**, **9,466 validation** and **14,471 test** orders. Numeric preprocessing uses median imputation and scaling. The logistic model uses one-hot encoding for categorical inputs.

### Validation comparison

| Model | Average precision | ROC-AUC |
| --- | ---: | ---: |
| Logistic regression, 26 features | 0.132947 | 0.712073 |
| Logistic regression, 15 features | 0.121172 | 0.698535 |
| Random forest | 0.106873 | 0.662997 |
| CatBoost | 0.103951 | 0.653228 |
| LightGBM | 0.095381 | 0.603020 |
| Most-frequent baseline | 0.060110 | 0.500000 |

The final search tested logistic regression with `C` in {0.001, 0.01, 0.1, 1, 10} and either balanced or unweighted classes. Validation AP selected **C = 10, unweighted**. In a separate comparison with those same settings, AP rose from 0.124524 to 0.132947 with the additional features, a **6.76% relative improvement**. The initial 15-feature benchmark above used different settings.

### Held-out test results

| Decision or metric | Result |
| --- | --- |
| Ranking across all test orders | AP 0.069389 · ROC-AUC 0.635195 |
| Late orders | 620 out of 14,471 |
| Validation F1 threshold | 0.183613 |
| Test performance at that threshold | Precision 0.07 · recall 0.30 · F1 0.11 · alert rate 18.20% |
| Highest-risk 10% | Precision 8.29% · recall 19.35% · lift 1.93× |

The threshold maximizes validation F1. The top-decile policy instead fixes review capacity. The exported `predicted_late` uses the threshold. Rank by `risk_score` to reproduce the capacity-based analysis.

Validation permutation importance ranked promised delivery time, same-state share and average distance highest. In São Paulo, the threshold detected only 62 of 389 late test orders. A regional review of delivery promises and missed alerts would be a sensible next step. These associations do not establish the effect of an intervention.

All model figures come from saved notebook outputs, particularly sections 14–19. The exploratory feature sets in section 20 were not used for the reported test scores.

## PostgreSQL warehouse and Power BI

The `raw` schema mirrors the nine input files. The `analytics` schema holds three reporting tables. The counts below describe the local warehouse snapshot and the DAG's expected export sizes.

| Table | Grain | Rows |
| --- | --- | ---: |
| `dashboard_orders` | One per order, all statuses | 99,441 |
| `dashboard_items` | One per delivered order and item number | 110,197 |
| `dashboard_risk` | One per held-out test order | 14,471 |

The loader streams CSVs into temporary text tables using PostgreSQL `COPY`, casts values to target types and commits each table after validation. For incomplete tables it uses `EXCEPT ALL` to preserve legitimate repeated rows. Matching counts skip insertion. This approach assumes a stable snapshot and can miss changed values at the same row count.

## Power BI dashboards

### Sales overview

São Paulo leads sales in the selected period. The monthly trend and category breakdown provide context for that concentration. The sales cards use delivered items, while the warehouse retains orders in every status.

![Power BI sales overview with monthly sales, product categories and customer states](docs/images/sales-overview.png)

### Delivery and seller performance

Alagoas has the highest late delivery rate in the state ranking. São Paulo has the most late orders in the model's test period. The two views answer different questions about the frequency of delays and the workload they create.

![Delivery performance showing late delivery rates by state and seller-level sales and orders](docs/images/delivery-seller-performance.png)

### Delivery risk prediction

The confusion matrix shows the cost of using the validation threshold. Of 2,634 alerts, 187 identified late deliveries and 2,447 were false alarms. The cards round counts to thousands. The matrix shows the exact counts for the historical test set.

![Held-out delivery risk dashboard with alert rate, precision, recall, confusion matrix and flagged orders](docs/images/delivery-risk-prediction.png)

For a new report, connect Power BI Desktop to PostgreSQL at `127.0.0.1:5434`, database `olist`, and select the three analytics tables. Use `dashboard_orders.order_id` as the unique order key. Keep risk measures scoped to evaluated test orders. Both local PBIX files are excluded because they can embed data.

## Run locally

### 1. Prepare the data

Download and extract the nine original CSVs into `data/raw/` using their original names. Place the three dashboard exports in `data/processed/` as `dashboard_orders.csv`, `dashboard_items.csv` and `dashboard_risk.csv`. Both directories are checked even for a selective load.

**If you already have the exports**, skip notebook execution. To inspect the analysis, open the saved notebook on GitHub. To regenerate exports intentionally, open it in Google Colab, put the raw files in `MyDrive/olist/` or adjust the path in your own copy, and run the notebook in order. This trains models. Section 21 downloads the exports. Colab supplies Drive and file-download APIs. Install missing notebook libraries from [requirements.txt](requirements.txt) in that runtime.

### 2. Configure the loader and database

Use Python 3.13, Docker Desktop with Linux containers and Docker Compose v2. Run these PowerShell commands at the repository root.

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
if (!(Test-Path .venv)) { py -3.13 -m venv .venv }
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Set `POSTGRES_PASSWORD` privately in `.env` before the first start. For an existing volume, use its existing password. The host loader defaults to `127.0.0.1:5434`. Compose gives Airflow the internal address `postgres:5432`.

```powershell
docker compose up -d postgres
docker compose exec postgres pg_isready -U postgres -d olist
```

Wait for PostgreSQL to accept connections. The loader creates the schemas as needed. [Schema SQL](sql/01_create_schemas.sql) is also available for manual setup.

### 3. Choose a load method

**Direct CLI**

```powershell
.\.venv\Scripts\python.exe load_data.py
```

To check or fill only the two order-level exports, use `load_data.py --only dashboard_orders dashboard_risk` with the same interpreter.

**Airflow 3.4.0**

```powershell
docker compose up -d airflow
docker compose ps
Invoke-RestMethod http://127.0.0.1:8080/api/v2/monitor/health
```

Once the scheduler is healthy, open [Airflow](http://127.0.0.1:8080), sign in with the local standalone account, enable `olist_pipeline` and trigger it manually. The DAG runs `validate_source → load_data → validate_database` with one active run at a time. It checks file counts, calls the same loader and checks three expected row counts. Review these constants if the snapshot changes.

### 4. Verify the result

```powershell
Get-Content -Raw sql/02_data_validation.sql | docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U postgres -d olist
```

Compare the counts with the warehouse table above. Expect zero exceptions for unmatched orders, duplicate item keys and inconsistent risk records.

## Limitations and next steps

The model is a retrospective experiment. It has not been deployed for live scoring or tested in a prospective intervention. The reported lift measures how concentrated late deliveries were in a historical review queue. It does not estimate how many delays a team could prevent.

- Test AP fell substantially from validation. Evaluate multiple rolling windows, monitor regional recall and check probability calibration before operational use.
- The training population excludes canceled and undelivered orders. Straight-line distance is a proxy for the actual logistics route.
- The original Colab environment was not locked. Future work includes versioned training artifacts, reproducible scoring and data checksums.
- The current deployment uses Airflow standalone for local development. Scheduling, model retraining, scoring orchestration and automated Power BI refresh remain future work.
