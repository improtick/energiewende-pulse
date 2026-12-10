# Energiewende Pulse

**How green is German EV charging?** An end-to-end data platform that joins Germany's real 15-minute
power grid data (SMARD, Bundesnetzagentur) with a stream of EV charging events, and answers when
charging is clean, cheap or neither. GDPR-compliant from the Silver layer up.

![Dashboard](docs/dashboard.png)

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        SMARD[SMARD API<br/>15-min generation, load, price]
        IOT[Python IoT producer<br/>10,000 charging stations]
    end
    subgraph Streaming
        K[Confluent Cloud Kafka<br/>+ Schema Registry]
        DLQ[(Dead-letter topic)]
    end
    subgraph Databricks["Azure Databricks · Unity Catalog · Delta Lake"]
        L[(Landing volume)]
        B[Bronze<br/>append-only, Structured Streaming]
        S[Silver<br/>dedupe, watermarks,<br/>SHA-256 + salt pseudonyms]
        G[Gold · dbt<br/>Kimball star schema]
        D[AI/BI dashboard]
    end
    AF[Airflow · Astro<br/>daily DAG + Cosmos]
    SMARD --> L --> S
    IOT --> K --> B --> S
    K -. invalid events .-> DLQ
    S --> G --> D
    AF -. triggers .-> L & B & G
```

| Layer | What happens |
|---|---|
| **Ingestion** | SMARD fetcher (retries, idempotent daily Parquet files) · Kafka producer with a JSON Schema contract and a dead-letter topic for bad events |
| **Bronze** | Spark Structured Streaming from Kafka into Delta, append-only, raw payload kept for replay |
| **Silver** | Parsed and typed · deduplicated with watermarks · e-mail and VIN replaced by salted SHA-256 pseudonyms (GDPR gate: raw PII never leaves Bronze) |
| **Gold** | dbt star schema: `fct_grid_balance_15min`, `fct_ev_charging_sessions`, `dim_transmission_zones`, incremental merges with enforced contracts |
| **Orchestration** | Airflow 3 (Astro): Databricks jobs, then every dbt model as its own task via Cosmos |
| **Infrastructure** | Terraform: Azure (ADLS Gen2, Databricks workspace, access connector) and Unity Catalog (catalog, schemas, volumes, secrets). State in Azure storage |
| **CI/CD** | GitHub Actions: ruff, pytest incl. PySpark, terraform fmt/validate, sqlfluff, `dbt build` into a CI schema, bundle validate · on merge: bundle deploy + dbt build |

## Data quality

- **dbt tests:** `not_null`, `unique`, `relationships`, `accepted_values`, `accepted_range`, composite keys (dbt_utils), source **freshness**, and a 7-day **volume anomaly** check
- **Contracts:** Gold tables fail to build if a column's name or type drifts
- **Streaming:** schema-validated events, dead-letter topic, exactly-once MERGE into Silver

## Results (6 to 9 Dec 2026)

| Zone | Sessions | Renewable share while charging | CO₂ of charging |
|---|---|---|---|
| TenneT | 1,278 | 54.5 % | 15.0 t |
| 50Hertz | 1,280 | 29.4 % | 27.5 t |
| TransnetBW | 1,283 | 27.8 % | 27.6 t |
| Amprion | 1,230 | 16.0 % | 27.2 t |

5,071 sessions, 212 MWh, 32 % renewable on average. The same energy causes **almost 2× the CO₂** in
Amprion's or TransnetBW's zone compared with TenneT's, where North Sea wind dominates. The simulated
drivers don't react to the grid, so the charging-weighted share is close to the plain average. Smart
charging that shifts load into green hours would show up directly in this metric.

## Tech stack

Python 3.12 · uv · Kafka (Confluent Cloud) · Schema Registry · PySpark 4 · Databricks (serverless, Unity Catalog,
Asset Bundles) · Delta Lake · dbt-databricks · sqlfluff · Airflow 3 (Astro) + Cosmos · Terraform · Azure · GitHub Actions

## Repository

```
ingestion/        SMARD fetcher, EV event producer, schemas
spark_jobs/       Bronze and Silver jobs (packaged as a wheel)
dbt_project/      staging -> intermediate -> marts, tests, analyses
airflow/          Astro project with the daily DAG
terraform/        azure/ and databricks/ stacks
resources/        Databricks jobs and dashboard (Asset Bundle)
tests/            pytest, incl. PySpark tests
```

## Run it

```bash
make check             # lint + unit tests
make deploy            # build the wheel, deploy jobs and dashboard to Databricks
make airflow-up        # Airflow UI on http://localhost:8080
make dbt-build         # Gold layer
```

Setup needs an Azure subscription, a Confluent Cloud cluster and a `.env` (see `.env.example`).

## Notes

- EV charging events are **simulated**; grid data is real (SMARD, CC BY 4.0, Bundesnetzagentur | SMARD.de).
- Everything runs on serverless compute; a daily run costs a few cents.
