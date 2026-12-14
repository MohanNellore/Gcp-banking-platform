# GCP Banking Data Platform

An end-to-end data engineering project on Google Cloud with batch and streaming pipelines for banking data (customers, accounts and transactions), organised into Bronze, Silver and Gold layers in BigQuery.

The data is sample data created for learning. It does not belong to real customers.

## Architecture

```mermaid
flowchart LR
    SQL[(Cloud SQL<br/>MySQL)] -->|Dataflow<br/>incremental load| GCS[(Cloud Storage<br/>Parquet)]
    GCS -->|Dataproc<br/>PySpark| BRONZE[(BigQuery<br/>Bronze)]
    GEN[Python producer] --> PS[Pub/Sub]
    PS -->|Dataflow<br/>streaming| BRONZE
    PS -.->|invalid messages| DLQ[Dead-letter topic]
    BRONZE -->|BigQuery SQL| SILVER[(Silver)]
    SILVER -->|BigQuery SQL| GOLD[(Gold)]
```

Cloud Composer (Airflow) orchestrates the pipelines, and Cloud Build deploys the DAGs, scripts and SQL to the Composer bucket.

## Tech stack

Python, SQL, Apache Beam (Dataflow), PySpark (Dataproc), Apache Airflow (Cloud Composer), BigQuery, Cloud SQL for MySQL, Cloud Storage, Pub/Sub, Cloud Build

## How it works

### Batch pipeline

1. **Cloud SQL to Cloud Storage** (`cloudsql_cdc_pipeline.py`): a Beam pipeline reads the rows changed since the last successful run, using the `updated_at` watermark stored in `banking_metadata.cdc_config`, and writes them as Parquet files.
2. **Cloud Storage to Bronze** (`bronze_gcs_to_bq.py`): a PySpark job reads the tables listed in `banking_metadata.table_ingestion_config`, applies an explicit schema, keeps the latest record per primary key, appends to BigQuery and logs each table's status in `ingestion_audit_log`.

### Streaming pipeline

`streaming_transactions_pipeline.py` reads transaction events from Pub/Sub, checks for required fields, sends invalid messages to a dead-letter topic, removes duplicate `event_id`s within 60-second windows and appends to `bronze_streaming_transactions`.

### Silver and Gold layers

| Layer | Table | Content |
| --- | --- | --- |
| Silver | `dim_customer`, `dim_account` | Dimension tables with effective dates and a current-record flag |
| Silver | `fact_transactions` | Batch and streaming transactions merged; the batch record wins on duplicates |
| Gold | `customer_360` | Accounts, balance and last transaction per customer |
| Gold | `daily_account_balance` | Balance snapshot per account |
| Gold | `daily_transaction_summary` | Transaction count and amount by date and channel |
| Gold | `fraud_indicators` | Accounts with transactions above 100,000 |

## Airflow DAGs

| DAG | Purpose |
| --- | --- |
| `bq_metadata_driven_table_creation` | Creates BigQuery tables from the DDL files flagged in `table_details` |
| `banking_master_dag` | Runs ingestion, Bronze, Silver and Gold in order |
| `banking_ingestion_dag` | Starts the Cloud SQL to Cloud Storage Dataflow job |
| `banking_bronze_dag` | Starts an existing Dataproc cluster, runs the PySpark job, stops the cluster |
| `banking_bronze_dag_create` | Alternative that creates a temporary cluster and deletes it afterwards |
| `banking_silver_dag`, `banking_gold_dag` | Run the SQL files for each layer |
| `banking_streaming_ingestion_dag` | Starts the streaming Dataflow job |

## Project structure

```
airflow/
  dags/                  Airflow DAGs
  data/dataflow/         Batch and streaming Beam pipelines
  data/dataproc/         PySpark Bronze job
  data/bigquery/         Table DDL, Silver and Gold SQL
  requirements.txt
cloudsql/                MySQL schema and three batches of sample data
pubsub/                  Transaction event producer
config/                  Dev and prod dataset settings (not yet read by the code)
cloudbuild.yaml          Deployment to Cloud Composer
```

## Setup

### 1. Change the settings

Project ID, region, bucket names and database details are set at the top of the scripts and DAGs, in the metadata SQL files and in `cloudbuild.yaml`. Replace them with your own values. Do not commit real passwords.

### 2. Create the Google Cloud resources

| Resource | Name used in the code |
| --- | --- |
| Cloud SQL (MySQL) instance | `banking-instance` |
| Database and user | `Banking_Database`, `bank_user` |
| Buckets | `banking_project_bkt`, `banking_temp_bkt` |
| Pub/Sub topic and subscription | `banking-topic`, `banking_sub` |
| Dead-letter topic | `banking_deadletter` |
| Dataproc cluster (`us-central1`) | `demo-cluster` |

### 3. Load the source data

Run `cloudsql/ddl.sql`, then `cloudsql/1st_batch_data.sql`, in the Cloud SQL database. Use the 2nd and 3rd batch files later to test incremental loads.

### 4. Deploy

```bash
gcloud builds submit --config cloudbuild.yaml .
```

This creates the Composer environment if it does not exist, then syncs the DAGs and data files to its bucket. Add the Airflow Variable `banking_region` with the value `us-central1`.

### 5. Create the BigQuery tables

In BigQuery, run `dataset_create.sql`, `table_details.sql` and `bronze_streaming_transactions.sql` from `airflow/data/bigquery/table_ddl/`. Then flag the remaining tables for creation:

```sql
UPDATE `banking_metadata.table_details`
SET create_table = TRUE
WHERE `table` NOT IN ('table_details', 'dataset_create');
```

Trigger the `bq_metadata_driven_table_creation` DAG once.

### 6. Run the pipelines

Unpause the DAGs and trigger `banking_master_dag` for the batch flow.

For streaming, trigger `banking_streaming_ingestion_dag`, then start the producer:

```bash
pip install google-cloud-pubsub
python pubsub/banking_transaction_producer.py
```

Stop the producer with `Ctrl+C`.

## Cost note

Composer, Dataproc, Cloud SQL and a streaming Dataflow job are billed while they run. Stop or delete them after testing.

## Author

**Nellore Mohan** ([GitHub](https://github.com/MohanNellore), [LinkedIn](https://linkedin.com/in/mohannellore))
