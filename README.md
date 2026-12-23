# ClinicalFlow: Healthcare Data Lakehouse on AWS

**Independent project.** ClinicalFlow takes synthetic electronic health record (EHR) data from the Synthea generator and builds a governed lakehouse on AWS. It lands the source CSVs in an encrypted S3 bucket, de-identifies the patients table to the HIPAA Safe Harbor standard, sends malformed source rows to quarantine, and writes a validated Apache Iceberg silver table. EMR Serverless PySpark jobs then run a 30-day readmission analysis on top of it.

All data is synthetic: 64,338 patients over 10 years, spread across 16 CSV files totaling 8.2 GB.

## Architecture

```mermaid
flowchart TD
    src["Synthea synthetic EHR<br/>16 CSVs, 8.2 GB, 64,338 patients"] --> raw["S3 raw/<br/>SSE-KMS encrypted, versioned"]
    raw --> crawler["Glue Crawler<br/>clinicalflow_raw catalog"]
    crawler --> glue["Glue ETL job<br/>resolveChoice, quarantine split,<br/>HIPAA Safe Harbor de-identification"]
    glue -->|"malformed rows + reason + timestamp"| quar["S3 quarantine/patients/<br/>Parquet, append-only audit trail"]
    glue -->|"clean, de-identified rows"| silver["S3 silver/patients/<br/>Iceberg v2 in Glue Catalog"]
    silver --> val["Validation<br/>Great Expectations: 17 checks<br/>Glue Data Quality DQDL: 8 rules"]
    silver --> athena["Athena views<br/>Lake Formation column-level access"]
    raw --> emr["EMR Serverless PySpark<br/>30-day readmissions,<br/>z-score anomaly detection"]
    emr --> agg["S3 gold/<br/>readmission summary and anomalies, Parquet"]
```

Across all layers, a KMS customer-managed key encrypts the data at rest, and CloudTrail logs S3 data events for audit.

## How it works

- **Raw:** 16 Synthea CSVs are uploaded to S3 with default SSE-KMS encryption, public access blocked and versioning on. A Glue Crawler catalogs them in `clinicalflow_raw`.
- **Quarantine:** Three rows in `patients.csv` had two records merged onto one line. The Glue job detects these rows from their overflow columns and appends them to `quarantine/patients/` with a reason and a timestamp. Appending keeps a cumulative audit trail.
- **De-identification:** Clean rows lose 12 direct identifiers (names, maiden name, SSN, passport, driver's license, prefix, suffix, street address and coordinates). The patient ID is replaced with a random UUID, ZIP codes are cut to 3 digits, birthdate becomes a 5-year `birth_year_bucket`, and deathdate is dropped. The result is 15 columns.
- **Silver:** The de-identified patients are written as an Iceberg v2 table (`clinicalflow_silver.patients`) with 64,335 rows. 64,338 source patients minus the 3 quarantined rows gives exactly that.
- **Analytics:** EMR Serverless PySpark jobs flag 30-day readmissions with a window function and aggregate them by demographic group. A second job flags groups whose readmission rate has a z-score beyond 2.0. These outputs are written as Parquet under `gold/`.
- **Serving:** `athena/gold_views.sql` defines two Athena views over silver. One exposes demographics and the other financial columns, with access meant to be controlled by Lake Formation column-level grants.
- **Consent:** A Glue job builds `dim_patient_consent`, an Iceberg table that holds consent and simulated erasure-request flags.

## Tech stack

| Area | Services and tools |
|---|---|
| Storage | Amazon S3, Apache Iceberg v2, Parquet |
| Processing | AWS Glue ETL (PySpark), EMR Serverless (PySpark, Spark SQL) |
| Catalog and query | AWS Glue Data Catalog and Crawler, Amazon Athena |
| Data quality | Great Expectations, AWS Glue Data Quality (DQDL) |
| Security and governance | AWS KMS (customer-managed key), AWS CloudTrail, AWS Lake Formation, IAM |

## Data quality and validation

The silver patients table is checked in two ways:

- **Great Expectations audit (17 checks, 17/17 passed in the committed reports):** 11 checks confirm that PHI columns are absent, plus ZIP has at most 3 characters, `birth_year_bucket` is not null and is divisible by 5, `id` is not null and matches the UUID format, and the row count is above 0. The reports are in `AWS_Hands_On/validation/reports/`.
- **Glue Data Quality DQDL ruleset (8 rules):** row count above 0, `id` and `birth_year_bucket` complete, exactly 15 columns (so a PHI column that comes back is caught), ZIP matches 1 to 3 digits, gender is M or F, race is over 99% complete, and `id` matches the UUID pattern.

## Repository map

| Path | Contents |
|---|---|
| `AWS_Hands_On/` | ClinicalFlow code: `setup/` (KMS, S3, CloudTrail, IAM, Lake Formation), `glue_jobs/`, `emr_jobs/`, `athena/`, `validation/`, `audit/`, `profiling/` |
| `AWS_Hands_On/README.md` | Detailed build notes, design decisions and a debugging log |
| `P7_Projects/P7_ClinicalFlow_Full_Walkthrough.html` | ClinicalFlow architecture walkthrough and design trade-offs |

## Other folders

The other files in `P7_Projects/` and the remaining folders (`P1_SQL_Python/`, `P2_Spark_Databricks/`, `P2J_Data_Modeling/`, `P4_DE_Core/`, `P5_System_Design/`, `P6_Certifications/`, `P8_Behavioral/`, `P9_Meta_DS_Product_Analytics/`, `Meta/`, `interview_prep/`, `finflow/`) and the learning-plan files at the root hold personal Spark, Delta Lake, Kafka and related learning exercises and notes.
