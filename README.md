# HDB Resale Flat Prices — ETL Pipeline & AWS Architecture

## Overview

This project implements an end-to-end data engineering solution for HDB resale flat price data sourced from [data.gov.sg Collection 189](https://data.gov.sg/collections/189/view).

It covers two parts:

- Part 1 — A Python ETL pipeline (Jupyter Notebook) that extracts, cleans, transforms and hashes HDB resale flat price data from Jan 2012 to Dec 2016
- Part 2 — AWS architecture designs for operationalising the pipeline, covering Data Ingestion and Data Exploitation

---

## Repository Structure

```
hdb-resale-etl/
├── hdb-resale-etl.ipynb               # ETL pipeline notebook
├── README.md                          # This file
├── .gitignore
├── output/
│   └── raw/                           # Raw downloaded CSV files
│       ├── d_43f493c6c50d54243cc1eab0df142d6a.csv   # Jan 2000 – Feb 2012
│       ├── d_2d5ff9ea31397b66239f245f57751537.csv   # Mar 2012 – Dec 2014
│       └── d_ea9ed51da2787afaf8e51f827c304208.csv   # Jan 2015 – Dec 2016
└── architecture/
    ├── data_ingestion_architecture.png
    └── data_exploitation_architecture.png
```

---

## Part 1 — ETL Pipeline

### Prerequisites

```bash
pip install jupyter notebook pandas numpy requests
```

### API Key Setup

The pipeline downloads data from data.gov.sg programmatically. Set your API key before running:

```bash
export DATA_GOV_SG_API_KEY="your_key_here"
```

To get an API key, register at [https://data.gov.sg](https://data.gov.sg).

### How to Run

```bash
jupyter notebook hdb-resale-etl.ipynb
```

Run all cells top to bottom. Each cell depends on the previous one.

If the raw CSV files are already present in `output/raw/`, the notebook will skip the download step automatically.

### Pipeline Stages

| Stage | Description |
|-------|-------------|
| 1. Extract | Downloads raw CSV files from data.gov.sg programmatically via the Collection 189 API |
| 2. Combine | Merges all 3 files into a single master dataset (459,007 rows) |
| 3. Profile | Generates a per-column statistical summary saved to `output/cleaned/data_profiling_report.csv` |
| 4. Clean | Applies 8 validation rules, deduplication, remaining lease recomputation and anomaly detection |
| 5. Transform | Derives the `resale_identifier` column from block, average price, month and town |
| 6. Hash | Applies SHA-256 to the identifier to produce an irreversible unique key |
| 7. Output | Writes all output files to disk |

### Output Files

| Folder | File | Description |
|--------|------|-------------|
| `output/raw/` | `*.csv` | Original downloaded files — unchanged |
| `output/cleaned/` | `hdb_resale_cleaned.csv` | Records passing all validation rules, with `_anomaly_flag` column |
| `output/cleaned/` | `data_profiling_report.csv` | Per-column statistical profiling report |
| `output/transformed/` | `hdb_resale_transformed.csv` | Cleaned data with `resale_identifier` column |
| `output/hashed/` | `hdb_resale_hashed.csv` | Transformed data with SHA-256 hashed identifier |
| `output/failed/` | `hdb_resale_failed.csv` | All rejected records with `_fail_reason` column |

### Pipeline Summary

| Metric | Count |
|--------|-------|
| Raw records extracted | 459,007 |
| Records failing validation (pre-2012 rows) | 366,463 |
| Duplicate records removed | 1,600 |
| Clean records | 90,944 |
| Anomalous prices flagged (retained) | 141 |
| Identifier duplicates removed | 13,689 |
| Transformed records | 77,255 |
| Hashed records | 77,255 |
| Total failed records | 381,752 |

---

## Data Quality Rules

### Validation Rules

| Rule | Field | Condition |
|------|-------|-----------|
| V1 | `month` | Must match `YYYY-MM` format and fall within Jan 2012 – Dec 2016 |
| V2 | `town` | Must be one of 26 known HDB towns derived from the dataset |
| V3 | `flat_type` | Must be one of 7 known flat types derived from the dataset |
| V4 | `flat_model` | Must be one of 20 known flat models derived from the dataset |
| V5 | `storey_range` | Must match `NN TO NN` pattern with lower bound ≤ upper bound |
| V6 | `resale_price` | Must be a positive finite number |
| V7 | `lease_commence_date` | Must be a valid year; lease must not have expired |
| V8 | `floor_area_sqm` | Must be a positive finite number |

Valid categorical values are derived from the dataset itself — not hardcoded — per the assignment requirement to use statistical properties of the master dataset.

### Deduplication

Composite key = all columns except `resale_price`, `remaining_lease` and `_source_file`. Where duplicate keys exist, the record with the highest resale price is kept. Lower-priced duplicates are written to `output/failed/`.

### Remaining Lease

Recomputed from `lease_commence_date` for all records as of today.

Assumption: HDB lease is 99 years, starting 1 Jan of the `lease_commence_date` year. Since only the year is available (not the exact date), 1 Jan is the standard industry assumption for HDB lease calculations. Result is rounded down to whole years and months.

### Anomaly Detection

Heuristic: IQR-based outlier detection per (`town`, `flat_type`) group using a 3×IQR multiplier, plus an absolute floor of SGD 10,000.

Rationale: Prices vary significantly across towns and flat types — grouping ensures homogeneous comparison. A 3×IQR multiplier (wider than the conventional 1.5×) reduces false positives on right-skewed property price distributions.

Finding: 141 records were flagged, predominantly high-value KALLANG/WHAMPOA 3 ROOM and CLEMENTI 4 ROOM transactions. These appear to be genuine transactions in premium central-estate locations rather than data errors. They are retained in the cleaned dataset with `_anomaly_flag = True` for transparency, and flagged for manual review in a production pipeline.

### Resale Identifier

Format: `S` + `BBB` + `PP` + `MM` + `T`

| Component | Length | Rule |
|-----------|--------|------|
| `S` | 1 | Literal character |
| `BBB` | 3 | First 3 digits of `block`, zero-padded left |
| `PP` | 2 | First 2 digits of avg resale price grouped by `month` + `town` + `flat_type` |
| `MM` | 2 | Month number from the `month` field |
| `T` | 1 | First character of `town` |

### Hashing Algorithm

The `resale_identifier` is hashed using SHA-256 (Python `hashlib`).

- Irreversible: Computationally infeasible to recover the original value from the hash
- Uniqueness-preserving: 256-bit digest with negligible collision probability
- Deterministic: Same input always produces the same hash
- Standardised: NIST FIPS 180-4 compliant

---

## Part 2 — AWS Architecture

### Data Ingestion Architecture

![Data Ingestion Architecture](architecture/data_ingestion_architecture.png)

Overview: Batch ingestion of HDB resale flat price data from data.gov.sg into HDB's private AWS data platform, triggered on a scheduled basis via EventBridge.

#### Design Decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Compute | AWS Lambda | Serverless, no infrastructure to manage, scales automatically, cost-effective for scheduled batch jobs |
| Scheduling | EventBridge Scheduler | Native AWS cron scheduler, no servers needed, integrates directly with Lambda |
| Network egress | NAT Gateway in public subnet | Lambda runs in a private subnet — NAT Gateway provides outbound-only internet access to reach data.gov.sg with no inbound exposure |
| Orchestration | Step Functions | Makes the ETL pipeline resumable and auditable — failed stages can be retried without rerunning prior stages |
| Raw data | Separate S3 raw bucket | Preserves original source data — enables full reprocessing if business rules change |
| Credentials | Secrets Manager | API keys never stored in code or environment variables |
| Schema | Glue Data Catalog | Centralised metadata store shared between the ETL pipeline and Athena |

#### Assumptions

- data.gov.sg is a publicly accessible HTTPS endpoint
- Batch ingestion runs on a scheduled basis (e.g. daily) via EventBridge cron
- Individual CSV files are under 100 MB — within Lambda timeout and memory limits
- S3 buckets are versioned and encrypted at rest using AWS KMS
- VPC Flow Logs are enabled for audit and security monitoring
- Lambda IAM role has write-only access to S3 Raw — no access to other buckets

---

### Data Exploitation Architecture

![Data Exploitation Architecture](architecture/data_exploitation_architecture.png)

Overview: Tableau on EC2 connects to Amazon Athena via a VPC Interface Endpoint to query processed HDB data in S3, keeping all traffic private within AWS.

#### Design Decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Athena access | VPC Interface Endpoint | Routes Athena API calls privately — traffic never traverses the public internet, satisfying the private-where-possible requirement |
| S3 access | VPC Gateway Endpoint | Free endpoint that routes all S3 data traffic over the AWS private network — no NAT or IGW needed |
| Tableau deployment | EC2 in private subnet | Keeps the analytics tool inside the VPC — never exposed to the internet |
| User connectivity | Direct Connect / VPN | Encrypted private connection from HDB corporate network — data scientists never access Tableau over the public internet |
| Query isolation | Athena Workgroup per team | Separates query history, enforces per-team access policies and enables cost attribution |
| IAM | Role assumption | Tableau assumes a read-only Athena role — no direct S3 access granted |

#### Assumptions

- Data scientists access Tableau from HDB corporate network via Direct Connect or VPN
- Tableau Server is deployed on EC2 with the Athena JDBC driver pre-installed
- S3 data is partitioned by year and month for Athena query performance
- All S3 data is encrypted at rest using AWS KMS
- No resource inside the VPC has a public IP address
- Athena query results are written to a dedicated S3 results bucket

---

## Security Overview

| Control | Implementation |
|---------|---------------|
| Network isolation | All services in private subnets — no inbound internet access |
| Private traffic | VPC Interface Endpoint (Athena) and Gateway Endpoint (S3) keep all traffic off the public internet |
| Outbound-only internet | NAT Gateway provides one-way outbound access from Lambda — no inbound possible |
| Credential management | Secrets Manager stores all API keys — never hardcoded |
| Least privilege IAM | Each service has a dedicated role with only required permissions |
| Encryption at rest | All S3 buckets encrypted with AWS KMS customer-managed keys |
| Encryption in transit | All API calls use HTTPS/TLS |
| Audit logging | VPC Flow Logs, CloudWatch Logs and S3 access logs capture all activity |

---

## Dependencies

| Package | Version | Purpose |
|---------|---------|---------|
| `pandas` | 2.x | Data manipulation and ETL |
| `numpy` | 2.x | Numeric operations and anomaly detection |
| `requests` | 2.x | HTTP downloads from data.gov.sg |
| `hashlib` | stdlib | SHA-256 hashing |
| `pathlib` | stdlib | File system operations |
| `re` | stdlib | Regex validation |
