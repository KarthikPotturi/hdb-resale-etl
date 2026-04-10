# HDB Resale Flat Prices — ETL Pipeline & AWS Architecture

## Overview

This project implements an end-to-end data engineering solution for HDB resale flat price data sourced from [data.gov.sg Collection 189](https://data.gov.sg/collections/189/view).

It covers two parts:

- **Part 1** — A Python ETL pipeline (Jupyter Notebook) that extracts, cleans, transforms and hashes HDB resale flat price data from Jan 2012 to Dec 2016
- **Part 2** — AWS architecture designs for operationalising the pipeline, covering Data Ingestion and Data Exploitation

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

### How to Run

The raw CSV files are already included in the repo under `output/raw/`. The notebook will skip the download step automatically if the files are present — no API key or internet connection required to run the pipeline.

```bash
jupyter notebook hdb-resale-etl.ipynb
```

Run all cells **top to bottom**. Each cell depends on the previous one.

> **Note**: If you wish to re-download the raw files from data.gov.sg, set your API key before running:
> ```bash
> export DATA_GOV_SG_API_KEY="your_key_here"
> ```
> An API key is optional — data.gov.sg public datasets are accessible without one. Authentication only increases rate limits.

---

### Pipeline Stages

| Stage | Description |
|-------|-------------|
| 1. Extract | Downloads raw CSV files from data.gov.sg programmatically via the Collection 189 API. Skips download if files already exist |
| 2. Combine | Merges all 3 files into a single master dataset (459,007 rows). All columns from every file are preserved — missing columns filled with NaN |
| 3. Profile | Generates a per-column statistical summary saved to `output/cleaned/data_profiling_report.csv` |
| 4. Clean | Applies 8 validation rules, deduplication, remaining lease recomputation and anomaly detection |
| 5. Transform | Derives the `resale_identifier` column from block, average price, month and town |
| 6. Hash | Applies SHA-256 to the identifier to produce an irreversible unique key |
| 7. Output | Writes all output files to disk |

---

### Output Files

| Folder | File | Description |
|--------|------|-------------|
| `output/raw/` | `*.csv` | Original downloaded files — unchanged |
| `output/cleaned/` | `hdb_resale_cleaned.csv` | Records passing all validation rules, with `_anomaly_flag` column |
| `output/cleaned/` | `data_profiling_report.csv` | Per-column statistical profiling report |
| `output/transformed/` | `hdb_resale_transformed.csv` | Cleaned data with `resale_identifier` column |
| `output/hashed/` | `hdb_resale_hashed.csv` | Transformed data with SHA-256 hashed identifier |
| `output/failed/` | `hdb_resale_failed.csv` | All rejected records with `_fail_reason` column |

---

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
| V5 | `storey_range` | Must match `NN TO NN` pattern with lower bound <= upper bound |
| V6 | `resale_price` | Must be a positive finite number |
| V7 | `lease_commence_date` | Must be a valid year; lease must not have expired |
| V8 | `floor_area_sqm` | Must be a positive finite number |

Valid categorical values are derived from the dataset itself — not hardcoded — per the assignment requirement to use the statistical properties of the master dataset.

---

### Deduplication

Composite key = all columns except `resale_price`, `remaining_lease` and `_source_file`. Where duplicate keys exist, the record with the **highest resale price** is kept. Lower-priced duplicates are written to `output/failed/`.

---

### Remaining Lease

Recomputed from `lease_commence_date` for all records as of today.

**Assumption**: HDB lease is 99 years, starting 1 Jan of the `lease_commence_date` year. Since only the year is available, 1 Jan is the standard industry assumption for HDB lease calculations. Result is rounded down to whole years and months.

---

### Anomaly Detection

**Heuristic**: IQR-based outlier detection per (`town`, `flat_type`) group using a 3xIQR multiplier, plus an absolute floor of SGD 10,000.

**Rationale**: Prices vary significantly across towns and flat types — grouping ensures homogeneous comparison. A 3xIQR multiplier (wider than the conventional 1.5x) reduces false positives on right-skewed property price distributions.

**Finding**: 141 records flagged, predominantly high-value KALLANG/WHAMPOA 3 ROOM and CLEMENTI 4 ROOM transactions. These appear to be genuine transactions in premium central-estate locations rather than data errors. They are **retained in the cleaned dataset** with `_anomaly_flag = True` and flagged for manual review in a production pipeline.

---

### Resale Identifier

Format: `S` + `BBB` + `PP` + `MM` + `T`

| Component | Length | Rule |
|-----------|--------|------|
| `S` | 1 | Literal character |
| `BBB` | 3 | First 3 digits of `block`, zero-padded left |
| `PP` | 2 | First 2 digits of avg resale price grouped by `month` + `town` + `flat_type` |
| `MM` | 2 | Month number from the `month` field |
| `T` | 1 | First character of `town` |

**Note on collisions**: Block values like `1A`, `1B`, `1C`, `1D` all produce `BBB = 001`. Combined with the same month, town and flat_type, this generates duplicate identifiers for different physical blocks. 13,689 such collisions were found. Per assignment rules, the higher-priced record is retained and lower-priced duplicates go to `output/failed/`.

---

### Hashing Algorithm

The `resale_identifier` is hashed using **SHA-256** (Python `hashlib`).

- **Irreversible**: Computationally infeasible to recover the original value from the hash
- **Uniqueness-preserving**: 256-bit digest with negligible collision probability — verified programmatically after hashing
- **Deterministic**: Same input always produces the same hash — essential for lookups and joins
- **Standardised**: NIST FIPS 180-4 compliant, widely accepted in production systems

---

## Part 2 — AWS Architecture

### Data Ingestion Architecture

![Data Ingestion Architecture](architecture/data_ingestion_architecture.png)

**Overview**: Batch ingestion of HDB resale flat price data from data.gov.sg into HDB's private AWS data platform, triggered on a scheduled basis via EventBridge. The architecture is designed to support large file transmission exceeding 100 MB.

#### Component Summary

| Component | AWS Service | Role |
|-----------|-------------|------|
| Public endpoint | data.gov.sg | Source of HDB resale flat price CSV datasets |
| Internet Gateway | AWS IGW | Entry point for outbound VPC traffic to internet |
| NAT Gateway | AWS NAT Gateway | Allows Lambda in private subnet to reach internet with no inbound exposure |
| ETL Downloader | AWS Lambda | Downloads CSV files from data.gov.sg and writes to S3 Raw using 1 MB chunk streaming |
| Scheduler | Amazon EventBridge | Triggers Lambda on a scheduled cron basis |
| Credentials | AWS Secrets Manager | Stores data.gov.sg API key — never hardcoded in Lambda |
| Raw storage | Amazon S3 (raw) | Stores original downloaded files as-is for reprocessing capability |
| ETL Orchestration | AWS Step Functions | Orchestrates the multi-stage ETL pipeline with retry and audit trail |
| Processed storage | Amazon S3 (processed) | Stores cleaned, transformed, failed and hashed output files |
| Schema registry | AWS Glue Data Catalog | Catalogues processed S3 data for Athena querying |
| Monitoring | Amazon CloudWatch | Logs Lambda execution, Step Functions state and alerts on failure |

#### Design Decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Compute for download | AWS Lambda | Serverless — no infrastructure to manage. Scales automatically. Cost-effective for scheduled batch jobs |
| Large file support (>100 MB) | Lambda multipart streaming with Fargate upgrade path | Lambda streams files in 1 MB chunks directly to S3 using multipart upload — supports files well above 100 MB without memory constraints. For files exceeding 500 MB or requiring download times beyond Lambda's 15-minute limit, Lambda can be swapped for an AWS Fargate task which has no timeout or memory constraints — no other architectural changes required |
| Scheduling | EventBridge Scheduler | Native AWS cron scheduler, no servers needed, integrates directly with Lambda and Fargate |
| Network egress | NAT Gateway in public subnet | Lambda runs in a private subnet with no inbound internet access. NAT Gateway provides outbound-only internet access to reach data.gov.sg |
| Pipeline orchestration | Step Functions | Makes the ETL pipeline resumable and auditable. Failed stages can be retried without rerunning prior stages |
| Raw data preservation | Separate S3 raw bucket | Preserves original source data — enables full reprocessing if business rules change without re-downloading |
| Credential management | Secrets Manager | API keys never stored in Lambda code or environment variables. Provides rotation and audit logs |
| Schema management | Glue Data Catalog | Centralised metadata store shared between the ETL pipeline and Athena |

#### Assumptions

- data.gov.sg is a publicly accessible HTTPS endpoint — no VPN or peering required for outbound access
- Batch ingestion runs on a scheduled basis (e.g. daily or weekly) via EventBridge cron expression
- Lambda handles files up to ~500 MB via 1 MB chunk streaming. Files beyond this threshold are handled by replacing Lambda with a Fargate task — no other architectural changes required
- S3 buckets are versioned and encrypted at rest using AWS KMS
- VPC Flow Logs are enabled on both subnets for network audit and security monitoring
- Lambda IAM role has write-only access to S3 Raw bucket — no access to processed or hashed buckets
- Step Functions execution logs are retained in CloudWatch for 90 days
- The ETL pipeline processes data in ap-southeast-1 (Singapore) to comply with data residency requirements

---

### Data Exploitation Architecture

![Data Exploitation Architecture](architecture/data_exploitation_architecture.png)

**Overview**: Tableau on EC2 connects to Amazon Athena via a VPC Interface Endpoint to query processed HDB data stored in S3, keeping all traffic private within the AWS network.

---

### Athena Driver Integration

The Data Science team uses **Tableau on AWS** connected to data via the **Athena JDBC driver** as specified in the [Tableau Athena connector documentation](https://help.tableau.com/current/pro/desktop/en-us/examples_amazonathena.htm).

**The challenge**: The Athena JDBC driver connects to the **AWS Athena public endpoint** (`athena.ap-southeast-1.amazonaws.com`) by default. Since HDB's data platform resides inside a private VPC, this would mean Athena traffic leaves the VPC, traverses the public internet to reach the Athena endpoint, and returns — exposing query data and results to the public network.

**The solution**: A **VPC Interface Endpoint for Athena** is provisioned inside the private VPC. This endpoint:

- Creates a private DNS entry that resolves `athena.ap-southeast-1.amazonaws.com` to a private IP address inside the VPC
- Intercepts the Athena JDBC driver's calls transparently — no code changes or driver reconfiguration needed
- Routes all Athena API traffic over the AWS private backbone instead of the public internet
- Keeps query requests, query results and metadata completely private within the VPC

This approach directly satisfies the assignment requirement:

> *"Usage of the Athena Driver requires calling AWS Athena Public Endpoint. The integration design should factor in network security by making the traffic flow private where possible."*

**Traffic flow with the Athena driver:**

```
Data scientist (VPN)
    → Tableau Server (EC2, private subnet)
        → Athena JDBC driver calls athena.ap-southeast-1.amazonaws.com
            → Private DNS resolves to VPC Interface Endpoint (private IP)
                → Traffic routed privately over AWS backbone to Athena
                    → Athena queries S3 via VPC Gateway Endpoint (private)
                        → Query results returned via same private path
```

At no point does any traffic traverse the public internet.

---

#### Component Summary

| Component | AWS Service | Role |
|-----------|-------------|------|
| User access | Direct Connect / VPN | Encrypted tunnel from HDB corporate network to AWS VPC |
| Analytics tool | Tableau Server on EC2 | Hosts Tableau with the Athena JDBC driver pre-installed |
| Private Athena access | VPC Interface Endpoint (Athena) | Intercepts Athena JDBC driver calls via private DNS — routes traffic privately over AWS backbone instead of public internet |
| Query engine | Amazon Athena | Serverless SQL engine that queries S3 data via the Glue Data Catalog |
| Private S3 access | VPC Gateway Endpoint (S3) | Routes S3 data traffic privately — no internet gateway or NAT required |
| Schema store | AWS Glue Data Catalog | Provides table schemas and partition metadata to Athena |
| Data store | Amazon S3 (processed) | Stores cleaned, transformed and hashed HDB resale flat price data |
| Access control | AWS IAM Roles | Tableau assumes a role with read-only Athena access. No direct S3 access granted |
| Query isolation | Athena Workgroup | Separates query history, cost allocation and access controls per team |
| Monitoring | Amazon CloudWatch | Logs Athena query execution, S3 access patterns and VPC flow logs |

#### Design Decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Athena access method | VPC Interface Endpoint | The Athena JDBC driver calls the Athena public endpoint by default. The VPC Interface Endpoint uses private DNS to intercept these calls transparently and route them over the AWS private network — no driver reconfiguration needed, traffic stays private |
| S3 access method | VPC Gateway Endpoint | Free endpoint that routes all S3 data traffic over the AWS private network. No NAT Gateway or Internet Gateway needed |
| Tableau deployment | EC2 in private subnet | Keeps the analytics tool inside the VPC — never exposed to the internet. Data scientists connect via Direct Connect or VPN |
| User connectivity | Direct Connect / VPN | Encrypted private connection from HDB corporate network — data scientists never access Tableau over the public internet |
| Query isolation | Athena Workgroup per team | Separates query history, enforces per-team data access policies and enables cost attribution per team |
| IAM access model | Role assumption | Tableau EC2 assumes a read-only Athena role. No direct S3 access granted — all S3 access is mediated through Athena |

#### Assumptions

- HDB data scientists access Tableau from the HDB corporate network via AWS Direct Connect or a site-to-site VPN
- Tableau Server is deployed on EC2 with the Athena JDBC driver pre-installed per the [Tableau Athena connector guide](https://help.tableau.com/current/pro/desktop/en-us/examples_amazonathena.htm)
- The VPC Interface Endpoint for Athena uses **private DNS** — the Athena JDBC driver requires no reconfiguration and continues to call `athena.ap-southeast-1.amazonaws.com`, which is resolved privately inside the VPC
- S3 data is partitioned by year and month to optimise Athena query performance and reduce scan costs
- All data in S3 is encrypted at rest using AWS KMS with a customer-managed key
- CloudWatch query logs are retained for 90 days for audit and performance tuning
- No resource inside the VPC has a public IP address — all access is via private endpoints or Direct Connect/VPN
- Athena query results are written to a dedicated S3 results bucket accessible only to the querying IAM role

---

## Security Overview

| Control | Implementation |
|---------|---------------|
| Network isolation | All services deployed in private subnets with no inbound internet access |
| Private Athena traffic | VPC Interface Endpoint intercepts Athena JDBC driver calls via private DNS — traffic never leaves the AWS network |
| Private S3 traffic | VPC Gateway Endpoint routes all S3 data traffic over the AWS private network |
| Outbound-only internet | NAT Gateway provides one-way outbound access from Lambda — no inbound connections possible |
| Credential management | Secrets Manager stores all API keys — never hardcoded in code or environment variables |
| Least privilege IAM | Each service has a dedicated IAM role with only the permissions it requires |
| Encryption at rest | All S3 buckets encrypted with AWS KMS customer-managed keys |
| Encryption in transit | All API calls use HTTPS/TLS. Direct Connect provides encrypted private connectivity |
| Audit logging | VPC Flow Logs, CloudWatch Logs and S3 access logs capture all activity |
| Security groups | Tableau EC2 security group allows port 443 outbound only — no inbound rules |

---

## Scalability & Performance

| Concern | Approach |
|---------|----------|
| Large file downloads (>100 MB) | Lambda streams files in 1 MB chunks using multipart upload — no memory constraints. Files exceeding 500 MB or Lambda's 15-minute timeout are handled by replacing Lambda with a Fargate task — no other architectural changes required |
| ETL pipeline failures | Step Functions provides per-stage retry with exponential backoff — failed stages restart without rerunning prior stages |
| Athena query cost | S3 data partitioned by year-month — Athena only scans relevant partitions, reducing query time and cost |
| Tableau concurrency | Athena Workgroups enforce per-team query queuing and concurrency limits |
| Data growth | S3 scales infinitely — no capacity planning needed |
| Lambda cold starts | EventBridge scheduled invocations keep Lambda warm — not a concern for batch workloads |

---

## Dependencies

| Package | Version | Purpose |
|---------|---------|---------|
| `pandas` | 2.x | Data manipulation and ETL |
| `numpy` | 2.x | Numeric operations and anomaly detection |
| `requests` | 2.x | HTTP downloads from data.gov.sg |
| `hashlib` | stdlib | SHA-256 hashing |
| `pathlib` | stdlib | File system operations |
| `re` | stdlib | Regex validation and pattern matching |
