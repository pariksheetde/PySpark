<div align="center">

# ❄️ Snowflake Orders & Sales

**A data pipeline: AWS S3 → local PySpark → Snowflake, orchestrated by Apache Airflow**

`AWS S3` · `PySpark` · `Python` · `Snowflake` · `Apache Airflow`

</div>

---

## 📖 Overview

**Snowflake Orders & Sales** is a personal data engineering project. It extracts order and sales data files from an AWS S3 bucket, ingests and transforms them with PySpark running locally, and loads the results into Snowflake. Apache Airflow, also running on the local machine, orchestrates the steps.

## 🏗️ Architecture

```mermaid
flowchart LR
    A[AWS S3<br/>Source files] --> B[PySpark<br/>Ingestion]
    B --> C[PySpark<br/>Transformation]
    C --> D[(Snowflake<br/>Data warehouse)]
    E[Apache Airflow] -. orchestrates .-> B
    E -. orchestrates .-> C
```

PySpark writes to Snowflake through the Snowflake Connector for Spark.

## 🧰 Technology stack

| Technology | Role |
| --- | --- |
| **AWS S3** | Source file storage |
| **PySpark (local mode)** | Ingestion, transformation and loading |
| **Snowflake** | Cloud data warehouse |
| **Apache Airflow** | Orchestration and scheduling |
| **Python** | Pipeline and DAG code |
| **Git** | Version control |

## 📁 Repository structure

```text
.
├── dags/
│   └── orders_sales_dag.py     # Airflow DAG
├── jobs/
│   ├── ingest.py               # Read S3 files, write staged Parquet
│   └── transform_load.py       # Transform and load into Snowflake
├── data/                       # Local staged files (not committed)
├── requirements.txt            # Pipeline dependencies
├── .env.example                # Configuration template
└── README.md
```

## ✅ Prerequisites

- Windows with **WSL2** (Ubuntu). Airflow does not run natively on Windows. On Linux or macOS, skip the WSL step.
- **Python** 3.11 or later
- **Java** 17 or later
- An **AWS** account with read access to the source S3 bucket (`s3:ListBucket`, `s3:GetObject`), and the AWS CLI installed in WSL2
- A **Snowflake** account with a warehouse, database, schema and a role that can create and load tables

## 🚀 Getting started

Run all commands in the Ubuntu (WSL2) terminal, from the project root, unless noted.

### 1. Set up WSL2 and system packages

In **PowerShell as administrator**, then restart:

```powershell
wsl --install
```

In Ubuntu:

```bash
sudo apt update
sudo apt install -y openjdk-17-jdk python3-venv python3-pip
```

### 2. Create the pipeline environment

PySpark and Airflow use separate virtual environments to avoid dependency conflicts.

`requirements.txt`:

```text
pyspark==4.1.*
```

```bash
python3 -m venv ~/.venvs/pipeline
~/.venvs/pipeline/bin/pip install -r requirements.txt
```

### 3. Install Airflow

```bash
python3 -m venv ~/.venvs/airflow
source ~/.venvs/airflow/bin/activate

AIRFLOW_VERSION=3.4.1
PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
pip install "apache-airflow==${AIRFLOW_VERSION}" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

deactivate
```

### 4. Configure environment variables

Copy `.env.example` to `.env` and fill in your values:

```bash
SNOWFLAKE_URL=<org>-<account>.snowflakecomputing.com
SNOWFLAKE_USER=<user>
SNOWFLAKE_PRIVATE_KEY_FILE=/home/<you>/.ssh/snowflake_key.p8
SNOWFLAKE_ROLE=<role>
SNOWFLAKE_WAREHOUSE=<warehouse>
SNOWFLAKE_DATABASE=<database>
SNOWFLAKE_SCHEMA=<schema>
AWS_PROFILE=<profile-name>
AWS_REGION=<bucket-region>
S3_SOURCE_PATH=s3a://<bucket-name>/<prefix>/
PROJECT_DIR=/home/<you>/<path-to-project>
```

Set up the AWS credentials once, using the same profile name as `AWS_PROFILE`. They are stored in `~/.aws`, outside the repository:

```bash
aws configure --profile <profile-name>
```

Spark reads S3 through the `s3a://` scheme.

For Snowflake, key-pair authentication is recommended. See Snowflake's documentation to generate a key and assign the public key to your user.

## ▶️ Running the pipeline

### Run a job manually

```bash
set -a; source .env; set +a
export PYSPARK_PYTHON="$HOME/.venvs/pipeline/bin/python"

~/.venvs/pipeline/bin/spark-submit \
  --packages org.apache.hadoop:hadoop-aws:3.4.2 \
  --conf spark.hadoop.fs.s3a.aws.credentials.provider=software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider \
  --conf spark.hadoop.fs.s3a.endpoint.region="$AWS_REGION" \
  jobs/ingest.py

~/.venvs/pipeline/bin/spark-submit \
  --packages net.snowflake:spark-snowflake_2.13:3.2.3-spark_4.1 \
  jobs/transform_load.py
```

The `--packages` option downloads the libraries on first run. The `hadoop-aws` version must match the Hadoop version bundled with PySpark, and the Snowflake connector suffix (`spark_4.1`) must match your PySpark version.

### Run with Airflow

```bash
set -a; source .env; set +a
export PYSPARK_PYTHON="$HOME/.venvs/pipeline/bin/python"
export AIRFLOW__CORE__DAGS_FOLDER="$PROJECT_DIR/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False

source ~/.venvs/airflow/bin/activate
airflow standalone
```

Open <http://localhost:8080> and sign in with the `admin` credentials created by `airflow standalone` (see the terminal output). Then enable and trigger the DAG.

The DAG should run the two jobs in order (`ingest` → `transform_load`), calling `~/.venvs/pipeline/bin/spark-submit` from a `BashOperator`.

> **Note:** `airflow standalone` is intended for local development only.

## 🌿 Git workflow: DEV branch

```bash
git branch                        # check the current branch
git switch DEV                    # switch to DEV
git pull origin DEV               # get the latest changes
```

If `DEV` exists only on the remote:

```bash
git fetch origin
git switch --track origin/DEV
```

Commit and push:

```bash
git status
git add .
git commit -m "Describe your change"
git push origin DEV
```

## 🔐 Configuration and security

- Never commit passwords, private keys or connection strings.
- Keep private keys outside the repository.
- Add these to `.gitignore`:

```gitignore
.env
.venv/
data/
*.p8
__pycache__/
```

## 📝 Roadmap

- Source-to-target mappings and transformation rules
- Snowflake table definitions
- Incremental loads and safe re-runs
- Data quality checks
- Monitoring and troubleshooting notes