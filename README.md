# 🏎️ Formula 1 | End-to-End Azure Data Engineering Project

An end-to-end data engineering project that transforms Formula 1 CSV and JSON datasets into clean, reliable, and analysis-ready Delta tables and interactive dashboards using Azure Databricks, PySpark, Delta Lake, and Azure Data Lake Storage Gen2.

## 📌 Project Overview

This project implements a complete data engineering pipeline using the Medallion Architecture (Bronze, Silver, and Gold).

The solution ingests Formula 1 datasets, performs data cleaning and transformations, builds dimensional data models, and creates dashboards to analyze driver and constructor performance.

The pipeline is orchestrated using Databricks Lakeflow Jobs.

## 🎯 Problem Statement

Formula 1 generates large amounts of data related to:

- Drivers
- Constructors (Teams)
- Circuits
- Races
- Race Results
- Championship Standings
- Driver Performance

The objective is to transform raw Formula 1 datasets into structured and reliable data that can be used for reporting and analysis.

### Project Objectives

1. Ingest Formula 1 CSV and JSON datasets.
2. Store raw data in Azure Data Lake Storage Gen2.
3. Process datasets using Azure Databricks and PySpark.
4. Implement Bronze, Silver, and Gold layers.
5. Create fact and dimension tables.
6. Build interactive dashboards.
7. Automate notebook execution using Lakeflow Jobs.
8. Implement version control using GitHub.

---

## 🛠️ Technologies Used

| Technology | Purpose |
|---|---|
| Azure Data Lake Storage Gen2 | Cloud data storage |
| Azure Databricks | Data engineering and processing |
| Apache Spark | Distributed data processing |
| PySpark | Data transformations |
| Delta Lake | Reliable Delta tables |
| Unity Catalog | Data governance |
| Spark SQL | Data querying and analysis |
| Databricks SQL Warehouse | SQL analytics |
| Lakeflow Jobs | Pipeline orchestration |
| GitHub | Version control |
| GitHub Actions | Automated security scanning |
| Gitleaks | Secret detection |

---

## 🏗️ Project Architecture

```mermaid
flowchart TD
    A[Formula 1 CSV and JSON Files]
    B[Azure Data Lake Storage Gen2]
    C[Unity Catalog External Location]
    D[External Volume]
    E[Azure Databricks]
    F[Bronze Delta Tables]
    G[Silver Delta Tables]
    H[Gold Fact and Dimension Tables]
    I[SQL Warehouse]
    J[Formula 1 Analytics Dashboards]
    K[Lakeflow Jobs]
    L[GitHub Repository]

    A --> B
    B --> C
    C --> D
    D --> E
    E --> F
    F --> G
    G --> H
    H --> I
    I --> J

    K -.Orchestrates.-> E
    L -.Version Control.-> E
```

### Architecture Explanation

1. Formula 1 datasets are uploaded to ADLS Gen2.
2. Unity Catalog provides governed access to cloud storage.
3. External volumes expose source files to Databricks.
4. PySpark ingests the source datasets.
5. Bronze tables store ingested data.
6. Silver tables contain cleaned and transformed data.
7. Gold tables provide business-ready datasets.
8. SQL Warehouse supports analytical queries.
9. Dashboards visualize Formula 1 performance.
10. Lakeflow Jobs orchestrates notebook execution.

---

## ☁️ Environment Configuration

| Component | Value |
|---|---|
| Storage Account | dataudemy |
| Container | formula1 |
| Landing Folder | landing |
| Unity Catalog | formula1 |
| Bronze Schema | bronze |
| Silver Schema | silver |
| Gold Schema | gold |
| External Volume | formula1.landing.files |

### External Volume Path

```text
/Volumes/formula1/landing/files
```

### Common Environment Configuration

```python
catalog_name = "formula1"

bronze_schema = "bronze"

silver_schema = "silver"

gold_schema = "gold"

landing_folder_path = "/Volumes/formula1/landing/files"
```

These configuration variables are reused across notebooks.

---

# 🚀 Project Implementation

## Step 1: Data Storage in ADLS Gen2

Uploaded Formula 1 CSV and JSON datasets into Azure Data Lake Storage Gen2.

### Source Datasets

- Circuits
- Drivers
- Constructors
- Races
- Results
- Sprint Results

The original files are stored in the landing folder.

### Purpose

To maintain a centralized storage location for source data.

---

## Step 2: Configure External Location

Configured secure connectivity between Azure Databricks and Azure Data Lake Storage.

### Components

1. Azure Databricks Access Connector
2. Managed Identity
3. Storage Credential
4. External Location

### Purpose

External locations allow Unity Catalog to govern access to Azure Storage paths.

---

## Step 3: Create Catalog and Schemas

Created a Unity Catalog catalog named `formula1`.

### Schemas

```sql
CREATE SCHEMA IF NOT EXISTS formula1.landing;

CREATE SCHEMA IF NOT EXISTS formula1.bronze;

CREATE SCHEMA IF NOT EXISTS formula1.silver;

CREATE SCHEMA IF NOT EXISTS formula1.gold;
```

### Purpose

To organize datasets according to the Medallion Architecture.

---

## Step 4: Create External Volume

Created an external volume to access Formula 1 source files.

```sql
CREATE EXTERNAL VOLUME IF NOT EXISTS formula1.landing.files
LOCATION 'abfss://formula1@dataudemy.dfs.core.windows.net/landing';
```

### Purpose

To access files using Unity Catalog volume paths.

```text
/Volumes/formula1/landing/files
```

---

# 🥉 Bronze Layer: Data Ingestion

## Step 5: Convert CSV/JSON into Delta Tables

The Bronze layer stores ingested Formula 1 data in Delta format.

### Activities

1. Read CSV and JSON files.
2. Define PySpark schemas.
3. Validate column names and data types.
4. Add ingestion timestamps.
5. Track source files.
6. Write DataFrames as Delta tables.

### Example

```python
from pyspark.sql import functions as F

circuits_df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .load("/Volumes/formula1/landing/files/circuits.csv")
)

circuits_final_df = (
    circuits_df
    .withColumn(
        "ingestion_timestamp",
        F.current_timestamp()
    )
    .withColumn(
        "source_file",
        F.col("_metadata.file_path")
    )
)

(
    circuits_final_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("formula1.bronze.circuits")
)
```

### Bronze Layer Output

Delta tables stored under:

```text
formula1.bronze
```

---

# 🥈 Silver Layer: Data Transformation

## Step 6: Clean and Transform Data

The Silver layer converts Bronze datasets into clean and standardized Delta tables.

### Activities

- Handle missing values
- Remove duplicates
- Rename columns
- Standardize data types
- Apply transformation rules
- Validate records
- Maintain data consistency

### Example

```python
from pyspark.sql import functions as F

circuits_df = spark.read.table(
    "formula1.bronze.circuits"
)

circuits_clean_df = (
    circuits_df
    .withColumnRenamed(
        "circuitId",
        "circuit_id"
    )
    .filter(
        F.col("circuit_id").isNotNull()
    )
    .dropDuplicates(["circuit_id"])
)
```

### Silver Layer Output

```text
formula1.silver
```

The Silver layer provides reliable datasets for downstream analytics.

---

# 🥇 Gold Layer: Dimensional Modelling

## Step 7: Create Fact and Dimension Tables

The Gold layer transforms cleaned Silver datasets into reporting-ready data models.

### Dimension Tables

Dimension tables contain descriptive information.

Examples:

- Driver details
- Constructor details
- Circuit details
- Race details

### Fact Tables

Fact tables contain measurable events and performance data.

Examples:

- Race results
- Driver points
- Constructor points
- Driver wins
- Championship performance

### Data Modelling Concepts

- Fact tables
- Dimension tables
- Star schema
- DataFrame joins
- Aggregations
- Window functions
- Business metrics

### Example: Race Dimension

The races and circuits datasets are joined using `circuit_id`.

```python
from pyspark.sql import functions as F

dim_races_df = (
    races_df.alias("r")
    .join(
        circuits_df.alias("c"),
        F.col("r.circuit_id") ==
        F.col("c.circuit_id"),
        "left"
    )
    .select(
        F.col("r.season"),
        F.col("r.round"),
        F.col("r.circuit_id"),
        F.col("r.race_name"),
        F.col("r.race_date"),
        F.col("c.circuit_name"),
        F.col("c.country"),
        F.col("c.locality")
    )
)
```

### Gold Layer Output

```text
formula1.gold
```

Gold tables support analytical queries and dashboards.

---

# ⚙️ Lakeflow Jobs Orchestration

## Step 8: Automate Notebook Execution

Databricks Lakeflow Jobs is used to orchestrate the data engineering workflow.

### Purpose

To automate notebook execution and manage dependencies between processing tasks.

### Workflow

```mermaid
flowchart TD
    A[Start Lakeflow Job]
    B[Bronze Ingestion]
    C[Silver Transformations]
    D[Gold Transformations]
    E[Pipeline Completed]

    A --> B
    B --> C
    C --> D
    D --> E
```

This diagram represents the logical layer execution order.

### Implemented Features

- Notebook tasks
- Task dependencies
- Job compute configuration
- Job triggers
- Manual job execution
- Execution monitoring

### Execution Status

The Lakeflow Job was successfully executed, with the configured notebooks completing successfully.

### Benefits

- Reduces manual execution
- Maintains task execution order
- Supports repeatable pipelines
- Provides execution history
- Supports scheduling and monitoring

---

# 📊 Formula 1 Analytics Dashboards

## Step 9: Dashboard Development

Interactive dashboards were developed using Gold-layer Delta tables in Azure Databricks.

The dashboards analyze driver performance, constructor performance, championship standings, and race statistics.

---

## 1. Driver Championship Standings

Displays Formula 1 driver championship performance.

![Driver Championship](docs/screenshots/Driver%20Championship%20Standings.png)

---

## 2. Constructor Championship Standings

Displays championship standings and performance of Formula 1 constructors.

![Constructor Championship](docs/screenshots/Constructor%20Championship%20Standings.png)

---

## 3. Total Points Scored by Driver

Visualizes total championship points scored by drivers.

![Driver Points](docs/screenshots/Total%20Points%20Scored%20by%20Driver.png)

---

## 4. Total Points Scored by Team

Compares total points earned by Formula 1 constructors.

![Team Points](docs/screenshots/Total%20Points%20Scored%20by%20Team.png)

---

## 5. Wins by Teams

Shows race wins achieved by Formula 1 teams.

![Team Wins](docs/screenshots/Wins%20By%20Teams.png)


## Lakeflow Jobs Orchestration

The Formula 1 pipeline is orchestrated using
Azure Databricks Lakeflow Jobs.

### Task Dependency Graph

![Lakeflow Architecture](docs/screenshots/lakeflow-job-architecture.png)

### Successful Pipeline Execution

![Lakeflow Success](docs/screenshots/lakeflow-job-success.png)

---

## 6. Driver Performance Distribution

Displays driver Hub Security

## Step 10: Gitleaks Security Scanning

Implemented Gitleaks using GitHub Actions to scan the repository for potentially exposed credentials.

### Security Checks

- API keys
- Passwords
- Access tokens
- Azure credentials
- Other hardcoded secrets

### GitHub Actions Workflow

```text
.github/workflows/gitleaks.yml
```

### Scan Status

The Gitleaks GitHub Actions workflow executed successfully.

Automated secret detection reduces security risks but does not guarantee that every possible secret has been identified.

---

# 📁 Repository Structure

```text
Formula1-Azure-Data-Bricks/
│
├── .github/
│   └── workflows/
│       └── gitleaks.yml
│
├── Formula-1 project/
│   ├── Analytics/
│   ├── Bronze/
│   ├── Silver/
│   ├── Gold/
│   ├── common/
│   └── creating external location.ipynb
│
├── docs/
│   └── screenshots/
│       ├── Driver Championship Standings.png
│       ├── Constructor Championship Standings.png
│       ├── Total Points Scored by Driver.png
│       ├── Total Points Scored by Team.png
│       ├── Wins By Teams.png
│       └── pie chart-drivers.png
│
└── README.md
```

---

# ✅ Project Progress

| Step | Component | Status |
|---|---|---|
| 1 | ADLS Gen2 Data Storage | Completed |
| 2 | External Location | Completed |
| 3 | Unity Catalog and Schemas | Completed |
| 4 | External Volume | Completed |
| 5 | Bronze Layer | Completed |
| 6 | Silver Layer | Completed |
| 7 | Gold Layer | Completed |
| 8 | Lakeflow Jobs | Completed |
| 9 | Analytics Dashboards | Completed |
| 10 | GitHub Integration | Completed |
| 11 | Gitleaks Security Workflow | Completed |
| 12 | Dashboard Screenshots | Completed |

---

# 🔍 Validation Checklist

- [x] Source datasets uploaded to ADLS Gen2
- [x] External location configured
- [x] External volume created
- [x] Bronze Delta tables created
- [x] Silver transformations completed
- [x] Gold modelling completed
- [x] Lakeflow Jobs executed successfully
- [x] Dashboards developed
- [x] GitHub integration completed
- [x] Gitleaks workflow executed successfully
- [x] Dashboard screenshots uploaded
- [ ] Scheduled trigger execution independently verified
- [ ] Failure alerts and retry policies tested
- [ ] Existing job notebook paths verified after Git integration
- [ ] Complete data quality validation documented
- [ ] Azure Data Factory integration confirmed

---

# 🚀 Future Improvements

Potential improvements include:

1. Implement incremental data ingestion.
2. Add advanced data quality checks.
3. Implement additional pipeline monitoring and alerts.
4. Integrate Azure Data Factory where required.
5. Implement CI/CD using Databricks Declarative Automation Bundles.
6. Add automated data validation tests.
7. Improve dashboard reporting and analytics.

---

# 📚 Key Learning Outcomes

Through this project, I gained practical experience in:

- Azure cloud storage integration
- Azure Databricks
- Apache Spark and PySpark
- Delta Lake
- Medallion Architecture
- Data ingestion and transformation
- Data modelling
- Fact and dimension tables
- Spark SQL
- Data visualization
- Lakeflow Jobs orchestration
- GitHub version control
- Automated security scanning

---

# 👨‍💻 Author

**Emani Sai Karthik**

Software Engineer

**Project:** Formula 1 End-to-End Azure Data Engineering

**Technologies:** Azure Databricks | PySpark | Delta Lake | ADLS Gen2 | Unity Catalog | Lakeflow Jobs | GitHub

---

## ⭐ Project Summary

This project demonstrates an end-to-end Azure data engineering workflow, starting with raw Formula 1 datasets and progressing through ingestion, transformation, dimensional modelling, orchestration, and analytics.

It provides practical experience with modern data engineering concepts and Azure Databricks technologies.
