# Formula 1 | End-to-End Azure Data Engineering Project

An end-to-end data engineering project that transforms Formula 1 CSV and JSON datasets into governed, analysis-ready Delta tables and dashboards using Azure Databricks and Azure Data Lake Storage Gen2.

## Project status

| Component | Status |
|---|---|
| ADLS Gen2 landing data | Completed |
| Unity Catalog storage access and external volume | Completed |
| Bronze ingestion | Completed |
| Silver transformations | Completed |
| Gold dimensional modelling | Completed |
| Lakeflow Jobs notebook execution and manual run | Completed; successful run reported |
| Dashboards | Completed |
| GitHub integration | Completed |
| Scheduled-trigger execution, alerts, and ADF integration | Not independently confirmed |

## Problem statement

Formula 1 datasets contain race, circuit, driver, constructor, and result information in multiple source files. The goal is to ingest this data, validate and standardize it, model it for analytics, and make it available for reporting while supporting repeatable pipeline execution.

## Technologies

- **Azure Data Lake Storage Gen2:** landing zone for raw files
- **Azure Databricks:** notebook development and distributed processing
- **Apache Spark / PySpark and Spark SQL:** ingestion and transformations
- **Delta Lake:** transactional storage for Bronze, Silver, and Gold tables
- **Unity Catalog:** catalogs, schemas, storage credentials, external locations, volumes, and access governance
- **Lakeflow Jobs:** notebook orchestration, task dependencies, and triggers
- **Databricks SQL / SQL Warehouse:** SQL analytics and dashboard workloads
- **GitHub:** source control
- **Azure Data Factory:** part of the broader course architecture; integration not yet confirmed in this implementation

## Architecture

```mermaid
flowchart TD
    A[Formula 1 CSV and JSON files] --> B[ADLS Gen2: formula1/landing]
    B --> C[Unity Catalog external location and external volume]
    C --> D[Databricks PySpark ingestion]
    D --> E[Bronze Delta tables]
    E --> F[Silver cleaned and validated Delta tables]
    F --> G[Gold fact, dimension, and reporting tables]
    G --> H[SQL analytics and dashboards]
    J[Lakeflow Jobs] -.orchestrates.-> D
    J -.orchestrates.-> F
    J -.orchestrates.-> G
    K[GitHub repository] -.versions notebook code.-> J
```

> The diagram is a logical architecture, not a verified export of the deployed Azure resources or job DAG.

## Environment and storage organization

- Storage account: `dataudemy`
- ADLS Gen2 container: `formula1`
- Source folder: `landing`
- Unity Catalog catalog: `formula1`
- Schemas: `landing`, `bronze`, `silver`, `gold`
- External volume: `formula1.landing.files`
- Volume path: `/Volumes/formula1/landing/files`
- Bronze tables: `formula1.bronze.*`
- Silver tables: `formula1.silver.*`
- Gold tables: `formula1.gold.*`

These values document the learning environment and should be parameterized for deployment elsewhere.

## Implementation steps

### 1. Land source data
Upload supplied CSV and JSON files to ADLS Gen2. Source examples include circuits, races, drivers, constructors, yearly race results, and sprint data.

### 2. Configure governed storage access
Create an Azure Databricks access connector and managed identity, grant the necessary storage data permissions, register a Unity Catalog storage credential, and create an external location. Create an external volume pointing at the landing directory.

### 3. Create Unity Catalog objects
Create the `formula1` catalog and `landing`, `bronze`, `silver`, and `gold` schemas. Configure managed storage appropriately.

### 4. Bronze: ingest raw files into Delta
- Read CSV/JSON files with PySpark.
- Define and verify explicit schemas.
- Add ingestion timestamps and source-file lineage metadata.
- Write Delta tables into `formula1.bronze`.

### 5. Silver: clean and standardize
- Read Bronze Delta tables.
- Normalize names and types; handle missing or invalid values.
- Deduplicate using appropriate business keys.
- Apply source-specific transformation rules and persist Silver Delta tables.

### 6. Gold: create analytics-ready models
- Create reusable dimensions and facts from Silver data.
- Join races and circuits to enrich race descriptions.
- Model driver and constructor performance, points, and related measures.
- Use nationality-to-region reference mapping where needed.
- Check join cardinality and the grain of each fact table, particularly for historical shared drives.

### 7. Orchestrate with Lakeflow Jobs
Notebook tasks execute through a Lakeflow Job. The successful manual run was confirmed in Databricks. The conceptual dependency order is:

```mermaid
flowchart LR
    B[Bronze notebooks] --> S[Silver notebooks]
    S --> G[Gold notebooks]
    G --> V[Validate reporting tables]
```

This is the intended layer order. Replace it with an exported screenshot of the actual job DAG and task names before describing the exact production workflow.

### 8. Build dashboards
Use curated Gold tables for Formula 1 analytics, such as driver points, constructor performance, and race trends. Dashboards have been completed; actual screenshots are not included in this repository document yet.

## Repository structure

```text
Formula-1 project/
  Analytics/
  Bronze/
  Silver/
  Gold/
  common/
  creating external location.ipynb
README.md
```

## Dashboard evidence

Add your actual dashboard screenshots under `docs/screenshots/` and then replace these placeholders:

- Driver performance dashboard: `docs/screenshots/driver-performance.png`
- Constructor performance dashboard: `docs/screenshots/constructor-performance.png`
- Lakeflow Job DAG: `docs/screenshots/lakeflow-job-dag.png`
- Successful job run: `docs/screenshots/lakeflow-success.png`

Do not use invented dashboard images as evidence of a deployed result.

## Validation checklist

- [ ] Bronze, Silver, and Gold row counts checked
- [ ] Schema, null, duplicate, and key checks documented
- [ ] Gold fact grain and join cardinality verified
- [x] Lakeflow manual run succeeded (reported)
- [ ] Scheduled trigger execution verified
- [ ] Failure alerts and retry policy tested
- [ ] All job notebook paths checked after Git migration
- [ ] Secret scan of repository and commit history completed
- [ ] Actual dashboard and job screenshots added

## Security

Never commit Azure secrets, GitHub tokens, service principal client secrets, connection strings, or credentials. Use managed identities and Databricks secret management where appropriate. If a secret was committed, revoke or rotate it immediately and remove it from Git history; deleting the current file alone is insufficient.

## Deployment note

The repository versions notebooks, but does not automatically reproduce Azure resources, Unity Catalog permissions, Delta data, SQL Warehouses, dashboards, or Lakeflow Job definitions. For reproducible deployment, consider Databricks Declarative Automation Bundles or infrastructure-as-code after exporting and validating the current configuration.

## Formula 1 Analytics Dashboards

The dashboards were developed using Gold-layer Delta tables
in Azure Databricks to analyze driver and constructor performance.

### Driver Championship Standings
![Driver Championship](docs/screenshots/Driver Championship Standings.png)

### Constructor Championship Standings
![Constructor Championship](docs/screenshots/Constructor Championship Standings.png)

### Total Points Scored by Driver
![Driver Points](docs/screenshots/Total Points Scored by Driver.png)

### Total Points Scored by Team
![Team Points](docs/screenshots/Total Points Scored by Team.png)

### Wins by Teams
![Team Wins](docs/screenshots/Wins By Teams.png)

### Driver Performance Distribution
![Driver Performance](docs/screenshots/pie chart-drivers.png)

## Author

Emani Sai Karthik | Formula 1 Azure Data Engineering learning project
