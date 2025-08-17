# Dynamic Data Ingestion to Microsoft Fabric Lakehouse

This project demonstrates how to build a dynamic ingestion pipeline that automatically uploads the **latest versions of structured data files** from an on‑premises file system into the Microsoft Fabric Lakehouse.  The pipeline uses **Dataflow Gen2** together with an **On‑Premises Data Gateway** to copy files into a Lakehouse (Bronze layer), cleans and standardizes the data in a **Silver layer** via Dataflow transformations, and finally applies **Slowly Changing Dimension (SCD) Type 1** logic using a Fabric Notebook to populate Gold tables.  A master pipeline orchestrates all stages and sends email notifications upon completion.

## Objectives

* Ingest multiple CSV files from a local folder into Microsoft Fabric Lakehouse with minimal manual intervention.
* Ensure that only the **latest version** of each file is processed, avoiding duplicate ingestion.
* Clean and deduplicate the raw data using Dataflow Gen2 transformations and write curated data to a warehouse (Silver layer).
* Apply **SCD Type 1** merge logic in PySpark to maintain up‑to‑date records in Gold tables.
* Orchestrate the entire workflow via a master pipeline, including success notifications via Office 365.

## Data Sources

The pipeline ingests five structured CSV files stored on a local VM.  These files originate from the AI Bank dataset and contain account and transactional information:

| File | Description |
| --- | --- |
| `accounts.csv` | Account master data (IDs, account types, balances) |
| `customers.csv` | Customer profiles (IDs, names, demographics) |
| `loans.csv` | Loan details (ID, customer ID, amount, terms) |
| `loan_payments.csv` | Loan repayment history |
| `transactions.csv` | Bank transaction records (deposits, withdrawals, etc.) |

## Pipeline Architecture

The solution follows a three‑layer architecture:

1. **Bronze layer – dynamic ingestion**
   * **Gateway installation & connection** – An On‑Premises Data Gateway is installed on the VM hosting the source files.  The gateway is configured in Fabric to allow Dataflow Gen2 to read from the local folder (e.g. `C:\Project‑4`).
   * **Get Metadata activity** – An initial activity lists all files in the folder using a dataset pointing to the folder path.  This produces an array of file names.
   * **ForEach activity** – Iterates over each file name (output from the Get Metadata activity).  The batch count can be set to 1 for sequential processing or increased for parallel ingestion.
   * **Copy Data activity** – Uses parameterized datasets for file path and file name to copy each file into the Fabric Lakehouse.  This forms the Bronze layer of raw data.

2. **Bronze → Silver – data cleaning**
   * **Dataflow Gen2 transformations** – The Lakehouse is selected as the source and all five raw tables are imported into a Dataflow Gen2 pipeline.
   * **Filtering & deduplication** – For each table (e.g. accounts, customers), transformations remove duplicate rows, drop blank records and replace null values (e.g. converting `null` to `0`).
   * **Writing to warehouse** – Cleaned tables are written to new tables in a Fabric warehouse, forming the Silver layer.  This process is repeated for all five datasets.

3. **Silver → Gold – SCD Type 1 processing**
   * A Fabric Notebook (`PL_SCD‑1.ipynb`) loads each Silver table using Spark and defines a corresponding Gold table if it doesn’t already exist.
   * **Metadata & hash keys** – New columns are added to track the creator/updater and timestamps; a row‑level hash key is computed using `crc32(concat_ws(...))` to detect changes.
   * **SCD Type 1 merge** – For each table, the notebook performs a merge between the Silver source and the Gold target, updating existing rows when the hash key changes and inserting new rows for new keys.
   * Results are written into Delta tables in the Lakehouse and can be queried for analytics.

4. **Master pipeline orchestration**
   * A single pipeline coordinates the **Bronze ingestion**, **Silver Dataflow** and **Gold notebook** activities.
   * An **Office 365 Outlook** activity sends a notification email when the pipeline executes successfully.

## Project Contents

| File | Description |
| --- | --- |
| `Dynamic Data Ingestion_04_Sapana.pdf` | Project report documenting the architecture, pipeline steps and configuration details. |
| `diagram.pdf` | Architecture diagram showing how the gateway, Dataflow, Lakehouse and notebook interact. |
| `PL_SCD‑1.ipynb` | Fabric Notebook implementing SCD Type 1 merge logic for all tables. |

To run this project yourself, copy your source CSV files into a local folder, install and configure the On‑Premises Data Gateway, then reproduce the pipeline in Microsoft Fabric using the steps described above.  Adjust the dataset paths and connection settings as necessary for your environment.