# Databricks E-Commerce Data Engineering Project


<img width="1906" height="680" alt="image" src="https://github.com/user-attachments/assets/8c3b85f3-fdb3-4539-be10-d758ceee4829" />


## 1. Project overview

This project implements an end-to-end E-commerce data engineering workflow on Azure Databricks. It ingests source Parquet files from Azure Data Lake Storage Gen2 (ADLS Gen2), processes them through Bronze and Silver layers, and builds Gold-layer customer/product dimensions and an orders fact table.

The project uses:
- Azure Data Lake Storage Gen2 for file storage.
- Azure Databricks and Apache Spark / PySpark for data processing.
- Auto Loader (`cloudFiles`) for incremental file ingestion.
- Delta Lake for Silver and Gold tables.
- Unity Catalog for catalog/schema/table organization and governance.
- Databricks Jobs/Workflows for task orchestration.
- SQL and Python UDFs for reusable transformations.
- Delta Lake `MERGE` for upsert operations.
- A Gold product pipeline using DLT-style decorators and SCD Type 2 change application.

> This README is based on the supplied project notebooks and the workflow screenshot. Items marked as checks are observations that should be validated before presenting the project as production-ready.

## 2. Architecture

### Storage layout

The notebooks refer to these ADLS Gen2 containers and paths:

```text
dbetestorageaccount
├── source/
│   ├── orders/
│   ├── customers/
│   └── products/
├── bronze/
│   ├── orders/
│   ├── customers/
│   ├── products/
│   ├── regions/
│   └── checkpoint_<dataset>/
├── silver/
│   ├── orders/
│   ├── customers/
│   ├── products/
│   └── regions/
└── gold/
    ├── DimCustomers/
    └── FactOrders/
```

The project also uses Unity Catalog three-level names under catalog `databricks_cata`, with `bronze`, `silver`, and `gold` schemas.

### Medallion layers

- **Source:** Incoming files from upstream systems.
- **Bronze:** Raw ingested data, written as Parquet.
- **Silver:** Cleaned and transformed datasets, written as Delta tables.
- **Gold:** Business-oriented dimensions and facts for analytics.

## 3. Workflow orchestration

The supplied Databricks Workflow screenshot shows this task flow:

1. `Parameters` supplies the dataset list.
2. `Bronze_autoLoader_iteration` runs the generic Bronze ingestion notebook for each dataset.
3. Silver tasks process orders, products, and customers:
   - `Silver_Orders`
   - `Silver_Products`
   - `Silver_Customers`
4. Gold tasks build dimensions:
   - `Gold_Customers`
   - `Gold_Products`
5. `Fact_orders` builds the Gold orders fact table after the required dimensions are available.

The workflow graph indicates dependencies between Bronze ingestion, Silver transformations, Gold dimensions, and the final fact table. The exact task settings, retry policy, schedule, and cluster configuration are not included in the supplied files.

## 4. Notebook-by-notebook implementation

### `parameters.py` — Dynamic dataset parameters

Defines a list of datasets:

- `orders`
- `customers`
- `products`

It publishes this list as a Databricks task value named `output_datasets`. This supports passing a common dataset list to a downstream task for iteration.

### `bronze_layer.py` — Dynamic Bronze ingestion with Auto Loader

- Defines a text widget named `file_name`.
- Reads the selected dataset name from the widget.
- Uses `spark.readStream.format("cloudFiles")` with `cloudFiles.format = parquet`.
- Reads from `source/<file_name>`.
- Writes incoming records to `bronze/<file_name>` in Parquet format using append mode.
- Uses `trigger(once=True)` to process the available input as a one-time triggered streaming run, then stop.
- Reads the resulting Bronze Parquet data back for display.

The notebook currently uses `checkpoint_<file_name>` for both `cloudFiles.schemaLocation` and `checkpointLocation`. These are distinct types of metadata and should use separate directories, for example `schema_<file_name>` and `stream_checkpoint_<file_name>`.

### `Silver_Customers.py` — Customer cleansing and transformation

- Reads customer Parquet data from Bronze.
- Drops `_rescued_data`.
- Extracts the email domain using `split(email, "@")[1]`.
- Groups customers by email domain and counts customer IDs.
- Creates filtered DataFrames for Gmail, Hotmail, and Yahoo domains.
- Combines `first_name` and `last_name` into `full_name`, then drops the original name columns.
- Writes the transformed data to the Silver ADLS path in Delta format with overwrite mode.
- Registers `databricks_cata.silver.customers_silver` at that Delta location.

### `Silver_Products.py` — Product cleansing and reusable SQL functions

- Reads product Parquet data from Bronze and drops `_rescued_data`.
- Creates a temporary view named `products`.
- Creates a SQL UDF `databricks_cata.bronze.discount_func(price DOUBLE)` that returns `price * 0.90`.
- Demonstrates calling the SQL UDF in SQL and from PySpark using `expr()`, creating `discounted_price`.
- Defines a Python-language SQL UDF `upper_func` to uppercase a brand string and demonstrates calling it in SQL.
- Writes product data to the Silver Delta location and registers `databricks_cata.silver.products_silver`.

Note: the notebook displays the discounted-price transformation, but the final write uses `df`. Confirm whether the transformed `df` is the version intended for persistence and whether the Python UDF output should also be included.

### `Silver_Orders.py` — Order cleansing, timestamps, and window functions

- Reads orders from Bronze Parquet.
- Displays and inspects the schema.
- Drops `_rescued_data`.
- Converts `order_date` to a timestamp.
- Extracts the order year.
- Demonstrates `dense_rank()`, `rank()`, and `row_number()` over windows partitioned by year and ordered by descending `total_amount`.
- Defines a Python class with methods that apply these window functions.
- Writes the base `df` to Silver in Delta format and registers `databricks_cata.silver.orders_silver`.

Note: the window-function results are demonstrated in `df1`, but the write operation uses `df`. If the ranking columns are intended to be part of the Silver table, write the transformed DataFrame instead.

### `Silver_Regions.py` — Region cleansing

- Reads `databricks_cata.bronze.regions`.
- Drops `_rescued_data`.
- Writes the region data to the Silver Delta location.
- Registers `databricks_cata.silver.regions_silver`.

Check: after writing regions, the notebook reads the Silver `products` path into `df`. This appears inconsistent with the Regions notebook and should be verified; it may be an accidental path reference.

### `Gold_Customers.py` — Customer dimension and surrogate keys

- Reads `databricks_cata.silver.customers_silver`.
- Removes duplicate rows by `customer_id`.
- Reads `init_load_flag` from a Databricks widget.
- For incremental loads, reads existing customer dimension keys and audit dates from `databricks_cata.gold.DimCustomer`; for initial loads, creates an empty comparison DataFrame.
- Left-joins Silver customers to existing Gold customers by `customer_id` to separate existing and new records.
- Preserves existing surrogate keys for matched customers and refreshes their `update_date`.
- Assigns `create_date` and `update_date` timestamps to new records.
- Generates new `DimCustomerKey` values using `monotonically_increasing_id()`, offset by the current maximum surrogate key.
- Unions new and existing records.
- On initial load, writes the Delta dimension table to the Gold path and registers it as `databricks_cata.gold.DimCustomer`.
- On incremental load, attempts a Delta `MERGE`.

Important check: the incremental `MERGE` condition uses aliases `t` and `s`, but the DataFrames are aliased as `trg` and `src`. Align the aliases in the merge condition with the aliases actually defined. Also validate surrogate-key generation for repeatability and concurrent runs before production use.

### `Gold_Products.py` — Product dimension pipeline and SCD Type 2

- Imports `dlt` and PySpark functions.
- Defines data-quality expectations for non-null `product_id` and `product_name`.
- Defines a streaming table named `DimProducts_Stage`.
- Reads from `databricks_cata.silver.products_silver`.
- Defines a streaming view named `DimProducts_View`.
- Creates a target streaming table named `DimProducts`.
- Calls `dlt.apply_changes` using `product_id` as the key and `product_id` as the sequence column, with SCD Type 2 storage.

Checks:
- The expectation dictionary currently uses `rule_1` and `rule_2` as unquoted names. They should be string keys, for example `"rule_1"` and `"rule_2"`.
- The `DimProducts_View` function should return its DataFrame.
- Confirm that the `LIVE` references and `dlt.apply_changes` syntax match the Databricks pipeline runtime/version being used.
- A sequence column should represent change ordering (such as an update timestamp or source sequence), not automatically the product ID unless that is genuinely the intended ordering.

### `Gold_Orders.py` — Orders fact table

- Reads Silver orders.
- Reads the customer dimension's `DimCustomerKey` and customer business key.
- Reads product dimension identifiers.
- Joins orders to customer and product dimensions.
- Drops the business-key join helper columns and source customer/product IDs from the resulting fact DataFrame.
- Checks whether `databricks_cata.gold.FactOrders` exists.
- If it exists, performs a Delta `MERGE` using order ID, customer dimension key, and product dimension key as the match condition, updating matched rows and inserting unmatched rows.
- If it does not exist, writes a Delta table at the Gold `FactOrders` path and registers the table.

Checks:
- The import statement in the supplied file has a typo: `impport` should be `import`.
- The product dimension lookup currently selects `product_id` as `DimProductKey`. Confirm that the Gold product dimension has a generated surrogate key and use that key if so.
- The join and merge keys should be validated against the intended grain of the fact table (what one row in `FactOrders` represents).

## 5. Concepts demonstrated

- **Unity Catalog:** Organizes data under catalog → schema → table.
- **Medallion Architecture:** Separates raw, cleaned, and analytics-ready data into Bronze, Silver, and Gold.
- **Auto Loader:** Incrementally discovers and ingests new files from cloud storage.
- **Structured Streaming:** Reads and writes data through streaming APIs.
- **Schema location:** Stores Auto Loader schema information.
- **Checkpoint location:** Stores streaming progress and recovery metadata.
- **Delta Lake:** Provides transactional table storage.
- **SQL UDF / Python UDF:** Encapsulates reusable business logic.
- **Window functions:** Demonstrates ranking within year-based partitions.
- **Surrogate keys:** Generates a warehouse key for the customer dimension.
- **SCD Type 2:** Tracks historical product dimension changes in the product pipeline.
- **MERGE / UPSERT:** Updates matching fact records and inserts new records.
- **Databricks Workflows:** Orchestrates notebook tasks and dependencies.

## 6. Suggested repository structure

```text
databricks-ecommerce-data-engineering/
├── README.md
├── notebooks/
│   ├── parameters.py
│   ├── bronze_layer.py
│   ├── Silver_Customers.py
│   ├── Silver_Orders.py
│   ├── Silver_Products.py
│   ├── Silver_Regions.py
│   ├── Gold_Customers.py
│   ├── Gold_Products.py
│   └── Gold_Orders.py
└── docs/
    └── workflow-architecture.png
```

## 7. Before publishing or calling this production-ready

Review these items:

1. Separate Auto Loader `schemaLocation` and streaming `checkpointLocation`.
2. Fix the `Gold_Orders.py` import typo (`impport`).
3. Fix the `Gold_Customers.py` MERGE alias mismatch.
4. Quote the expectation dictionary keys in `Gold_Products.py`.
5. Return the DataFrame from `DimProducts_View`.
6. Verify the product SCD Type 2 sequence column.
7. Verify the product dimension surrogate key is used in the fact table.
8. Check the Silver Regions notebook's read path.
9. Decide whether the transformations demonstrated in Silver Orders and Silver Products should be included in the persisted Delta outputs.
10. Move environment-specific storage account names and paths into parameters or configuration rather than hard-coding them.

## 8. How to publish to GitHub

1. Create a new GitHub repository, for example `databricks-ecommerce-data-engineering`.
2. Download or extract this project folder locally.
3. Add this README at the repository root.
4. Arrange the notebooks under `notebooks/` and the workflow screenshot under `docs/`.
5. Open a terminal in the repository folder and run:

```bash
git init
git add .
git commit -m "Initial commit: Databricks e-commerce data engineering project"
git branch -M main
git remote add origin https://github.com/<your-username>/databricks-ecommerce-data-engineering.git
git push -u origin main
```

Replace `<your-username>` with your GitHub username and use the repository URL shown by GitHub.

Alternatively, use GitHub's web interface: create a repository, choose **Add file → Upload files**, drag in the project files, and commit the upload.

## 9. Security note

Before pushing, search the notebooks for secrets, access keys, SAS tokens, passwords, personal data, and environment-specific identifiers. Do not commit credentials. Storage account names and container paths are configuration details; consider replacing them with placeholders or parameters if the repository will be public.
