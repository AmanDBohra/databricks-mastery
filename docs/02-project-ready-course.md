# Databricks: Beginner → Project-Ready Data Engineer in 6 Hours

**One continuous project: "ShopHub" — an enterprise E-Commerce Data Platform.**
Everything below builds the *same* platform, layer by layer, the way a real team would.

> **How to use this guide.** Read a module, then do its tasks *before* reading the solution (solutions are collapsed under "SOLUTION" headers — cover them). Take the checkpoint honestly. Don't advance past a module scoring under 70. The final section scores you /200.
>
> **Your calibration:** beginner across SQL/Python/PySpark, no Spark, Databricks **Free Edition**, aiming at the full DE→Architect ladder. So: I define syntax the first time, teach the Spark engine from zero, build on **managed tables + Volumes** (what Free Edition supports), and teach **External Locations / Storage Credentials / classic cluster tuning as "design-only"** — flagged `[DESIGN-ONLY on Free Edition]` — because interviews test them even though you can't click them here.

---

## The 80/20: what actually earns your salary

Ignore the 80% of Databricks features nobody touches. These are the muscles a working DE uses weekly:

1. Read data → shape it with the DataFrame API → write **Delta**.
2. Organize storage as **Bronze / Silver / Gold** (Medallion).
3. Load **incrementally** (only new/changed data), not full reloads.
4. **MERGE** for upserts; **SCD1/SCD2** for dimensions; handle **CDC**.
5. **Auto Loader + Structured Streaming** for file/event ingestion.
6. Govern with **Unity Catalog**: catalogs/schemas/tables/volumes, **GRANTs**, **secrets**.
7. Enforce **data quality**; **log/monitor**; handle **errors** so pipelines are **idempotent**.
8. **Parameterize**, put in Git, deploy **DEV→TEST→PROD** via **Asset Bundles**, schedule as **Jobs/Workflows**.
9. **Tune**: read the Spark UI, kill shuffles/skew, fix small files, OPTIMIZE.

If you can do those nine, you can hold down a Databricks DE seat. That is the whole course.

## The plain-English picture (read this before anything technical)

Think of a **factory that turns raw deliveries into finished products on a shelf**:

```
   DELIVERIES (raw data: files, API, database changes)
        │  trucks drop boxes at the dock
        ▼
   RAW WAREHOUSE  = BRONZE   (store exactly as received, touch nothing)
        │  inspect, clean, sort, remove damaged goods
        ▼
   CLEAN WAREHOUSE = SILVER  (trustworthy, de-duplicated, validated)
        │  assemble into sellable products
        ▼
   SHELF = GOLD              (ready-to-use business datasets)
        │
        ▼
   CUSTOMERS = BI / Analytics / ML
```

And the people/machines running the factory:
```
SPARK        = the giant engine that processes huge volumes by splitting work across many workers
DRIVER       = the shift manager (plans the work, hands out tasks, collects results)
EXECUTORS    = the workers (each processes one pile/partition of data at a time)
DELTA        = the warehouse's logbook — every change is recorded, so you can undo and audit
UNITY CATALOG= the security guard + library index (who may enter which room, where everything is)
WORKFLOW/JOB = the assembly line that runs the steps in order, automatically, on schedule
AUTO LOADER  = the dock clerk who only opens NEW boxes, never re-counts yesterday's
```

The 6 hours map onto the factory like this:
```
HOUR 1  Learn the engine (Spark) and the building (Databricks)       → "how work gets done"
HOUR 2  The logbook (Delta) + the 3 warehouses (Bronze/Silver/Gold)  → "where data lives & changes"
HOUR 3  The loading dock (ingestion, incremental, CDC, streaming)    → "how data arrives"
HOUR 4  The guard + inspectors (Unity Catalog, security, quality)    → "keeping it safe & correct"
HOUR 5  The assembly line + shipping (Workflows, CI/CD, tuning)      → "running it in production"
HOUR 6  Your first shift (tickets, incidents, interview, capstone)   → "doing the real job"
```

Every technical term below is introduced this way: **analogy → simple words → picture → the real term → code → your turn.** Keep the factory in mind and the jargon stops being scary.

---
---

# HOUR 1 / 6 — DATABRICKS + SPARK FOUNDATION

**What I will learn:** how a Databricks workspace is wired, and *how Spark actually executes a job* (this is the foundation for every tuning/troubleshooting skill later).
**What I will build:** three raw datasets (customers, products, orders) and the first real transformations — clean, join, aggregate.
**What I must be able to do afterward:** navigate the platform vocabulary, explain driver/executor/lazy-eval/DAG in my own words, and write ~15 core DataFrame operations without looking them up.

## 1.1 Databricks architecture — the mental model

```
User
 │
 ▼
Databricks Workspace  ── UI: notebooks, Catalog Explorer, Jobs, SQL editor, Repos
 │
 ▼
Compute  ── where code runs: Clusters (classic) OR Serverless OR SQL Warehouse
 │
 ▼
Spark (engine)  ── distributes the work across machines
 │
 ▼
Delta Lake  ── the table format on top of files (ACID, versioned)
 │
 ▼
Unity Catalog  ── governance: who-can-touch-what, catalog→schema→table
 │
 ▼
Tables  ── what analysts/BI actually query
```

Each piece, in one honest sentence:

- **Workspace** — your browser home for notebooks, data, jobs. It does *not* run code itself; it sends code to compute.
- **Compute** — the machines. Three flavors you'll meet:
  - **Classic cluster**: a set of VMs you (or the platform team) size and start. You see every knob. `[DESIGN-ONLY on Free Edition — serverless only]`
  - **Serverless**: Databricks manages the VMs; you just run. Starts in seconds. Free Edition is serverless.
  - **SQL Warehouse**: compute optimized purely for SQL/BI dashboards (Photon-backed). Analysts point Power BI/Tableau at it.
- **Notebook** — a file of cells (Python/SQL/Scala/R), each runs on the attached compute. Your main dev surface.
- **Job / Workflow** — a *scheduled, non-interactive* run of notebooks/scripts. Production runs here, not in notebooks you click.
- **Repos / Git** — notebooks backed by a Git repo (GitHub/Azure DevOps). This is how real code is versioned.
- **Catalog Explorer** — the UI tree for browsing Unity Catalog (catalogs → schemas → tables/volumes).
- **Unity Catalog (UC)** — the governance layer: one place that controls permissions, lineage, and naming (`catalog.schema.table`) across the whole account.
- **Volume** — a UC-governed *folder* for **files** (CSVs, JSON, images, model files) — the governed replacement for the old DBFS. Tables hold rows; Volumes hold files.
- **Schema (a.k.a. database)** — a folder of tables inside a catalog.
- **Table** — rows of data, almost always a **Delta** table.

> **Interviewer's favorite:** "What's the difference between a cluster and a SQL Warehouse?" — Both are compute. A general cluster runs arbitrary code (PySpark, Python, ML). A SQL Warehouse runs only SQL and is tuned/auto-scaled for concurrent BI queries with Photon. You put pipelines on clusters/jobs; you put dashboards on warehouses.

## 1.2 Spark fundamentals — the part everyone skips and then can't troubleshoot

Spark exists because one machine can't process terabytes. Spark splits the data and the work across many machines and coordinates them.

```
          Driver  (the brain: plans the work, holds the DAG, schedules tasks)
            │  sends tasks to ↓
   ┌────────┼─────────┐
   ▼        ▼         ▼
Executor  Executor  Executor   (the muscle: each runs tasks on its slice of data, in parallel)
```

- **Driver** — runs your `main`/notebook, builds the plan, hands tasks to executors, collects results. One per application.
- **Executor** — a JVM process on a worker machine. Does the actual compute on **partitions** of data. Each executor has **cores** → each core runs one **task** at a time.
- **Partition** — a chunk of your data. Spark's unit of parallelism: N partitions = up to N tasks running at once. Too few = underused cluster; too many tiny ones = scheduling overhead.
- **DataFrame** — a distributed table of rows with a schema. Your primary API. (An **RDD** is the lower-level, un-typed, no-schema ancestor — you will almost never write RDD code; just know DataFrames compile *down* to it.)
- **SparkSession** — your entry point, pre-created in every notebook as `spark`. `spark.read...`, `spark.sql(...)`.

### Transformations vs actions, and lazy evaluation (the single most important concept in Spark)

- A **transformation** describes a change and returns a *new* DataFrame. It does **not run**. Examples: `select`, `filter`, `withColumn`, `join`, `groupBy`, `distinct`.
- An **action** forces Spark to actually execute everything queued up and produce a result/side-effect. Examples: `count`, `show`, `collect`, `write`, `take`, `display`.

**Lazy evaluation**: Spark records your transformations as a recipe (the **DAG** — directed acyclic graph of steps) and runs *nothing* until an action asks for output. Then it optimizes the whole recipe at once (via the **Catalyst optimizer**) and executes.

Walk through exactly what happens here:

```python
df = spark.read.csv("/Volumes/.../orders.csv", header=True)   # transformation → nothing runs
df2 = df.filter("amount > 0")                                  # transformation → nothing runs
df3 = df2.groupBy("customer_id").count()                       # transformation → nothing runs
df3.count()                                                    # ACTION → NOW Spark runs the whole chain
```

Only at `.count()` does Spark: build the DAG → let Catalyst reorder/prune it (e.g., push the filter down so less data is read, drop unused columns) → split into **stages** (a stage boundary = a **shuffle**, i.e. data must move between machines, as `groupBy` requires) → split each stage into **tasks** (one per partition) → run tasks on executors.

**Job → Stages → Tasks** hierarchy:
- **Job** = everything triggered by one action.
- **Stage** = a group of tasks that can run without moving data across the network. A new stage starts wherever a **shuffle** is needed (groupBy, join, distinct, repartition).
- **Task** = work on one partition by one core. The smallest unit.

> **Why you care (the payoff):** every performance problem later — "my job is slow" — is read as *which stage, how big is the shuffle, is one task doing all the work (skew)?* You cannot troubleshoot Spark without this model. Beginners who skip it stay stuck forever.

> **Common production mistake:** calling `.count()` or `.collect()` "just to check" inside a pipeline. Each is a full job over all the data, and `collect()` pulls everything to the driver and can **OOM the driver**. In production you check row counts you already computed, not by re-scanning.

## 1.3 PySpark essentials — the ~20 operations you'll use constantly

Setup every notebook starts with:

```python
from pyspark.sql import functions as F          # the function library: F.col, F.when, F.sum, ...
from pyspark.sql.types import *                  # types for explicit schemas
```

Reading & writing:

```python
df = (spark.read
        .option("header", True)
        .option("inferSchema", True)       # convenient in dev; in PROD give an explicit schema (see below)
        .csv("/Volumes/shophub/landing/files/customers.csv"))

df.write.format("delta").mode("overwrite").saveAsTable("shophub.bronze.customers")
# modes: overwrite (replace), append (add), error (fail if exists), ignore (skip if exists)
```

The core DataFrame verbs (with what each does):

```python
df.select("customer_id", "name")                      # keep columns
df.select(F.col("name").alias("customer_name"))       # rename inline with alias
df.filter(F.col("amount") > 0)                        # keep rows; .where() is an identical alias
df.withColumn("amount_usd", F.col("amount") * 1.0)    # add/replace a column
df.withColumnRenamed("name", "customer_name")         # rename a column
df.drop("ssn")                                        # remove a column
df.withColumn("amount", F.col("amount").cast("double"))   # change type
df.select(F.when(F.col("amount") > 1000, "high").otherwise("normal").alias("tier"))  # CASE WHEN
df.join(other, on="customer_id", how="inner")         # inner|left|right|outer|left_anti|left_semi
df.groupBy("customer_id").agg(F.sum("amount").alias("total"), F.count("*").alias("orders"))
df.orderBy(F.col("total").desc())                     # sort
df.distinct()                                         # unique full rows
df.dropDuplicates(["order_id"])                       # unique by key(s) — keeps first seen
df1.unionByName(df2)                                  # stack rows (unionByName matches by column name — safer than union)
df.select(F.explode("items").alias("item"))           # one array row → many rows
df.coalesce(1)                                        # DECREASE partitions, no shuffle (use to write fewer files)
df.repartition(8, "customer_id")                      # set partitions, WITH shuffle (use to parallelize/spread)
```

Essentials beginners always need:

```python
# functions & aliases
df.select(F.upper("name").alias("name_upper"), F.length("name").alias("name_len"))

# null handling
df.filter(F.col("email").isNotNull())
df.na.fill({"amount": 0, "country": "UNKNOWN"})       # replace nulls
df.na.drop(subset=["customer_id"])                    # drop rows null in key

# string functions
F.trim(F.col("name")); F.lower("email"); F.regexp_replace("phone", "[^0-9]", "")
F.split("full_name", " "); F.concat_ws("-", "year", "month", "day")

# date functions
F.to_date("order_date", "yyyy-MM-dd"); F.current_date(); F.datediff(F.current_date(), "order_date")
F.year("order_date"); F.month("order_date"); F.date_format("order_date", "yyyy-MM")

# window functions (ranking/running totals WITHOUT collapsing rows — critical for SCD2 & dedup later)
from pyspark.sql.window import Window
w = Window.partitionBy("customer_id").orderBy(F.col("order_ts").desc())
df.withColumn("rn", F.row_number().over(w))           # 1 = latest order per customer
```

> **Explicit schema in production (why `inferSchema` is a dev-only crutch):** inferring reads the file twice and can guess types wrong (a zip code "02115" becomes an int, losing the leading zero). In PROD you declare the schema:
> ```python
> schema = StructType([
>     StructField("customer_id", StringType(), False),
>     StructField("name",        StringType(), True),
>     StructField("amount",      DoubleType(), True),
> ])
> df = spark.read.schema(schema).option("header", True).csv(path)
> ```

### SQL vs PySpark — you need both; here's when each wins

Databricks runs both, interchangeably, on the same tables. Same engine (Catalyst), same performance.

```sql
-- SQL
SELECT customer_id, SUM(amount) AS total
FROM shophub.silver.orders
WHERE amount > 0
GROUP BY customer_id;
```

```python
# PySpark — identical result
(spark.table("shophub.silver.orders")
   .filter("amount > 0")
   .groupBy("customer_id")
   .agg(F.sum("amount").alias("total")))
```

Rule of thumb from real teams: **SQL** for set-based transformations, aggregations, and anything analysts/AEs will maintain (readable, declarative). **PySpark** when you need loops/parameters/reuse, complex multi-step logic, UDFs, dynamic column handling, or to build reusable framework functions. Most Silver/Gold business logic is written in SQL; most ingestion/framework/orchestration code is PySpark.

## 1.4 Hour 1 Hands-on — build ShopHub's first raw tables

We'll create tiny inline datasets so you can run this *anywhere*, even without files. (On Free Edition this runs as-is on serverless.)

```python
from pyspark.sql import functions as F

customers = spark.createDataFrame(
    [(1,"Asha Rao","asha@x.com","Mumbai"),
     (2,"Ken Lee"," ken@x.com ","  Pune "),
     (3,"Mara Ali",None,"Delhi"),
     (2,"Ken Lee","ken@x.com","Pune")],              # note: id 2 is duplicated
    ["customer_id","name","email","city"])

products = spark.createDataFrame(
    [(10,"Keyboard",999.0),(11,"Mouse",499.0),(12,"Monitor",-1.0)],  # note: bad price -1
    ["product_id","product_name","price"])

orders = spark.createDataFrame(
    [(1001,1,10,2,"2026-10-01"),(1002,2,11,1,"2026-10-01"),
     (1003,3,12,1,"2026-10-02"),(1004,1,11,5,"2026-10-02"),
     (1005,9,10,1,"2026-10-02")],                    # note: customer 9 doesn't exist
    ["order_id","customer_id","product_id","qty","order_date"])
```

### Tasks (attempt before peeking)

**Task 1 (read/shape):** From `customers`, produce a cleaned DataFrame: trim whitespace from `name`/`email`/`city`, lowercase `email`, drop exact duplicate rows, and drop rows where `email` is null. How many rows remain?

**Task 2 (transform/filter):** From `products`, flag invalid prices (`price <= 0`) into a column `is_valid`, then return only the valid products.

**Task 3 (join/aggregate):** Join `orders` to the *cleaned* products (valid only) and to customers, compute `line_total = qty * price`, then produce total revenue per city. Which city leads, and what happened to the order from customer 9 and the order for the invalid product?

<details><summary><b>SOLUTION — Hour 1 tasks</b></summary>

```python
# Task 1
cust_clean = (customers
    .withColumn("name",  F.trim("name"))
    .withColumn("email", F.lower(F.trim("email")))
    .withColumn("city",  F.trim("city"))
    .dropDuplicates()                 # exact-duplicate id 2 row collapses → 3 rows
    .filter(F.col("email").isNotNull()))   # drops Mara (null email) → 2 rows remain
# Answer: 2 rows (Asha, Ken). Mara dropped for null email.

# Task 2
prod_flagged = products.withColumn("is_valid", F.col("price") > 0)
prod_valid   = prod_flagged.filter("is_valid")     # Monitor (-1) removed

# Task 3
rev = (orders
    .join(prod_valid, "product_id", "inner")       # inner drops product 12 order (1003)
    .join(cust_clean, "customer_id", "inner")       # inner drops customer 9 order (1005) and any order whose customer was dropped
    .withColumn("line_total", F.col("qty") * F.col("price"))
    .groupBy("city").agg(F.sum("line_total").alias("revenue"))
    .orderBy(F.col("revenue").desc()))
rev.show()
# Order 1003 (invalid product) and 1005 (nonexistent customer 9) are silently dropped by the INNER joins.
```

**The production lesson hiding in Task 3:** inner joins *silently delete* unmatched rows — order 1003 and 1005 vanished with no error. In a real pipeline that's a data-loss bug. This is *exactly* why Bronze keeps everything raw and why Silver quarantines bad rows instead of dropping them (Hour 4). "Where did my revenue go?" incidents are usually a silent inner join.
</details>

## HOUR 1 CHECKPOINT

**Knowledge:** (1) What's the difference between a transformation and an action? (2) What creates a new *stage*? (3) Why is `collect()` dangerous in production?
**Coding:** Given `orders`, write PySpark to get, per customer, their *latest* order_date and number of orders. (Hint: `groupBy` + `F.max`/`F.count`, or a window.)
**Architecture:** Why does Databricks separate *compute* from *storage*? (One reason that matters for cost.)
**Production scenario:** A teammate's notebook cell with `df.filter(...)` "returns instantly" but `df.count()` "takes 4 minutes." They think `filter` is fast and `count` is slow. What's actually happening?
**Interview:** "Explain lazy evaluation and why it helps performance."

<details><summary>Checkpoint answers</summary>

- Transformation = lazy recipe step (new DataFrame, no execution); action = triggers execution and returns/writes a result. New stage = a **shuffle** (groupBy/join/distinct/repartition) forces data across the network. `collect()` pulls *all* rows to the driver → OOM risk; use it only for tiny results.
- Coding: `orders.groupBy("customer_id").agg(F.max("order_date").alias("last_order"), F.count("*").alias("n_orders"))`.
- Compute/storage separation: you can turn compute **off** (stop paying) while data persists cheaply in object storage, and scale compute up/down independently of data size. Cost + elasticity.
- Scenario: `filter` is a transformation — it ran *nothing*, hence "instant." `count` is the first **action**, so it executes the *entire* chain (read + filter + count) — that's the 4 minutes. The filter isn't fast; it just hadn't run.
- Lazy eval: Spark defers execution until an action, so it sees the *whole* query and lets Catalyst optimize globally (pushdown filters, prune columns, reorder joins) instead of naively running each step.

**Score /100:** Knowledge 30, Coding 30, Architecture 15, Scenario 15, Interview 10. Weak area = anything you guessed. **Do not advance below 70.**
</details>

---
---

# HOUR 2 / 6 — DELTA LAKE + MEDALLION ARCHITECTURE

**What I will learn:** why Delta (not plain Parquet) is the backbone of every Databricks platform, and how data flows Bronze→Silver→Gold.
**What I will build:** ShopHub's full catalog/schema layout, the Bronze/Silver/Gold tables, and the core upsert patterns: MERGE, SCD1, SCD2.
**What I must be able to do afterward:** explain ACID/time-travel/schema-enforcement, decide what logic belongs in which layer, and write a correct SCD2 merge from scratch.

## 2.1 Delta Lake — what it is and why it exists

A **Delta table** is just **Parquet files + a transaction log**:

```
/.../orders/
  part-0001.snappy.parquet      ← actual data (columnar)
  part-0002.snappy.parquet
  _delta_log/
    00000000000000000000.json   ← commit 0: "added part-0001, part-0002"
    00000000000000000001.json   ← commit 1: "removed part-0001, added part-0003" (an UPDATE)
    ...
```

Plain Parquet is *just files* — no transactions, no updates, no history, no schema guarantees. Delta adds a **transaction log** (`_delta_log`) that records every change as an ordered, atomic commit. That one addition gives you everything below.

- **ACID transactions** — a write either fully commits or not at all; concurrent readers never see a half-written table. Plain Parquet can't promise this (a reader can catch files mid-write).
- **Transaction log** — the ordered list of commits *is* the source of truth for which files make up the table "now." Reading the table = read the log, learn the current file set, read those files.
- **Time travel** — because every version is logged, you can query the past:
  ```sql
  SELECT * FROM shophub.bronze.orders VERSION AS OF 5;
  SELECT * FROM shophub.bronze.orders TIMESTAMP AS OF '2026-10-01';
  RESTORE TABLE shophub.bronze.orders TO VERSION AS OF 5;   -- undo a bad load
  ```
- **Schema enforcement** — Delta rejects a write whose columns/types don't match (no accidental garbage). 
- **Schema evolution** — when you *mean* to add columns: `.option("mergeSchema", "true")` (or `ALTER TABLE ... ADD COLUMN`).
- **DML you can't do on Parquet:** `UPDATE`, `DELETE`, and `MERGE` (upsert).
- **Table maintenance:**
  - `OPTIMIZE table` — compacts many small files into few right-sized ones (fixes the "small file problem").
  - `OPTIMIZE table ZORDER BY (col)` — co-locates data by a high-cardinality filter column so Spark skips more files (data skipping). `[Partial on Free Edition — concept is interview-critical]`
  - `VACUUM table RETAIN 168 HOURS` — physically deletes old unreferenced files (default retention 7 days; **don't lower it blindly** — it breaks time travel and can corrupt readers/streams relying on old versions).

> **The #1 interview question of this whole topic — "Delta vs Parquet?"** Parquet is a file format: columnar, compressed, but static (no transactions, no updates, no history, no schema guarantees). Delta = Parquet data files **+ a transaction log** that adds ACID, time travel, schema enforcement/evolution, and UPDATE/DELETE/MERGE. Every Databricks table should be Delta unless you have a specific reason not to.

> **What happens internally on a write** (say an UPDATE of 10 rows): Delta does **copy-on-write** — it reads the Parquet file(s) containing those rows, writes *new* Parquet files with the changes applied, then atomically commits a log entry that removes the old files and adds the new ones. Old files stay on disk (that's what powers time travel) until `VACUUM` removes them. This is why a tiny update can rewrite whole files — and why too-small files hurt.

## 2.2 Medallion Architecture — Bronze / Silver / Gold

```
   SOURCES (CSV/JSON/API/CDC/stream)
            │
            ▼
   BRONZE  — raw, as-ingested, append-only. Add metadata (source file, ingest time). NO business logic.
            │   "land everything, change nothing"
            ▼
   SILVER  — cleaned, typed, deduplicated, validated, conformed/joined. One row = one real-world fact.
            │   "the trustworthy, query-ready truth"
            ▼
   GOLD    — business-level aggregates & dimensional models for BI/ML. Narrow, fast, purpose-built.
            │   "answers to business questions"
            ▼
       BI / SQL / Analytics / ML
```

Why three layers (this is the architecture question):

- **Bronze exists** so you have a faithful, replayable copy of source. If Silver logic has a bug, you *reprocess from Bronze* instead of re-pulling from source systems (which may not even keep history). Bronze = your safety net + audit trail. Rule: **never transform in Bronze**, only add ingestion metadata.
- **Silver exists** to make data *trustworthy and reusable*: fix types, trim/standardize, dedupe on business keys, quarantine bad rows, resolve CDC into current state, join reference data. Many Gold tables read from the *same* Silver — build the clean truth once.
- **Gold exists** to serve *specific* consumers fast: pre-aggregated daily sales, a customer-360, a star schema. Gold is shaped by the question, often denormalized, small, and read-heavy. Rule: **no raw cleanup in Gold** — if you're trimming strings in Gold, that belonged in Silver.

What does **not** belong where: no business rules in Bronze; no raw parsing/cleanup in Gold; heavy dedup/CDC resolution lives in Silver, not smeared across layers.

## 2.3 Build ShopHub's catalog

```sql
CREATE CATALOG IF NOT EXISTS shophub;
CREATE SCHEMA  IF NOT EXISTS shophub.bronze;
CREATE SCHEMA  IF NOT EXISTS shophub.silver;
CREATE SCHEMA  IF NOT EXISTS shophub.gold;
-- a Volume to land raw files (governed folder):
CREATE VOLUME  IF NOT EXISTS shophub.bronze.landing;   -- files go to /Volumes/shophub/bronze/landing/
```

Target tables:

```
bronze.customers   bronze.products   bronze.orders        (raw + _ingest_ts, _source_file)
silver.customers   silver.products   silver.orders        (clean, typed, deduped, valid)
silver.dim_customer                                        (SCD2 history of customers)
gold.daily_sales   gold.customer_sales   gold.product_sales (aggregates)
```

Bronze ingestion pattern (note: add metadata, don't transform):

```python
from pyspark.sql import functions as F

bronze_orders = (spark.read.option("header", True).csv("/Volumes/shophub/bronze/landing/orders/")
    .withColumn("_ingest_ts",  F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path")))   # built-in file metadata
bronze_orders.write.format("delta").mode("append").saveAsTable("shophub.bronze.orders")
```

## 2.4 MERGE — the upsert workhorse

MERGE updates rows that exist and inserts rows that don't, in one atomic statement. It's how incremental loads apply changes.

```sql
MERGE INTO shophub.silver.customers AS t          -- target (what we keep)
USING updates AS s                                -- source (new/changed rows)
  ON t.customer_id = s.customer_id                -- the BUSINESS KEY match
WHEN MATCHED THEN UPDATE SET *                    -- row exists → overwrite it
WHEN NOT MATCHED THEN INSERT *;                   -- row is new → add it
-- (optional) WHEN NOT MATCHED BY SOURCE THEN DELETE   -- handle deletes/full-sync
```

Why MERGE instead of overwrite-everything: on a 500M-row table you can't rewrite all of it nightly. MERGE touches only affected files.

> **Where beginners get burned (say this in interviews):** MERGE **fails** if the source has **more than one row per key** that matches a target row — *"Cannot perform Merge as multiple source rows matched a single target row."* Real source feeds almost always contain duplicates/multiple versions. So the safe pattern is: **dedupe the source to one row per key first** (keep the latest), *then* MERGE.
> ```python
> from pyspark.sql.window import Window
> w = Window.partitionBy("customer_id").orderBy(F.col("updated_ts").desc())
> src = updates.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
> # now MERGE using src
> ```
> **Idempotency:** because MERGE keys on the business key, re-running the same batch produces the *same* result (it just re-updates to the same values) — so a retried job doesn't create duplicates. That's what makes MERGE-based incremental loads safe to re-run.

## 2.5 SCD Type 1 — overwrite, keep no history

"Latest value wins; we don't care what it used to be." (e.g., fix a misspelled name.)

```
customer_id=2, city="Pun"  →  update  →  city="Pune"     (old value is gone)
```

```sql
MERGE INTO shophub.silver.customers t
USING src s ON t.customer_id = s.customer_id
WHEN MATCHED THEN UPDATE SET t.name = s.name, t.email = s.email, t.city = s.city
WHEN NOT MATCHED THEN INSERT (customer_id,name,email,city) VALUES (s.customer_id,s.name,s.email,s.city);
```

Use SCD1 when history has no business value (typo fixes, current contact info).

## 2.6 SCD Type 2 — keep full history

"Track how a value changed over time." Each change closes the old row and opens a new current row. Used for dimensions where history matters (customer moved cities, changed segment — analysts must see sales *as of* the address at order time).

Dimension shape:

```
customer_id  name     city    start_date   end_date     is_current
2            Ken Lee  Pune    2026-01-01   2026-06-30    false        ← historical
2            Ken Lee  Mumbai  2026-07-01   9999-12-31    true         ← current
```

The SCD2 algorithm (memorize this flow — it's a top senior interview question):

```
incoming changed row for a key
      │
1. find the CURRENT row for that key
2. if the tracked attributes differ:
      a. CLOSE the current row  (end_date = change_date, is_current = false)
      b. INSERT a new row        (new values, start_date = change_date, end_date = 9999-12-31, is_current = true)
3. if key is new → INSERT as current
4. if nothing changed → do nothing (idempotent)
```

The classic two-step Delta implementation (MERGE can't both update the old row *and* insert a new one for the same key in one pass, so you stage inserts):

```python
from pyspark.sql import functions as F
updates = src.dropDuplicates(["customer_id"])   # one row per key first (per 2.4)

# Step 1: rows that are genuinely new versions (key exists & current, but attributes changed)
#         must be INSERTED as new current rows AND also trigger closing the old row.
# Build a "staged" set that the MERGE below uses with a NULL merge-key trick to force an insert
# while the matched branch closes the old record.

stage = (updates.alias("u")
    .join(spark.table("shophub.silver.dim_customer").filter("is_current = true").alias("t"),
          "customer_id", "left")
    .where("t.customer_id IS NULL OR t.city <> u.city OR t.name <> u.name OR t.email <> u.email"))

# mergeKey = customer_id normally; for changed existing keys we add a duplicate row with mergeKey=NULL
# so it won't match (→ forces the INSERT branch) while the original closes the old row.
staged = (stage.withColumn("mergeKey", F.col("customer_id"))
          .unionByName(
              stage.where("customer_id IS NOT NULL")   # only existing-and-changed
                   .withColumn("mergeKey", F.lit(None).cast("string"))))

staged.createOrReplaceTempView("staged")
```

```sql
MERGE INTO shophub.silver.dim_customer t
USING staged s
  ON t.customer_id = s.mergeKey AND t.is_current = true
WHEN MATCHED AND (t.city <> s.city OR t.name <> s.name OR t.email <> s.email) THEN
  UPDATE SET t.is_current = false, t.end_date = current_date()      -- close old
WHEN NOT MATCHED THEN
  INSERT (customer_id,name,email,city,start_date,end_date,is_current)
  VALUES (s.customer_id,s.name,s.email,s.city,current_date(),DATE'9999-12-31',true);  -- open new
```

> **The trick explained:** the NULL-`mergeKey` duplicate rows never match an existing target row, so they fall to the INSERT branch (new current version). The real-key rows match the old current row and hit the UPDATE branch (close it). One MERGE, both effects. This exact pattern is in Databricks' docs and is the canonical answer interviewers want.

### Tasks

**Task 4 (Delta):** Create `silver.customers` as Delta from your Hour-1 `cust_clean`, then UPDATE Ken's city to "Mumbai" and query `DESCRIBE HISTORY shophub.silver.customers`. How many versions exist and what operations do they show?

**Task 5 (MERGE idempotency):** You receive a daily `updates` feed that *contains yesterday's rows again plus new ones*. Write the dedupe-then-MERGE so re-running never duplicates. Why is keying on `customer_id` what makes it idempotent?

**Task 6 (SCD2):** Customer 2 moves from Pune→Mumbai. After running the SCD2 merge, how many rows exist for customer_id=2 and what are their `is_current`/`end_date` values?

<details><summary><b>SOLUTION — Hour 2 tasks</b></summary>

- **Task 4:** `cust_clean.write.format("delta").saveAsTable("shophub.silver.customers")` → then `UPDATE shophub.silver.customers SET city='Mumbai' WHERE customer_id=2`. `DESCRIBE HISTORY` shows **2 versions**: version 0 = `WRITE` (or `CREATE TABLE AS SELECT`), version 1 = `UPDATE`. That history is the transaction log — proof of ACID + time travel.
- **Task 5:** dedupe source to one-row-per-key by latest `updated_ts` (window `row_number()=1`), then `MERGE ... ON t.customer_id=s.customer_id WHEN MATCHED UPDATE SET * WHEN NOT MATCHED INSERT *`. Idempotent because the key match means a repeated row just re-writes identical values (no new row) — re-running = same end state. If you keyed on something non-unique or appended instead of merged, re-runs would duplicate.
- **Task 6:** **2 rows** for customer 2 — the Pune row now `is_current=false, end_date=<change date>`, and a new Mumbai row `is_current=true, end_date=9999-12-31`. Querying "current customers" filters `is_current=true`; querying "sales by the city at order time" joins orders to the dim row whose `start_date..end_date` spans the order date.
</details>

## HOUR 2 CHECKPOINT

**Knowledge:** (1) What exactly does the `_delta_log` give you over plain Parquet? (2) Why does an UPDATE of 3 rows rewrite entire files? (3) When SCD1 vs SCD2?
**Coding:** Write the dedupe-then-MERGE source prep in PySpark (one row per `order_id`, latest `updated_ts`).
**Architecture:** A dev wants to trim/clean strings in the Gold aggregation query "to save a step." Why is that wrong, and where does it belong?
**Production scenario:** A MERGE fails with "multiple source rows matched a single target row." Root cause and fix?
**Interview:** "Walk me through implementing SCD Type 2 in Delta."

<details><summary>Checkpoint answers</summary>

- `_delta_log` = ordered atomic commit history → ACID, time travel, schema enforcement/evolution, and UPDATE/DELETE/MERGE. UPDATE rewrites files because Delta is copy-on-write (Parquet files are immutable; it writes new files and commits a swap). SCD1 = overwrite, no history needed (typo fix); SCD2 = preserve history (address/segment changes analysts must see as-of).
- Coding: `Window.partitionBy("order_id").orderBy(F.col("updated_ts").desc())`; `row_number().over(w)=1`.
- Gold string-cleaning is wrong because cleaning is a Silver responsibility — doing it in Gold means every Gold table re-does it (duplicated, inconsistent) and Silver is no longer the trustworthy truth.
- MERGE failure = duplicate keys in source; fix = dedupe source to one row per key (latest) before MERGE.
- SCD2: dedupe source → identify changed/new keys vs current rows → close old current row (is_current=false,end_date) → insert new current row (is_current=true, end_date=9999-12-31) using the NULL-mergeKey two-row staging trick in a single MERGE.

**Score /100:** Knowledge 30, Coding 25, Architecture 15, Scenario 15, Interview 15. **Don't advance below 70** — SCD2 and MERGE-dedup are the most-tested topics in the whole course.
</details>

---
---

# HOUR 3 / 6 — INGESTION + INCREMENTAL + CDC + STREAMING

**What I will learn:** how data actually *arrives* and how to load only what's new.
**What I will build:** an Auto Loader ingestion into Bronze, an incremental Silver load, and a CDC-driven Silver update.
**What I must be able to do afterward:** pick batch vs Auto Loader vs streaming for a requirement, and explain checkpoints/watermarks/idempotency.

## 3.1 Batch ingestion patterns

```
   Source              →   Landing (Volume/folder)   →   Bronze (Delta)
   CSV / JSON / Parquet     files dropped daily            append + metadata
   DB extract / API dump
```

```python
# CSV
spark.read.option("header",True).schema(schema).csv("/Volumes/shophub/bronze/landing/orders/")
# JSON (multiline for pretty-printed; default is one JSON object per line)
spark.read.option("multiLine",True).json(".../events/")
# Parquet (schema is embedded)
spark.read.parquet(".../extract/")
# API: pull with Python requests → create a DataFrame → write Delta (do the HTTP on the driver, small payloads)
import requests
rows = requests.get("https://api.example.com/products", timeout=30).json()
spark.createDataFrame(rows).write.format("delta").mode("append").saveAsTable("shophub.bronze.products")
# DB extract: via JDBC (spark.read.format("jdbc")...) or a landed dump file. [JDBC DESIGN-ONLY on Free Edition]
```

## 3.2 Auto Loader — incremental file ingestion done right

**Why it exists:** "load the new files in this folder, every run, without rescanning the whole folder or reprocessing old files." Doing that by hand (tracking which files you've seen) is error-prone. Auto Loader does it for you.

```python
df = (spark.readStream
        .format("cloudFiles")                               # ← this is Auto Loader
        .option("cloudFiles.format", "json")                # source file format
        .option("cloudFiles.schemaLocation", "/Volumes/shophub/bronze/_schema/orders")  # where it stores the inferred/evolving schema
        .option("cloudFiles.inferColumnTypes", "true")
        .load("/Volumes/shophub/bronze/landing/orders/"))   # the folder it watches

(df.writeStream
   .format("delta")
   .option("checkpointLocation", "/Volumes/shophub/bronze/_checkpoints/orders")  # remembers which files are done
   .trigger(availableNow=True)                              # process all new files then stop (batch-style)
   .toTable("shophub.bronze.orders"))
```

Line by line:
- `cloudFiles` — the Auto Loader source.
- `schemaLocation` — persists the schema so it can **evolve** (new columns in later files are picked up).
- `checkpointLocation` — Auto Loader records every file it has already ingested here. **This is what makes it incremental and exactly-once** — on the next run it ingests only files it hasn't seen. Delete the checkpoint and it reprocesses everything.
- **File discovery:** by default it lists the directory; for huge buckets it can use cloud file-notification queues (SNS/SQS, Event Grid) to scale. `[notification mode DESIGN-ONLY on Free Edition]`
- `trigger(availableNow=True)` — run like a batch job: grab all pending files, process, stop. (`processingTime="30 seconds"` would keep it running continuously instead.)

> **Why Auto Loader over `spark.read` in a loop?** It handles new-file detection, exactly-once via checkpoint, schema inference *and* evolution, and scales to millions of files. Rolling your own file-tracking is the beginner trap that causes reprocessing/duplicates.

## 3.3 Incremental processing — full vs incremental

- **Full load:** read *all* source, overwrite target. Simple, but impossible at scale and wasteful. Fine for tiny reference tables.
- **Incremental load:** process only new/changed rows since last run. Needed for big/fast tables. Three ways to know "what's new":
  - **Checkpoint** (Auto Loader / streaming): the engine tracks processed files/offsets for you.
  - **High-water mark / last-modified timestamp:** you store "last `updated_ts` I processed," then next run pulls `WHERE updated_ts > last_mark`. You persist the mark (a small control table) and advance it only after a successful write.
  - **Watermark** (streaming, for event-time): tells Spark how late events can arrive so it can finalize windows and drop state — covered in 3.5.

High-water-mark pattern (classic batch incremental):

```python
last_mark = spark.sql("SELECT MAX(last_ts) FROM shophub.bronze._control WHERE tbl='orders'").first()[0] \
            or "1900-01-01 00:00:00"
new = spark.table("source_orders").filter(F.col("updated_ts") > F.lit(last_mark))
# ... transform + MERGE into silver ...
new_mark = new.agg(F.max("updated_ts")).first()[0]
# advance the mark ONLY after the write succeeded (so a failure safely reprocesses):
spark.sql(f"UPDATE shophub.bronze._control SET last_ts='{new_mark}' WHERE tbl='orders'")
```

> **Pick which:** streaming/Auto Loader when files/events arrive continuously or you want low-latency + free exactly-once. High-water mark when pulling from a DB/table with a reliable monotonic `updated_ts`. Full load only for small, slowly-changing reference data.

## 3.4 CDC — Change Data Capture

CDC = the source tells you *what changed* as a stream of change events, instead of you diffing snapshots.

```
Each change record carries:
  operation : INSERT | UPDATE | DELETE
  the row's columns (after-image; sometimes before-image too)
  a sequence/version (LSN, commit time) to ORDER changes correctly
```

How CDC feeds Silver: you can't just append change events — you must **apply** them to reproduce current state. That means:

```
raw change events (bronze)
      │
1. dedupe & ORDER by sequence per key   (latest change wins; late/out-of-order events handled by sequence, not arrival time)
      │
2. MERGE into silver:
      - INSERT/UPDATE op → upsert the row
      - DELETE op        → delete the row (WHEN MATCHED ... THEN DELETE)
```

```sql
MERGE INTO shophub.silver.customers t
USING latest_change s ON t.customer_id = s.customer_id
WHEN MATCHED AND s.op = 'DELETE' THEN DELETE
WHEN MATCHED AND s.op IN ('INSERT','UPDATE') THEN UPDATE SET *
WHEN NOT MATCHED AND s.op <> 'DELETE' THEN INSERT *;
```

The four CDC gotchas interviewers probe:
- **Ordering:** two changes to the same key in one batch — you must keep the one with the highest sequence, not the last-arrived. (`row_number()` ordered by the CDC sequence/LSN, not ingest time.)
- **Deletes:** easy to forget — a DELETE event must actually delete, or you keep ghost rows.
- **Late-arriving changes:** an old update showing up after a newer one — ordering by sequence protects you.
- **Deduplication:** sources often resend; dedupe by key+sequence.

> **Databricks shortcut:** `APPLY CHANGES INTO` (in DLT/Lakeflow Declarative Pipelines) does CDC-to-SCD1/SCD2 declaratively — you give it the key, sequence column, and SCD type and it handles ordering/deletes. Know it exists; the manual MERGE above is what you write without DLT. `[DLT may be limited on Free Edition]`

## 3.5 Structured Streaming — enough to work

Same DataFrame API, but unbounded: data keeps arriving and Spark processes it in **micro-batches** (small batches every trigger interval), each committed exactly-once via checkpoint.

```python
(spark.readStream.format("delta").table("shophub.bronze.orders")      # streaming SOURCE
   .withWatermark("order_ts", "2 hours")                               # events can be up to 2h late
   .groupBy(F.window("order_ts","1 hour"), "product_id").count()
 .writeStream
   .format("delta")
   .outputMode("append")                                               # append | update | complete
   .option("checkpointLocation","/Volumes/shophub/silver/_chk/orders")
   .trigger(processingTime="1 minute")                                 # micro-batch cadence
   .toTable("shophub.silver.hourly_product_counts"))
```

The must-know pieces:
- **`readStream` / `writeStream`** — streaming source/sink versions of read/write.
- **`checkpointLocation`** — stores stream progress (offsets) + state. Guarantees exactly-once and lets the stream **resume** after a restart from where it left off. **Never share one checkpoint between two streams; never delete it casually.**
- **`trigger`** — `processingTime="1 minute"` (continuous micro-batches), `availableNow=True` (drain and stop — great for cheap "streaming-style incremental" batch jobs), `once=True` (legacy of availableNow).
- **Output modes** — `append` (only new rows, needs watermark for aggregations), `update` (changed aggregates), `complete` (whole result table every time — only for small aggregates).
- **Watermark** — `withWatermark("event_ts","2 hours")` tells Spark the max lateness to tolerate; older events are dropped and window state beyond the watermark is cleaned up (prevents unbounded state growth).
- **Streaming vs batch:** code is ~identical; streaming adds checkpoint + trigger + watermark and runs continuously. Many teams run streaming jobs with `availableNow=True` *as* their batch — one codebase, scheduled.

```
new files/events
      │  (Auto Loader / Kafka / Delta source)
      ▼
streaming job (micro-batches, checkpointed)
      │
      ▼
   BRONZE  ──►  (streaming MERGE via foreachBatch)  ──►  SILVER
```

Applying a streaming source into a table with MERGE uses `foreachBatch` (because MERGE is a batch operation run per micro-batch):

```python
def upsert_batch(micro_df, batch_id):
    micro_df.createOrReplaceTempView("u")
    micro_df._jdf.sparkSession().sql("""MERGE INTO shophub.silver.orders t USING u s
        ON t.order_id=s.order_id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")

(stream_df.writeStream.foreachBatch(upsert_batch)
   .option("checkpointLocation", chk).trigger(availableNow=True).start())
```

### Tasks

**Task 7 (incremental):** Write the high-water-mark incremental load for `orders`: read only rows with `updated_ts` greater than the stored mark, and explain *why you advance the mark only after the write succeeds.*

**Task 8 (Auto Loader):** Set up Auto Loader to ingest JSON from `landing/events/` into `bronze.events`, with schema evolution and `availableNow`. Which option makes it exactly-once across runs?

**Task 9 (CDC):** Given change events with `op` and `seq`, write the prep (one row per key = highest `seq`) and the MERGE that handles INSERT/UPDATE/DELETE.

<details><summary><b>SOLUTION — Hour 3 tasks</b></summary>

- **Task 7:** see 3.3 code. Advance the mark only post-write so that if the job crashes mid-write, the mark is unchanged and the next run safely *reprocesses* the same window — combined with a MERGE (idempotent) you get no data loss and no duplicates. Advancing early would skip unwritten data on a crash = silent data loss.
- **Task 8:** `.format("cloudFiles").option("cloudFiles.format","json").option("cloudFiles.schemaLocation", path).load("landing/events/")` + `writeStream...option("checkpointLocation", path).trigger(availableNow=True).toTable("shophub.bronze.events")`. The **`checkpointLocation`** gives exactly-once across runs (it remembers ingested files).
- **Task 9:** `w = Window.partitionBy("customer_id").orderBy(F.col("seq").desc())`; `latest = events.withColumn("rn",F.row_number().over(w)).filter("rn=1")`; then the three-branch MERGE in 3.4 (DELETE / UPDATE / INSERT). Ordering by `seq` (not arrival) is the key correctness point.
</details>

## HOUR 3 CHECKPOINT

**Knowledge:** (1) What does the Auto Loader/stream checkpoint actually store and guarantee? (2) Why order CDC by sequence, not arrival time? (3) What does a watermark prevent?
**Coding:** Convert a batch `spark.read.json(path)` ingestion into an Auto Loader stream with schema evolution + availableNow.
**Architecture:** Requirement: "orders arrive as files dropped every few minutes, need them in Bronze within ~5 min." Batch-on-schedule, Auto Loader availableNow on a 5-min job, or continuous stream — which and why?
**Production scenario:** Someone deleted a stream's checkpoint folder to "reset" it. What happens on the next run?
**Interview:** "How do you handle late-arriving and out-of-order events?"

<details><summary>Checkpoint answers</summary>

- Checkpoint stores processed files/offsets + aggregation state → exactly-once and resumable restarts. CDC ordered by sequence because arrival order ≠ change order (a late old update must not overwrite a newer value). Watermark bounds how late events may be so Spark can finalize windows and evict old state (prevents unbounded memory growth).
- Coding: see Task 8 solution.
- Architecture: **Auto Loader with `trigger(availableNow=True)` on a ~5-min scheduled job** — gets exactly-once + schema evolution without paying for an always-on cluster; a continuous stream is overkill/costly for 5-min latency; hand-rolled batch loses the free incremental/exactly-once.
- Scenario: deleting the checkpoint makes the stream think it has processed nothing → it **reprocesses everything** (duplicates unless the sink MERGE is idempotent, or for aggregates recomputes from scratch). Checkpoints are not scratch folders.
- Late/out-of-order: use a **watermark** to tolerate bounded lateness, **order by event sequence/event-time** (not arrival) when applying changes, dedupe by key+sequence, and keep logic idempotent so reprocessing is safe.

**Score /100:** Knowledge 30, Coding 25, Architecture 20, Scenario 10, Interview 15. **Don't advance below 70.**
</details>

---
---

# HOUR 4 / 6 — UNITY CATALOG + SECURITY + DATA QUALITY + PRODUCTION ENGINEERING

**What I will learn:** how enterprises govern, secure, and quality-gate a platform.
**What I will build:** the UC permission model for ShopHub, secret-based credentials, a DQ gate with quarantine, and a run-logging table.
**What I must be able to do afterward:** grant least-privilege access, fetch secrets (never hard-code), enforce DQ with quarantine, and log every run for troubleshooting.

## 4.1 Unity Catalog hierarchy

```
Metastore            (one per region/account — the top governance container)
   │
Catalog              (shophub)              ← often = environment or domain
   │
Schema               (bronze/silver/gold)   ← a.k.a. database
   │
Table / View / Volume
```

- **Managed table** — Unity Catalog owns the data *and* the files; dropping the table deletes the data. Default and recommended (UC handles layout, optimization, cleanup).
- **External table** — table metadata in UC, but files live in a storage path *you* manage (via an External Location); dropping the table leaves the files. Used when data is shared with non-Databricks tools or pre-exists. `[DESIGN-ONLY on Free Edition]`
- **Volume** — governed folder for **files** (managed or external). Where you land CSVs/JSON/images/checkpoints.
- **External Location** — a named, permissioned pointer to a cloud storage path (e.g. `abfss://...`), built on top of a **Storage Credential**. `[DESIGN-ONLY on Free Edition]`
- **Storage Credential** — the UC object wrapping the cloud identity (Azure managed identity / AWS IAM role) UC uses to touch that storage. You grant teams access to *External Locations*, never to raw keys. `[DESIGN-ONLY on Free Edition]`

> **Why UC at all (architecture answer):** one consistent permission model + lineage + audit across *all* workspaces, with three-level names (`catalog.schema.table`) instead of per-workspace chaos. It replaced the old Hive metastore + DBFS mount sprawl.

## 4.2 Permissions — least privilege in practice

```sql
-- you must be able to reach the container before the object:
GRANT USE CATALOG ON CATALOG shophub TO `analysts`;
GRANT USE SCHEMA  ON SCHEMA  shophub.gold TO `analysts`;
GRANT SELECT      ON SCHEMA  shophub.gold TO `analysts`;        -- read all gold tables
GRANT SELECT, MODIFY ON TABLE shophub.silver.orders TO `data_engineers`;  -- read+write
GRANT ALL PRIVILEGES ON SCHEMA shophub.bronze TO `data_engineers`;
```

Principles and principals:
- **Grant to groups, not individuals** (`analysts`, `data_engineers`) — people join/leave; groups are stable. This is the single biggest real-world governance habit.
- **Service principal** — a non-human identity that *jobs* run as in TEST/PROD (so pipelines don't depend on a person's account). You grant it exactly the privileges its pipeline needs.
- **Least privilege** — grant the minimum: analysts get `SELECT` on Gold only; engineers get `MODIFY` where they write; nobody gets `ALL` on everything. You need `USE CATALOG`+`USE SCHEMA` to even see down into an object.
- **Roles** are expressed as group memberships + grants (there's no separate "role" object like a DB).

## 4.3 Secrets — never hard-code credentials

```python
# BAD — credential in code, lands in Git, visible to everyone, rotation nightmare:
password = "MyPassword123"

# GOOD — fetched at runtime from a secret scope; redacted in logs/notebooks:
password = dbutils.secrets.get(scope="shophub-prod", key="sql-password")
```

- **Secret scope** — a named vault of secrets. Backed either by Databricks' own store or, in enterprises, by **Azure Key Vault** (AWS Secrets Manager / GCP Secret Manager analogously). The Key-Vault-backed scope means the security team manages/rotates secrets centrally and Databricks just reads them. `[Key Vault integration DESIGN-ONLY on Free Edition]`
- Secrets fetched via `dbutils.secrets.get(...)` are **auto-redacted** if you try to print them.
- Different scopes per environment (`shophub-dev`, `shophub-prod`) so DEV code can't touch PROD creds.

## 4.4 Data quality — enforce, don't hope

Checks every project runs:

```
nulls in keys        : customer_id IS NOT NULL
duplicates           : one row per order_id
invalid dates        : order_date between '2000-01-01' and current_date()+1
invalid amounts      : amount > 0
referential integrity: order.customer_id exists in dim_customer
schema validation    : expected columns/types present
business rules       : qty > 0, status in known set
```

Three enforcement strategies (choose per severity):

```python
from pyspark.sql import functions as F

rules = (F.col("customer_id").isNotNull() &
         (F.col("amount") > 0) &
         F.col("order_date").isNotNull())

clean    = df.filter(rules)
bad      = df.filter(~rules).withColumn("_dq_reason",
              F.when(F.col("customer_id").isNull(),"null_customer")
               .when(F.col("amount") <= 0,"bad_amount")
               .otherwise("other")) \
             .withColumn("_quarantined_ts", F.current_timestamp())

# 1) QUARANTINE bad rows (don't drop them silently — you lose audit & can't reprocess)
bad.write.format("delta").mode("append").saveAsTable("shophub.silver.orders_quarantine")

# 2) CONTINUE with clean rows
clean.write.format("delta").mode("append").saveAsTable("shophub.silver.orders")

# 3) FAIL the pipeline if a critical threshold breaches (e.g. >5% bad)
bad_pct = bad.count() / max(df.count(),1)
if bad_pct > 0.05:
    raise ValueError(f"DQ breach: {bad_pct:.1%} rows failed — stopping before publishing bad data")
```

> **The judgment call (senior-level):** drop vs quarantine vs fail. Never *silently drop* — you lose the audit trail and can't explain missing revenue. Quarantine for routine bad rows (reprocess after fixing source). Fail hard when the breach means the whole load is suspect (schema changed, source corrupt) — better a failed job than publishing wrong numbers to executives.

> **Declarative DQ:** DLT/Lakeflow lets you write `CONSTRAINT valid_amount EXPECT (amount > 0) ON VIOLATION DROP ROW` (or `FAIL UPDATE`). Same idea, less boilerplate. `[DLT may be limited on Free Edition]`

## 4.5 Production logging & monitoring

A run-audit table every mature pipeline writes to:

```
pipeline_name   run_id   start_time   end_time   records_read   records_written   records_quarantined   status   error_message
```

```python
import uuid, datetime as dt
run_id, start = str(uuid.uuid4()), dt.datetime.now()
status, err = "SUCCESS", None
try:
    n_read    = df.count()
    # ... transform + write ...
    n_written = clean.count(); n_quar = bad.count()
except Exception as e:
    status, err = "FAILED", str(e); raise
finally:
    spark.createDataFrame([(
        "silver_orders", run_id, start, dt.datetime.now(),
        int(n_read), int(n_written), int(n_quar), status, err)],
        ["pipeline_name","run_id","start_time","end_time",
         "records_read","records_written","records_quarantined","status","error_message"]
    ).write.format("delta").mode("append").saveAsTable("shophub.gold._pipeline_audit")
```

How teams troubleshoot with it: query the audit table for FAILED runs, compare `records_read` vs `records_written` over time (a sudden drop = upstream problem), watch quarantine counts trend up (source quality degrading), and alert on `status='FAILED'`. Combined with the Jobs UI (run logs, Spark UI) this is your production observability.

### Tasks

**Task 10 (DQ):** Write a DQ gate for `orders` that quarantines rows with null `customer_id` or `amount <= 0`, writes clean rows to Silver, and fails the run if >10% are bad. Why quarantine instead of `df.na.drop()`?

<details><summary><b>SOLUTION — Hour 4 task</b></summary>
See 4.4 code (swap 0.05→0.10). Quarantine beats `na.drop()` because: (a) you keep an auditable record of *what* was bad and *why* (`_dq_reason`), (b) you can reprocess those rows once the source is fixed, (c) you can report data-quality trends. `na.drop()` destroys the evidence — when finance asks "why is revenue down 3%?", you have nothing to show.
</details>

## HOUR 4 CHECKPOINT

**Knowledge:** (1) Managed vs external table? (2) Why grant to groups + what two `USE` grants are prerequisites? (3) Why never hard-code secrets, and what redacts them?
**Coding:** Write the quarantine-and-continue DQ split for `amount>0 AND customer_id IS NOT NULL`.
**Architecture:** Jobs in PROD should run as a *service principal*, not your user. Why?
**Production scenario:** Analysts can see the schema but every `SELECT` says permission denied. What grant is missing?
**Interview:** "How do you enforce data quality and what do you do with bad records?"

<details><summary>Checkpoint answers</summary>

- Managed = UC owns data+files (drop deletes data); external = UC owns metadata only, files live in your storage (drop leaves files). Group grants = stable as people change; need `USE CATALOG` + `USE SCHEMA` before any table privilege resolves. Never hard-code secrets (leak via Git/logs, no rotation); `dbutils.secrets.get` auto-redacts.
- Coding: `rules = (F.col("amount")>0) & F.col("customer_id").isNotNull()`; `clean=df.filter(rules)`, `bad=df.filter(~rules)`; write both.
- Service principal: pipelines must not break when a person leaves/changes access, and shouldn't run with a human's broad privileges — the SP gets exactly the grants the pipeline needs, auditable and stable.
- Scenario: they have `USE CATALOG`/`USE SCHEMA` (can see metadata) but are missing `SELECT` on the schema/table.
- DQ: define rules → quarantine failing rows with reason + timestamp (never silent drop) → continue with clean → fail the run past a breach threshold → log counts to the audit table; reprocess quarantine after source fix.

**Score /100:** Knowledge 30, Coding 20, Architecture 20, Scenario 15, Interview 15. **Don't advance below 70.**
</details>

---
---

# HOUR 5 / 6 — WORKFLOWS + CI/CD + DEPLOYMENT + PERFORMANCE

**What I will learn:** how everything built so far gets scheduled, parameterized, promoted DEV→PROD, and tuned.
**What I will build:** a multi-task Workflow, a parameterized pipeline, a Git/Asset-Bundle deployment layout, and a tuning checklist.
**What I must be able to do afterward:** design a job graph with retries/alerts, parameterize per environment, deploy via bundles, and diagnose a slow job from the Spark UI.

## 5.1 Jobs / Workflows

A **Job** (Workflow) is a DAG of **tasks** that run non-interactively on a schedule or trigger.

```
Task1: ingest_bronze
   │ (on success)
Task2: build_silver
   │
Task3: build_gold
   │
Task4: data_quality_checks
```

Each task runs a notebook / Python script / SQL / DLT pipeline. Key settings:
- **Dependencies** — Task2 runs only after Task1 succeeds (the arrows above).
- **Parameters** — passed into tasks (env, date, paths) — see 5.2.
- **Schedule** — cron (e.g. daily 02:00) or **file-arrival / triggered**.
- **Retries** — "retry 2× with 5-min backoff" handles transient failures automatically.
- **Timeout** — kill a task that hangs past N minutes (prevents a stuck job burning compute all night).
- **Alerts / notifications** — email/Slack/webhook on failure (and optionally success/SLA-miss).
- **Job cluster vs existing/all-purpose cluster** — a **job cluster** spins up for the run and tears down after (cheapest, isolated — use for PROD jobs). An all-purpose cluster stays on (dev/interactive, pricier). **Serverless** jobs skip cluster management entirely (Free Edition). 
- **Failure handling** — a failed task fails downstream dependents; you can set `max_retries`, and inspect the exact failed task's logs in the Jobs UI run page.

> **Golden rule:** production runs as **Jobs on job/serverless compute**, never as a human clicking "Run all" in a notebook on an all-purpose cluster. Interactive notebooks are for development only.

## 5.2 Parameters — never hard-code

Parameterize everything that changes between runs/environments:

```
environment : dev | test | prod
catalog     : shophub_dev | shophub_test | shophub_prod
schema      : bronze | silver | gold
source_path : /Volumes/.../landing/orders/
load_date   : 2026-10-05
```

```python
# in a notebook task — read job parameters as widgets:
dbutils.widgets.text("env", "dev")
dbutils.widgets.text("load_date", "")
env       = dbutils.widgets.get("env")
catalog   = f"shophub_{env}"
load_date = dbutils.widgets.get("load_date")
spark.sql(f"MERGE INTO {catalog}.silver.orders ...")
```

Why hard-coding is a firing-offense-level bug: a hard-coded `shophub_prod` in code that gets promoted means your TEST run writes to PROD. Parameterizing the catalog by `env` is *the* mechanism that keeps environments isolated.

## 5.3 DEV / TEST / PROD

```
DEV   (shophub_dev)   — engineers build & experiment, loose access, sample data
   │ promote code via Git PR + CI
   ▼
TEST  (shophub_test)  — automated tests, realistic data volume, service principal runs
   │ promote via release/bundle deploy
   ▼
PROD  (shophub_prod)  — locked down, SP-only writes, real data, monitored & alerted
```

The separation lives in **configuration, not code**: same notebooks everywhere; only the `env` parameter (→ catalog, paths, secret scope, service principal) differs. Each env = its own catalog, its own secret scope, its own SP with least-privilege grants.

## 5.4 Git integration

```
clone  →  branch (feature/scd2-customer)  →  commit  →  push  →  Pull Request  →  review  →  merge to main
```

- Databricks **Repos / Git folders** connect your workspace to GitHub/Azure DevOps/GitLab. You develop on a **feature branch**, not `main`.
- **PRs** get reviewed before merge — this is where a senior catches "you hard-coded prod" or "this MERGE will fail on duplicate keys."
- **Project structure** (a sane real layout):
  ```
  shophub/
    src/
      bronze/ingest_orders.py
      silver/build_customers.py      # incremental + DQ
      silver/scd2_customer.py
      gold/daily_sales.sql
      common/dq.py  config.py  logging_utils.py   # reusable modules
    tests/ test_transforms.py
    resources/ shophub_job.yml        # Asset Bundle job/pipeline definitions
    databricks.yml                    # bundle root (targets: dev/test/prod)
  ```

## 5.5 CI/CD with Databricks Asset Bundles (DABs)

```
Developer → Git push → Pull Request → CI (lint + unit tests on PR)
   → merge to main → CD: `databricks bundle deploy -t test` → run tests
   → tag release → `databricks bundle deploy -t prod`
DEV → TEST → PROD
```

**Databricks Asset Bundles** are the current standard way to deploy. A bundle is a YAML description of your jobs/pipelines/notebooks + per-environment **targets**, deployed with the Databricks CLI (works great in GitHub Actions/Azure Pipelines):

```yaml
# databricks.yml
bundle:
  name: shophub
targets:
  dev:
    default: true
    workspace: { host: https://adb-dev... }
    variables: { env: dev }
  prod:
    workspace: { host: https://adb-prod... }
    run_as: { service_principal_name: shophub-prod-sp }
    variables: { env: prod }
resources:
  jobs:
    shophub_daily:
      tasks:
        - task_key: bronze
          notebook_task: { notebook_path: ./src/bronze/ingest_orders.py }
        - task_key: silver
          depends_on: [{ task_key: bronze }]
          notebook_task: { notebook_path: ./src/silver/build_customers.py }
```

```bash
databricks bundle validate
databricks bundle deploy -t dev      # deploy to dev
databricks bundle deploy -t prod     # same code, prod target → prod catalog/SP
```

> **Why bundles beat clicking in the UI:** deployment becomes code-reviewed, versioned, repeatable, and identical across environments. "It worked in DEV but someone configured PROD's job differently in the UI" — bundles kill that class of bug. `[CLI deploy is DESIGN-ONLY on Free Edition — but it's heavily interviewed]`

## 5.6 Performance tuning — the make-or-break senior skill

The method for *every* slow job: **Problem → How to identify → Why → Solution → Code.**

**Read the Spark UI first.** Open the slow job → Stages. Look for: one stage taking most of the time; a huge **Shuffle Read/Write**; one task taking 10× longer than the rest (**skew**); thousands of tiny tasks (**small files**). The UI tells you *where*, then you fix *that*.

The high-frequency fixes:

| Problem | Identify | Why | Solution |
|---|---|---|---|
| **Shuffle too big** | large Shuffle Read/Write in Spark UI | wide transforms (groupBy/join/distinct) move data across network | reduce data before shuffle (filter early, aggregate partially), avoid unnecessary wide ops |
| **Wide vs narrow** | stage boundaries | narrow (map/filter) = no move; wide = shuffle | prefer narrow; combine ops; avoid repeated shuffles |
| **Data skew** | one task runs far longer; uneven partition sizes | one key has most rows (e.g. `customer_id=GUEST`) → one task does all the work | enable AQE skew join, salt the hot key, or filter/handle it separately |
| **Join of big+small** | small dim shuffled repeatedly | shuffling a small table is wasteful | **broadcast join**: `df.join(F.broadcast(small), key)` — ships the small table to every executor, no shuffle |
| **Too few/many partitions** | few long tasks, or thousands of tiny ones | parallelism mismatch | `repartition(n)` to spread, `coalesce(n)` to shrink file count without shuffle |
| **Reading too much** | full-table scan for a filtered query | no pruning | **predicate pushdown** (filter pushed to file read) + **column pruning** (select only needed cols) — automatic with Delta if you filter/select |
| **Small file problem** | thousands of tiny Parquet files, slow reads | many small writes (streaming, frequent appends) | `OPTIMIZE table` to compact; write fewer files; size ~128MB–1GB |
| **No data skipping** | scanning files that can't match | data not laid out by filter column | `OPTIMIZE table ZORDER BY (filter_col)` co-locates values so Delta skips files |
| **Re-reading same DF** | same DataFrame used in many actions | recomputed each action | `.cache()` / `.persist()` it (then `unpersist()` when done) |

Platform-level accelerators to *name* in interviews:
- **AQE (Adaptive Query Execution)** — on by default; re-optimizes at runtime: coalesces shuffle partitions, switches to broadcast joins, splits skewed partitions. Often your skew/partition problems are half-solved just by AQE being on.
- **Photon** — Databricks' vectorized C++ engine; big speedups on SQL/Delta scans & aggregations. Enable where available. `[limited on Free Edition]`
- **Liquid Clustering** — newer alternative to partitioning + ZORDER; you set clustering keys and Delta manages layout. Know it exists.

> **Partitioning caution (common mistake):** physically partitioning a Delta table by a high-cardinality column (like `customer_id`) creates millions of tiny folders and *destroys* performance. Partition only by low-cardinality columns you filter on (e.g. `order_date` by day), or skip partitioning and use ZORDER/Liquid Clustering. For tables under ~1TB, often don't partition at all.

### Tasks

**Task 11 (workflow):** Describe (or define in YAML) a 4-task daily job: bronze→silver→gold→dq, with 2 retries on bronze, a 30-min timeout, and email alert on failure. Which compute type for a PROD daily job and why?

**Task 12 (parameterize):** Take a notebook that hard-codes `shophub_prod.silver.orders` and parameterize it so the same code runs in dev/test/prod. What's the risk you just eliminated?

**Task 13 (tuning):** A join between 800M-row `orders` and a 5k-row `products` dim is slow with a massive shuffle. Diagnose and fix. Then: one stage has 1 task running 20 minutes while 199 tasks finished in seconds — name it and give two fixes.

<details><summary><b>SOLUTION — Hour 5 tasks</b></summary>

- **Task 11:** job with 4 dependent tasks (each a notebook), `max_retries=2` + retry interval on bronze, `timeout_seconds=1800`, failure email notification. Use a **job/serverless cluster** (spins up per run, tears down after) — cheapest and isolated; never a long-running all-purpose cluster for scheduled PROD.
- **Task 12:** add `dbutils.widgets.text("env",...)`, build `catalog=f"shophub_{env}"`, reference `{catalog}.silver.orders`. Eliminated the risk of TEST/DEV runs writing into PROD (and vice-versa) — environment isolation now comes from a parameter, not luck.
- **Task 13:** big+small join → **broadcast** the dim: `orders.join(F.broadcast(products), "product_id")` — removes the shuffle (AQE may already do this). The 1-task-20-min stage = **data skew** (one key holds most rows); fixes: rely on/enable **AQE skew join handling**, **salt** the hot key (add a random suffix to spread it across tasks then aggregate), or isolate the hot key and process it separately.
</details>

## HOUR 5 CHECKPOINT

**Knowledge:** (1) Job cluster vs all-purpose cluster — when each? (2) How do DEV/TEST/PROD stay isolated without code changes? (3) What is a broadcast join and when do you use it?
**Coding:** Parameterize `catalog` by `env` widget and reference a table.
**Architecture:** Why deploy with Asset Bundles instead of editing jobs in the UI?
**Production scenario:** A job that "always worked" is now 5× slower; nothing in the code changed. Walk your Spark-UI investigation.
**Interview:** "How do you diagnose and fix data skew?"

<details><summary>Checkpoint answers</summary>

- Job cluster (ephemeral, per-run, cheap, isolated) for scheduled/PROD; all-purpose (persistent, interactive) for dev. Isolation via the `env` parameter → different catalog/paths/secret scope/SP, same code. Broadcast join ships a small table to all executors to avoid shuffling it — use for big-table ⋈ small-dim.
- Coding: `env=dbutils.widgets.get("env"); catalog=f"shophub_{env}"; spark.table(f"{catalog}.silver.orders")`.
- Bundles = versioned, reviewed, repeatable, identical across envs; UI edits drift and aren't reproducible.
- Scenario: open Spark UI → compare run durations/stages; check if **data volume grew** (bigger shuffle), a **new skewed key** appeared (one long task), **small-file explosion** upstream (thousands of tiny tasks), a **broadcast flipped to shuffle** (dim grew past threshold), or fewer executors/less compute. Fix the specific signal (compact files / broadcast / salt / scale).
- Skew: identify via one long-running task + uneven partition sizes in Spark UI; fix with AQE skew-join, salting the hot key, isolating/handling the hot key separately, or broadcasting if one side is small.

**Score /100:** Knowledge 30, Coding 15, Architecture 20, Scenario 20, Interview 15. **Don't advance below 70** — tuning + CI/CD are where senior interviews are won/lost.
</details>

---
---

# HOUR 6 / 6 — REAL PROJECT + TROUBLESHOOTING + INTERVIEW

**Mode change:** you're no longer a student. You're a DE who joined ShopHub's team this morning. Here are your tickets and 2 a.m. incidents. **Attempt each before opening the solution.**

## 6.1 The business requirement (what you were handed)

> "Build an enterprise e-commerce data platform in Databricks that ingests daily customer/order/product data, processes incremental changes, maintains historical customer information, performs data quality checks, and publishes business-ready sales datasets."

Your mental translation (this *is* the senior skill):
- "daily customer/order/product" → Bronze ingestion, likely files → **Auto Loader**.
- "incremental changes" → not full reloads → **high-water mark / Auto Loader + MERGE**.
- "historical customer information" → **SCD Type 2** on the customer dimension.
- "data quality checks" → **DQ gate + quarantine** before Silver.
- "business-ready sales datasets" → **Gold aggregates** (daily/customer/product sales).
- unstated but required: **UC governance, secrets, parameterization, a scheduled Workflow, logging/monitoring, DEV→PROD**.

## 6.2 Tickets (do them in order)

**TICKET DE-001 — Ingest customer files into Bronze.** Acceptance: incremental, no reprocessing of old files, schema evolution, metadata columns, error handling.
**TICKET DE-002 — Build Silver customers.** Acceptance: typed, trimmed, deduped on `customer_id` (latest wins), DQ-gated with quarantine.
**TICKET DE-003 — Implement SCD2 on the customer dimension.** Acceptance: closes old rows, opens new, idempotent on re-run.
**TICKET DE-004 — Build Gold daily_sales.** Acceptance: revenue & order count per day per product, reads only Silver, rebuildable.
**TICKET DE-005 — Create the Workflow.** Acceptance: bronze→silver→scd2→gold→dq, retries on ingest, failure alert, serverless/job compute.
**TICKET DE-006 — Add data quality to orders.** Acceptance: quarantine bad rows, fail past 10%, log counts.
**TICKET DE-007 — Optimize a slow pipeline.** The gold join is slow with a big shuffle + one 20-min task. Fix both.
**TICKET DE-008 — Deploy DEV→TEST→PROD.** Acceptance: one parameterized codebase, bundle targets, SP in prod.

<details><summary><b>SOLUTIONS — Tickets DE-001 … DE-008</b></summary>

- **DE-001:** Auto Loader stream (3.2) reading the customers landing folder, `schemaLocation` for evolution, `checkpointLocation` for exactly-once/incremental, add `_ingest_ts` + `_source_file`, `trigger(availableNow=True)`, wrapped in try/except that logs to the audit table.
- **DE-002:** read `bronze.customers` → cast types → trim/lower → `Window.partitionBy("customer_id").orderBy(updated_ts desc)` keep rn=1 → DQ split (quarantine nulls/bad) → MERGE clean into `silver.customers`.
- **DE-003:** the two-step NULL-mergeKey SCD2 MERGE from 2.6 into `silver.dim_customer`; dedupe source first; re-run changes nothing if attributes unchanged (idempotent).
- **DE-004:** `gold.daily_sales` = `spark.table("silver.orders").join(silver.products...).groupBy("order_date","product_id").agg(sum(line_total), count(*))`; `mode("overwrite")` by partition or full rebuild since it's derived (rebuildable from Silver).
- **DE-005:** Asset-Bundle/Workflow job with 5 dependent tasks, `max_retries=2` on bronze, failure email, serverless/job compute, `env` parameter.
- **DE-006:** the 4.4 DQ gate (threshold 10%), audit logging per 4.5.
- **DE-007:** `F.broadcast(products)` to kill the shuffle; the 20-min lone task = skew → AQE skew-join / salt the hot key.
- **DE-008:** parameterize catalog by `env` (5.2), `databricks.yml` targets dev/test/prod, `run_as` SP in prod, deploy via `databricks bundle deploy -t <env>`.
</details>

## 6.3 Production incident simulator (investigate before reading the cause)

**INCIDENT 1 — "Yesterday ran in 20 min, today it's 3 hours. Code unchanged."**
*What do you check?* → Spark UI stages for the slow run; compare input data volume vs yesterday; look for a new skewed key (one very long task); check for a small-file explosion upstream; check if a broadcast join flipped to shuffle (dim grew past the broadcast threshold); confirm same compute size.
<details><summary>Likely causes</summary>Data volume spike (bigger shuffle), a newly-skewed hot key, thousands of tiny input files, broadcast→shuffle flip, or less compute/executors than usual. Fix the one the UI points to.</details>

**INCIDENT 2 — "Duplicate customers appeared in Silver."**
*Investigate.* → Did the load `append` instead of `MERGE`? Was the source **not deduped** before MERGE? Did a stream checkpoint get deleted (reprocessing)? Is the merge key wrong/non-unique?
<details><summary>Cause & fix</summary>Almost always: appended instead of upserted, or MERGE source had multiple rows per key and someone "fixed" the merge-failure by appending. Fix: dedupe source to one row per business key → MERGE on the key. Prevent: idempotent MERGE + unique business key.</details>

**INCIDENT 3 — "MERGE fails: multiple source rows matched a single target row."**
<details><summary>Cause & fix</summary>Duplicate business keys in the source batch. Fix: `row_number()` over the key ordered by latest `updated_ts`/`seq`, keep `=1`, then MERGE.</details>

**INCIDENT 4 — "Streaming job restarted and duplicates appeared."**
*Investigate:* checkpoint, idempotency, dedup. 
<details><summary>Cause & fix</summary>Checkpoint was deleted/moved or the sink write wasn't idempotent, so on restart it reprocessed and re-inserted. Fix: never delete the checkpoint; make the sink a `foreachBatch` MERGE (idempotent) rather than append; dedupe by event id. Exactly-once needs *both* checkpoint intact *and* idempotent sink.</details>

**INCIDENT 5 — "Works in DEV, fails in PROD."**
*Investigate:* permissions, paths, secrets, catalog, schema, service principal, config.
<details><summary>Cause & fix</summary>Usual culprits: the **service principal lacks grants** in prod (USE CATALOG/SCHEMA/SELECT/MODIFY); a **hard-coded dev path/catalog** that doesn't exist in prod; **wrong secret scope** (`shophub-dev` vs `shophub-prod`); missing prod **external location**; a **library/dependency** not installed on prod compute. Fix: parameterize everything, grant the SP least-privilege, use env-specific secret scopes, deploy via bundle so config matches.</details>

**INCIDENT 6 — "This job costs too much."**
<details><summary>Cause & fix</summary>All-purpose cluster left running (use job/serverless, auto-terminate), oversized cluster, no OPTIMIZE (reading millions of small files), full reloads instead of incremental, Photon off for heavy SQL, recomputing instead of caching. Fix the biggest lever first — usually "stop running idle compute" + "incremental instead of full."</details>

## 6.4 Mock interview — 70 questions with ideal answers

> Score yourself 0–10 per answer. "Pass bar" for a mid DE role ≈ 7+. Senior ≈ 9+.

### Round 1 — SQL (10)
1. **GROUP BY vs window function?** GROUP BY collapses rows to one per group; a window computes across a group *without* collapsing (keeps every row) — use windows for ranking, running totals, "latest per key."
2. **Get the latest order per customer (SQL).** `SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_ts DESC) rn FROM orders) WHERE rn=1`.
3. **INNER vs LEFT join risk?** INNER silently drops unmatched rows (data loss); LEFT keeps left rows with NULLs — pick deliberately; unexpected row-count drops are usually an accidental INNER.
4. **Dedup in SQL?** `ROW_NUMBER()` per business key, keep 1; or `GROUP BY` key with aggregates; `DISTINCT` only for whole-row dupes.
5. **Running total?** `SUM(amount) OVER (PARTITION BY customer_id ORDER BY order_date ROWS UNBOUNDED PRECEDING)`.
6. **HAVING vs WHERE?** WHERE filters rows before aggregation; HAVING filters groups after.
7. **Find duplicates?** `SELECT key, COUNT(*) FROM t GROUP BY key HAVING COUNT(*)>1`.
8. **Rank vs dense_rank vs row_number?** ties: RANK skips numbers, DENSE_RANK doesn't, ROW_NUMBER gives unique arbitrary order.
9. **Pivot monthly sales?** `PIVOT (SUM(amount) FOR month IN ('Jan','Feb',...))`.
10. **CTE vs subquery?** CTE (`WITH`) is a readable, reusable named subquery; same performance, better maintainability.

### Round 2 — PySpark (10)
1. **Transformation vs action?** Transform = lazy, returns new DF; action = triggers execution (count/write/collect/show).
2. **`select` vs `withColumn`?** select picks/derives columns (can drop others); withColumn adds/replaces one column keeping the rest.
3. **`filter` vs `where`?** Identical — aliases.
4. **`union` vs `unionByName`?** union matches by position (fragile); unionByName by column name (safe).
5. **`cache` vs `persist`?** cache = persist with default storage (memory+disk); persist lets you choose the storage level. Use when a DF is reused across multiple actions.
6. **`repartition` vs `coalesce`?** repartition = full shuffle, can increase/decrease, even sizes; coalesce = no shuffle, only decrease, may be uneven. Use coalesce to reduce output files cheaply.
7. **How to broadcast a small table?** `df.join(F.broadcast(small), key)`.
8. **Window to dedup keep-latest?** row_number over key ordered desc, filter ==1.
9. **Why avoid UDFs when possible?** Python UDFs serialize row-by-row (slow, no Catalyst optimization); prefer built-in `F.*` functions / SQL expressions; use pandas UDFs if you must.
10. **Explicit schema vs inferSchema — why?** inferSchema reads twice and can mis-type (leading-zero zip → int); explicit schema is faster and safe for prod.

### Round 3 — Databricks (15)
1. Cluster vs SQL Warehouse. 2. Job cluster vs all-purpose. 3. What is Unity Catalog and why. 4. Managed vs external table. 5. What's a Volume for. 6. Serverless pros/cons (fast start, no tuning knobs / less control). 7. Repos/Git role. 8. What is a Workflow/Job. 9. How to pass parameters to a notebook (widgets/job params). 10. dbutils.secrets — why. 11. DBFS vs Volumes (Volumes = governed, DBFS legacy). 12. How jobs run as a service principal. 13. Photon (vectorized engine, faster SQL/scan). 14. What is a SQL Warehouse auto-stop for (cost). 15. How to schedule + alert a pipeline.
*(Ideal answers are all covered in Hours 1,4,5 above — if you can't answer any from memory, reread that hour.)*

### Round 4 — Delta Lake (10)
1. Delta vs Parquet. 2. What the transaction log enables. 3. Time travel use cases (audit, rollback a bad load, reproduce a report). 4. Schema enforcement vs evolution. 5. What MERGE does + the duplicate-key failure. 6. OPTIMIZE — what/why. 7. ZORDER vs partitioning. 8. VACUUM — what/why/danger. 9. Copy-on-write (why a small update rewrites files). 10. How Delta gives ACID with files underneath.

### Round 5 — Architecture (10)
1. Explain Bronze/Silver/Gold and what belongs in each. 2. Why Bronze exists (replay/audit). 3. Why not transform in Bronze. 4. Why Delta everywhere. 5. When Auto Loader vs batch vs streaming. 6. When MERGE. 7. SCD2 design. 8. Duplicate-event handling. 9. Late/out-of-order data. 10. Schema evolution strategy.

### Round 6 — Production troubleshooting (10 scenarios)
The six incidents in 6.3 + : (7) "Gold numbers don't match source totals" → inner join dropped rows / DQ quarantined / dedup removed real rows — trace counts layer by layer via the audit table. (8) "Job hangs forever" → set a timeout; check for skew / a cross join / driver OOM from collect. (9) "Schema changed upstream and the load broke" → mergeSchema for additive changes, fail-fast + alert for breaking changes, version the Bronze schema. (10) "Costs doubled this month" → idle all-purpose clusters, full reloads, no OPTIMIZE, oversized compute.

### Round 7 — Senior design (5)
1. Design ingestion for 100 GB/day of files. (Auto Loader with notification mode + availableNow jobs, right-sized compute, partition/cluster Bronze by date, OPTIMIZE schedule.) 2. Make a pipeline idempotent end-to-end. (MERGE on business keys, checkpointed streams, advance water-mark post-write, deterministic transforms.) 3. Design DEV/TEST/PROD isolation. (catalog-per-env, SP-per-env, secret-scope-per-env, bundle targets, parameterized code.) 4. Design monitoring/alerting. (audit table + Jobs alerts + SLA + row-count anomaly checks + lineage.) 5. Cut cost 40% without breaking SLAs. (incremental over full, job/serverless + auto-terminate, OPTIMIZE/Photon, broadcast joins, kill idle compute.)

## 6.5 Final capstone (new domain — don't reuse ShopHub answers)

> **A healthcare-claims company** wants a Databricks platform ingesting **patients, providers, claims, and payments** from CSV drops, a REST API, and a database **CDC** feed. Needs: incremental ingestion, historical tracking of patient & provider records, strict data quality (no invalid claim amounts, valid provider IDs), daily claims reporting, monitoring, security (PII!), and DEV/TEST/PROD.

Produce — on paper — all 20 deliverables: architecture, data flow, Bronze/Silver/Gold design, table design, partition strategy, incremental strategy, CDC strategy, SCD strategy, DQ, security (**PII masking / column-level grants**), Unity Catalog layout, workflow, parameters, monitoring, CI/CD, performance, failure recovery, cost.

<details><summary><b>Capstone grading rubric (grade yourself /20, 1 pt each)</b></summary>

Did you: (1) draw source→bronze→silver→gold; (2) land all 3 sources to Bronze (Auto Loader for files/API dump, CDC feed to a bronze change table); (3) keep Bronze raw + metadata; (4) Silver: type/clean/dedupe/DQ-quarantine; (5) **SCD2** on patient *and* provider dims; (6) CDC applied via ordered MERGE handling deletes; (7) Gold daily claims aggregates; (8) partition/cluster big tables by date, not high-cardinality; (9) high-water-mark/checkpoint incremental; (10) business keys + idempotent MERGE; (11) DQ rules: amount>0, provider_id exists (referential), quarantine+threshold; (12) **PII**: column masks / least-privilege grants / separate secret scopes / audit; (13) catalog-per-env + SP; (14) multi-task Workflow with retries/alerts; (15) parameterized by env; (16) audit-table monitoring + alerts + anomaly checks; (17) bundle-based CI/CD DEV→TEST→PROD; (18) tuning plan (broadcast dims, OPTIMIZE, AQE, Photon); (19) failure recovery (reprocess from Bronze, time travel, idempotency); (20) cost (incremental, serverless/auto-terminate, OPTIMIZE). 

**16–20 = strong design hire. 11–15 = solid mid. <11 = revisit the weak hours.**
</details>

## 6.6 "Am I project-ready?" final test
Answer these cold, out loud, in <2 min each. If you stall on more than two, you're not done — reread the matching hour:
Architecture (H2/H6) · Ingest 100GB/day (H3) · Process only new data (H3) · INSERT/UPDATE/DELETE (H3 CDC) · Maintain customer history (H2 SCD2) · Delta vs Parquet (H2) · Why is this job slow (H5) · 5% invalid records (H4 DQ) · Store credentials (H4 secrets) · Schedule the pipeline (H5) · DEV→PROD (H5) · Job failed at 2am (H6) · 30min→4hr (H5/H6) · Make it production-grade (all).

---
---

# PROJECT-READINESS SCORECARD (/210)

Grade each honestly after doing the tasks + capstone. *Knowing* ≠ *can-do-in-production* — score the second.

```
Databricks fundamentals       /10   ___
Spark                         /10   ___
PySpark                       /10   ___
SQL                           /10   ___
Delta Lake                    /10   ___
Medallion Architecture        /10   ___
Ingestion                     /10   ___
Incremental processing        /10   ___
CDC                           /10   ___
SCD                           /10   ___
Streaming                     /10   ___
Unity Catalog                 /10   ___
Security                      /10   ___
Data Quality                  /10   ___
Workflows                     /10   ___
CI/CD                         /10   ___
Performance                   /10   ___
Troubleshooting               /10   ___
Architecture                  /10   ___
Production readiness          /10   ___
Interview readiness           /10   ___
----------------------------------------
TOTAL                        /210   ___
```

**Bands:** 0–84 Beginner · 85–126 Learning · 127–157 Junior Project-Ready · 158–184 Project-Ready · 185–199 Strong DE · 200–210 Senior-level foundation. *Be honest; an inflated score just means a failed interview later.*

For each round, also note: **Strongest areas / Weakest areas / What I can do on a real project / What I still can't do / What to practice next.**

---
---

# 🧰 DATABRICKS PROJECT SURVIVAL KIT

Everything condensed. This is what you re-read the morning before an interview or your first project day.

## A. The house analogy (the whole platform in plain English)

```
                         🏢 DATABRICKS (the factory)
                                   |
        +--------------------------+--------------------------+
        |                          |                          |
     WORKSPACE                  COMPUTE                   GOVERNANCE
     (the office)             (the machines)            (security + catalog)
        |                          |                          |
   Notebooks = docs          Spark = big engine        Unity Catalog = librarian+guard
   Jobs = scheduled staff    Cluster = machine room    Permissions = door keys
   Git = version filing      Serverless = rented room   Secrets = the safe
```

Plain-English dictionary:
```
Spark        = the engine that processes huge data by splitting work across workers
Driver       = the manager who plans work and collects results
Executor     = a worker who does a slice of the work
Partition    = one box of data a worker handles
Delta        = a reliable filing system that remembers every change (undo button included)
Bronze       = the raw warehouse (nothing touched)
Silver       = the cleaned warehouse (sorted, de-duped, checked)
Gold         = the finished product on the shelf (ready to sell / report)
Unity Catalog= the library catalog + security guard (who can touch what)
Volume       = a governed folder for files
Job/Workflow = the assembly line that runs steps in order, on schedule
Auto Loader  = the clerk who only processes NEW boxes, never re-counts old ones
MERGE        = "update if exists, insert if new"
SCD2         = keeping address history instead of overwriting it
Checkpoint   = the bookmark that says "I processed up to here"
```

## B. 30-second memory sheets

```
DELTA LAKE ─────────────────────────
Delta = Parquet + Transaction Log
✓ ACID ✓ UPDATE/DELETE/MERGE ✓ Time travel ✓ Schema control
Commands: MERGE · OPTIMIZE · ZORDER · VACUUM
One-liner: Delta is the reliable table foundation.

MEDALLION ──────────────────────────
Bronze = RAW (land, don't touch)
Silver = CLEAN (type, dedupe, validate, conform)
Gold   = BUSINESS (aggregate, serve)
One-liner: dirty water → filter → clean water → bottled.

MERGE ──────────────────────────────
Match on BUSINESS KEY → matched=UPDATE, not matched=INSERT
⚠ dedupe source to 1 row/key first or it FAILS
One-liner: upsert = update-or-insert, re-runnable.

SCD ────────────────────────────────
SCD1 = Replace (no history)
SCD2 = Remember (close old row, open new, is_current flag)
One-liner: SCD1 forgets, SCD2 remembers.

AUTO LOADER ─────────────────────────
readStream.format("cloudFiles") + schemaLocation + checkpointLocation
Only new files · schema evolves · exactly-once
One-liner: the clerk who only opens new boxes.

STREAMING ───────────────────────────
readStream/writeStream + checkpoint + trigger + watermark
availableNow = drain & stop (cheap incremental)
One-liner: same code as batch, runs continuously, bookmarked.

UNITY CATALOG ───────────────────────
Metastore → Catalog → Schema → Table/View/Volume
Grant to GROUPS · need USE CATALOG + USE SCHEMA first
One-liner: the library catalog + security guard.

SECRETS ─────────────────────────────
Never hard-code. dbutils.secrets.get(scope,key) (auto-redacted)
One-liner: passwords live in the safe, not the code.

DATA QUALITY ────────────────────────
Check → GOOD→Silver / BAD→Quarantine / breach→FAIL
Never silently drop.
One-liner: inspect the food before serving.

WORKFLOWS ───────────────────────────
Job = DAG of Tasks · dependencies · retries · timeout · alerts · job/serverless compute
One-liner: the scheduled assembly line.

PERFORMANCE ─────────────────────────
Read Spark UI first. Shuffle? Skew? Small files? Bad join?
Fixes: broadcast · salt · OPTIMIZE · repartition/coalesce · AQE · Photon
One-liner: find the slow STAGE, fix that one thing.
```

## C. "WHEN TO USE WHAT" decision tables

```
SITUATION                               USE
New files arriving continuously     →  Auto Loader
One-time / periodic bulk load       →  Batch read
Source sends INSERT/UPDATE/DELETE    →  CDC + MERGE
Need to keep history                →  SCD Type 2
Don't need history (fix typo)       →  SCD Type 1
Update-or-insert by key             →  MERGE (dedupe source first)
Only process new rows               →  Incremental (checkpoint or water-mark)
Lots of tiny files / slow reads     →  OPTIMIZE (+ ZORDER/Liquid Clustering)
Big table ⋈ small lookup            →  broadcast(small)
One task runs 10x longer            →  skew: AQE skew-join / salting
Reduce output file count            →  coalesce(n)
Spread data for parallelism         →  repartition(n)
DataFrame reused many times         →  cache()/persist()
Password / API key                  →  dbutils.secrets.get
Scheduled production run            →  Job on job/serverless compute (NOT a clicked notebook)
Config differs per environment      →  Parameters (env → catalog/path/scope)
Deploy code across environments     →  Databricks Asset Bundles + Git
Diagnose a slow job                 →  Spark UI (stages → shuffle/skew/tasks)
Governed file storage               →  Volume
Table shared with external tools    →  External table + External Location
```

## D. "CONFUSING CONCEPTS" — the pairs people mix up

```
REPARTITION vs COALESCE
  A=repartition: full shuffle, up or down, even sizes
  B=coalesce: no shuffle, down only, maybe uneven
  Use A to parallelize; B to cut file count cheaply.

CACHE vs PERSIST
  cache = persist(default = memory+disk). persist = you pick the level.
  Same purpose: avoid recomputing a reused DataFrame.

BATCH vs STREAMING
  Batch = process a bounded chunk now. Streaming = unbounded, continuous micro-batches with checkpoint.
  Tip: streaming with availableNow IS a batch job with free exactly-once.

PARQUET vs DELTA
  Parquet = static columnar files. Delta = Parquet + log (ACID, updates, history).
  Always Delta unless a specific reason.

MANAGED vs EXTERNAL TABLE
  Managed: UC owns data+files (drop=delete data). External: UC owns metadata, files are yours (drop keeps files).

VIEW vs TABLE
  Table stores data. View = a saved query (no data) recomputed on read.

SCD1 vs SCD2
  SCD1 overwrites (no history). SCD2 keeps versioned history (start/end/is_current).

PARTITION vs CLUSTER (ZORDER/Liquid)
  Partition = physical folders by a LOW-cardinality column. ZORDER/Liquid = data layout for skipping, high-cardinality-safe.

JOB vs TASK
  Job = the whole scheduled unit. Task = one step inside it.

CATALOG vs SCHEMA
  Catalog = top container (often env/domain). Schema = folder of tables inside a catalog.

DRIVER vs EXECUTOR
  Driver decides/plans/collects. Executors execute tasks on partitions.

TRANSFORMATION vs ACTION
  Transformation = lazy recipe step. Action = runs it (count/write/collect/show).

NARROW vs WIDE TRANSFORMATION
  Narrow (map/filter) = no data movement. Wide (groupBy/join/distinct) = shuffle across network.
```

## E. Memory tricks (mnemonics)

```
Bronze/Silver/Gold  →  RAW · CLEAN · BUSINESS
SCD1 / SCD2         →  "Replace" / "Remember"
Driver / Executor   →  "Decides" / "Executes"
MERGE               →  "Match → Update, Miss → Insert"
Wide transform      →  "Wide = Wire" (data crosses the network = shuffle)
Checkpoint          →  "the bookmark"
Quarantine          →  "bad food goes to the bin, not the plate"
Least privilege     →  "give keys to rooms, not the building"
```

## F. Reusable code templates

**Incremental load (high-water mark):**
```python
mark = spark.sql("SELECT COALESCE(MAX(last_ts),'1900-01-01') FROM ctl WHERE tbl='orders'").first()[0]
new  = spark.table("src.orders").filter(F.col("updated_ts") > F.lit(mark))
# transform → MERGE → then advance mark AFTER success
```
**Dedupe-then-MERGE (upsert):**
```python
w   = Window.partitionBy("id").orderBy(F.col("updated_ts").desc())
src = df.withColumn("rn", F.row_number().over(w)).filter("rn=1").drop("rn")
src.createOrReplaceTempView("src")
spark.sql("""MERGE INTO tgt t USING src s ON t.id=s.id
             WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
```
**SCD2:** see Hour 2.6 (NULL-mergeKey two-row staging).
**CDC apply:** see Hour 3.4 (DELETE/UPDATE/INSERT branches, order by seq).
**Auto Loader:** see Hour 3.2.
**DQ gate + quarantine + audit:** see Hour 4.4–4.5.
**Parameterized env:** `env=dbutils.widgets.get("env"); catalog=f"shophub_{env}"`.

## G. Production checklist (before you call a pipeline "done")

```
[ ] Parameterized (env, paths, dates) — nothing hard-coded
[ ] Idempotent (safe to re-run: MERGE on business key / checkpoint)
[ ] Incremental where data is large (not full reload)
[ ] Data quality gate + quarantine + failure threshold
[ ] Logging to an audit table (counts, status, run_id, error)
[ ] Error handling (try/except, meaningful failures)
[ ] Secrets via dbutils.secrets (no credentials in code)
[ ] Least-privilege grants; job runs as service principal in prod
[ ] Scheduled as a Job with retries + timeout + failure alert
[ ] Reasonable compute (job/serverless, auto-terminate)
[ ] OPTIMIZE / layout for big tables; broadcast small dims
[ ] In Git; deployed via Asset Bundle across DEV→TEST→PROD
[ ] Monitored (audit table + Jobs alerts + anomaly checks)
```

## H. DEV → TEST → PROD checklist
```
[ ] Separate catalog per env (shophub_dev/test/prod)
[ ] Separate secret scope per env
[ ] Service principal per env with least-privilege grants
[ ] Same code everywhere; only the `env` parameter changes
[ ] PR review before merge to main
[ ] CI runs lint + unit tests on PR
[ ] bundle deploy -t test → run tests → bundle deploy -t prod
[ ] No UI hand-edits to prod jobs (bundle is source of truth)
```

## I. Daily Data Engineer checklist
```
[ ] Check overnight job runs (Jobs UI) — any FAILED / long-running?
[ ] Scan audit table: status, records_read vs written, quarantine trend
[ ] Investigate/triage any alert; reprocess from Bronze if needed
[ ] Pick up tickets; develop on a feature branch
[ ] Test in DEV with sample data; open PR
[ ] Watch cost dashboard for runaway compute
```

## J. "What to do when I don't know what to do" — troubleshooting flowchart
```
                       SOMETHING IS WRONG
                              |
             +----------------+----------------+
             |                                 |
        JOB FAILED                        JOB SLOW / EXPENSIVE
             |                                 |
   Open Jobs UI → failed task → logs      Open Spark UI → slowest stage
             |                                 |
   Read the error message FIRST            Big shuffle? → filter early / broadcast
             |                             One long task? → SKEW → AQE/salt
   Permission denied? → grants/SP          Thousands of tiny tasks? → small files → OPTIMIZE
   Path/catalog missing? → env/params      Full scan? → predicate pushdown / column prune
   MERGE multi-match? → dedupe source       Idle cluster? → auto-terminate / serverless
   Secret error? → wrong scope             Full reload? → go incremental
   Schema mismatch? → mergeSchema/fail-fast
             |                                 |
   Fix → re-run (safe because idempotent) → verify counts in audit table → note root cause
             |
   Still stuck after 2 real attempts? → ask a teammate with: what you tried, the exact error,
   the run/stage link. (Not "it's broken.")
```

## K. Common production errors you'll actually see
```
"multiple source rows matched a single target row"  → dedupe MERGE source
"AnalysisException: Table or view not found"         → wrong catalog/schema (env param)
"Operation not allowed: ... schema mismatch"         → add mergeSchema or fix types
"PERMISSION_DENIED: ... requires USE SCHEMA"          → missing grant for user/SP
"Py4JJavaError ... OutOfMemoryError (driver)"         → collect()/toPandas() on big data
checkpoint corruption / duplicates after restart      → don't delete checkpoints; idempotent sink
job runs forever                                      → set timeout; look for skew/cross join
```

---

## Final one-liners to burn into memory
```
Spark = processing engine         Delta = reliable table format
Bronze = raw   Silver = clean   Gold = business-ready
Unity Catalog = governance        Workflow = orchestration
Auto Loader = incremental files   MERGE = upsert   SCD2 = history
Checkpoint = bookmark             Secrets = the safe
Slow job? → Spark UI → the slowest stage → fix THAT.
Production code = parameterized + idempotent + DQ + logged + secured + monitored.
```

*End of the 6-hour guide. Pair it with the visual cheat sheet for the pictorial version.*
