# Databricks Visual Mastery — From Layman to Project-Ready

**Learn Databricks as a *map*, not a feature list.** One retail project runs through everything. Every concept uses the same 10-beat rhythm: **What → Why → Picture → Analogy → Project → Code → Common mistake → Troubleshoot → Memory hook → Recall.**

> Companion to the project-ready course (`02-project-ready-course.md`) — the ShopHub e-commerce build, which is code-and-interview-dense; *this* one is visual, analogy-first, and organized as mind maps you can redraw from memory. Use them together.

---

## 🧠 THE MASTER DATABRICKS MIND MAP (redraw this until it's automatic)

```
                         DATABRICKS
                              │
        ┌─────────────────────┼─────────────────────┐
        ↓                     ↓                     ↓
     INGEST                 STORE                PROCESS
   bring data in        Delta / Lakehouse       Spark / SQL
        │                     │                     │
        └─────────────────────┼─────────────────────┘
                              ↓
                           ORGANIZE     ← Catalog / Schema / Table  (Unity Catalog)
                              ↓
                           QUALITY      ← is the data actually correct?
                              ↓
                            SERVE       ← SQL Warehouse → Power BI / ML
                              ↓
                          SCHEDULE      ← Workflows (run it automatically)
                              ↓
                           MONITOR      ← logs / metrics / alerts
                              ↓
                           GOVERN       ← who can touch what + lineage
                              ↓
                           DEPLOY       ← Dev → Test → Prod
```

**The one idea:** every Databricks feature lives in exactly one of these boxes. When you meet a new feature, don't memorize it — *place it on this map*.

**Data-journey mnemonic (10 stops):** **I-S-T-V-O-S-S-M-G-D** →
*Ingest · Store · Transform · Validate · Organize · Serve · Schedule · Monitor · Govern · Deploy.*
Easier phrase: **"I Store Treasure, Validate Our Stuff, Schedule, Monitor, Govern, Deploy."**

---

## 🏢 THE ONE-LINE DEFINITIONS (your permanent vocabulary)

```
DATABRICKS     = one platform to build, process, store, analyze & govern data + AI (a "lakehouse")
  simpler →    = where we bring data in, process it, store it, organize it, secure it, make it useful

SPARK          = the ENGINE that processes huge data by splitting work across many machines
DELTA          = reliable TABLES on top of files (undo button + history + safe updates)
LAKEHOUSE      = Data Lake (cheap, flexible storage) + Warehouse (fast analytics) in ONE system
BRONZE/SILVER/GOLD = RAW → CLEAN → BUSINESS-READY
UNITY CATALOG  = governance: who can touch what, and where everything is (library index + guard)
WORKFLOWS      = automation: run the pipeline on a schedule, in order
SQL WAREHOUSE  = compute tuned for SQL/BI (what Power BI connects to)
PYSPARK        = Python way to drive Spark
STREAMING      = continuous / incremental processing (a river, not a bucket)
```

---

## 🛒 THE ONE PROJECT WE BUILD THE WHOLE TIME

A **retail company** modernizing its data platform.

```
         SOURCES                         BUSINESS WANTS
   ┌──────────────────┐            ┌───────────────────────┐
   │ ERP              │            │ Sales dashboard        │
   │ CRM              │            │ Customer analytics     │
   │ Sales database   │  ───────▶  │ Product analytics      │
   │ Customer database│            │ Daily KPIs             │
   │ Excel / CSV      │            │ Real-time monitoring   │
   │ APIs             │            │ Forecasting (ML)       │
   │ Web events       │            └───────────────────────┘
   │ App logs         │
   └──────────────────┘
```

### The target architecture (you must draw this from memory by Hour 6)

```
 SOURCES
    │  ERP · CRM · SQL DB · CSV/Excel · API · JSON · web-event stream
    ↓
 INGESTION          (batch files + Auto Loader + streaming + DB pulls)
    ↓
 ┌──────────────┐
 │ 🥉 BRONZE    │   raw, exactly as received + metadata
 └──────────────┘
    ↓   clean · type · dedupe · validate
 ┌──────────────┐
 │ 🥈 SILVER    │   trustworthy, conformed, one row = one fact
 └──────────────┘
    ↓   join · aggregate · business logic
 ┌──────────────┐
 │ 🥇 GOLD      │   daily sales, customer-360, product KPIs
 └──────────────┘
    ↓
 SQL WAREHOUSE
    ↓
 ┌─────────┬─────────┐
 ↓         ↓
 Power BI   ML models
```

Memory: **Raw → Reliable → Relevant.**

---

## 🌊 THE LAKEHOUSE (why Databricks exists at all)

```
   OLD WORLD — two systems, data copied between them

   DATA LAKE                         DATA WAREHOUSE
   ┌──────────────┐    ──copy──▶     ┌──────────────────┐
   │ cheap storage│                  │ structured        │
   │ flexible     │    ◀──copy──      │ fast analytics    │
   │ messy        │                  │ expensive, rigid  │
   └──────────────┘                  └──────────────────┘
        problem: two copies drift apart, teams argue which number is right

   LAKEHOUSE — one system

              ┌──────────────────────────────┐
              │          LAKEHOUSE           │
              │  lake flexibility            │
              │        +                     │
              │  warehouse analytics         │
              │   = ONE copy of the truth    │
              └──────────────────────────────┘
```

| Concept | Think of it as | One word |
|---|---|---|
| Data Lake | big raw storage area | **Store** |
| Data Warehouse | organized analytics store | **Analyze** |
| Lakehouse | lake + warehouse together | **Store + Analyze** |

**Memory:** *Lake stores, Warehouse analyzes, Lakehouse does both.* Databricks = lakehouse.

---
---

# ⏱️ HOUR 1 — "WHAT IS DATABRICKS?"

```
            DATABRICKS
                │
   ┌─────┬──────┼──────┬──────┬────────┐
   ↓     ↓      ↓      ↓      ↓        ↓
 Lake  Spark  Delta   SQL  Notebooks Compute+Workspace
 house
```
**Goal:** explain Databricks to a non-technical person, and name what each core piece does.

### 1.1 Workspace, Notebook, Compute — the room you work in

- **WHAT:** Workspace = your browser home (notebooks, data, jobs). Notebook = a document of code cells. Compute = the machines that actually run the code.
- **WHY:** you need somewhere to write code (notebook), a place to find things (workspace), and horsepower to run it (compute). The workspace itself does no computing — it sends your code to compute.
- **PICTURE / house analogy:**
```
 🏢 DATABRICKS (the office building)
        │
  ┌─────┼─────────────┐
  ↓     ↓             ↓
 WORKSPACE        COMPUTE          GOVERNANCE
 (the office)   (machine room)   (security desk)
 Notebooks      Spark cluster    Unity Catalog
 Jobs           Serverless       Permissions
 Git            SQL Warehouse     Secrets
```
- **PROJECT:** our retail pipeline is written in notebooks, versioned in Git, and run on serverless/job compute at 2 a.m.
- **CODE:** every notebook already has `spark` ready — `spark.sql("SELECT 1").show()`.
- **COMMON MISTAKE:** running production work by clicking "Run All" in a notebook on an always-on cluster. Production = a scheduled **Job**, not a human clicking.
- **TROUBLESHOOT:** "my notebook won't run" → is compute **attached and started**? 9/10 times that's it.
- **MEMORY HOOK:** *Workspace = office, Notebook = document, Compute = the machines.*
- **RECALL:** what does the workspace itself NOT do? (Answer: compute — it delegates to compute.)

### 1.2 Cluster / Compute — the horsepower

- **WHAT:** a cluster is a set of machines Spark runs on: one **driver** + several **workers**.
```
                 CLUSTER
                    │
        ┌───────────┼───────────┐
        ↓           ↓           ↓
      DRIVER      WORKER      WORKER
     (manager)   (does work) (does work)
```
- **Current compute options (terminology note — Databricks renames these over releases, so confirm in your workspace):**
```
 NEED COMPUTE
      ↓
 WHAT WORKLOAD?
   ┌────┼─────────────┐
   ↓    ↓             ↓
  SQL/BI  ETL/Python   ML
   ↓    ↓             ↓
 SQL    All-purpose   ML runtime
 Warehouse (dev) or   cluster
          Job/Serverless (prod)
```
  - **SQL Warehouse** → SQL/BI only (Power BI connects here), Photon-accelerated, auto-stops.
  - **Job / Serverless compute** → scheduled pipelines; spins up, runs, tears down (cheapest).
  - **All-purpose cluster** → interactive dev in notebooks (pricier; turn it off).
- **MEMORY HOOK:** *Driver decides, Workers execute.*
- **RECALL:** which compute does a scheduled nightly pipeline use, and why? (Job/serverless — ephemeral = cheap + isolated.)

### 1.3 Spark & Delta & SQL — named now, deep-dived later
Spark = the engine (Hour 3). Delta = reliable tables (Hour 2). SQL = one of two ways to talk to the data (the other is PySpark). Hold these; we open them on the right branch.

### ✅ HOUR 1 CHECKPOINT
Explain Databricks to a shop manager in 2 sentences · name driver vs worker · say which compute Power BI uses (SQL Warehouse) and which a nightly job uses (job/serverless). **If any stalls, reread 1.1–1.2.**

### 🗂️ 30-SECOND CHEAT SHEET
```
Databricks = one lakehouse platform. Workspace=office, Notebook=doc, Compute=machines.
Cluster = Driver (manager) + Workers. SQL Warehouse=BI. Job/Serverless=pipelines.
One-liner: bring data in → process → store → make useful, all in one house.
```

---
---

# ⏱️ HOUR 2 — "HOW DOES DATA MOVE?" (Delta + Medallion)

```
 SOURCE → INGEST → 🥉BRONZE → 🥈SILVER → 🥇GOLD → BI / ML
```
**Goal:** design a basic pipeline and know what belongs in each layer.

### 2.1 Delta Lake — reliable tables

- **WHAT:** Delta = your data files (Parquet) **+ a transaction log** that records every change.
- **WHY:** a plain data lake becomes a swamp — duplicates, half-written files, no history, no safe updates. Delta fixes all of that.
- **PICTURE:**
```
            DELTA TABLE
                 │
      ┌──────────┼──────────┐
      ↓          ↓          ↓
   SAFE       HISTORY     CONTROL
   ACID      time travel  schema
   MERGE     versions     enforce/evolve
   UPDATE/DELETE
```
- **ANALOGY:** plain Parquet = loose pages in a folder. Delta = the same pages **plus a logbook** that records every edit, so you get an undo button and a full history.
- **PROJECT:** every retail table (bronze/silver/gold) is Delta, so a bad load can be rolled back with time travel and nightly updates use MERGE.
- **CODE:**
```python
df.write.format("delta").saveAsTable("retail.bronze.sales")
```
```sql
SELECT * FROM retail.bronze.sales VERSION AS OF 3;   -- time travel
OPTIMIZE retail.silver.sales;                         -- compact small files
```
- **COMMON MISTAKE:** writing plain Parquet "to keep it simple," then needing updates/history you can't get. Default to Delta always.
- **TROUBLESHOOT:** "schema mismatch on write" → Delta is *protecting* you; add `mergeSchema` only if the new column is intended.
- **MEMORY HOOK:** *Delta = Parquet + logbook = reliable tables.*
- **RECALL:** name two things Delta can do that plain Parquet can't. (UPDATE/DELETE/MERGE; time travel.)

### 2.2 Bronze / Silver / Gold — the medallion

- **WHAT & WHY:**
```
 SOURCE
   ↓
 🥉 BRONZE   land raw, touch nothing (+ metadata)   → replay & audit safety net
   ↓
 🥈 SILVER   clean, type, dedupe, validate, conform → the trustworthy truth
   ↓
 🥇 GOLD     aggregate & model for the business     → fast answers for BI/ML
```
- **ANALOGY:** dirty water → filter → clean water → bottled on the shelf.
- **What belongs where (and what does NOT):**

| Layer | Means | You do | Never |
|---|---|---|---|
| Bronze | raw copy | ingest + metadata | no cleaning / business logic |
| Silver | clean truth | type · trim · dedupe · validate · join | no raw dumping |
| Gold | business-ready | aggregate · KPIs · star schema | no raw cleanup here |

- **PROJECT:** `bronze.sales` (raw rows as received) → `silver.sales` (typed, deduped, valid, customer joined) → `gold.daily_sales` (revenue per day per store).
- **COMMON MISTAKE:** cleaning strings in Gold "to save a step" — now every Gold table re-cleans and Silver is no longer the single truth.
- **MEMORY HOOK:** *Bronze = what came in · Silver = what we fixed · Gold = what business uses.* (**Raw → Reliable → Relevant.**)
- **RECALL:** your Gold number looks wrong — which layer do you inspect first and why? (Silver — that's where correctness is established; Gold just aggregates it.)

### 2.3 Build the first pipeline (hands-on)
```
 CSV → BRONZE → clean → SILVER → join+aggregate → GOLD → Power BI
```
```python
from pyspark.sql import functions as F

# Bronze: land raw + metadata
bronze = (spark.read.option("header", True).csv("/Volumes/retail/landing/sales/")
          .withColumn("_ingest_ts", F.current_timestamp()))
bronze.write.format("delta").mode("append").saveAsTable("retail.bronze.sales")

# Silver: type, clean, dedupe, keep valid
silver = (spark.table("retail.bronze.sales")
          .withColumn("amount", F.col("amount").cast("double"))
          .withColumn("order_date", F.to_date("order_date"))
          .dropDuplicates(["order_id"])
          .filter("amount > 0 AND customer_id IS NOT NULL"))
silver.write.format("delta").mode("overwrite").saveAsTable("retail.silver.sales")

# Gold: business aggregate
gold = (spark.table("retail.silver.sales")
        .groupBy("order_date","store_id")
        .agg(F.sum("amount").alias("revenue"), F.count("*").alias("orders")))
gold.write.format("delta").mode("overwrite").saveAsTable("retail.gold.daily_sales")
```

### ✅ HOUR 2 CHECKPOINT
Draw source→bronze→silver→gold from memory · say what belongs in each · explain Delta vs Parquet in one breath. **Don't advance if the layer rules are fuzzy — this is the backbone.**

### 🗂️ 30-SECOND CHEAT SHEET
```
Delta = Parquet + log (ACID, MERGE, time travel). Always Delta.
Bronze=RAW  Silver=CLEAN  Gold=BUSINESS.  Raw→Reliable→Relevant.
Clean in Silver, aggregate in Gold, never cross them.
```

---
---

# ⏱️ HOUR 3 — "HOW DO I PROCESS DATA?" (Spark, PySpark, SQL)

```
 PYSPARK / SQL
      │
   READ → SELECT → FILTER → JOIN → GROUPBY/AGG → WINDOW → WRITE
```
**Goal:** actually transform data, and understand *how* Spark runs it.

### 3.1 Spark — the engine (analogy first)

- **ANALOGY:** one person washing 1,000 dishes is slow. 20 people splitting the pile finish fast. Spark splits your data across workers.
```
 NORMAL                     DISTRIBUTED (Spark)
 1 worker → 1000 rows       W1→1-250  W2→251-500  W3→501-750  W4→751-1000
 (slow)                              ↓ combine ↓
                                     RESULT
```
- **MIND MAP:**
```
              SPARK
                │
      ┌─────────┼─────────┐
      ↓         ↓         ↓
    DATA      ENGINE   EXECUTION
  DataFrame  Spark SQL  Jobs
  (RDD)      Core       Stages
                        Tasks
```
- **Who's who:** **Driver** = manager (plans, assigns, collects). **Executors** = workers (process partitions). **Partition** = one pile of data. **Task** = one worker on one pile. **Stage** = tasks that run without moving data. **Job** = everything one action triggers.
- **MEMORY HOOK:** *Driver Decides, Executors Execute.*

### 3.2 Transformation vs Action + Lazy evaluation

- **WHAT:** a **transformation** describes work (lazy, runs nothing). An **action** triggers execution.
```
 df.filter()  df.select()  df.join()   ← TRANSFORMATION = "the plan"
 df.show()    df.count()   df.write()  ← ACTION = "go!"
```
- **ANALOGY (restaurant):** you order (transformations pile up) → the kitchen doesn't cook each word as you say it → it plans the whole order, optimizes, *then* cooks when you say "serve" (the action).
- **PICTURE of a real chain:**
```
 read() → filter() → groupBy() → count()⚡
   lazy     lazy       lazy     ACTION = runs the whole chain now
```
- **COMMON MISTAKE:** `df.collect()` / `toPandas()` on big data — pulls everything to the driver → crash. Use only on tiny results.
- **MEMORY HOOK:** *Transformation = Plan. Action = Go. Spark plans first, executes later.*
- **RECALL:** `df.filter(...)` "returned instantly" but `df.count()` "took 4 minutes" — why? (filter ran nothing; count is the first action, so it executed the whole chain.)

### 3.3 DataFrame — the distributed table

- **WHAT:** a table-like structure spread across workers.
```
 customer_id | name | city   | sales
 101         | Ravi | Pune   | 500
 102         | John | Mumbai | 700
```
- **Pandas vs Spark DataFrame:** pandas = one machine, all in memory, small data. Spark = many machines, lazy, built for huge data. Same *idea*, different scale.

### 3.4 PySpark — the ~11 verbs you need first

```
                 PYSPARK
                    │
      ┌─────────────┼─────────────┐
      ↓             ↓             ↓
    READ        TRANSFORM       WRITE
  csv/json     select/filter   Delta
  table/api    withColumn/when  table
               join/groupBy/agg
               drop/rename
```
```python
from pyspark.sql import functions as F
df.select("customer_id","name")                       # pick columns
df.filter(F.col("amount") > 0)                        # keep rows (where = same)
df.withColumn("net", F.col("amount")*0.9)             # add/replace column
df.withColumn("tier", F.when(F.col("amount")>1000,"high").otherwise("normal"))  # CASE
df.join(dim, "customer_id", "inner")                  # inner|left|right|outer
df.groupBy("store_id").agg(F.sum("amount").alias("rev"))
df.drop("ssn"); df.withColumnRenamed("amt","amount")
df.dropDuplicates(["order_id"])                       # dedupe by key
df.write.format("delta").saveAsTable("retail.silver.sales")
```
- **Window functions** (rank/latest without collapsing rows):
```python
from pyspark.sql.window import Window
w = Window.partitionBy("customer_id").orderBy(F.col("order_ts").desc())
df.withColumn("rn", F.row_number().over(w))   # rn=1 → latest order per customer
```
- **COMMON MISTAKE:** `inner` join silently drops unmatched rows (data loss). Choose join type on purpose; `left` keeps all left rows.

### 3.5 SQL in Databricks — the other way in

- **WHAT:** SQL and PySpark run on the **same engine** over the **same Delta tables**. Pick per task.
```
 PySpark  ↕  DataFrames  ↕  Delta Tables  ↕  SQL
```
```sql
SELECT store_id, SUM(amount) AS revenue
FROM retail.silver.sales
WHERE amount > 0
GROUP BY store_id;
```
- **When which:** SQL for set-based transforms/aggregations and anything analysts maintain; PySpark for loops, parameters, reusable framework code, dynamic logic.

### 3.6 MERGE — upsert (the incremental workhorse)
```
 source row → does key exist?
                 ├─ YES → UPDATE
                 └─ NO  → INSERT
```
```sql
MERGE INTO retail.silver.customers t
USING updates s ON t.customer_id = s.customer_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```
- **#1 gotcha:** MERGE **fails** if the source has 2+ rows per key → dedupe source to one row per key (latest) *first*. Keying on the business key makes re-runs safe (idempotent).

### ✅ HOUR 3 CHECKPOINT
Explain Spark with the dishes analogy · transformation vs action · write a groupBy aggregation in both PySpark and SQL · explain why `collect()` is risky.

### 🗂️ 30-SECOND CHEAT SHEET
```
Spark splits data across workers. Driver decides, Executors execute.
Transformation=plan (lazy), Action=go (count/show/write/collect).
PySpark verbs: select filter withColumn when join groupBy agg dropDuplicates write.
SQL = PySpark on the same tables. MERGE = upsert (dedupe source first).
```

---
---

# ⏱️ HOUR 4 — "HOW DO I BUILD PRODUCTION PIPELINES?"

```
 CODE → TEST → QUALITY → WORKFLOW → SCHEDULE → MONITOR → ALERT
```
**Goal:** turn notebook code into a pipeline that runs itself, checks itself, and tells you when it breaks.

### 4.1 Ingestion deep-dive — how data actually arrives
```
 SOURCE
   ├── CSV / Excel  → batch read
   ├── JSON         → batch read
   ├── Database     → JDBC pull / landed extract
   ├── API          → requests → DataFrame
   ├── New files    → AUTO LOADER (incremental)
   └── Events       → Structured Streaming
        ↓
     BRONZE
```
**Auto Loader** — the clerk who only opens NEW boxes:
- **ANALOGY:** a warehouse gets new boxes hourly; instead of recounting everything, the clerk tracks which boxes are new.
```python
(spark.readStream.format("cloudFiles")
   .option("cloudFiles.format","json")
   .option("cloudFiles.schemaLocation","/Volumes/retail/_schema/events")
   .load("/Volumes/retail/landing/events/")
 .writeStream
   .option("checkpointLocation","/Volumes/retail/_chk/events")
   .trigger(availableNow=True)                 # process new files, then stop
   .toTable("retail.bronze.events"))
```
  `schemaLocation` = schema evolves; `checkpointLocation` = remembers processed files = exactly-once & incremental.

**Incremental** (only new rows): checkpoint (streaming/Auto Loader), or **high-water mark** (`WHERE updated_ts > last_mark`, advance the mark only *after* a successful write so a crash safely reprocesses).

### 4.2 Streaming — river vs bucket

| Batch (bucket) | Streaming (river) |
|---|---|
| process periodically (daily/hourly) | process continuously/incrementally |
| simpler | more moving parts |
| daily sales | live transactions |

```
 BATCH:     [====data====] → process → result
 STREAMING: event→event→event→event →(micro-batch)→ result ...continuous
```
Key parts: **micro-batch** (small batches per trigger), **checkpoint** (the bookmark → exactly-once + resume), **watermark** (how late events may be → bounds state), **output mode** (append/update/complete), **late/out-of-order data** (order by event-time/sequence, not arrival). Tip: many teams run streaming jobs with `availableNow=True` *as* their cheap incremental batch.

### 4.3 CDC — change data capture
Source emits INSERT/UPDATE/DELETE events with a sequence.
```
 Customer 101: INSERT → UPDATE → UPDATE → DELETE
```
Apply to Silver: dedupe & **order by sequence** (not arrival) → MERGE with three branches (DELETE / UPDATE / INSERT). Gotchas: ordering, deletes (don't leave ghosts), late changes, dedup.

### 4.4 SCD — keeping history (customer moves city)
```
 SCD1 "Replace":  Mumbai ❌ → Pune ✅        (no history)
 SCD2 "Remember": John|Mumbai|2025→2026|is_current=false
                  John|Pune  |2026→9999|is_current=true
```
Use SCD1 for typo fixes; SCD2 when analysts must see "as of" the old value. *SCD1 forgets, SCD2 remembers.*

### 4.5 Data quality — pipeline success ≠ data success

- **MINDSET:** *the job turning green does not mean the numbers are right.*
```
 DATA QUALITY
   ┌────┼────────┬──────────┐
   ↓    ↓        ↓          ↓
  NULL DUPLICATE VALIDITY REFERENTIAL
        ↓
 INGEST → CHECK → GOOD→Silver / BAD→Quarantine → (breach>threshold → FAIL)
```
- **ANALOGY:** a restaurant checks the food is fresh before serving. Same for data before Gold.
```python
rules = (F.col("customer_id").isNotNull()) & (F.col("amount") > 0) & F.col("order_date").isNotNull()
clean = df.filter(rules)
bad   = df.filter(~rules).withColumn("_dq_reason", F.lit("failed_rules"))
bad.write.format("delta").mode("append").saveAsTable("retail.silver.sales_quarantine")  # keep evidence
if bad.count()/max(df.count(),1) > 0.10:
    raise ValueError("DQ breach >10% — stop before publishing wrong numbers")
```
- **COMMON MISTAKE:** `df.na.drop()` silently deletes bad rows — you lose the audit trail and can't explain missing revenue. **Quarantine, never silent-drop.**
- **MEMORY HOOK:** *Technical success ≠ business correctness.*

### 4.6 Workflows — automation
- **ANALOGY:** an assembly line — each station runs in order, only after the previous one finished.
```
 Task1 INGEST → Task2 SILVER → Task3 GOLD → Task4 QUALITY → notify
```
Settings that matter: **dependencies** (order), **parameters** (env/date), **schedule** (cron/file-arrival), **retries** (handle transient failure), **timeout** (kill a hang), **alerts** (email/Slack on failure), **job/serverless compute** (ephemeral = cheap).
- **ORCHESTRATION in one breath:** *what to run → when → in what order → what if it fails → who gets alerted.*

### 4.7 Logging & monitoring — know whether it worked
Write a run-audit row every pipeline: `pipeline_name, run_id, start, end, records_read, records_written, records_quarantined, status, error`. Then troubleshoot by querying FAILED runs, comparing read-vs-written over time, and watching quarantine trend up.

### ✅ HOUR 4 CHECKPOINT
Explain Auto Loader's checkpoint · batch vs streaming · why quarantine beats `na.drop()` · sketch a 4-task workflow with retries + alert · state "pipeline success ≠ data success."

### 🗂️ 30-SECOND CHEAT SHEET
```
Auto Loader = incremental file ingest (schemaLocation + checkpoint).
Streaming = river; checkpoint=bookmark; watermark=lateness bound.
DQ: GOOD→Silver, BAD→Quarantine, breach→FAIL. Never silent-drop.
Workflow = Tasks + dependencies + retries + timeout + alerts on job compute.
Monitor via an audit table. Green job ≠ correct data.
```

---
---

# ⏱️ HOUR 5 — "HOW DO I MAKE IT ENTERPRISE-READY?"

```
 ENTERPRISE
   ├── GOVERNANCE (Unity Catalog)
   ├── SECURITY (grants, secrets, SP)
   ├── PERFORMANCE (Spark UI, tuning)
   ├── COST (right compute, auto-stop)
   ├── DEPLOYMENT (Git, bundles, Dev→Test→Prod)
   └── MONITORING
```

### 5.1 Unity Catalog — governance & organization

- **WHAT:** the control center for *where data lives* and *who can touch it*.
```
 METASTORE
    ↓
 CATALOG      (retail_dev / retail_prod)
    ↓
 SCHEMA       (bronze / silver / gold)
    ↓
 TABLE / VIEW / VOLUME
```
- **ANALOGY (library):** Metastore = the library · Catalog = a floor · Schema = a section · Table = a book · Volume = a shelf of loose files.
- **MIND MAP:**
```
            UNITY CATALOG
                 │
      ┌──────────┼──────────┐
      ↓          ↓          ↓
   SECURITY   LINEAGE    DISCOVERY
  permissions who-used-it find data
  ownership   where-from  ownership
      ↓
    AUDIT
```
- **Managed vs External table:** managed = UC owns data+files (drop deletes data); external = UC owns metadata, files live in your storage (drop keeps files). **Volume** = governed folder for files. **External location / storage credential** = governed pointers to cloud storage (design-only on Free Edition).
- **MEMORY HOOK:** *Catalog = building, Schema = floor, Table = room.*

### 5.2 Security — who can do what
```
 WHO? → CAN ACCESS WHAT? → WHY? → FROM WHERE? → WHAT DID THEY DO?
```
```sql
GRANT USE CATALOG ON CATALOG retail TO `analysts`;
GRANT USE SCHEMA  ON SCHEMA  retail.gold TO `analysts`;
GRANT SELECT      ON SCHEMA  retail.gold TO `analysts`;
GRANT SELECT, MODIFY ON TABLE retail.silver.sales TO `data_engineers`;
```
- **Rules:** grant to **groups** not people; you need **USE CATALOG + USE SCHEMA** before any table grant resolves; prod jobs run as a **service principal** (not a human); least privilege (analysts get SELECT on Gold only). Row/column controls (masks) protect PII.
- **COMMON MISTAKE (and classic incident):** "analyst can see the schema but every SELECT is denied" → missing `SELECT` grant.

### 5.3 Secrets — never hard-code
```
 BAD:  password = "abc123"                      ← leaks via Git/logs
 GOOD: password = dbutils.secrets.get(scope="retail-prod", key="db-pwd")  ← auto-redacted
```
Different secret scope per environment; back scopes with Key Vault / Secrets Manager in enterprises.

### 5.4 Performance — measure first, optimize second
```
 SLOW JOB → open SPARK UI → find the slow STAGE → fix THAT one thing
   ├── big shuffle?        → filter early / avoid needless wide ops
   ├── data skew?          → AQE skew-join / salt the hot key
   ├── big ⋈ small?        → broadcast(small)
   ├── too many files?     → OPTIMIZE (+ ZORDER / Liquid Clustering)
   ├── full scan?          → predicate pushdown + column pruning
   └── wrong partitioning? → repartition / coalesce
```
**Data skew analogy:** 99 workers have 10 boxes each; one worker has 10,000 → that one task holds up the whole job. Fix: spread the hot key (salt) or let AQE split it.
**Joins:** small+large → broadcast the small one (no shuffle). large+large → shuffle (expensive). Skewed key → investigate.
Free wins already on: **AQE** (runtime re-optimize) and **Photon** (fast engine). ⚠ Never partition by a high-cardinality column (millions of tiny folders).
- **MEMORY HOOK:** *Measure first, optimize second. Find the slow stage, fix that.*

### 5.5 Cost
```
 COST = COMPUTE + STORAGE + SQL + JOBS + WASTE
 CONTROL: right compute → auto-termination → right-sizing → optimized jobs → monitor usage
```
Biggest levers: stop idle all-purpose clusters (use job/serverless + auto-stop), go incremental not full-reload, OPTIMIZE to avoid scanning millions of small files.

### 5.6 Deployment — Git → Dev → Test → Prod
```
 CODE → GIT → PULL REQUEST → REVIEW → TEST → DEPLOY → MONITOR

 🧪 DEV (retail_dev)  build & experiment, sample data
      ↓ PR + CI (lint + unit tests)
 🔍 TEST (retail_test) realistic data, service principal
      ↓ bundle deploy
 🚀 PROD (retail_prod) locked down, SP-only, monitored
```
- **Isolation lives in config, not code:** same notebooks everywhere; only the `env` parameter changes (→ catalog, paths, secret scope, SP).
- **Parameters:** instead of `path="/dev/orders"`, use `env="dev"` → build `catalog=f"retail_{env}"`. Hard-coding `retail_prod` in promoted code = TEST writes to PROD. That's the bug parameters kill.
- **CI/CD with Databricks Asset Bundles (current standard):** a `databricks.yml` describes jobs/pipelines + per-env **targets**, deployed with the Databricks CLI from GitHub Actions / Azure Pipelines. Versioned, reviewed, identical across envs — kills "someone configured prod differently in the UI."
- **MEMORY HOOK:** *DEV creates · TEST proves · PROD delivers.*

### ✅ HOUR 5 CHECKPOINT
Catalog→Schema→Table with the library analogy · why grant to groups + the two USE grants · bad vs good secrets · diagnose a slow job from the Spark UI · explain Dev/Test/Prod isolation via parameters · name the current deployment tool (Asset Bundles).

### 🗂️ 30-SECOND CHEAT SHEET
```
Unity Catalog = governance: Metastore→Catalog→Schema→Table/Volume. Grant to GROUPS.
Secrets via dbutils.secrets. Prod runs as a service principal.
Slow job → Spark UI → slowest stage → broadcast/salt/OPTIMIZE/repartition.
Cost: job/serverless + auto-stop + incremental. Deploy: Git + Asset Bundles, Dev→Test→Prod.
```

---
---

# ⏱️ HOUR 6 — "CAN I BUILD A REAL PROJECT?" (Capstone + Incidents + Interview)

No more lectures. You get a requirement, messy data, failures, and an interview. **Attempt before reading solutions.**

### 6.1 The capstone
```
         RETAIL COMPANY
    ┌────────┼────────┐
   ERP      CRM      FILES(CSV/Excel) + API + web events
    └────────┼────────┘
             ↓ INGESTION
          🥉 BRONZE → 🥈 SILVER → 🥇 GOLD → SQL WAREHOUSE → POWER BI
```
**Requirements:** daily sales pipeline · customer + product data · incremental loads · DQ checks · deduplication · SCD where appropriate · business KPIs · scheduling · monitoring · error handling · security · prod deployment.

### 6.2 The messy data (what you must handle)
```
 duplicate records · nulls · bad dates · wrong types · missing customers
 late-arriving records · schema changes · duplicate transactions · invalid amounts
```
Map each to a fix (quiz yourself first):
<details><summary>Fixes</summary>

- duplicates → `dropDuplicates`/dedup-then-MERGE on business key · nulls → quarantine or `na.fill` per column · bad dates → `to_date` + range check, quarantine fails · wrong types → explicit cast · missing customers → `left` join + flag (don't inner-drop) · late records → watermark + order by event-time/sequence · schema changes → `mergeSchema` (additive) / fail-fast (breaking) · duplicate transactions → dedupe by txn id, idempotent MERGE · invalid amounts → `amount>0` rule → quarantine.
</details>

### 6.3 Capstone tasks (do them in order)
1 understand requirements · 2 identify sources · 3 design architecture · 4–6 design Bronze/Silver/Gold · 7 create Delta tables · 8 PySpark transforms · 9 SQL · 10 handle duplicates · 11 incremental · 12 validate quality · 13 workflow · 14 dependencies · 15 monitoring · 16 alerts · 17 governance · 18 performance · 19 Power BI output · 20 explain the architecture.

### 6.4 Incident simulator (investigate before opening the cause)

**Failure 1 — "Job: 20 min yesterday, 3 hours today. Code unchanged."**
<details><summary>Investigate → cause</summary>Spark UI stages; compare data volume; new skewed key (one long task); small-file explosion; broadcast→shuffle flip (dim grew); less compute. Fix the one the UI points to.</details>

**Failure 2 — "Duplicate records in Gold."**
<details><summary>cause</summary>Appended instead of MERGE, or MERGE source not deduped, or checkpoint deleted (reprocessing). Fix: dedupe source → MERGE on business key (idempotent).</details>

**Failure 3 — "A user can't access a table."**
<details><summary>cause</summary>Missing grant — likely has USE CATALOG/SCHEMA but no `SELECT`; or not in the right group; or (external) no access to the storage location.</details>

**Failure 4 — "New column appeared in source."**
<details><summary>cause</summary>Schema evolution: `mergeSchema`/Auto Loader schema evolution for additive changes; fail-fast + alert + version the schema for breaking changes.</details>

**Failure 5 — "Silver succeeds but business numbers are wrong."**
<details><summary>cause</summary>Pipeline success ≠ data success. Trace counts layer by layer via the audit table: inner join dropped rows? dedup removed real rows? DQ quarantined too much? wrong join key? a bad SCD close? Check transforms, not infra.</details>

**Failure 6 — "Power BI dashboard is slow."**
<details><summary>cause</summary>BI querying Silver/raw instead of pre-aggregated Gold; SQL Warehouse too small/asleep; Gold not OPTIMIZEd; import vs DirectQuery mismatch. Serve curated Gold via a right-sized warehouse.</details>

### 6.5 Interview bank (sample — grade yourself 0–10; ideal answers reference the hour)
- **Fundamentals (10):** what is Databricks · lakehouse vs lake vs warehouse · workspace/compute/notebook · managed vs external table · Volume · SQL Warehouse vs cluster · serverless · Unity Catalog · Delta basics · medallion.
- **Spark (15):** driver vs executor · partition/task/stage/job · transformation vs action · lazy eval · narrow vs wide · shuffle · DAG · why collect is risky · repartition vs coalesce · cache vs persist · broadcast join · skew & fixes · AQE · why avoid Python UDFs · DataFrame vs RDD.
- **Delta (15):** Delta vs Parquet · transaction log · ACID · time travel uses · schema enforce vs evolve · MERGE + duplicate-key failure · OPTIMIZE · ZORDER vs partition · VACUUM + danger · copy-on-write · why small update rewrites files · how ACID over files · schema evolution strategy · CDC apply · idempotency.
- **PySpark (15) / SQL (15):** the verbs; window to keep-latest; dedupe; inner-vs-left risk; running total; HAVING vs WHERE; rank/dense_rank/row_number; pivot; CTE vs subquery; explicit schema vs inferSchema; when SQL vs PySpark.
- **Architecture (15):** medallion & layer rules · why Bronze · why Delta · Auto Loader vs batch vs streaming · MERGE · SCD2 design · dup-event handling · late data · schema evolution · serve-Gold-not-raw · lakehouse rationale.
- **Performance (10) / Production (10) / Troubleshooting (15) / Scenario (20):** the incidents in 6.4 plus: idempotency end-to-end · Dev/Test/Prod isolation · monitoring/alerting design · cut cost 40% · ingest 100GB/day · 2 a.m. failure playbook.

For each answer grade yourself: **what I got right → what I missed → better answer → senior answer → architect answer.**

---
---

# 🧰 FINAL CHEAT SHEETS & RECALL TOOLS

## A. The "10 questions" to ask on ANY Databricks project
```
1 Where does data come from?      6 Where is business-ready data?
2 How does it arrive?             7 How is quality validated?
3 Where is raw stored? (Bronze)   8 How is it automated?
4 How is it transformed?          9 Who can access it?
5 Where is clean data? (Silver)  10 How is it deployed/monitored/troubleshot/optimized?
```
Answer these and you understand almost any Databricks architecture.

## B. "I need to… → use…" component cheat sheet
```
Process large data              → Spark
Store reliable tables           → Delta
Query / analytics               → SQL  (+ SQL Warehouse for BI)
Build transformations           → PySpark / SQL
New files arriving              → Auto Loader
Continuous/real-time            → Structured Streaming
INSERT/UPDATE/DELETE from source→ CDC + MERGE
Keep history                    → SCD2   (don't need it → SCD1)
Upsert by key                   → MERGE (dedupe source first)
Organize raw/clean/business     → Bronze / Silver / Gold
Govern data & access            → Unity Catalog
Automate pipelines              → Workflows
Deploy code                     → Git + Asset Bundles (Dev→Test→Prod)
Monitor                         → audit table + Workflow alerts
Optimize                        → Spark UI → broadcast/salt/OPTIMIZE/repartition
Passwords/keys                  → dbutils.secrets
```

## C. Decision tree
```
 I HAVE DATA → where from? (DB / FILE / API)
      ↓ INGEST → 🥉 BRONZE
      ↓ need cleaning? YES → 🥈 SILVER
      ↓ need business logic? YES → 🥇 GOLD
      ↓ who uses it?
        ├─ BI → SQL Warehouse → Power BI
        └─ ML → ML pipeline
```

## D. "Confusing concepts" quick differences
```
repartition vs coalesce   : shuffle(up/down,even) vs no-shuffle(down only)
cache vs persist          : cache=persist(default) ; persist=you pick storage level
batch vs streaming        : bounded-now vs continuous-micro-batches+checkpoint
Parquet vs Delta          : static files vs files+log (ACID/updates/history)
managed vs external table : UC owns data+files vs UC owns metadata only
view vs table             : saved query (no data) vs stored data
SCD1 vs SCD2              : overwrite vs versioned history
partition vs cluster(ZORDER): low-card folders vs layout for skipping (high-card safe)
job vs task               : whole scheduled unit vs one step
catalog vs schema         : top container vs folder of tables
transformation vs action  : lazy plan vs triggers execution
narrow vs wide            : no data movement vs shuffle ("wide=wire")
driver vs executor        : decides vs executes
```

## E. Memory tricks
```
Data journey  → I-S-T-V-O-S-S-M-G-D ("I Store Treasure, Validate Our Stuff, Schedule, Monitor, Govern, Deploy")
Medallion     → Raw → Reliable → Relevant  (Bronze/Silver/Gold)
Spark         → Driver Decides, Executors Execute
Lazy          → Transformation = Plan, Action = Go
SCD           → SCD1 Replace, SCD2 Remember
Lakehouse     → Lake stores + Warehouse analyzes = both
MERGE         → Match→Update, Miss→Insert
Quality       → Technical success ≠ Business correctness
Deploy        → DEV creates, TEST proves, PROD delivers
Perf          → Measure first, optimize second
```

## F. Troubleshooting flowchart — "what to do when I don't know what to do"
```
                 SOMETHING IS WRONG
                        │
           ┌────────────┴────────────┐
        JOB FAILED               SLOW / COSTLY
           │                          │
      Jobs UI → failed task      Spark UI → slowest stage
      → READ THE ERROR FIRST     → shuffle? skew? small files?
           │                          │
      grants? path/catalog?      broadcast / salt / OPTIMIZE /
      secret scope? schema?      incremental / right-size compute
      dependency/library?             │
           └────────────┬─────────────┘
                        ↓
          fix → re-run (safe = idempotent)
          → verify counts in the audit table
          → write down the root cause
                        ↓
      stuck after 2 real tries? ask a teammate WITH:
      what you tried + exact error + run link (not "it's broken")
```

## G. Production checklist (before calling a pipeline "done")
```
[ ] parameterized (env/paths/dates) — nothing hard-coded
[ ] idempotent (MERGE on business key / checkpoint)
[ ] incremental where data is large
[ ] DQ gate + quarantine + failure threshold
[ ] audit-table logging (counts, status, run_id, error)
[ ] error handling (try/except, meaningful failures)
[ ] secrets via dbutils.secrets
[ ] least-privilege grants; prod runs as service principal
[ ] scheduled Job with retries + timeout + failure alert
[ ] job/serverless compute with auto-terminate
[ ] OPTIMIZE / broadcast for big tables
[ ] in Git; deployed via Asset Bundle across Dev→Test→Prod
[ ] monitored (audit + alerts + anomaly checks)
```

## H. The "Databricks in your head" master map (final recall)
```
            DATABRICKS
          ┌─────┴─────┐
       STORAGE     COMPUTE
        Delta       Spark
          └─────┬─────┘
          PROCESS DATA
         ┌──────┴──────┐
       PySpark         SQL
         └──────┬──────┘
            🥉 BRONZE → 🥈 SILVER → 🥇 GOLD
                     ↓
               SQL WAREHOUSE → Power BI / ML
   ┌───────────────────┼───────────────────┐
 WORKFLOWS         UNITY CATALOG        (parameters)
 automation         governance
   └───────────────────┼───────────────────┘
                   PRODUCTION
            ┌──────────┼──────────┐
         MONITOR     SECURE     OPTIMIZE
            └──────────┼──────────┘
                  BUSINESS VALUE
```

## I. 10-second recall when someone says "build this in Databricks"
```
1 SOURCE  2 INGEST  3 BRONZE  4 SILVER  5 GOLD
6 COMPUTE(Spark/SQL)  7 QUALITY  8 AUTOMATION  9 GOVERNANCE  10 PRODUCTION
```

## J. The project-ready mindset
> Don't ask *"what feature does Databricks have?"* Ask *"what problem am I solving → which component solves it → how does it connect to the pipeline → how do I make it production-ready?"*
>
> You're ready not when you can define Delta Lake, but when you can take a **business requirement → architecture → ingest → bronze → silver → gold → PySpark/SQL → quality → workflow → governance → monitoring → deployment → Power BI** and actually build it.

*Pair this with the project-ready course (`02-project-ready-course.md`) — the code-and-interview-dense ShopHub build.*
