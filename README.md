<div align="center">

# 🧱 Databricks Mastery

### From layman to project-ready Data Engineer — in 6 focused hours

*A visual, analogy-first, project-based path to real Databricks competence.*
*Not a definition dump — a map you can redraw from memory and build from.*

[![Made with](https://img.shields.io/badge/built%20with-one%20real%20project-1f6f6b)](#the-one-project-you-build)
[![Level](https://img.shields.io/badge/level-beginner%20→%20project--ready-b07a3c)](#whats-inside)
[![Focus](https://img.shields.io/badge/approach-80%2F20%20practical-c9a227)](#the-8020-what-actually-earns-your-salary)
[![License](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

</div>

---

## Why this exists

Most Databricks material teaches **features**. You finish able to *define* Delta Lake, but freeze when a real ticket lands on your desk. This repo flips that: you learn Databricks as a **system that solves a business problem**, built around **one continuous retail data platform**, so that after six hours you can take a requirement and actually *design it, build it, deploy it, schedule it, monitor it, troubleshoot it, and explain it*.

> **The goal:** not *"I learned Databricks."*
> But *"Give me a Databricks requirement — I know what to do."*

---

## What's inside

| # | Resource | What it is |
|---|----------|------------|
| 📘 | **[Visual Mind-Map Mastery](docs/01-visual-mindmap-mastery.md)** | The flagship course. Every concept taught visually: *What → Why → Picture → Analogy → Project → Code → Mistake → Troubleshoot → Memory hook → Recall.* Six hours as six mind maps. |
| 📗 | **[Project-Ready Course](docs/02-project-ready-course.md)** | The code-and-interview-dense companion. Builds the "ShopHub" e-commerce platform with hands-on tasks (hidden solutions), 70-question interview bank, incidents, capstone, and a /210 readiness scorecard. |
| 🗺️ | **[Visual Cheat Sheet](cheatsheet/index.html)** | A single pictorial one-pager — the factory/medallion flow, Spark engine, decision tables, confusing-concept pairs, and 30-second memory cards. Theme-aware, mobile-friendly. *([enable GitHub Pages](#-view-the-cheat-sheet-online) to view it live.)* |

---

## The 80/20 — what actually earns your salary

Ignore the 80% of features nobody touches. These nine muscles are what a working DE uses weekly:

```
1  Read data → shape with the DataFrame API → write Delta
2  Organize storage as Bronze / Silver / Gold (Medallion)
3  Load incrementally (only new/changed data), not full reloads
4  MERGE for upserts · SCD1 / SCD2 for dimensions · handle CDC
5  Auto Loader + Structured Streaming for file / event ingestion
6  Govern with Unity Catalog: catalogs, schemas, volumes, GRANTs, secrets
7  Enforce data quality · log / monitor · make pipelines idempotent
8  Parameterize · Git · deploy DEV→TEST→PROD via Asset Bundles · schedule as Jobs
9  Tune: read the Spark UI, kill shuffles/skew, fix small files, OPTIMIZE
```

---

## The master mental model

Every Databricks feature lives in exactly one of these boxes. When you meet something new, don't memorize it — **place it on this map.**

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
   ORGANIZE → QUALITY → SERVE → SCHEDULE → MONITOR → GOVERN → DEPLOY
```

**Data-journey mnemonic:** *Ingest · Store · Transform · Validate · Organize · Serve · Schedule · Monitor · Govern · Deploy.*

---

## The one project you build

A **retail company** modernizing its data platform — the same project runs through every lesson.

```
 SOURCES (ERP · CRM · SQL DB · CSV/Excel · API · web events)
    ↓ INGESTION  (batch + Auto Loader + streaming)
 🥉 BRONZE   raw, exactly as received
    ↓
 🥈 SILVER   clean · typed · deduped · validated
    ↓
 🥇 GOLD     daily sales · customer-360 · product KPIs
    ↓ SQL WAREHOUSE
 📊 Power BI        🤖 ML models
```

**Raw → Reliable → Relevant.**

---

## How to use this repo

1. **Start with the [Visual Mind-Map Mastery](docs/01-visual-mindmap-mastery.md)** — read one hour, cover the solutions, do the recall questions out loud.
2. **Drill with the [Project-Ready Course](docs/02-project-ready-course.md)** — attempt each task *before* opening its solution; take the checkpoints honestly.
3. **Keep the [Cheat Sheet](cheatsheet/index.html) open** while you work.
4. **Grade yourself strictly** — the readiness score only helps if it's honest.
5. Spin up a free [Databricks Free Edition](https://www.databricks.com/learn/free-edition) workspace and run the code for real.

> **Free Edition note:** the courses build on managed tables + Volumes (what Free Edition runs). Cloud-storage topics — External Locations, Storage Credentials, classic-cluster tuning, Asset-Bundle CLI deploys — are marked **`[DESIGN-ONLY]`** because the free tier can't run them, but they're taught in full since interviews test them.

---

## 🌐 View the cheat sheet online

Enable **GitHub Pages** to host the cheat sheet as a live web page:

1. Go to **Settings → Pages**.
2. Under *Build and deployment*, set **Source** = `Deploy from a branch`, **Branch** = `main`, folder = `/ (root)`.
3. Save. In ~1 minute your cheat sheet is live at
   `https://<your-username>.github.io/databricks-mastery/cheatsheet/`

---

## Repository structure

```
databricks-mastery/
├── README.md                         ← you are here
├── LICENSE                           ← MIT
├── docs/
│   ├── 01-visual-mindmap-mastery.md  ← flagship visual course
│   └── 02-project-ready-course.md    ← code + interview + capstone
├── cheatsheet/
│   └── index.html                    ← pictorial one-page cheat sheet
└── .github/
    └── TOPICS.md                     ← suggested repo topics/tags
```

---

## Topics covered

`Spark` · `PySpark` · `SQL` · `Delta Lake` · `Medallion Architecture` · `Unity Catalog` ·
`Auto Loader` · `Structured Streaming` · `CDC` · `SCD1 / SCD2` · `MERGE` · `Data Quality` ·
`Workflows / Jobs` · `Secrets` · `Performance Tuning` · `CI/CD & Asset Bundles` ·
`DEV→TEST→PROD` · `Monitoring` · `Cost Optimization` · `Troubleshooting` · `Interview Prep`

---

<div align="center">

*Built as a learning resource. Databricks renames compute tiers and tooling between releases — confirm exact labels in your own workspace.*

**If this helped you get project-ready, leave a ⭐.**

</div>

## More in this series

- [Power BI Mastery](https://github.com/AmanDBohra/powerbi-mastery)
- [Python for Data Engineering](https://github.com/AmanDBohra/python-for-data-engineering)
- [Data Storytelling & KPI Design](https://github.com/AmanDBohra/data-storytelling-kpi)
- [Project Leadership](https://github.com/AmanDBohra/project-leadership)
- [Free certification study guides](https://amandbohra.github.io/portfolio/guides/index.html)

If this helped you, a ⭐ makes it easier for other learners to find.

## About the author

**Aman Bohra** is a senior analytics and BI professional with 9+ years across Qlik, Power BI, Databricks and SQL.

[Portfolio](https://amandbohra.github.io/portfolio/) · [LinkedIn](https://www.linkedin.com/in/aman-bohra) · [More repositories](https://github.com/AmanDBohra?tab=repositories)
