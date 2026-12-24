# BioVanguard Pharma – Commercial Rx & HCP Lakehouse

## Project Overview

An end-to-end pharmaceutical data engineering solution implemented using Databricks, PySpark, Spark SQL, Delta Lake and Unity Catalog.

The project processes healthcare professional (HCP), drug catalog and prescription sales data using Medallion Architecture.

## Architecture

Source CSV Files → Bronze → Silver → Gold → Dashboard & Genie

- **Bronze:** Raw data ingestion with source metadata.
- **Silver:** Data cleansing, deduplication, incremental extraction and data quality checks.
- **Gold:** Dimensional modeling, SCD Type 2, historical revenue attribution and business analytics.

## Technologies Used

- Databricks
- Python and PySpark
- Spark SQL
- Delta Lake
- Unity Catalog
- Databricks AI/BI Dashboards
- Databricks Genie
- Git and GitHub

## Notebook Execution Order

| Notebook | Purpose |
|---|---|
| 00_setup.py | Catalog, schemas, volume and control table creation |
| 01_bronze_ingestion.py | Raw CSV ingestion |
| 02_silver_cleansing.py | Data cleansing and incremental processing |
| 03_gold_modeling.py | SCD Type 2, fact loading and analytics |

Execute the setup notebook first. Upload the source CSV files to the raw volume, then execute Bronze, Silver and Gold sequentially for Day 1 and repeat for Day 2 using the appropriate day parameter.

These files require the Databricks runtime and are not standalone Python scripts.

## Key Implementations

- Medallion Architecture
- Watermark-based incremental loading
- SCD Type 2 historical tracking
- Surrogate key generation
- Point-in-time HCP attribution
- Unknown HCP handling
- Data quality exception management
- ETL validation
- Interactive business dashboard
- Natural language analytics using Genie

## Validated Business Results

| Metric | Value |
|---|---:|
| Gross Sales | $887,494.00 |
| Total Discounts | $90,205.87 |
| Net Sales | $797,288.13 |
| Total TRx | 1,387 |
| Total NRx | 454 |
| Overall NRx Share | 32.73% |
| Data Quality Exception Transactions | 11 |
| Orphan Transactions | 3 |
| Unattributed Net Revenue | $49,680.00 |

## Repository Structure

- Root directory: Databricks notebook source files
- data/: Source datasets, subject to sharing authorization
- docs/: Project documentation and notebook archive
- evidence/: Implementation and validation screenshots

## Dashboard

Published dashboard: https://dbc-f685da65-689c.cloud.databricks.com/dashboardsv3/01f1ff7e5a3a1474b64dfd5b4c2dcc41/published?o=7474660722103679

## Author

Rahul V  
Batch 15 – Agilisium  
Data Engineering Internship
