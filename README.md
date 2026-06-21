# Incremental Excel-to-MariaDB ETL

An R-based incremental ETL platform for importing operational Excel and ZIP
files into MariaDB raw, clean, and monthly analytical tables.

> This repository contains a sanitized portfolio version. Source files,
> customer records, vehicle identifiers, employee data, internal locations,
> database names, and company-specific report codes are not included.

## Data Pipelines

The script coordinates four incremental workflows:

1. Warranty claim workbooks into raw, clean, and monthly tables
2. Customer survey workbooks into raw and clean tables
3. Monthly customer-retention snapshots into clean and summary tables
4. Service-visit ZIP archives into raw and deduplicated tables

## Incremental Design

Each pipeline maintains an import log with the source path, filename, file
size, modification time, and import timestamp. Only new or changed files are
processed. Affected business keys or months are recalculated instead of
rebuilding every analytical table.

## Database Write Safety

This script performs state-changing operations, including `DELETE`, `TRUNCATE
TABLE`, `REPLACE INTO`, table creation, and append writes.

Execution is blocked by default:

```text
ENABLE_DATABASE_WRITE=false
```

Set it to `true` only after reviewing all source paths, target databases,
schemas, and backups. Use dedicated minimum-permission write credentials.

## Key Features

- Multi-format date and time parsing
- Dynamic Excel header detection
- File-level change detection
- Business-key deduplication
- Targeted deletion and recalculation
- Monthly aggregation
- Safe index creation
- Import audit logs
- ZIP extraction and workbook ingestion

## Technology

- R and MariaDB
- `DBI` and `RMariaDB`
- `readxl`
- `dplyr`, `purrr`, and `stringr`
- `lubridate` and `hms`
- PowerShell archive extraction on Windows

## Project Structure

```text
.
├── scripts/
│   └── incremental_etl_pipeline.R
├── .env.example
├── .gitignore
└── README.md
```

## Installation

```r
install.packages(c(
  "readxl", "dplyr", "DBI", "RMariaDB", "purrr",
  "stringr", "lubridate", "hms", "showtext", "sysfonts"
))
```

## Running

After carefully reviewing `.env.example` and configuring a test database:

```r
source("scripts/incremental_etl_pipeline.R", encoding = "UTF-8")
```

The configured files must provide the business fields referenced by each
pipeline. Test schema changes with synthetic data before production use.

## Data Privacy

Never commit source workbooks, ZIP archives, import logs, database dumps,
customer comments, vehicle identifiers, employee information, or credentials.
