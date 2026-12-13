# NYC Taxi Automated Backfill & Medallion Load

An Azure Databricks pipeline that automatically detects and downloads the latest available NYC TLC Yellow Taxi trip data, then processes it through a Medallion architecture (Bronze, Silver, Gold) using PySpark, Delta Lake and Unity Catalog.

> **Phase 1:** automated backfill and initial load. Incremental processing, SCD Type 2 and job orchestration are planned (see [Roadmap](#roadmap)).

---

## Architecture

![Architecture diagram](architecture.png)

```
NYC TLC website
      |
      |  automated backfill (detects the latest available months)
      v
Landing   (Unity Catalog volume: raw Parquet + CSV)
      |
      v
Bronze    yellow_trips_raw          raw trips as Delta + processed_timestamp
      |
      v
Silver    yellow_trips_cleansed     filtered, decoded, renamed, trip duration
          taxi_zone_lookup          cleaned lookup + SCD Type 2 columns
          yellow_trips_enriched     trips + pickup/dropoff borough and zone
      |
      v
Gold      daily_trip_summary        daily trips, fares and revenue
```

---

## Tech Stack

| Area | Tools |
|---|---|
| Platform | Azure Databricks |
| Processing | PySpark, Spark SQL |
| Storage format | Delta Lake |
| Governance | Unity Catalog (catalog, schemas, volumes, managed tables) |
| Cloud | Microsoft Azure (ADLS Gen2 via Unity Catalog access connector) |
| Language | Python |

---

## Data Source

[NYC Taxi & Limousine Commission (TLC) Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

- **Yellow taxi trip records:** monthly Parquet files (millions of trips per month)
- **Taxi zone lookup:** CSV mapping each `LocationID` to its borough, zone and service zone

Data files are not stored in this repository. They are downloaded by the backfill notebook.

---

## Key Features

### 1. Automated backfill with availability detection
TLC publishes data with a delay of around 2–3 months, so the latest months are not always available. Instead of hardcoding dates, the backfill notebook:
- Checks the TLC website month by month, starting from the current month, using lightweight HTTP `HEAD` requests (no download needed)
- Keeps the **latest 6 months that are actually published**, skipping unpublished months automatically
- Downloads only months that are not already in the landing volume, so it is **safe to re-run (idempotent)**
- Removes month folders older than the current window, so the landing zone always holds the latest data

### 2. Dynamic data quality filter
The Silver layer removes out-of-range trips (e.g. a record dated 2007) using a date range taken from the months actually loaded in the landing zone, so no dates are hardcoded and the filter updates automatically when new months arrive.

### 3. Medallion architecture
Each layer depends only on the layer before it, with a clear purpose:
- **Bronze:** raw data, unchanged, plus an audit timestamp
- **Silver:** cleaned, validated and enriched data
- **Gold:** aggregated, business-ready data

---

## Project Structure

```
nyc-taxi-automated-backfill-medallion/
├── README.md
├── architecture.png
├── screenshots/
├── one_off/
│   ├── catalog_schema_volume.ipynb             # create catalog, schemas and volume
│   ├── backfill_historical_yellow_trips.ipynb  # automated download of the latest months
│   └── load_taxi_zone_lookup.ipynb             # download the zone lookup CSV
├── transformations/notebooks/
│   ├── 01_bronze/
│   │   └── yellow_trips_raw.ipynb
│   ├── 02_silver/
│   │   ├── taxi_zone_lookup.ipynb
│   │   ├── yellow_trips_cleansed.ipynb
│   │   └── yellow_trips_enriched.ipynb
│   └── 03_gold/
│       └── daily_trip_summary.ipynb
└── ad_hoc/
    └── yellow_taxi_eda.ipynb                   # exploratory data analysis
```

---

## Unity Catalog Layout

| Object | Name | Purpose |
|---|---|---|
| Catalog | `nyctaxi` | Container for all project data |
| Schema | `00_landing` | Raw source files |
| Volume | `00_landing.data_sources` | Downloaded Parquet and CSV files |
| Schema | `01_bronze` | Raw Delta tables |
| Schema | `02_silver` | Cleaned and enriched Delta tables |
| Schema | `03_gold` | Aggregated Delta tables |

---

## Layer Details

### Bronze: `yellow_trips_raw`
- Reads every monthly Parquet file in one step using a wildcard path
- Adds `processed_timestamp` to record when each row was loaded

### Silver: `taxi_zone_lookup`
- Casts `LocationID` to integer and renames columns to lowercase
- Adds `effective_date` and `end_date` to prepare for SCD Type 2
- Skips Bronze, as it is a small reference table used only for enrichment

### Silver: `yellow_trips_cleansed`
- Filters trips to the loaded date range (data quality)
- Decodes vendor, rate code and payment type codes into readable values
- Calculates `trip_duration` in minutes
- Standardises column names

### Silver: `yellow_trips_enriched`
- Joins the zone lookup **twice** (pickup and dropoff) to add borough and zone names
- Uses left joins so no trips are lost if a location ID has no match

### Gold: `daily_trip_summary`
- Aggregates by pickup date: total trips, average passengers, distance and fare, max/min fare and total revenue

---

## How to Run

**Prerequisites:** an Azure Databricks workspace with Unity Catalog enabled.

1. **Setup:** run `one_off/catalog_schema_volume`
   - If your metastore has no default storage location, set `MANAGED_LOCATION` to your workspace's external location URL (Catalog Explorer > External Locations)
2. **Landing:** run `one_off/backfill_historical_yellow_trips`, then `one_off/load_taxi_zone_lookup`
3. **Bronze:** run `01_bronze/yellow_trips_raw`
4. **Silver:** run in this order: `taxi_zone_lookup`, then `yellow_trips_cleansed`, then `yellow_trips_enriched`
5. **Gold:** run `03_gold/daily_trip_summary`
6. **Analysis (optional):** run `ad_hoc/yellow_taxi_eda`

---

## Exploratory Analysis Findings

Data period: May 2026 to October 2026

- **Top vendor by revenue:** Curb Mobility, with $588,699,706.65 in total revenue.
- **Most popular pickup borough:** Manhattan, with 20,115,277 trips.
- **Most common journey:** Manhattan -> Manhattan, with 18,481,932 trips. Most trips both start and end within Manhattan.
- **Weekly pattern:** Thursday is the busiest day (137,893 trips per day on average) and Monday is the quietest (105,437 trips per day), about 31% more trips on Thursdays than on Mondays.
- **Trend:** Monthly trips grew from 4,090,823 in May 2026 to 4,366,078 in October 2026 (+6.7%).

### Daily trips and revenue (May–October 2026)
![Daily trips and revenue](screenshots/daily_trips_revenue.png)

---

## Key Learnings

- Each Medallion layer should depend only on the layer before it. External sources are accessed only during ingestion.
- Spark uses lazy evaluation, so errors in transformations may only appear when an action (such as a write) runs.
- Left joins preserve all records when enriching with lookup data.
- Simple checks such as min/max dates catch significant data quality issues.
- Designing notebooks to be safely re-runnable (idempotent) makes pipelines more reliable.

---

## Roadmap

- [x] Phase 1: Automated backfill and initial Medallion load
- [ ] Phase 2: Incremental monthly processing (append instead of overwrite)
- [ ] Phase 3: SCD Type 2 for the taxi zone lookup
- [ ] Phase 4: Orchestration with Databricks Jobs (scheduled, with control-flow checks)

---

## Acknowledgements

Built while following the Udemy course **"Azure Databricks and Spark SQL (Python)"** by Malvik Vaghadia, with my own extensions (automated availability detection, landing zone cleanup and dynamic data quality filtering).

---

## Author

**Irene Rose**
Data Engineer | Microsoft Certified: Fabric Data Engineer Associate, Fabric Analytics Engineer Associate (DP-600), Power BI Data Analyst (PL-300)

[LinkedIn](<your-linkedin-url>) | [GitHub](<your-github-url>)
