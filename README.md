# Weather Medallion Pipeline on Databricks

An end-to-end data engineering pipeline that pulls hourly weather data from the free Open-Meteo API for 6 Indian cities and processes it through bronze, silver and gold Delta tables.

## Architecture
Open-Meteo API → raw JSON files (Unity Catalog Volume) → Bronze → Silver → Gold

| Layer | What it holds | Table |
|---|---|---|
| Bronze | Raw nested JSON as received, plus `source_file` and `ingest_time` | `bronze_weather` |
| Silver | Flattened, cleaned, deduplicated: one row per city per hour | `silver_weather` |
| Gold | Daily summary per city: avg/max/min temperature, rain, humidity | `gold_daily_city_weather` |

## Tools
Databricks (Free Edition), PySpark, Delta Lake, Unity Catalog, Python (requests), Open-Meteo API

## How it works
1. **Ingest:** Python calls the API for each city and saves one JSON file per city into a Volume.
2. **Bronze:** Spark reads the new files and appends them to a Delta table with metadata columns.
3. **Silver:** `arrays_zip` and `explode` flatten the nested hourly lists into rows. Rows with nulls or impossible values (temperature outside -50 to 60 °C, humidity outside 0 to 100%) are removed. A window function keeps only the latest record per city and hour.
4. **Gold:** hourly data is aggregated into daily statistics per city.

## Results
- Silver: 720 rows (6 cities × 24 hours × 5 days) from 30 bronze rows, after deduplication
- Gold: 30 rows (6 cities × 5 days)
- Warmest city: Mumbai, 27.5 °C average. Coolest: Delhi, 17.7 °C average

## Screenshots
![Silver verify](silver.png)
![Gold table](Gold.png)
![Insight](insight.png)

## Design notes
- Bronze uses append, silver and gold use overwrite, so reruns are safe.
- Deduplication in silver handles overlapping API runs.
- Each run loads only its own files, using a timestamp in the filename.

## Files
- `weather_medallion_pipeline.ipynb`: the full notebook with outputs
- `weather_medallion_pipeline.py`: source version

## Author
Arijit Banerjee
