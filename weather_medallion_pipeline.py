# Databricks notebook source
# MAGIC %md
# MAGIC # Weather Medallion Pipeline: Bronze, Silver, Gold
# MAGIC
# MAGIC ## Purpose
# MAGIC Collect hourly weather data from the Open-Meteo API for 6 Indian cities and turn it into clean, analysis-ready Delta tables using the medallion pattern.
# MAGIC
# MAGIC ## Flow
# MAGIC API → raw JSON files (Volume) → **bronze** → **silver** → **gold**
# MAGIC
# MAGIC | Layer | Meaning | Table |
# MAGIC |---|---|---|
# MAGIC | Bronze | Raw data exactly as received, plus metadata | `project1.weather.bronze_weather` |
# MAGIC | Silver | Flattened, cleaned and deduplicated, one row per city per hour | `project1.weather.silver_weather` |
# MAGIC | Gold | Daily summary per city, ready for reporting | `project1.weather.gold_daily_city_weather` |
# MAGIC
# MAGIC ## Key locations
# MAGIC - **Raw files:** `/Volumes/project1/weather/raw_files`
# MAGIC - **Schema:** `project1.weather`
# MAGIC
# MAGIC ## Steps in this notebook
# MAGIC 1. **Check the volume:** confirm the folder path works
# MAGIC 2. **Call the API:** fetch hourly weather per city and save one JSON file per city
# MAGIC 3. **Load into bronze:** read this run's JSON files, add `source_file` and `ingest_time`, append to Delta
# MAGIC 4. **Silver:** flatten the nested lists, clean bad values, remove duplicates, write to Delta
# MAGIC 5. **Verify silver:** expect 720 rows (6 cities × 24 hours × 5 days)
# MAGIC 6. **Gold:** group by city and day, calculate average, max and min temperature, rain and humidity
# MAGIC 7. **Verify gold:** expect 30 rows (6 cities × 5 days)
# MAGIC 8. **Insight:** warmest and coolest city
# MAGIC
# MAGIC ## Notes
# MAGIC - Bronze uses `append`, so every run adds rows. Silver removes the duplicates.
# MAGIC - Silver and gold use `overwrite`, so reruns replace them safely.
# MAGIC - Each run adds new JSON files to the volume, and bronze loads only that run's files.
# MAGIC - This notebook runs top to bottom without manual steps, so it can be scheduled as a Workflow.
# MAGIC - Row counts grow as the pipeline runs on new days: silver adds 144 rows and gold adds 6 rows per new day. The numbers above are from the first two runs.
# MAGIC
# MAGIC **Status:** ✅ Pipeline complete
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC
# MAGIC %md
# MAGIC ### Step 1: Check the volume. Lists the files in the raw folder to confirm the path works.

# COMMAND ----------

base = "/Volumes/project1/weather/raw_files"
print(dbutils.fs.ls(base))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2: Call the API. Saves one raw JSON file per city into the volume.

# COMMAND ----------

import requests, json, datetime

base = "/Volumes/project1/weather/raw_files"

cities = {"Delhi":(28.61,77.21), "Mumbai":(19.08,72.88),
          "Bengaluru":(12.97,77.59), "Chennai":(13.08,80.27),
          "Kolkata":(22.57,88.36), "Hyderabad":(17.39,78.49)}

ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d_%H%M%S")

for city, (lat, lon) in cities.items():
    r = requests.get("https://api.open-meteo.com/v1/forecast", params={
        "latitude": lat, "longitude": lon,
        "hourly": "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m",
        "past_days": 3, "forecast_days": 1, "timezone": "UTC"}, timeout=30)
    r.raise_for_status()
    payload = r.json()
    payload["city"] = city
    with open(f"{base}/{city}_{ts}.json", "w") as f:
        json.dump(payload, f)
print("Saved files for run", ts)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Check: confirm the new JSON files were saved in the volume.

# COMMAND ----------

display(dbutils.fs.ls("/Volumes/project1/weather/raw_files"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3: Load into bronze. Reads this run's JSON files, adds `source_file` and `ingest_time`, and appends to the Delta table.

# COMMAND ----------

from pyspark.sql import functions as F

base = "/Volumes/project1/weather/raw_files"

raw = (spark.read.option("multiLine", True).json(f"{base}/*_{ts}.json")
       .withColumn("source_file", F.col("_metadata.file_path"))
       .withColumn("ingest_time", F.current_timestamp()))

raw.write.mode("append").saveAsTable("project1.weather.bronze_weather")
print("bronze loaded")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Check: verify bronze. Counts the rows in `bronze_weather` and previews the city, coordinates and source file of each row.

# COMMAND ----------

df = spark.table("project1.weather.bronze_weather")
print(df.count())
display(df.select("city", "latitude", "longitude", "source_file"))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC **Status:** ✅ Bronze done
# MAGIC **Next:** silver (flatten and clean)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # 🥈 Silver Layer: Flatten and Clean
# MAGIC
# MAGIC **Purpose:** turn the raw nested JSON in bronze into a clean table with one row per city per hour.
# MAGIC
# MAGIC **Flow:** `project1.weather.bronze_weather` → flatten → clean → deduplicate → `project1.weather.silver_weather`

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4: Flatten, clean and write silver
# MAGIC Flattens the nested lists into rows, removes impossible values, keeps only the latest record per city and hour, and writes the Delta table `project1.weather.silver_weather` in overwrite mode.

# COMMAND ----------

from pyspark.sql import functions as F, Window

b = spark.table("project1.weather.bronze_weather")

s = (b.select("city", "ingest_time",
        F.arrays_zip("hourly.time", "hourly.temperature_2m",
                     "hourly.relative_humidity_2m", "hourly.precipitation",
                     "hourly.wind_speed_10m").alias("z"))
      .withColumn("r", F.explode("z"))
      .select("city", "ingest_time",
              F.to_timestamp("r.time").alias("obs_time"),
              F.col("r.temperature_2m").alias("temp_c"),
              F.col("r.relative_humidity_2m").alias("humidity_pct"),
              F.col("r.precipitation").alias("precip_mm"),
              F.col("r.wind_speed_10m").alias("wind_kmh")))

# clean bad values
s = (s.dropna(subset=["city", "obs_time", "temp_c"])
      .filter("temp_c between -50 and 60 and humidity_pct between 0 and 100"))

# keep only the latest record per city + hour
w = Window.partitionBy("city", "obs_time").orderBy(F.col("ingest_time").desc())
s = s.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

s.write.mode("overwrite").saveAsTable("project1.weather.silver_weather")
print("silver written")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 5: Verify silver. Count the rows (expect 720 = 6 cities × 24 hours × 5 days) and preview the data.

# COMMAND ----------

df = spark.table("project1.weather.silver_weather")
print(df.count())
display(df.orderBy("city", "obs_time"))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC **Status:** ✅ Silver done
# MAGIC **Next:** gold (daily summary per city)

# COMMAND ----------

# MAGIC %md
# MAGIC # 🥇 Gold Layer: Daily Summary per City
# MAGIC
# MAGIC **Purpose:** turn hourly silver data into business-ready daily numbers per city.
# MAGIC
# MAGIC **Flow:** `project1.weather.silver_weather` → group by city and day → `project1.weather.gold_daily_city_weather`

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 6: Aggregate and write gold
# MAGIC Groups the hourly rows by city and date, then calculates average, max and min temperature, total rain and average humidity. Saved as a Delta table in overwrite mode.

# COMMAND ----------

from pyspark.sql import functions as F

s = spark.table("project1.weather.silver_weather")

daily = (s.withColumn("date", F.to_date("obs_time"))
          .groupBy("city", "date")
          .agg(F.round(F.avg("temp_c"), 1).alias("avg_temp_c"),
               F.max("temp_c").alias("max_temp_c"),
               F.min("temp_c").alias("min_temp_c"),
               F.round(F.sum("precip_mm"), 1).alias("total_rain_mm"),
               F.round(F.avg("humidity_pct"), 0).alias("avg_humidity")))

daily.write.mode("overwrite").saveAsTable("project1.weather.gold_daily_city_weather")
print("gold written")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 7: Verify gold. Count the rows (expect 30 = 6 cities × 5 days) and preview the data.

# COMMAND ----------

df = spark.table("project1.weather.gold_daily_city_weather")
print(df.count())
display(df.orderBy("city", "date"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 8: Insight. Which city is warmest and coolest on average?

# COMMAND ----------

display(spark.sql("""
  SELECT city,
         ROUND(AVG(avg_temp_c), 1) AS avg_temp,
         MAX(max_temp_c) AS hottest_reading,
         ROUND(SUM(total_rain_mm), 1) AS total_rain_mm
  FROM project1.weather.gold_daily_city_weather
  GROUP BY city
  ORDER BY avg_temp DESC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Insight
# MAGIC - 🔥 **Warmest city:** Mumbai at 27.5°C average
# MAGIC - ❄️ **Coolest city:** Delhi at 17.7°C average

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC **Status:** ✅ Pipeline complete (bronze, silver and gold)
