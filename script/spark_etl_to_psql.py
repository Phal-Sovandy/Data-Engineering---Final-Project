from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp
import os
import sys

# Ensure Spark uses the correct Python interpreter
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

# 1. Create Spark Session
spark = (
    SparkSession.builder
    .appName("RetailSparkETL")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1") 
    .config("spark.eventLog.enabled", "false")
    .config("spark.history.fs.logDirectory", "file:///tmp/spark-events")
    .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3")
    .getOrCreate()
)

print("✅ Spark session started")

# ---------------------------------------------------------
# 2. Define Geo-Data for dim_country
# ---------------------------------------------------------
full_geo_data = {
    "United Kingdom": (55.3781, -3.4360), "Netherlands": (52.1326, 5.2913),
    "France": (46.2276, 2.2137), "Australia": (-25.2744, 133.7751),
    "EIRE": (53.4129, -8.2439), "Germany": (51.1657, 10.4515),
    "Portugal": (39.3999, -8.2245), "Japan": (36.2048, 138.2529),
    "Belgium": (50.5039, 4.4699), "Spain": (40.4637, -3.7492),
    "Norway": (60.4720, 8.4689), "Sweden": (60.1282, 18.6435),
    "Cyprus": (35.1264, 33.4299), "Finland": (61.9241, 25.7482),
    "Austria": (47.5162, 14.5501), "Denmark": (56.2639, 9.5018),
    "Italy": (41.8719, 12.5674), "Switzerland": (46.8182, 8.2275),
    "Poland": (51.9194, 19.1451), "Channel Islands": (49.3723, -2.3644),
    "Singapore": (1.3521, 103.8198), "Iceland": (64.9631, -19.0208),
    "Canada": (56.1304, -106.3468), "Greece": (39.0742, 21.8243),
    "Malta": (35.9375, 14.3754), "United Arab Emirates": (23.4241, 53.8478),
    "Israel": (31.0461, 34.8516), "USA": (37.0902, -95.7129),
    "RSA": (-30.5595, 22.9375), "Brazil": (-14.2350, -51.9253),
    "Thailand": (15.8700, 100.9925), "Lithuania": (55.1694, 23.8813),
    "Korea": (35.9078, 127.7669), "Bahrain": (26.0667, 50.5577),
    "Saudi Arabia": (23.8859, 45.0792), "Czech Republic": (49.8175, 15.4730),
    "Lebanon": (33.8547, 35.8623), "West Indies": (13.5343, -61.7587),
    "Nigeria": (9.0820, 8.6753), "European Community": (50.0, 10.0), 
    "Unspecified": (0.0, 0.0)
}

# ---------------------------------------------------------
# 3. Read & Transform Sales Data
# ---------------------------------------------------------
base_path = "/home/parallels/Desktop/Data Engineering - Final Project"
df1 = spark.read.option("header", True).csv(f"file://{base_path}/online_retail_I.csv")
df2 = spark.read.option("header", True).csv(f"file://{base_path}/online_retail_II.csv")
df = df1.unionByName(df2)

df = (
    df.withColumnRenamed("Invoice", "invoice")
      .withColumnRenamed("StockCode", "stock_code")
      .withColumnRenamed("Description", "description")
      .withColumnRenamed("Quantity", "quantity")
      .withColumnRenamed("InvoiceDate", "invoice_date")
      .withColumnRenamed("Price", "price")
      .withColumnRenamed("Customer ID", "customer_id")
      .withColumnRenamed("Country", "country")
)

df = (
    df.withColumn("invoice_date", to_timestamp("invoice_date"))
      .withColumn("quantity", col("quantity").cast("int"))
      .withColumn("price", col("price").cast("double"))
      .withColumn("customer_id", col("customer_id").cast("int"))
)

df = df.filter(
    (col("quantity") > 0) & (col("price") > 0) & col("customer_id").isNotNull()
)

# ---------------------------------------------------------
# 4. Write to PostgreSQL
# ---------------------------------------------------------
jdbc_url = "jdbc:postgresql://127.0.0.1:5433/retail_etl"
db_properties = {
    "user": "postgres",
    "password": "postgres",
    "driver": "org.postgresql.Driver"
}

# --- STEP 4A: Populate dim_country (Dimension) ---
print("🌍 Populating dim_country...")
geo_rows = [(k, v[0], v[1]) for k, v in full_geo_data.items()]
country_df = spark.createDataFrame(geo_rows, ["country", "latitude", "longitude"])

try:
    # Use append instead of overwrite to avoid dropping the table
    country_df.write \
        .mode("append") \giov
        .jdbc(jdbc_url, "dim_country", properties=db_properties)
    print("✅ dim_country populated successfully.")
except Exception as e:
    # If it fails (likely because data already exists), we just skip it
    print("⚠️ dim_country already contains data or encountered a non-critical error. Skipping...")

# --- STEP 4B: Populate retail_sales (Staging) ---
print("🚀 Writing sales data to retail_sales staging...")
(
    df.write
    .mode("overwrite")
    .jdbc(jdbc_url, "retail_sales", properties=db_properties)
)

print("✅ ETL Complete: Tables populated in 'retail_etl' database!")
spark.stop()