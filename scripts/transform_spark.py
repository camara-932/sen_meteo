import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Configuration optionnelle si exécuté sous Windows localement
if os.name == 'nt':
    os.environ["HADOOP_HOME"] = "C:\\hadoop"
    os.makedirs("C:\\hadoop\\bin", exist_ok=True)

# Endpoint MinIO par défaut dans le réseau Docker
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")

spark = (
    SparkSession.builder.appName("WeatherDataTransformation")
    # Configuration MinIO / S3A
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
    )
    # Correctifs pour les timeouts / keepalive
    .config("spark.hadoop.fs.s3a.connection.timeout", "60000")
    .config("spark.hadoop.fs.s3a.connection.establish.timeout", "60000")
    .config("spark.hadoop.fs.s3a.threads.keepalivetime", "60")
    .config("spark.hadoop.fs.s3a.multipart.purge", "true")
    .config("spark.hadoop.fs.s3a.multipart.purge.age", "86400")
    # Performance & Upload Fast Buffer
    .config("spark.hadoop.fs.s3a.fast.upload", "true")
    .config("spark.hadoop.fs.s3a.fast.upload.buffer", "bytebuffer")
    .config("spark.hadoop.io.native.lib.available", "false")
    .getOrCreate()
)

print("⚡ Session Spark initialisée avec succès !")

# 2. Lecture des fichiers Parquet
df_raw = spark.read.parquet("s3a://raw-zone/")
df_raw.show(5)

# 3. Transformations PySpark
df_cleaned = (
    df_raw.withColumnRenamed("temperature_2m", "temperature_celsius")
    .withColumnRenamed("relative_humidity_2m", "humidity_percent")
    .withColumnRenamed("wind_speed_10m", "wind_speed_kmh")
    .withColumn(
        "temperature_fahrenheit",
        F.round((F.col("temperature_celsius") * 9 / 5) + 32, 2),
    )
    .withColumn("timestamp", F.to_timestamp("time"))
    .withColumn("date", F.to_date("timestamp"))
    .withColumn("hour", F.hour("timestamp"))
    .withColumn(
        "temp_category",
        F.when(F.col("temperature_celsius") < 15, "Frais")
        .when(
            (F.col("temperature_celsius") >= 15)
            & (F.col("temperature_celsius") <= 30),
            "Tempéré",
        )
        .otherwise("Chaud"),
    )
    .dropDuplicates(["city", "timestamp"])
)

df_cleaned.show(5)

# 4. Écriture dans la cleaned-zone
(
    df_cleaned.write.mode("overwrite")
    .partitionBy("date")
    .parquet("s3a://cleaned-zone/africa_weather_processed")
)

print("✅ Traitement Spark terminé et sauvegardé dans 'cleaned-zone' !")

df_transformed.write \
    .format("jdbc") \
    .option("url", "jdbc:postgresql://dwh_postgres:5432/votre_db") \
    .option("dbtable", "fact_weather") \
    .option("user", "votre_user") \
    .option("password", "votre_password") \
    .option("driver", "org.postgresql.Driver") \
    .mode("append") \
    .save()