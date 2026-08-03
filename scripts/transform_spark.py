import os

# Astuce Windows : simule HADOOP_HOME pour tromper PySpark
os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.makedirs("C:\\hadoop\\bin", exist_ok=True)

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# 1. Initialiser Spark avec le package Hadoop-S3 (nécessaire pour lire MinIO/S3)
spark = (
    SparkSession.builder.appName("WeatherDataTransformation")
    .config(
        "spark.jars.packages",
        "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262",
    )
    # Configuration MinIO / S3A
    .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
    )
    # Correctifs pour les parsings d'unités (timeouts en ms, purge age en secondes)
    .config("spark.hadoop.fs.s3a.connection.timeout", "60000")
    .config("spark.hadoop.fs.s3a.connection.establish.timeout", "60000")
    .config("spark.hadoop.fs.s3a.threads.keepalivetime", "60")
    .config("spark.hadoop.fs.s3a.multipart.purge", "true")
    .config("spark.hadoop.fs.s3a.multipart.purge.age", "86400")
    # === CORRECTIFS WINDOWS / NATIVEIO ===
    # Force l'envoi direct en mémoire au lieu de passer par le disque temporaire local
    .config("spark.hadoop.fs.s3a.fast.upload", "true")
    .config("spark.hadoop.fs.s3a.fast.upload.buffer", "bytebuffer")
    # Désactive l'utilisation des bibliothèques natives C++ Windows
    .config("spark.hadoop.io.native.lib.available", "false")
    .getOrCreate()
)

print("⚡ Session Spark initialisée avec succès !")

# 2. Lecture des fichiers Parquet
df_raw = spark.read.parquet("s3a://raw-zone/")
df_raw.show(5)

# 3. Appliquer les transformations PySpark
df_cleaned = (
    df_raw.withColumnRenamed("temperature_2m", "temperature_celsius")
    .withColumnRenamed("relative_humidity_2m", "humidity_percent")
    .withColumnRenamed("wind_speed_10m", "wind_speed_kmh")
    # Conversion en Fahrenheit
    .withColumn(
        "temperature_fahrenheit",
        F.round((F.col("temperature_celsius") * 9 / 5) + 32, 2),
    )
    # Extraction de la date et l'heure
    .withColumn("timestamp", F.to_timestamp("time"))
    .withColumn("date", F.to_date("timestamp"))
    .withColumn("hour", F.hour("timestamp"))
    # Catégorisation avec des expressions WHEN/OTHERWISE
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
    # Supprimer les doublons
    .dropDuplicates(["city", "timestamp"])
)

df_cleaned.show(5)

# 4. Écrire le résultat dans la cleaned-zone (partitionné par date)
(
    df_cleaned.write.mode("overwrite")
    .partitionBy("date")
    .parquet("s3a://cleaned-zone/africa_weather_processed")
)

print("✅ Traitement Spark terminé et sauvegardé dans 'cleaned-zone' !")