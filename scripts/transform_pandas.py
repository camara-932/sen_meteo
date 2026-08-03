from datetime import datetime
from io import BytesIO
import boto3
import pandas as pd

# 1. Connexion MinIO
s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id="minioadmin",
    aws_secret_access_key="minioadmin",
)

BUCKET_RAW = "raw-zone"
BUCKET_CLEANED = "cleaned-zone"


def get_latest_parquet_file(bucket):
    """Récupère le fichier Parquet le plus récent dans le bucket raw."""
    response = s3.list_objects_v2(Bucket=bucket)
    if "Contents" not in response:
        return None

    # Trier les fichiers par date de modification (du plus récent au plus ancien)
    files = sorted(
        response["Contents"], key=lambda x: x["LastModified"], reverse=True
    )
    return files[0]["Key"]


def transform_data(df):
    """Applique les transformations et le nettoyage métier."""
    print("🧹 Début des transformations...")

    # A. Renommer les colonnes pour des noms plus clairs
    df = df.rename(
        columns={
            "temperature_2m": "temperature_celsius",
            "relative_humidity_2m": "humidity_percent",
            "wind_speed_10m": "wind_speed_kmh",
            "weather_code": "weather_code",
        }
    )

    # B. Ajouter une métrique calculée (Conversion en Fahrenheit)
    df["temperature_fahrenheit"] = (df["temperature_celsius"] * 9 / 5) + 32

    # C. Ajouter des colonnes de date/heure dérivées (utile pour le Data Warehouse)
    df["time"] = pd.to_datetime(df["time"])
    df["date"] = df["time"].dt.date
    df["hour"] = df["time"].dt.hour

    # D. Categorisation de la température
    df["temp_category"] = pd.cut(
        df["temperature_celsius"],
        bins=[-float("inf"), 15, 30, float("inf")],
        labels=["Frais", "Tempéré", "Chaud"],
    )

    # E. Supprimer les doublons éventuels
    df = df.drop_duplicates(subset=["city", "time"])

    return df


def main():
    # 1. Trouver le dernier fichier extrait
    latest_file = get_latest_parquet_file(BUCKET_RAW)
    if not latest_file:
        print("❌ Aucun fichier trouvé dans la raw-zone.")
        return

    print(f"📥 Lecture du fichier : {latest_file}")
    obj = s3.get_object(Bucket=BUCKET_RAW, Key=latest_file)
    df_raw = pd.read_parquet(BytesIO(obj["Body"].read()))

    # 2. Transformer
    df_clean = transform_data(df_raw)
    print("\n--- Aperçu des données transformées ---")
    print(df_clean[["city", "temperature_celsius", "temp_category", "hour"]].head())

    # 3. Sauvegarder dans la cleaned-zone
    buffer = BytesIO()
    df_clean.to_parquet(buffer, index=False)
    buffer.seek(0)

    output_filename = f"cleaned_{latest_file}"
    s3.upload_fileobj(buffer, BUCKET_CLEANED, output_filename)
    print(
        f"\n✅ Données nettoyées envoyées dans '{BUCKET_CLEANED}/{output_filename}' !"
    )


if __name__ == "__main__":
    main()