from datetime import datetime
from io import BytesIO
import time
import boto3
import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

# 1. Client MinIO
s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id="minioadmin",
    aws_secret_access_key="minioadmin",
)

BUCKET_RAW = "raw-zone"

# Création d'une session avec politique de Retry (reconnexion automatique)
session = requests.Session()
retries = Retry(
    total=3,
    backoff_factor=1,
    status_forcelist=[500, 502, 503, 504],
)
session.mount("https://", HTTPAdapter(max_retries=retries))

# 54 Capitales africaines
AFRICAN_CAPITALS = {
    "Alger": (36.7538, 3.0588),
    "Luanda": (-8.8390, 13.2894),
    "Porto-Novo": (6.4969, 2.6289),
    "Gaborone": (-24.6282, 25.9231),
    "Ouagadougou": (12.3714, -1.5197),
    "Gitega": (-3.4264, 29.9249),
    "Praia": (14.9315, -23.5125),
    "Yaoundé": (3.8480, 11.5021),
    "Bangui": (4.3947, 18.5582),
    "N'Djamena": (12.1348, 15.0557),
    "Moroni": (-11.7172, 43.2473),
    "Brazzaville": (-4.2634, 15.2429),
    "Kinshasa": (-4.4419, 15.2663),
    "Yamoussoukro": (6.8276, -5.2893),
    "Djibouti": (11.5721, 43.1456),
    "Le Caire": (30.0444, 31.2357),
    "Malabo": (3.7504, 8.7371),
    "Asmara": (15.3229, 38.9251),
    "Mbabane": (-26.3055, 31.1367),
    "Addis-Abeba": (9.0300, 38.7400),
    "Libreville": (0.4162, 9.4673),
    "Banjul": (13.4549, -16.5790),
    "Accra": (5.6037, -0.1870),
    "Conakry": (9.6412, -13.5784),
    "Bissau": (11.8636, -15.5977),
    "Nairobi": (-1.28638, 36.817223),
    "Maseru": (-29.3151, 27.4869),
    "Monrovia": (6.3005, -10.7969),
    "Tripoli": (32.8872, 13.1913),
    "Antananarivo": (-18.8792, 47.5079),
    "Lilongwe": (-13.9626, 33.7741),
    "Bamako": (12.6392, -8.0029),
    "Nouakchott": (18.0735, -15.9582),
    "Port-Louis": (-20.1609, 57.5012),
    "Rabat": (34.0209, -6.8416),
    "Maputo": (-25.9692, 32.5732),
    "Windhoek": (-22.5609, 17.0658),
    "Niamey": (13.5116, 2.1254),
    "Abuja": (9.0765, 7.3986),
    "Kigali": (-1.9441, 30.0619),
    "São Tomé": (0.3302, 6.7333),
    "Dakar": (14.7167, -17.4677),
    "Victoria": (-4.6191, 55.4513),
    "Freetown": (8.4844, -13.2299),
    "Mogadiscio": (2.0469, 45.3182),
    "Pretoria": (-25.7479, 28.2293),
    "Djouba": (4.8594, 31.5713),
    "Khartoum": (15.5007, 32.5599),
    "Dodoma": (-6.1630, 35.7516),
    "Lomé": (6.1375, 1.2125),
    "Tunis": (36.8065, 10.1815),
    "Kampala": (0.3476, 32.5825),
    "Lusaka": (-15.3875, 28.3228),
    "Harare": (-17.8252, 31.0335),
}


def ensure_bucket(bucket_name):
    existing = [b["Name"] for b in s3.list_buckets()["Buckets"]]
    if bucket_name not in existing:
        s3.create_bucket(Bucket=bucket_name)
        print(f"Bucket '{bucket_name}' créé.")


def fetch_weather(city, lat, lon):
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": lat,
        "longitude": lon,
        "current": "temperature_2m,relative_humidity_2m,wind_speed_10m,weather_code",
        "timezone": "auto",
    }

    try:
        # Utilisation de la session réutilisable avec un timeout plus généreux
        response = session.get(url, params=params, timeout=15)
        response.raise_for_status()
        current = response.json()["current"]
        current["city"] = city
        return current
    except Exception as e:
        print(f"⚠️ Erreur pour {city}: {e}")
        return None


def main():
    ensure_bucket(BUCKET_RAW)

    print(f"🚀 Récupération de la météo pour {len(AFRICAN_CAPITALS)} capitales...")

    records = []
    for city, (lat, lon) in AFRICAN_CAPITALS.items():
        data = fetch_weather(city, lat, lon)
        if data:
            records.append(data)
        # Pause de 0.2s pour ne pas surcharger l'API ni le socket local
        time.sleep(0.2)

    if not records:
        print("❌ Aucune donnée récupérée.")
        return

    df = pd.DataFrame(records)

    print("\n--- Aperçu des données récupérées ---")
    print(df.head())
    print(f"\nTotal de villes récupérées : {len(df)}/{len(AFRICAN_CAPITALS)}")

    # Conversion en Parquet
    buffer = BytesIO()
    df.to_parquet(buffer, index=False)
    buffer.seek(0)

    filename = f"africa_weather_{datetime.now().strftime('%Y%m%d_%H%M%S')}.parquet"
    s3.upload_fileobj(buffer, BUCKET_RAW, filename)
    print(f"\n✅ Fichier '{filename}' envoyé avec succès dans MinIO ('{BUCKET_RAW}') !")


if __name__ == "__main__":
    main()