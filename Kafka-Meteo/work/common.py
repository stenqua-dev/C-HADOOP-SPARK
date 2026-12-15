"""Réglages et fonctions partagés par tous les scripts du TP Kafka météo."""
import json
import re
import time
import unicodedata

import requests

# --- Kafka ----------------------------------------------------------------
KAFKA = "kafka:9092"                       # depuis les conteneurs ; localhost:9094 depuis le PC
TOPIC_STREAM = "weather_stream"            # mesures brutes (ex. 1, 3, 6)
TOPIC_TRANSFORMED = "weather_transformed"  # mesures transformées + niveaux d'alerte (ex. 4)
TOPIC_AGGREGATES = "weather_aggregates"    # agrégats par fenêtre glissante (ex. 5)
TOPIC_HISTORY = "weather_history_raw"      # historique brut, 1 message par heure (ex. 9)
TOPIC_RECORDS = "weather_records"          # records climatiques par ville (ex. 10)
TOPIC_ANOMALIES = "weather_anomalies"      # anomalies temps réel vs historique (ex. 13)

# --- HDFS -----------------------------------------------------------------
HDFS_WEB = "http://namenode:9870"          # WebHDFS, pour le client Python `hdfs`
HDFS_USER = "root"
HDFS_FS = "hdfs://namenode:9000"           # pour Spark
HDFS_ROOT = "/hdfs-data"

# --- Spark ----------------------------------------------------------------
SPARK_MASTER = "spark://spark-master:7077"
CHECKPOINTS = "/home/jovyan/work/checkpoints"

# --- Villes suivies (temps réel et historique) ------------------------------
VILLES = [
    ("Paris", "France"),
    ("Marseille", "France"),
    ("Madrid", "Spain"),
    ("Reykjavik", "Iceland"),
    ("Alice Springs", "Australia"),
    ("Perth", "Australia"),
    ("Punta Arenas", "Chile"),
    ("Wellington", "New Zealand"),
    ("Buenos Aires", "Argentina"),
    ("Dubai", "United Arab Emirates"),
]


def slug(texte):
    """'Alice Springs' -> 'Alice_Springs', 'Reykjavík' -> 'Reykjavik' : nom sûr pour un chemin HDFS."""
    sans_accent = unicodedata.normalize("NFKD", texte).encode("ascii", "ignore").decode()
    return re.sub(r"[^A-Za-z0-9-]+", "_", sans_accent).strip("_")


def chemin_ville(country, city, *suite):
    """/hdfs-data/{country}/{city}/..."""
    return "/".join([HDFS_ROOT, slug(country), slug(city), *suite])


# --- Niveaux d'alerte (ex. 4), m/s et °C ------------------------------------
def niveau_vent(ms):
    return "level_0" if ms < 10 else "level_1" if ms <= 20 else "level_2"


def niveau_chaleur(celsius):
    return "level_0" if celsius < 25 else "level_1" if celsius <= 35 else "level_2"


# --- API Open-Meteo ---------------------------------------------------------
def http_json(url, params, essais=5):
    """GET JSON avec reprise sur erreur réseau ou limite de débit (429)."""
    for essai in range(essais):
        try:
            r = requests.get(url, params=params, timeout=120)
            if r.status_code == 429:
                attente = 65
                print(f"  limite de débit Open-Meteo, attente {attente} s")
                time.sleep(attente)
                continue
            r.raise_for_status()
            return r.json()
        except requests.RequestException as e:
            if essai == essais - 1:
                raise
            print(f"  erreur réseau ({e}), nouvel essai")
            time.sleep(5 * (essai + 1))
    raise RuntimeError(f"échec après {essais} essais : {url}")


def geocoder(city, country=None):
    """Ville (+ pays) -> dict(city, country, country_code, latitude, longitude). Ex. 6."""
    data = http_json("https://geocoding-api.open-meteo.com/v1/search",
                     {"name": city, "count": 20, "language": "en", "format": "json"})
    resultats = data.get("results") or []
    if country:
        c = country.lower()
        resultats = [r for r in resultats
                     if c in (r.get("country", "").lower(), r.get("country_code", "").lower())]
    if not resultats:
        raise SystemExit(f"Ville introuvable : {city} ({country})")
    r = max(resultats, key=lambda r: r.get("population") or 0)   # la plus peuplée en cas d'homonymes
    return {"city": r["name"], "country": r["country"], "country_code": r["country_code"],
            "latitude": r["latitude"], "longitude": r["longitude"]}


def producteur_kafka():
    from kafka import KafkaProducer
    return KafkaProducer(
        bootstrap_servers=KAFKA,
        key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        linger_ms=20,
        acks="all",
    )


def spark_session(nom, coeurs=1):
    """Session Spark sur le cluster. Un cœur par application : les jobs de streaming
    (ex. 4, 5, 13) et les jobs batch tournent en même temps sur le worker."""
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder
             .appName(nom)
             .master(SPARK_MASTER)
             .config("spark.cores.max", coeurs)
             .config("spark.executor.memory", "1g")
             .config("spark.sql.shuffle.partitions", 4)
             .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def lire_historique(spark):
    """Historique horaire de toutes les villes depuis HDFS (écrit par ex09_historique_hdfs.py),
    avec l'horodatage, le jour, le mois, l'année et les alertes horaires (mêmes seuils qu'à l'ex. 4)."""
    from pyspark.sql import functions as F
    df = spark.read.json(f"{HDFS_FS}{HDFS_ROOT}/*/*/weather_history_raw/*.json")
    ts = F.to_timestamp("time", "yyyy-MM-dd'T'HH:mm")
    return (df.withColumn("ts", ts)
              .withColumn("jour", F.to_date(ts))
              .withColumn("year", F.year(ts))
              .withColumn("month", F.month(ts))
              .withColumnRenamed("temperature_2m", "temperature")
              .withColumnRenamed("wind_speed_10m", "windspeed")
              .withColumnRenamed("wind_gusts_10m", "wind_gusts")
              .withColumn("alerte_chaleur", (F.col("temperature") >= 25).cast("int"))
              .withColumn("alerte_vent", (F.col("windspeed") >= 10).cast("int"))
              .withColumn("alerte", ((F.col("temperature") >= 25) | (F.col("windspeed") >= 10)).cast("int")))


def client_hdfs():
    from hdfs import InsecureClient
    return InsecureClient(HDFS_WEB, user=HDFS_USER)


def ecrire_lignes_hdfs(client, chemin, lignes):
    """Ajoute des lignes JSON (JSON Lines) à un fichier HDFS, en le créant au besoin."""
    if not lignes:
        return
    texte = "".join(json.dumps(l, ensure_ascii=False) + "\n" for l in lignes)
    if client.status(chemin, strict=False) is None:
        client.write(chemin, data=texte, encoding="utf-8", overwrite=True)
    else:
        client.write(chemin, data=texte, encoding="utf-8", append=True)
