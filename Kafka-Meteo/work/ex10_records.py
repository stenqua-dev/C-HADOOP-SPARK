"""Exercice 10 : records climatiques locaux de la décennie (job Spark batch sur HDFS).

Pour chaque ville :
  - jour le plus chaud (température maximale horaire la plus haute) et le plus froid ;
  - rafale de vent la plus forte ;
  - période la plus pluvieuse : les 7 jours consécutifs au cumul de pluie le plus élevé
    (et, en complément, le mois le plus pluvieux).
Les records sont émis dans le topic Kafka weather_records (un message par ville, clé
"country|city") et sauvegardés dans HDFS : /hdfs-data/{country}/{city}/weather_records/records.json

    spark-submit ex10_records.py
"""
import json

from pyspark.sql import Window
from pyspark.sql import functions as F

import common

spark = common.spark_session("ex10_records")
h = common.lire_historique(spark).cache()
VILLE = ["country", "city"]

jours = (h.groupBy(*VILLE, "jour")
         .agg(F.max("temperature").alias("tmax"), F.min("temperature").alias("tmin"),
              F.sum("precipitation").alias("pluie")))


def extreme(df, colonne, ordre, *gardees):
    """La ligne où `colonne` est extrême, pour chaque ville."""
    w = Window.partitionBy(*VILLE).orderBy(ordre(colonne))
    return df.withColumn("_r", F.row_number().over(w)).filter("_r = 1").select(*VILLE, colonne, *gardees)


plus_chaud = extreme(jours, "tmax", F.desc_nulls_last, F.col("jour").alias("jour_plus_chaud"))
plus_froid = extreme(jours, "tmin", F.asc_nulls_last, F.col("jour").alias("jour_plus_froid"))
rafale = extreme(h.withColumnRenamed("time", "heure_rafale"), "wind_gusts", F.desc_nulls_last, "heure_rafale")

# Cumul glissant de pluie sur 7 jours (le jour et les 6 précédents).
w7 = Window.partitionBy(*VILLE).orderBy(F.col("jour").cast("timestamp").cast("long")).rangeBetween(-6 * 86400, 0)
pluie7 = (jours.withColumn("pluie_7j", F.round(F.sum("pluie").over(w7), 1))
          .withColumn("periode_fin", F.col("jour"))
          .withColumn("periode_debut", F.date_sub("jour", 6)))
pluvieux = extreme(pluie7, "pluie_7j", F.desc_nulls_last, "periode_debut", "periode_fin")
mois = (h.groupBy(*VILLE, F.date_format("ts", "yyyy-MM").alias("mois_pluvieux"))
        .agg(F.round(F.sum("precipitation"), 1).alias("pluie_mois")))
mois_pluvieux = extreme(mois, "pluie_mois", F.desc_nulls_last, "mois_pluvieux")

records = (plus_chaud.join(plus_froid, VILLE).join(rafale, VILLE).join(pluvieux, VILLE).join(mois_pluvieux, VILLE)
           .join(h.groupBy(*VILLE).agg(F.min("jour").alias("debut"), F.max("jour").alias("fin")), VILLE)
           .orderBy(*VILLE))
records.show(truncate=False)

# Un document JSON par ville.
docs = records.select(
    "country", "city",
    F.struct(F.col("debut").cast("string").alias("debut"), F.col("fin").cast("string").alias("fin")).alias("periode_analysee"),
    F.struct(F.col("jour_plus_chaud").cast("string").alias("date"), F.col("tmax").alias("temperature_max")).alias("jour_plus_chaud"),
    F.struct(F.col("jour_plus_froid").cast("string").alias("date"), F.col("tmin").alias("temperature_min")).alias("jour_plus_froid"),
    F.struct(F.col("heure_rafale").alias("heure"), F.col("wind_gusts").alias("rafale_ms")).alias("rafale_plus_forte"),
    F.struct(F.col("periode_debut").cast("string").alias("debut"), F.col("periode_fin").cast("string").alias("fin"),
             F.col("pluie_7j").alias("cumul_mm")).alias("periode_plus_pluvieuse_7j"),
    F.struct(F.col("mois_pluvieux").alias("mois"), F.col("pluie_mois").alias("cumul_mm")).alias("mois_plus_pluvieux"),
)

# -> Kafka (écriture batch du connecteur Spark)
(docs.select(F.concat_ws("|", "country", "city").alias("key"), F.to_json(F.struct(*docs.columns)).alias("value"))
 .write.format("kafka").option("kafka.bootstrap.servers", common.KAFKA)
 .option("topic", common.TOPIC_RECORDS).save())

# -> HDFS, un fichier par ville
hdfs = common.client_hdfs()
for d in docs.toJSON().collect():
    doc = json.loads(d)
    chemin = common.chemin_ville(doc["country"], doc["city"], "weather_records", "records.json")
    hdfs.write(chemin, data=json.dumps(doc, ensure_ascii=False, indent=2), encoding="utf-8", overwrite=True)
    print(f"{doc['city']:<14} -> Kafka {common.TOPIC_RECORDS} + {chemin}", flush=True)

spark.stop()
