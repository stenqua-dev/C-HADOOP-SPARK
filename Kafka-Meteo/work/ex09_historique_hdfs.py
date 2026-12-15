"""Exercice 9 (2/2) : topic Kafka weather_history_raw -> HDFS (job Spark batch).

Lit tout le topic (lecture batch, du premier au dernier offset), puis écrit
l'historique brut de chaque ville en JSON Lines dans
    /hdfs-data/{country}/{city}/weather_history_raw/

    spark-submit ex09_historique_hdfs.py
"""
from pyspark.sql import functions as F
from pyspark.sql import types as T

import common

SCHEMA = T.StructType([
    T.StructField("city", T.StringType()),
    T.StructField("country", T.StringType()),
    T.StructField("country_code", T.StringType()),
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
    T.StructField("time", T.StringType()),
    T.StructField("temperature_2m", T.DoubleType()),
    T.StructField("wind_speed_10m", T.DoubleType()),
    T.StructField("wind_gusts_10m", T.DoubleType()),
    T.StructField("precipitation", T.DoubleType()),
    T.StructField("weather_code", T.IntegerType()),
])

spark = common.spark_session("ex09_historique_hdfs", coeurs=2)
historique = (spark.read.format("kafka")
              .option("kafka.bootstrap.servers", common.KAFKA)
              .option("subscribe", common.TOPIC_HISTORY)
              .option("startingOffsets", "earliest")
              .option("endingOffsets", "latest")
              .load()
              .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("m"))
              .select("m.*")
              .dropDuplicates(["country", "city", "time"])     # relancer ex09 ne double pas les heures
              .cache())

villes = historique.select("country", "city").distinct().orderBy("country", "city").collect()
for v in villes:
    chemin = common.HDFS_FS + common.chemin_ville(v["country"], v["city"], "weather_history_raw")
    lignes = historique.filter((F.col("country") == v["country"]) & (F.col("city") == v["city"]))
    lignes.orderBy("time").coalesce(1).write.mode("overwrite").json(chemin)
    print(f"{v['city']:<14} {lignes.count():>7} heures -> {chemin}", flush=True)

spark.stop()
