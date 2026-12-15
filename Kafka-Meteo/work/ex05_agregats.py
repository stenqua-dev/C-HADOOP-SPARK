"""Exercice 5 : agrégats temps réel sur fenêtre glissante (Spark Structured Streaming).

weather_transformed  ->  console + topic weather_aggregates

Fenêtre glissante de 5 minutes, avancée toutes les minutes, sur event_time
(watermark de 10 minutes pour les messages en retard). Deux agrégations :
  - scope "global" : alertes level_1/level_2 par type (vent, chaleur),
                     température moyenne / min / max, nombre de mesures ;
  - scope "city"   : les mêmes métriques et le total d'alertes, par pays et ville.
Le mode "update" n'émet que les fenêtres modifiées par le micro-batch.

    spark-submit ex05_agregats.py [--fenetre "5 minutes"] [--pas "1 minute"]
"""
import argparse

from pyspark.sql import functions as F
from pyspark.sql import types as T

import common

SCHEMA = T.StructType([
    T.StructField("city", T.StringType()),
    T.StructField("country", T.StringType()),
    T.StructField("event_time", T.TimestampType()),
    T.StructField("temperature", T.DoubleType()),
    T.StructField("windspeed", T.DoubleType()),
    T.StructField("wind_alert_level", T.StringType()),
    T.StructField("heat_alert_level", T.StringType()),
])


def est_alerte(col):
    return F.when(F.col(col).isin("level_1", "level_2"), 1).otherwise(0)


def metriques():
    vent, chaleur = est_alerte("wind_alert_level"), est_alerte("heat_alert_level")
    return [
        F.count("*").alias("nb_mesures"),
        F.sum(vent).alias("alertes_vent"),
        F.sum(chaleur).alias("alertes_chaleur"),
        F.sum(F.when(F.col("wind_alert_level") == "level_2", 1).otherwise(0)).alias("alertes_vent_level_2"),
        F.sum(F.when(F.col("heat_alert_level") == "level_2", 1).otherwise(0)).alias("alertes_chaleur_level_2"),
        (F.sum(vent) + F.sum(chaleur)).alias("alertes_total"),
        F.round(F.avg("temperature"), 2).alias("temp_moyenne"),
        F.min("temperature").alias("temp_min"),
        F.max("temperature").alias("temp_max"),
        F.round(F.avg("windspeed"), 2).alias("vent_moyen"),
    ]


def publier(scope, colonnes_cle):
    """foreachBatch : affiche le micro-batch et l'envoie dans weather_aggregates."""
    def _f(df, batch_id):
        if df.isEmpty():
            return
        df = (df.withColumn("scope", F.lit(scope))
                .withColumn("window_start", F.col("window.start"))
                .withColumn("window_end", F.col("window.end"))
                .drop("window"))
        print(f"\n=== ex05 {scope} - batch {batch_id} ===", flush=True)
        df.orderBy("window_start", *colonnes_cle).show(50, truncate=False)
        cle = F.concat_ws("|", F.lit(scope), *[F.col(c) for c in colonnes_cle], F.col("window_start").cast("string"))
        (df.select(cle.alias("key"), F.to_json(F.struct(*df.columns)).alias("value"))
         .write.format("kafka")
         .option("kafka.bootstrap.servers", common.KAFKA)
         .option("topic", common.TOPIC_AGGREGATES)
         .save())
    return _f


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--fenetre", default="5 minutes")
    p.add_argument("--pas", default="1 minute")
    args = p.parse_args()

    spark = common.spark_session("ex05_agregats")
    mesures = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", common.KAFKA)
               .option("subscribe", common.TOPIC_TRANSFORMED)
               .option("startingOffsets", "earliest")
               .load()
               .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("m"))
               .select("m.*")
               .withWatermark("event_time", "10 minutes"))
    fenetre = F.window("event_time", args.fenetre, args.pas)

    globales = mesures.groupBy(fenetre).agg(*metriques())
    par_ville = mesures.groupBy(fenetre, "country", "city").agg(*metriques())

    for nom, df, cle in [("global", globales, []), ("city", par_ville, ["country", "city"])]:
        (df.writeStream.outputMode("update")
         .foreachBatch(publier(nom, cle))
         .option("checkpointLocation", f"{common.CHECKPOINTS}/ex05_{nom}")
         .trigger(processingTime="30 seconds")
         .queryName(f"ex05_{nom}")
         .start())

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
