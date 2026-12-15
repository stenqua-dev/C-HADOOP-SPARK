"""Exercice 13 : détection d'anomalies climatiques, batch vs speed (Spark Structured Streaming).

Speed : le flux weather_transformed (temps réel).
Batch : les profils saisonniers de l'exercice 11, lus dans HDFS.
Jointure flux-statique sur la clé {country, city, month} (mois de event_time).

Règles (une ligne par variable testée) :
    temperature  |temp_realtime - temp_mean| > 5 °C          -> heat_wave / cold_wave
    windspeed    windspeed_realtime > wind_mean + 2 x wind_std -> wind_storm
    alert        alerte observée (level_1/level_2) alors que sa probabilité historique
                 pour ce mois est < 5 %                        -> unexpected_heat_alert / unexpected_wind_alert
Chaque ligne porte is_anomaly, anomaly_type, event_time, city, country, variable,
observed_value, expected_value (et le seuil appliqué).

Publication (foreachBatch, seulement les lignes is_anomaly = true) :
    - topic Kafka weather_anomalies
    - HDFS /hdfs-data/{country}/{city}/anomalies/{year}/{month}/anomalies.json (JSON Lines, ajout)

    spark-submit ex13_anomalies.py [--seuil-temp 5] [--seuil-proba 0.05]
"""
import argparse
import json
from collections import defaultdict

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


def regles(seuil_temp, seuil_proba):
    ecart = F.col("temperature") - F.col("temp_mean")
    seuil_vent = F.col("wind_mean") + 2 * F.col("wind_std")
    chaleur = F.col("heat_alert_level").isin("level_1", "level_2")
    vent = F.col("wind_alert_level").isin("level_1", "level_2")
    proba_chaleur, proba_vent = F.col("heat_alert_probability"), F.col("wind_alert_probability")
    return F.array(
        F.struct(F.lit("temperature").alias("variable"),
                 F.col("temperature").alias("observed_value"),
                 F.col("temp_mean").alias("expected_value"),
                 F.lit(float(seuil_temp)).alias("threshold"),
                 (F.abs(ecart) > seuil_temp).alias("is_anomaly"),
                 F.when(ecart > seuil_temp, "heat_wave").when(ecart < -seuil_temp, "cold_wave").alias("anomaly_type")),
        F.struct(F.lit("windspeed").alias("variable"),
                 F.col("windspeed").alias("observed_value"),
                 F.col("wind_mean").alias("expected_value"),
                 F.round(seuil_vent, 2).alias("threshold"),
                 (F.col("windspeed") > seuil_vent).alias("is_anomaly"),
                 F.when(F.col("windspeed") > seuil_vent, "wind_storm").alias("anomaly_type")),
        F.struct(F.lit("heat_alert").alias("variable"),
                 chaleur.cast("double").alias("observed_value"),
                 proba_chaleur.alias("expected_value"),
                 F.lit(float(seuil_proba)).alias("threshold"),
                 (chaleur & (proba_chaleur < seuil_proba)).alias("is_anomaly"),
                 F.when(chaleur & (proba_chaleur < seuil_proba), "unexpected_heat_alert").alias("anomaly_type")),
        F.struct(F.lit("wind_alert").alias("variable"),
                 vent.cast("double").alias("observed_value"),
                 proba_vent.alias("expected_value"),
                 F.lit(float(seuil_proba)).alias("threshold"),
                 (vent & (proba_vent < seuil_proba)).alias("is_anomaly"),
                 F.when(vent & (proba_vent < seuil_proba), "unexpected_wind_alert").alias("anomaly_type")),
    )


def publier(df, batch_id):
    anomalies = df.filter("is_anomaly")
    lignes = [json.loads(j) for j in anomalies.toJSON().collect()]
    print(f"batch {batch_id} : {df.count()} tests, {len(lignes)} anomalie(s)", flush=True)
    if not lignes:
        return
    for l in lignes:
        print(f"  {l['event_time']} {l['city']:<14} {l['variable']:<11} observé {l['observed_value']} "
              f"attendu {l['expected_value']} -> {l['anomaly_type']}", flush=True)
    # -> Kafka
    (anomalies.select(F.concat_ws("|", "country", "city").alias("key"),
                      F.to_json(F.struct(*anomalies.columns)).alias("value"))
     .write.format("kafka").option("kafka.bootstrap.servers", common.KAFKA)
     .option("topic", common.TOPIC_ANOMALIES).save())
    # -> HDFS, regroupé par ville, année et mois
    groupes = defaultdict(list)
    for l in lignes:
        groupes[(l["country"], l["city"], l["event_time"][:4], l["event_time"][5:7])].append(l)
    hdfs = common.client_hdfs()
    for (pays, ville, annee, mois), contenu in groupes.items():
        common.ecrire_lignes_hdfs(hdfs, common.chemin_ville(pays, ville, "anomalies", annee, mois, "anomalies.json"), contenu)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--seuil-temp", type=float, default=5.0)
    p.add_argument("--seuil-proba", type=float, default=0.05)
    args = p.parse_args()

    spark = common.spark_session("ex13_anomalies")

    # Batch : profils saisonniers (ex. 11)
    profils = (spark.read.json(f"{common.HDFS_FS}{common.HDFS_ROOT}/*/*/seasonal_profile/*.json")
               .select("country", "city", "month", "temp_mean", "temp_std", "wind_mean", "wind_std",
                       "heat_alert_probability", "wind_alert_probability", "alert_probability")
               .cache())
    print(f"{profils.count()} lignes de profil saisonnier chargées", flush=True)

    # Speed : flux temps réel (ex. 4)
    flux = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", common.KAFKA)
            .option("subscribe", common.TOPIC_TRANSFORMED)
            .option("startingOffsets", "earliest")
            .load()
            .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("m"))
            .select("m.*")
            .withColumn("month", F.month("event_time")))

    tests = (flux.join(F.broadcast(profils), ["country", "city", "month"])
             .select("event_time", "city", "country", "month",
                     F.explode(regles(args.seuil_temp, args.seuil_proba)).alias("r"))
             .select("event_time", "city", "country", "month", "r.*")
             .withColumn("event_time", F.date_format("event_time", "yyyy-MM-dd'T'HH:mm:ss'Z'")))

    (tests.writeStream.foreachBatch(publier)
     .option("checkpointLocation", f"{common.CHECKPOINTS}/ex13_anomalies")
     .trigger(processingTime="30 seconds")
     .queryName("ex13_anomalies")
     .start()
     .awaitTermination())


if __name__ == "__main__":
    main()
