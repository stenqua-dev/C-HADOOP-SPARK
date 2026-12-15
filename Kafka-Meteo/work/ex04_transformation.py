"""Exercice 4 : transformation en temps réel et niveaux d'alerte (Spark Structured Streaming).

weather_stream (JSON brut de l'API)  ->  weather_transformed

    spark-submit ex04_transformation.py            # tourne sans fin
    spark-submit ex04_transformation.py --console  # affiche aussi chaque micro-batch

Colonnes produites :
    event_time        instant de la mesure (horodatage du producteur, UTC)
    observation_time  pas de temps de l'API (Open-Meteo rafraîchit toutes les 15 min)
    temperature       °C (convertie si l'API répond en °F)
    windspeed         m/s (l'API répond en km/h par défaut : / 3,6)
    wind_alert_level  level_0 < 10 m/s <= level_1 <= 20 m/s < level_2
    heat_alert_level  level_0 < 25 °C  <= level_1 <= 35 °C  < level_2
"""
import argparse

from pyspark.sql import functions as F
from pyspark.sql import types as T

import common

SCHEMA = T.StructType([
    T.StructField("city", T.StringType()),
    T.StructField("country", T.StringType()),
    T.StructField("country_code", T.StringType()),
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
    T.StructField("fetched_at", T.StringType()),
    T.StructField("current_units", T.MapType(T.StringType(), T.StringType())),
    T.StructField("current", T.StructType([
        T.StructField("time", T.StringType()),
        T.StructField("temperature_2m", T.DoubleType()),
        T.StructField("relative_humidity_2m", T.DoubleType()),
        T.StructField("precipitation", T.DoubleType()),
        T.StructField("weather_code", T.IntegerType()),
        T.StructField("wind_speed_10m", T.DoubleType()),
        T.StructField("wind_direction_10m", T.DoubleType()),
        T.StructField("wind_gusts_10m", T.DoubleType()),
        T.StructField("is_day", T.IntegerType()),
    ])),
])


def en_ms(valeur, unite):
    """Vitesse -> m/s selon l'unité annoncée par l'API (km/h par défaut)."""
    u = F.coalesce(unite, F.lit("km/h"))
    return F.round(F.when(u == "m/s", valeur)
                    .when(u == "mph", valeur * 0.44704)
                    .when(u == "kn", valeur * 0.514444)
                    .otherwise(valeur / 3.6), 2)


def en_celsius(valeur, unite):
    return F.round(F.when(F.coalesce(unite, F.lit("°C")) == "°F", (valeur - 32) * 5 / 9)
                    .otherwise(valeur), 2)


def niveau_vent(ms):
    return F.when(ms < 10, "level_0").when(ms <= 20, "level_1").otherwise("level_2")


def niveau_chaleur(c):
    return F.when(c < 25, "level_0").when(c <= 35, "level_1").otherwise("level_2")


def transformer(brut):
    m = (brut.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("m"))
         .select("m.*")
         .filter(F.col("current").isNotNull() & F.col("city").isNotNull()))   # écarte {"msg": "Hello Kafka"}
    unites = F.col("current_units")
    windspeed = en_ms(F.col("current.wind_speed_10m"), unites["wind_speed_10m"])
    temperature = en_celsius(F.col("current.temperature_2m"), unites["temperature_2m"])
    return (m.select(
        "city", "country", "country_code", "latitude", "longitude",
        F.to_timestamp("fetched_at").alias("event_time"),
        F.to_timestamp("current.time", "yyyy-MM-dd'T'HH:mm").alias("observation_time"),
        temperature.alias("temperature"),
        windspeed.alias("windspeed"),
        en_ms(F.col("current.wind_gusts_10m"), unites["wind_gusts_10m"]).alias("wind_gusts"),
        F.col("current.wind_direction_10m").alias("wind_direction"),
        F.col("current.relative_humidity_2m").alias("humidity"),
        F.col("current.precipitation").alias("precipitation"),
        F.col("current.weather_code").alias("weather_code"),
        F.col("current.is_day").alias("is_day"),
    ).withColumn("wind_alert_level", niveau_vent(F.col("windspeed")))
     .withColumn("heat_alert_level", niveau_chaleur(F.col("temperature"))))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--console", action="store_true")
    args = p.parse_args()

    spark = common.spark_session("ex04_transformation")
    brut = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", common.KAFKA)
            .option("subscribe", common.TOPIC_STREAM)
            .option("startingOffsets", "earliest")
            .load())
    mesures = transformer(brut)

    sortie = mesures.select(
        F.concat_ws("|", "country", "city").alias("key"),
        F.to_json(F.struct(*mesures.columns)).alias("value"))
    (sortie.writeStream.format("kafka")
     .option("kafka.bootstrap.servers", common.KAFKA)
     .option("topic", common.TOPIC_TRANSFORMED)
     .option("checkpointLocation", f"{common.CHECKPOINTS}/ex04_transformation")
     .trigger(processingTime="10 seconds")
     .queryName("ex04_vers_kafka")
     .start())

    if args.console:
        (mesures.select("event_time", "city", "country", "temperature", "windspeed",
                        "wind_alert_level", "heat_alert_level")
         .writeStream.format("console").option("truncate", False)
         .trigger(processingTime="10 seconds").queryName("ex04_console").start())

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
