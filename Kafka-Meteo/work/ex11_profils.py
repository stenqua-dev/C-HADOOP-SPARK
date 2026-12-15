"""Exercice 11 : climatologie urbaine, profil saisonnier de chaque ville (Spark batch).

Données horaires 2016-2025 regroupées par ville et par mois (12 lignes par ville) :
    temp_mean, wind_mean              moyennes sur toutes les heures du mois
    temp_std, wind_std                écarts-types (servent aux seuils d'anomalie, ex. 13)
    heat_alert_probability            part des heures en alerte chaleur (level_1 ou level_2, >= 25 °C)
    wind_alert_probability            part des heures en alerte vent (level_1 ou level_2, >= 10 m/s)
    alert_probability                 part des heures avec au moins une des deux alertes
Résultat : /hdfs-data/{country}/{city}/seasonal_profile/ (JSON Lines)

    spark-submit ex11_profils.py
"""
from pyspark.sql import functions as F

import common

spark = common.spark_session("ex11_profils")
h = common.lire_historique(spark)

profils = (h.groupBy("country", "city", "month")
           .agg(F.round(F.avg("temperature"), 2).alias("temp_mean"),
                F.round(F.stddev("temperature"), 2).alias("temp_std"),
                F.round(F.avg("windspeed"), 2).alias("wind_mean"),
                F.round(F.stddev("windspeed"), 2).alias("wind_std"),
                F.round(F.avg("alerte_chaleur"), 4).alias("heat_alert_probability"),
                F.round(F.avg("alerte_vent"), 4).alias("wind_alert_probability"),
                F.round(F.avg("alerte"), 4).alias("alert_probability"),
                F.count("*").alias("nb_heures"),
                F.countDistinct("year").alias("nb_annees"))
           .orderBy("country", "city", "month")
           .cache())
profils.show(24, truncate=False)

for v in profils.select("country", "city").distinct().orderBy("country", "city").collect():
    chemin = common.HDFS_FS + common.chemin_ville(v["country"], v["city"], "seasonal_profile")
    (profils.filter((F.col("country") == v["country"]) & (F.col("city") == v["city"]))
     .orderBy("month").coalesce(1).write.mode("overwrite").json(chemin))
    print(f"{v['city']:<14} -> {chemin}", flush=True)

spark.stop()
