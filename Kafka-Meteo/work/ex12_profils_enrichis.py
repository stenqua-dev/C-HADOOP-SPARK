"""Exercice 12 : validation et enrichissement des profils saisonniers (Spark batch).

Pour chaque ville et chaque année, profil mensuel enrichi :
    température et vent : moyenne, écart-type, min, max, médiane, Q25, Q75
Validation :
    - profil complet : les 12 mois sont présents ;
    - valeurs manquantes : mois sans moyenne de température ou de vent, heures sans mesure ;
    - valeurs réalistes : température entre -50 et +60 °C, vent entre 0 et 60 m/s.
Résultat : /hdfs-data/{country}/{city}/seasonal_profile_enriched/{year}/profile.json
(un document par ville et par année : statut de validation + 12 profils mensuels)

    spark-submit ex12_profils_enrichis.py
"""
import json

from pyspark.sql import functions as F

import common

TEMP_MIN, TEMP_MAX, VENT_MIN, VENT_MAX = -50, 60, 0, 60

spark = common.spark_session("ex12_profils_enrichis")
h = common.lire_historique(spark)


def stats(col, prefixe):
    q = F.percentile_approx(col, [0.25, 0.5, 0.75], 10000)
    return [F.round(F.avg(col), 2).alias(f"{prefixe}_mean"),
            F.round(F.stddev(col), 2).alias(f"{prefixe}_std"),
            F.min(col).alias(f"{prefixe}_min"),
            F.max(col).alias(f"{prefixe}_max"),
            q[1].alias(f"{prefixe}_median"),
            q[0].alias(f"{prefixe}_q25"),
            q[2].alias(f"{prefixe}_q75")]


mensuel = (h.groupBy("country", "city", "year", "month")
           .agg(*stats("temperature", "temp"), *stats("windspeed", "wind"),
                F.count("*").alias("nb_heures"),
                F.sum(F.col("temperature").isNull().cast("int")).alias("heures_sans_temperature"),
                F.sum(F.col("windspeed").isNull().cast("int")).alias("heures_sans_vent"))
           .withColumn("valeurs_realistes",
                       F.col("temp_min").between(TEMP_MIN, TEMP_MAX) & F.col("temp_max").between(TEMP_MIN, TEMP_MAX)
                       & F.col("wind_min").between(VENT_MIN, VENT_MAX) & F.col("wind_max").between(VENT_MIN, VENT_MAX))
           .withColumn("valeur_manquante", F.col("temp_mean").isNull() | F.col("wind_mean").isNull()))

# Validation par ville et par année
validation = (mensuel.groupBy("country", "city", "year")
              .agg(F.countDistinct("month").alias("nb_mois"),
                   F.sort_array(F.collect_list("month")).alias("mois"),
                   F.sum(F.col("valeur_manquante").cast("int")).alias("mois_avec_valeur_manquante"),
                   F.sum((~F.col("valeurs_realistes")).cast("int")).alias("mois_irrealistes"),
                   F.sum("heures_sans_temperature").alias("heures_sans_temperature"),
                   F.sum("heures_sans_vent").alias("heures_sans_vent"))
              .withColumn("profil_complet", F.col("nb_mois") == 12)
              .withColumn("mois_manquants", F.array_except(F.sequence(F.lit(1), F.lit(12)), F.col("mois")))
              .withColumn("valide", F.col("profil_complet") & (F.col("mois_avec_valeur_manquante") == 0)
                          & (F.col("mois_irrealistes") == 0))
              .drop("mois")
              .orderBy("country", "city", "year")
              .cache())

print("=== Validation par ville et par année ===")
validation.show(200, truncate=False)
print("=== Synthèse ===")
validation.groupBy("valide").count().show()

# Un document par ville et par année
docs = (mensuel.drop("valeurs_realistes", "valeur_manquante")
        .groupBy("country", "city", "year")
        .agg(F.sort_array(F.collect_list(F.struct(*[c for c in mensuel.columns
                                                      if c not in ("country", "city", "year",
                                                                   "valeurs_realistes", "valeur_manquante")]))).alias("months"))
        .join(validation, ["country", "city", "year"]))

hdfs = common.client_hdfs()
n = 0
for d in docs.toJSON().collect():
    doc = json.loads(d)
    doc["validation"] = {k: doc.pop(k) for k in ["nb_mois", "profil_complet", "mois_manquants",
                                                 "mois_avec_valeur_manquante", "mois_irrealistes",
                                                 "heures_sans_temperature", "heures_sans_vent", "valide"]}
    doc["seuils"] = {"temperature_c": [TEMP_MIN, TEMP_MAX], "vent_ms": [VENT_MIN, VENT_MAX]}
    chemin = common.chemin_ville(doc["country"], doc["city"], "seasonal_profile_enriched",
                                 str(doc["year"]), "profile.json")
    hdfs.write(chemin, data=json.dumps(doc, ensure_ascii=False, indent=2), encoding="utf-8", overwrite=True)
    n += 1
print(f"{n} profils enrichis écrits sous {common.HDFS_ROOT}/{{country}}/{{city}}/seasonal_profile_enriched/{{year}}/profile.json")

spark.stop()
