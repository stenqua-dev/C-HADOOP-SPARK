"""crunch : 4 jobs sur les pages vues de Wikipédia FR (API RDD).

Soumission (depuis la racine du dossier crunch) :
    docker exec crunch-spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 /work/jobs/pages_fr.py 20261101
"""
import sys
from operator import add

from pyspark import SparkConf, SparkContext

PROJETS = {"fr", "fr.m"}  # fr = desktop, fr.m = mobile


def parser(ligne):
    """'fr.m Tour_Eiffel 231 0' -> [('Tour_Eiffel', 231)], ou [] si la ligne est à écarter."""
    champs = ligne.split(" ")
    if len(champs) != 4:
        return []                      # ligne mal formée
    projet, page, vues, _ = champs
    if projet not in PROJETS:
        return []                      # fr.b, fr.d, en, de... exclus
    if page == "-" or ":" in page:
        return []                      # page « - » et espaces de noms (Spécial:, Fichier:...)
    try:
        return [(page, int(vues))]
    except ValueError:
        return []


def fmt(n):
    """1234567 -> '1 234 567'."""
    return f"{n:,}".replace(",", " ")


def nb_mots(titre):
    """Tour_Eiffel -> 2. Les _ en double ou en bord ne créent pas de mot vide."""
    return len([m for m in titre.split("_") if m])


def main():
    jour = sys.argv[1] if len(sys.argv) > 1 else "20261101"

    sc = SparkContext(conf=SparkConf().setAppName(f"pages_fr {jour}"))
    sc.setLogLevel("WARN")

    # 24 fichiers .gz -> 24 partitions (le gzip ne se découpe pas : 1 fichier = 1 tâche).
    lignes = sc.textFile(f"/work/data/pageviews/{jour}/pageviews-{jour}-*.gz")

    # (page, vues) filtrés, puis additionnés par page : desktop + mobile + 24 heures.
    # Ce RDD sert aux 4 questions : on le met en cache pour ne relire les fichiers qu'une fois.
    vues_par_page = lignes.flatMap(parser).reduceByKey(add).cache()

    # Q1 : pages distinctes = nombre de clés après le reduceByKey.
    q1 = vues_par_page.count()

    # Q2 : total des vues.
    q2 = vues_par_page.values().sum()

    # Q3 : top 10. takeOrdered garde un top 10 par partition puis fusionne : pas de tri global.
    q3 = vues_par_page.takeOrdered(10, key=lambda kv: -kv[1])

    # Q4 : (nb de mots, vues) puis somme par nb de mots, triée par nb de mots.
    q4 = (vues_par_page
          .map(lambda kv: (nb_mots(kv[0]), kv[1]))
          .reduceByKey(add)
          .sortByKey()
          .collect())

    print(f"\n===== Wikipédia FR, {jour} =====")
    print(f"Q1. Pages distinctes : {fmt(q1)}")
    print(f"Q2. Vues au total    : {fmt(q2)}")
    print("Q3. Top 10 des articles :")
    for rang, (page, vues) in enumerate(q3, 1):
        print(f"  {rang:>2}. {page:<45} {fmt(vues):>12}")
    print("Q4. Vues par nombre de mots du titre :")
    for mots, vues in q4:
        print(f"  {mots:>3} mot(s) : {fmt(vues):>14}")

    sc.stop()


if __name__ == "__main__":
    main()
