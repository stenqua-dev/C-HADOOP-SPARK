# crunch : 4 jobs sur les pages vues de Wikipédia FR

Job PySpark (API RDD) qui lit les pages vues horaires de Wikipédia FR d'une journée et répond à 4 questions. Le job est soumis au cluster Spark (pas de `local[*]`).

## Contenu

| Fichier | Rôle |
|---|---|
| `jobs/pages_fr.py` | **Le rendu** : le job PySpark |
| `resultats.txt` | Sortie du job pour le 1er novembre 2026 |
| `docker-compose.1w.yml` | Cluster : 1 master, 1 worker (2 cœurs, 2 Go) et le History Server |
| `conf/spark-defaults.conf` | Active le journal d'événements, lu par le History Server |
| `telecharger.py` | Télécharge les 24 fichiers horaires dans `data/pageviews/<jour>/` |
| `data/` | Données (non fournies, ~1 Go) et journaux Spark (`data/spark-events/`) |

## Lancer

Depuis ce dossier :

```powershell
python telecharger.py 20261101
docker compose -f docker-compose.1w.yml up -d
docker exec crunch-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /work/jobs/pages_fr.py 20261101
docker compose -f docker-compose.1w.yml down
```

| Interface | URL |
|---|---|
| Spark master | localhost:8081 (le port 8080 était déjà occupé sur la machine de test) |
| Application en cours | localhost:4040 |
| Applications terminées | localhost:18080 |

## Fonctionnement du job

1. **Lecture** : `textFile` lit les 24 fichiers `.gz`. Un gzip ne se découpe pas, donc 1 fichier = 1 partition.
2. **Filtrage** : on garde les projets `fr` (desktop) et `fr.m` (mobile). On écarte la page `-`, les titres contenant `:` et les lignes mal formées.
3. **Agrégation** : `reduceByKey` additionne les vues par titre (desktop + mobile + 24 heures). Le RDD obtenu est mis en `cache()` car il sert aux 4 questions.
4. **Questions** :
   - **Q1** : `count()` du RDD agrégé (une ligne par page distincte).
   - **Q2** : somme des vues.
   - **Q3** : `takeOrdered(10)` par vues décroissantes.
   - **Q4** : `(nombre de mots du titre, vues)`, puis `reduceByKey` et tri. Les mots sont séparés par `_`, sans compter les morceaux vides.
