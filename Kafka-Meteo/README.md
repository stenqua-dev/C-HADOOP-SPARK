# Kafka météo : streaming temps réel, historique et anomalies

Pipeline complet sur la météo de 10 villes : Open-Meteo → Kafka → Spark Structured Streaming → HDFS, avec 10 ans d'historique, des profils saisonniers, la détection d'anomalies (batch vs speed) et une interface web qui regroupe les tableaux de bord.

Villes suivies : Paris et Marseille (France), Madrid, Reykjavik, Alice Springs et Perth (Australie), Punta Arenas (Chili), Wellington, Buenos Aires, Dubaï. Des villes de l'hémisphère sud et des villes venteuses ont été choisies pour observer de vraies alertes en décembre.

## Lancer

```powershell
docker compose up -d --build
docker exec pyspark_notebook bash /home/jovyan/work/lancer_pipeline.sh
```

| Interface | Adresse |
|---|---|
| Frontend météo (ex. 13 bis) | http://localhost:8050 |
| JupyterLab (ex. 8 : `work/ex08_visualisations.ipynb`) | http://localhost:8888 |
| Spark master / applications | http://localhost:8080 / 4040-4042 |
| HDFS | http://localhost:9870 |

Arrêt : `docker exec pyspark_notebook bash /home/jovyan/work/arreter_pipeline.sh`, puis `docker compose down`.

## Exercices

| Ex. | Fichier | Ce qu'il fait |
|---|---|---|
| 1 | `ex01_producteur_simple.py` | Crée les topics (3 partitions) et envoie `{"msg": "Hello Kafka"}` dans `weather_stream` |
| 2 | `ex02_consommateur.py <topic>` | Affiche en temps réel les messages d'un topic passé en argument |
| 3, 6 | `ex03_current_weather.py` | Producteur `current_weather` : `lat lon`, ou `--city Paris --country France` (géocodage Open-Meteo), ou `--toutes` ; ville et pays dans chaque message et dans la clé Kafka |
| 4 | `ex04_transformation.py` | Spark Streaming `weather_stream` → `weather_transformed` : `event_time`, vent converti de km/h en m/s, `wind_alert_level`, `heat_alert_level` |
| 5 | `ex05_agregats.py` | Fenêtre glissante de 5 min (pas de 1 min, watermark 10 min) : alertes level_1/2 par type, température moyenne/min/max, alertes par ville → console et `weather_aggregates` |
| 7 | `ex07_hdfs_consumer.py` | `weather_transformed` → `/hdfs-data/{country}/{city}/alerts.json` (offsets validés après écriture) |
| 8 | `ex08_visualisations.ipynb` | Lit HDFS : température, vent, alertes par niveau, code météo le plus fréquent par pays (`work/figures/`) |
| 9 | `ex09_historique.py`, `ex09_historique_hdfs.py` | 2016-2025 horaire (API archive) → topic `weather_history_raw` (876 720 messages) → HDFS `/hdfs-data/{country}/{city}/weather_history_raw/` |
| 10 | `ex10_records.py` | Jour le plus chaud et le plus froid, rafale la plus forte, 7 jours et mois les plus pluvieux → topic `weather_records` et HDFS |
| 11 | `ex11_profils.py` | Profil mensuel : température et vent moyens, écarts-types, probabilité d'alerte → HDFS `seasonal_profile/` |
| 12 | `ex12_profils_enrichis.py` | Par ville et par année : std, min, max, médiane, Q25, Q75 ; validation (12 mois, valeurs manquantes, -50/+60 °C, 0/60 m/s) → `seasonal_profile_enriched/{year}/profile.json` |
| 13 | `ex13_anomalies.py` | Jointure flux temps réel × profils (clé country, city, month) ; anomalies → topic `weather_anomalies` et HDFS `anomalies/{year}/{month}/anomalies.json` |
| 13 bis | `frontend/` | Interface web : temps réel, agrégats, historique, comparaison avec la normale, anomalies |

Code commun (topics, HDFS, géocodage, seuils) : `work/common.py`. Ordre complet d'exécution : `work/lancer_pipeline.sh`.

## Résultats (exécution du 15/12/2026, 13:18-13:48 UTC)

Fournis dans `resultats/` : copie de `/hdfs-data` (sans l'historique brut, ~200 Mo, que l'ex. 9 retélécharge) et extraits de chaque topic Kafka. Journaux de chaque exercice dans `work/logs/`.

| | |
|---|---|
| Flux temps réel | 300 mesures (10 villes, 1 par minute), alerte chaleur level_1 à Alice Springs (27 °C) |
| Historique | 10 villes × 87 672 heures ; les 100 profils annuels sont complets et réalistes |
| Records (ex. 10) | ex. Paris 40,7 °C le 25/07/2019 et -10,2 °C le 08/02/2018 ; Dubaï 47,9 °C ; rafale de 43,5 m/s à Wellington |
| Anomalies (ex. 13) | 90 `heat_wave` : Paris (12,6 °C contre 5,9 °C en décembre), Marseille, Punta Arenas, Madrid |

## Choix et adaptations

- **Infrastructure modifiée** :
  - `docker-compose.yml` : le worker passe à 4 cœurs (contre 2) pour faire tourner ensemble les 3 jobs de streaming et un job batch ; un service `frontend` est ajouté (port 8050).
  - `hadoop.env` : réplication à 1 et pas de remplacement de datanode à l'écriture. Avec un seul datanode, l'ajout (`append`) à `alerts.json` échoue sinon.
- **Noms de topics** : `/hdfs-data/{country}/{city}/weather_history_raw` et `.../weather_records` ne sont pas des noms de topic Kafka valides (`/` interdit). Les topics s'appellent donc `weather_history_raw` et `weather_records`, avec la ville et le pays en clé ; les chemins HDFS suivent la structure demandée.
- **Chemins HDFS** : noms sans espace ni accent (`Alice_Springs`, `United_Arab_Emirates`).
- **event_time** : instant de la mesure par le producteur. Open-Meteo ne rafraîchit la météo actuelle que toutes les 15 minutes : une même valeur revient à chaque interrogation, d'où des courbes en paliers et des anomalies répétées.
- **Alertes historiques** : probabilité calculée sur les heures (part des heures ≥ 25 °C ou ≥ 10 m/s), avec les mêmes seuils qu'en temps réel.
- **Anomalies** : température à plus de ±5 °C de la moyenne du mois, vent au-delà de moyenne + 2 écarts-types, alerte dont la probabilité historique du mois est inférieure à 5 %. La moyenne mensuelle inclut les nuits : une mesure prise en pleine journée s'en écarte plus facilement.
