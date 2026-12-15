#!/usr/bin/env bash
# Lance tout le TP dans le conteneur pyspark_notebook, dans l'ordre des exercices.
#   docker exec pyspark_notebook bash /home/jovyan/work/lancer_pipeline.sh
# Les processus de fond écrivent dans work/logs/ ; arrêt : arreter_pipeline.sh
set -euo pipefail
cd /home/jovyan/work
mkdir -p logs checkpoints
SUBMIT=/usr/local/spark/bin/spark-submit

echo "== Ex. 1 : topics + message statique"
python ex01_producteur_simple.py | tee logs/ex01.log
echo "== Ex. 2 : relecture du message"
python ex02_consommateur.py weather_stream --debut --max 1 --attente 10 | tee logs/ex02.log

echo "== Ex. 3 et 6 : producteur temps réel (10 villes, toutes les 60 s)"
nohup python -u ex03_current_weather.py --toutes --intervalle 60 > logs/ex03_producteur.log 2>&1 &
echo "== Ex. 4 : transformation Spark Streaming"
nohup $SUBMIT ex04_transformation.py --console > logs/ex04_transformation.log 2>&1 &
sleep 40
echo "== Ex. 7 : consommateur HDFS"
nohup python -u ex07_hdfs_consumer.py > logs/ex07_hdfs_consumer.log 2>&1 &
echo "== Ex. 5 : agrégats en fenêtre glissante"
nohup $SUBMIT ex05_agregats.py > logs/ex05_agregats.log 2>&1 &

echo "== Ex. 9 : historique 2016-2025 -> Kafka -> HDFS"
python -u ex09_historique.py --toutes | tee logs/ex09_historique.log
$SUBMIT ex09_historique_hdfs.py > logs/ex09_historique_hdfs.log 2>&1
echo "== Ex. 10, 11, 12 : records, profils saisonniers, profils enrichis"
$SUBMIT ex10_records.py > logs/ex10_records.log 2>&1
$SUBMIT ex11_profils.py > logs/ex11_profils.log 2>&1
$SUBMIT ex12_profils_enrichis.py > logs/ex12_profils_enrichis.log 2>&1

echo "== Ex. 13 : anomalies (batch vs speed)"
nohup $SUBMIT ex13_anomalies.py > logs/ex13_anomalies.log 2>&1 &

echo "Pipeline lancé. Frontend : http://localhost:8050 ; ex. 8 : ex08_visualisations.ipynb dans JupyterLab."
