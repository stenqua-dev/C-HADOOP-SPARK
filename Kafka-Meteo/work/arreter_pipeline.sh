#!/usr/bin/env bash
# Arrête les processus de fond lancés par lancer_pipeline.sh (producteur, consommateur, jobs Spark).
#   docker exec pyspark_notebook bash /home/jovyan/work/arreter_pipeline.sh
for motif in ex03_current_weather ex07_hdfs_consumer ex04_transformation ex05_agregats ex13_anomalies; do
  if pkill -f "$motif"; then echo "arrêté : $motif"; fi
done
