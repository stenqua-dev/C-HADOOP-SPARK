"""Exporte les résultats pour le rendu (à lancer dans le conteneur pyspark_notebook).

    python exporter_resultats.py /home/jovyan/work/export

  - export/hdfs-data/ : copie de /hdfs-data, sans l'historique brut weather_history_raw
    (10 villes x 87 672 heures, ~200 Mo, que ex09 retélécharge à l'identique) ;
  - export/kafka/{topic}.jsonl : les premiers et derniers messages de chaque topic,
    avec le nombre total de messages.
"""
import json
import os
import sys

from kafka import KafkaConsumer, TopicPartition

import common

SORTIE = sys.argv[1] if len(sys.argv) > 1 else "/home/jovyan/work/export"
TOPICS = [common.TOPIC_STREAM, common.TOPIC_TRANSFORMED, common.TOPIC_AGGREGATES,
          common.TOPIC_HISTORY, common.TOPIC_RECORDS, common.TOPIC_ANOMALIES]
PAR_TOPIC = 30

# --- HDFS
hdfs = common.client_hdfs()
n = 0
for racine, dossiers, fichiers in hdfs.walk(common.HDFS_ROOT):
    if "weather_history_raw" in racine.split("/"):
        continue
    dossiers[:] = [d for d in dossiers if d != "weather_history_raw"]
    for f in fichiers:
        if f.startswith(".") or f == "_SUCCESS":
            continue
        source = f"{racine}/{f}"
        cible = os.path.join(SORTIE, source.lstrip("/"))
        os.makedirs(os.path.dirname(cible), exist_ok=True)
        hdfs.download(source, cible, overwrite=True)
        n += 1
print(f"HDFS : {n} fichiers copiés dans {SORTIE}/hdfs-data")

# --- Kafka : début et fin de chaque topic
os.makedirs(os.path.join(SORTIE, "kafka"), exist_ok=True)
for topic in TOPICS:
    c = KafkaConsumer(bootstrap_servers=common.KAFKA, enable_auto_commit=False, group_id=None)
    parts = [TopicPartition(topic, p) for p in sorted(c.partitions_for_topic(topic) or [])]
    c.assign(parts)
    debut, fin = c.beginning_offsets(parts), c.end_offsets(parts)
    total = sum(fin[p] - debut[p] for p in parts)
    messages = []
    for p in parts:
        for depart in sorted({debut[p], max(debut[p], fin[p] - PAR_TOPIC // (2 * len(parts)) - 1)}):
            c.seek(p, depart)
            lus = c.poll(timeout_ms=5000, max_records=PAR_TOPIC // (2 * len(parts)) + 1).get(p, [])
            messages += lus
    vus, lignes = set(), []
    for m in sorted(messages, key=lambda m: m.timestamp):
        if (m.partition, m.offset) in vus:
            continue
        vus.add((m.partition, m.offset))
        try:
            valeur = json.loads(m.value)
        except ValueError:
            valeur = m.value.decode("utf-8", "replace")
        lignes.append({"partition": m.partition, "offset": m.offset,
                       "key": m.key.decode() if m.key else None, "value": valeur})
    with open(os.path.join(SORTIE, "kafka", f"{topic}.jsonl"), "w", encoding="utf-8") as f:
        f.write(json.dumps({"topic": topic, "messages_total": total, "extrait": len(lignes)}, ensure_ascii=False) + "\n")
        for l in lignes:
            f.write(json.dumps(l, ensure_ascii=False) + "\n")
    c.close()
    print(f"Kafka : {topic:<20} {total:>9,} messages, {len(lignes)} en extrait")
