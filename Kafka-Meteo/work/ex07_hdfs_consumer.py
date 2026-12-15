"""Exercice 7 : consommateur Kafka weather_transformed -> HDFS.

Chaque mesure transformée (avec ses niveaux d'alerte) est ajoutée, en JSON Lines, à
    /hdfs-data/{country}/{city}/alerts.json

Les messages sont regroupés par ville et écrits par paquets ; les offsets Kafka ne sont
validés qu'après l'écriture dans HDFS (au moins une fois, sans perte si le script s'arrête).

    python ex07_hdfs_consumer.py                # sans fin
    python ex07_hdfs_consumer.py --attente 30   # s'arrête après 30 s sans message
"""
import argparse
import json
import time
from collections import defaultdict

from kafka import KafkaConsumer

import common

p = argparse.ArgumentParser()
p.add_argument("--attente", type=float, default=0, help="arrêt après N secondes sans message (0 = jamais)")
p.add_argument("--paquet", type=float, default=10, help="secondes entre deux écritures HDFS")
args = p.parse_args()

hdfs = common.client_hdfs()
consommateur = KafkaConsumer(
    common.TOPIC_TRANSFORMED,
    bootstrap_servers=common.KAFKA,
    group_id="ex07-hdfs-writer",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda b: json.loads(b.decode("utf-8")),
)
print(f"{common.TOPIC_TRANSFORMED} -> {common.HDFS_ROOT}/{{country}}/{{city}}/alerts.json", flush=True)

total, dernier_message = 0, time.time()
try:
    while True:
        lot = consommateur.poll(timeout_ms=int(args.paquet * 1000), max_records=5000)
        mesures = [m.value for msgs in lot.values() for m in msgs]
        if not mesures:
            if args.attente and time.time() - dernier_message > args.attente:
                break
            continue
        dernier_message = time.time()
        par_ville = defaultdict(list)
        for m in mesures:
            par_ville[(m["country"], m["city"])].append(m)
        for (country, city), lignes in par_ville.items():
            chemin = common.chemin_ville(country, city, "alerts.json")
            common.ecrire_lignes_hdfs(hdfs, chemin, lignes)
        consommateur.commit()
        total += len(mesures)
        villes = ", ".join(f"{c} ({len(l)})" for (_, c), l in sorted(par_ville.items()))
        print(f"{time.strftime('%H:%M:%S')} +{len(mesures)} mesures (total {total}) : {villes}", flush=True)
except KeyboardInterrupt:
    pass
finally:
    consommateur.close()
    print(f"{total} mesures écrites dans HDFS")
