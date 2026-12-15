"""Exercice 2 : consommateur Kafka qui affiche en temps réel les messages d'un topic.

    python ex02_consommateur.py weather_stream                 # nouveaux messages seulement
    python ex02_consommateur.py weather_stream --debut         # depuis le début du topic
    python ex02_consommateur.py weather_anomalies --max 5      # s'arrête après 5 messages
"""
import argparse
import json
from datetime import datetime, timezone

from kafka import KafkaConsumer

import common

p = argparse.ArgumentParser(description="Affiche les messages d'un topic Kafka.")
p.add_argument("topic")
p.add_argument("--debut", action="store_true", help="lire depuis le premier message du topic")
p.add_argument("--max", type=int, default=0, help="nombre de messages avant arrêt (0 = sans fin)")
p.add_argument("--attente", type=float, default=0, help="arrêt après N secondes sans message (0 = jamais)")
args = p.parse_args()

consommateur = KafkaConsumer(
    args.topic,
    bootstrap_servers=common.KAFKA,
    auto_offset_reset="earliest" if args.debut else "latest",
    enable_auto_commit=False,
    group_id=None,                                   # lecteur indépendant : pas d'offsets partagés
    consumer_timeout_ms=int(args.attente * 1000) if args.attente else float("inf"),
    value_deserializer=lambda b: b.decode("utf-8", errors="replace"),
    key_deserializer=lambda b: b.decode("utf-8") if b else None,
)
print(f"À l'écoute de {args.topic} (Ctrl+C pour arrêter)")

n = 0
try:
    for m in consommateur:
        try:
            valeur = json.dumps(json.loads(m.value), ensure_ascii=False)
        except ValueError:
            valeur = m.value
        quand = datetime.fromtimestamp(m.timestamp / 1000, tz=timezone.utc).strftime("%H:%M:%S")
        print(f"[{quand}] p{m.partition}#{m.offset} clé={m.key} {valeur}", flush=True)
        n += 1
        if args.max and n >= args.max:
            break
except KeyboardInterrupt:
    pass
finally:
    consommateur.close()
    print(f"{n} message(s) lu(s)")
