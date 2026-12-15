"""Exercice 1 : créer les topics Kafka et envoyer un message statique.

    python ex01_producteur_simple.py

Équivalent en ligne de commande (dans le conteneur kafka) :
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic weather_stream --partitions 3
    echo '{"msg": "Hello Kafka"}' | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic weather_stream
"""
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

import common

# weather_stream est demandé par l'exercice 1 ; les autres topics servent aux exercices suivants.
TOPICS = [common.TOPIC_STREAM, common.TOPIC_TRANSFORMED, common.TOPIC_AGGREGATES,
          common.TOPIC_HISTORY, common.TOPIC_RECORDS, common.TOPIC_ANOMALIES]

admin = KafkaAdminClient(bootstrap_servers=common.KAFKA, client_id="ex01")
existants = set(admin.list_topics())
for nom in TOPICS:
    if nom in existants:
        print(f"topic {nom} : déjà présent")
        continue
    try:
        admin.create_topics([NewTopic(name=nom, num_partitions=3, replication_factor=1)])
        print(f"topic {nom} : créé (3 partitions)")
    except TopicAlreadyExistsError:
        print(f"topic {nom} : déjà présent")
admin.close()

producteur = common.producteur_kafka()
message = {"msg": "Hello Kafka"}
meta = producteur.send(common.TOPIC_STREAM, value=message).get(timeout=30)
producteur.flush()
print(f"envoyé {message} -> {meta.topic}, partition {meta.partition}, offset {meta.offset}")
