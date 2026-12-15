"""Exercice 9 (1/2) : 10 ans d'historique météo (API archive Open-Meteo) -> Kafka.

Pour chaque ville : données horaires du 01/01/2016 au 31/12/2025 (87 672 heures),
envoyées dans le topic weather_history_raw, un message par heure, clé "country|city".
Le nom de topic demandé (/hdfs-data/{country}/{city}/weather_history_raw) n'est pas
un nom de topic Kafka valide (« / » interdit) : le topic s'appelle weather_history_raw,
et la ville et le pays sont dans la clé et dans chaque message. La sauvegarde HDFS à ce
chemin est faite par ex09_historique_hdfs.py.

    python ex09_historique.py --city Paris --country France
    python ex09_historique.py --toutes
"""
import argparse
import time

import common

URL = "https://archive-api.open-meteo.com/v1/archive"
VARIABLES = ["temperature_2m", "wind_speed_10m", "wind_gusts_10m", "precipitation", "weather_code"]


def telecharger(lieu, debut, fin):
    return common.http_json(URL, {
        "latitude": lieu["latitude"], "longitude": lieu["longitude"],
        "start_date": debut, "end_date": fin,
        "hourly": ",".join(VARIABLES),
        "wind_speed_unit": "ms",          # m/s directement, comme weather_transformed
        "timezone": "UTC",
    })


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--city")
    p.add_argument("--country")
    p.add_argument("--toutes", action="store_true")
    p.add_argument("--debut", default="2016-01-01")
    p.add_argument("--fin", default="2025-12-31")
    args = p.parse_args()

    villes = common.VILLES if args.toutes else [(args.city, args.country)]
    if not villes[0][0]:
        raise SystemExit("Donner --city/--country ou --toutes.")
    producteur = common.producteur_kafka()

    for i, (ville, pays) in enumerate(villes):
        lieu = common.geocoder(ville, pays)
        t0 = time.time()
        data = telecharger(lieu, args.debut, args.fin)
        h = data["hourly"]
        cle = f"{lieu['country']}|{lieu['city']}"
        for j, instant in enumerate(h["time"]):
            message = {**lieu, "time": instant, **{v: h[v][j] for v in VARIABLES}}
            producteur.send(common.TOPIC_HISTORY, key=cle, value=message)
        producteur.flush()
        print(f"{lieu['city']:<14} {lieu['country']:<22} {len(h['time']):>7} heures envoyées "
              f"({time.time() - t0:.0f} s)", flush=True)
        if i < len(villes) - 1:
            time.sleep(20)            # ménage la limite de débit de l'API archive

    producteur.close()


if __name__ == "__main__":
    main()
