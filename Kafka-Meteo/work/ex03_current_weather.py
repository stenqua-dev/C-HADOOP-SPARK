"""Exercices 3 et 6 : producteur `current_weather`.

Interroge la météo actuelle d'Open-Meteo et l'envoie dans le topic weather_stream.

    # Exercice 3 : par latitude / longitude
    python ex03_current_weather.py 48.85 2.35
    # Exercice 6 : par ville et pays (géocodage Open-Meteo)
    python ex03_current_weather.py --city Paris --country France
    # Toutes les villes du TP, une mesure par minute, sans fin
    python ex03_current_weather.py --toutes --intervalle 60

Le message garde les données brutes de l'API (vent en km/h, unité par défaut) :
la transformation est faite par Spark (exercice 4). La ville et le pays sont dans
chaque message, et servent de clé Kafka : tous les messages d'une ville vont dans
la même partition.
"""
import argparse
import time
from datetime import datetime, timezone

import common

URL = "https://api.open-meteo.com/v1/forecast"
VARIABLES = ["temperature_2m", "relative_humidity_2m", "precipitation", "weather_code",
             "wind_speed_10m", "wind_direction_10m", "wind_gusts_10m", "is_day"]


def lieux(args):
    if args.toutes:
        return [common.geocoder(v, p) for v, p in common.VILLES]
    if args.city:
        return [common.geocoder(args.city, args.country)]
    if args.latitude is None or args.longitude is None:
        raise SystemExit("Donner latitude et longitude, ou --city/--country, ou --toutes.")
    return [{"city": args.city or "inconnue", "country": args.country or "inconnu", "country_code": None,
             "latitude": args.latitude, "longitude": args.longitude}]


def mesure(lieu):
    data = common.http_json(URL, {"latitude": lieu["latitude"], "longitude": lieu["longitude"],
                                  "current": ",".join(VARIABLES), "timezone": "UTC"})
    return {
        **lieu,
        "fetched_at": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        "current_units": data["current_units"],
        "current": data["current"],
    }


def main():
    p = argparse.ArgumentParser(description="Producteur météo Open-Meteo -> Kafka")
    p.add_argument("latitude", type=float, nargs="?")
    p.add_argument("longitude", type=float, nargs="?")
    p.add_argument("--city")
    p.add_argument("--country")
    p.add_argument("--toutes", action="store_true", help="les 10 villes du TP (common.VILLES)")
    p.add_argument("--intervalle", type=float, default=60, help="secondes entre deux envois")
    p.add_argument("--nombre", type=int, default=0, help="nombre de tours (0 = sans fin)")
    p.add_argument("--topic", default=common.TOPIC_STREAM)
    args = p.parse_args()

    villes = lieux(args)
    print("Villes :", ", ".join(f"{l['city']} ({l['country']})" for l in villes), flush=True)
    producteur = common.producteur_kafka()
    tour = 0
    try:
        while True:
            tour += 1
            for lieu in villes:
                try:
                    m = mesure(lieu)
                except Exception as e:                       # une ville en échec ne bloque pas les autres
                    print(f"  {lieu['city']} : échec ({e})", flush=True)
                    continue
                producteur.send(args.topic, key=f"{m['country']}|{m['city']}", value=m)
                c = m["current"]
                print(f"[{m['fetched_at']}] {m['city']:<14} {c['temperature_2m']:>5} °C  "
                      f"vent {c['wind_speed_10m']:>5} km/h  code {c['weather_code']}", flush=True)
            producteur.flush()
            if args.nombre and tour >= args.nombre:
                break
            time.sleep(args.intervalle)
    except KeyboardInterrupt:
        pass
    finally:
        producteur.flush()
        producteur.close()


if __name__ == "__main__":
    main()
