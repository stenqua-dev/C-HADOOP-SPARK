"""Exercice 13 bis : frontend global de visualisation météo.

Serveur HTTP (bibliothèque standard Python) sur le port 8050 :
  - sert la page index.html (tableaux de bord, Chart.js) ;
  - expose des API JSON alimentées par HDFS (historique, profils, records, mesures, anomalies)
    et par Kafka en continu (dernières mesures, agrégats, anomalies du jour).

    python server.py          # dans le conteneur frontend (docker compose up -d frontend)
"""
import json
import os
import sys
import threading
import time
from collections import deque
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import common  # noqa: E402

PORT = 8050
ICI = os.path.dirname(os.path.abspath(__file__))

# ---------------------------------------------------------------- Kafka en continu
etat = {
    "dernieres": {},                    # (country, city) -> dernière mesure transformée
    "mesures": deque(maxlen=3000),      # flux récent de weather_transformed
    "agregats": {},                     # clé Kafka -> dernier agrégat de la fenêtre
    "anomalies": deque(maxlen=500),
}
verrou = threading.Lock()


def ecouter(topic, traiter):
    from kafka import KafkaConsumer
    while True:
        try:
            c = KafkaConsumer(topic, bootstrap_servers=common.KAFKA, group_id=None,
                              auto_offset_reset="earliest", enable_auto_commit=False,
                              value_deserializer=lambda b: json.loads(b.decode("utf-8")),
                              key_deserializer=lambda b: b.decode("utf-8") if b else None)
            for m in c:
                with verrou:
                    traiter(m.key, m.value)
        except Exception as e:                       # Kafka pas encore prêt : on réessaie
            print(f"[{topic}] {e}, nouvel essai dans 10 s", flush=True)
            time.sleep(10)


def sur_mesure(_, v):
    etat["dernieres"][(v["country"], v["city"])] = v
    etat["mesures"].append(v)


def sur_agregat(k, v):
    etat["agregats"][k] = v
    if len(etat["agregats"]) > 5000:                 # garde les fenêtres les plus récentes
        for cle in sorted(etat["agregats"], key=lambda c: etat["agregats"][c]["window_start"])[:1000]:
            del etat["agregats"][cle]


def sur_anomalie(_, v):
    etat["anomalies"].append(v)


for topic, f in [(common.TOPIC_TRANSFORMED, sur_mesure), (common.TOPIC_AGGREGATES, sur_agregat),
                 (common.TOPIC_ANOMALIES, sur_anomalie)]:
    threading.Thread(target=ecouter, args=(topic, f), daemon=True).start()

# ---------------------------------------------------------------- HDFS (avec cache)
_cache = {}


def en_cache(cle, duree, calcul):
    maintenant = time.time()
    if cle in _cache and maintenant - _cache[cle][0] < duree:
        return _cache[cle][1]
    valeur = calcul()
    if valeur:                                       # un résultat vide n'est pas gardé : les données arrivent peut-être
        _cache[cle] = (maintenant, valeur)
    return valeur


def hdfs():
    return common.client_hdfs()


def lire_texte(client, chemin):
    with client.read(chemin, encoding="utf-8") as r:
        return r.read()


def lire_jsonl(client, chemin):
    return [json.loads(l) for l in lire_texte(client, chemin).splitlines() if l.strip()]


def dossiers_villes(client):
    villes = []
    for pays in client.list(common.HDFS_ROOT):
        for ville in client.list(f"{common.HDFS_ROOT}/{pays}"):
            villes.append((pays, ville))
    return villes


def lire_dossier_json(client, dossier):
    lignes = []
    for f in sorted(client.list(dossier)):
        if f.endswith(".json"):
            lignes += lire_jsonl(client, f"{dossier}/{f}")
    return lignes


def historique():
    """Profils saisonniers, records et profils annuels enrichis de chaque ville."""
    c = hdfs()
    villes = []
    for pays, ville in dossiers_villes(c):
        base = f"{common.HDFS_ROOT}/{pays}/{ville}"
        contenu = set(c.list(base))
        v = {"slug": f"{pays}/{ville}", "profil": [], "records": None, "annees": []}
        if "seasonal_profile" in contenu:
            v["profil"] = sorted(lire_dossier_json(c, f"{base}/seasonal_profile"), key=lambda r: r["month"])
        if "weather_records" in contenu:
            v["records"] = json.loads(lire_texte(c, f"{base}/weather_records/records.json"))
        if "seasonal_profile_enriched" in contenu:
            for annee in sorted(c.list(f"{base}/seasonal_profile_enriched")):
                doc = json.loads(lire_texte(c, f"{base}/seasonal_profile_enriched/{annee}/profile.json"))
                v["annees"].append({"year": doc["year"], "validation": doc["validation"],
                                    "months": [{k: m.get(k) for k in ("month", "temp_mean", "temp_q25", "temp_q75",
                                                                      "temp_min", "temp_max", "wind_mean")}
                                               for m in doc["months"]]})
        if v["profil"]:
            v["city"], v["country"] = v["profil"][0]["city"], v["profil"][0]["country"]
        elif v["records"]:
            v["city"], v["country"] = v["records"]["city"], v["records"]["country"]
        else:
            continue
        villes.append(v)
    return villes


def mesures_hdfs():
    """Toutes les mesures temps réel archivées par ex07 (alerts.json)."""
    c = hdfs()
    toutes = []
    for pays, ville in dossiers_villes(c):
        chemin = f"{common.HDFS_ROOT}/{pays}/{ville}/alerts.json"
        if c.status(chemin, strict=False):
            toutes += lire_jsonl(c, chemin)
    return sorted(toutes, key=lambda m: m["event_time"])


def anomalies_hdfs():
    c = hdfs()
    toutes = []
    for pays, ville in dossiers_villes(c):
        base = f"{common.HDFS_ROOT}/{pays}/{ville}/anomalies"
        if not c.status(base, strict=False):
            continue
        for annee in c.list(base):
            for mois in c.list(f"{base}/{annee}"):
                toutes += lire_jsonl(c, f"{base}/{annee}/{mois}/anomalies.json")
    return sorted(toutes, key=lambda a: a["event_time"])


# ---------------------------------------------------------------- API
def api_temps_reel():
    mesures = en_cache("mesures", 20, mesures_hdfs)
    with verrou:
        dernieres = sorted(etat["dernieres"].values(), key=lambda m: (m["country"], m["city"]))
    return {"dernieres": dernieres, "series": mesures[-6000:]}


def api_agregats():
    with verrou:
        tous = list(etat["agregats"].values())
    globaux = sorted([a for a in tous if a["scope"] == "global"], key=lambda a: a["window_start"])[-60:]
    villes = [a for a in tous if a["scope"] == "city"]
    derniere = max((a["window_start"] for a in villes), default=None)
    return {"global": globaux, "villes": sorted([a for a in villes if a["window_start"] == derniere],
                                                key=lambda a: -a["alertes_total"])}


def api_comparaison():
    hist = {(v["country"], v["city"]): v for v in en_cache("historique", 600, historique)}
    with verrou:
        dernieres = list(etat["dernieres"].values())
    lignes = []
    for m in sorted(dernieres, key=lambda m: (m["country"], m["city"])):
        v = hist.get((m["country"], m["city"]))
        if not v or not v["profil"]:
            continue
        mois = int(m["event_time"][5:7])
        p = next((r for r in v["profil"] if r["month"] == mois), None)
        if p:
            lignes.append({"city": m["city"], "country": m["country"], "event_time": m["event_time"], "month": mois,
                           "temperature": m["temperature"], "temp_mean": p["temp_mean"], "temp_std": p["temp_std"],
                           "windspeed": m["windspeed"], "wind_mean": p["wind_mean"], "wind_std": p["wind_std"],
                           "alert_probability": p["alert_probability"],
                           "heat_alert_level": m["heat_alert_level"], "wind_alert_level": m["wind_alert_level"]})
    return {"lignes": lignes}


def api_anomalies():
    archive = en_cache("anomalies", 20, anomalies_hdfs)
    return {"anomalies": archive[-1000:]}


ROUTES = {
    "/api/temps-reel": api_temps_reel,
    "/api/agregats": api_agregats,
    "/api/historique": lambda: {"villes": en_cache("historique", 600, historique)},
    "/api/comparaison": api_comparaison,
    "/api/anomalies": api_anomalies,
}


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *a, **k):
        super().__init__(*a, directory=os.path.join(ICI, "static"), **k)

    def do_GET(self):
        route = ROUTES.get(urlparse(self.path).path)
        if route is None:
            return super().do_GET()
        try:
            corps, code = json.dumps(route(), ensure_ascii=False, default=str).encode("utf-8"), 200
        except Exception as e:
            corps, code = json.dumps({"erreur": str(e)}).encode("utf-8"), 500
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(corps)))
        self.end_headers()
        self.wfile.write(corps)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    print(f"Frontend météo sur http://localhost:{PORT}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
