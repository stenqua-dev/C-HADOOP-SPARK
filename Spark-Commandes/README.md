# Étude de cas : ventes et livraisons (PySpark)

Analyse d'une année (2025) de commandes et de traces GPS d'une flotte de livraison en région parisienne, avec Spark sur un cluster Docker (1 master, 1 worker, JupyterLab, Spark History, MongoDB).

## Contenu

| Élément | Rôle |
|---|---|
| `notebooks/exercice_livraisons.ipynb` | **Le rendu** : le notebook complété et exécuté, avec ses sorties |
| `exercice_livraisons.html` | Le même notebook, lisible dans un navigateur sans Jupyter |
| `resultats/` | Tables produites, en Parquet (1 fichier par table), et `figures/` |
| `docker-compose.yml`, `docker/Dockerfile`, `conf/` | Le cluster, tel que fourni |
| `data/` | Les données d'entrée, **non incluses** (375 Mo) : y copier `produits.csv`, `commandes.csv`, `communes.csv`, `communes.geojson` et `vehicules/` |
| `events/` | Journaux Spark pour le History Server (vides : ~1 Go par exécution) |

### Tables sauvegardées (`resultats/`)

| Table | Lignes | Contenu |
|---|---:|---|
| `lignes` | 4 779 049 | une ligne par produit commandé, avec catalogue et montant |
| `commandes` | 271 617 | montant, poids, nombre de lignes par commande |
| `entrepots` | 3 | E1, E2, E3 et leur position |
| `vehicule_entrepot` | 72 | entrepôt de rattachement de chaque véhicule |
| `livraisons` | 273 593 | périodes à pied (livreur, jour, numéro), avec leur `type` |
| `livraisons_ev` | 307 237 | livraisons + signatures/échecs rattachés, `type`, `duree_ev_min` |
| `suivi` | 271 617 | tentatives, échecs et issue de chaque commande |
| `clients` | 8 000 | profil complet de chaque client (partie 9) |

### Figures (`resultats/figures/`)

`9.10_nouveaux_clients.png`, `10.1_heatmap_commandes.png`, `10.2_carte_signatures.png`, `10.3_heatmap_vitesse.png`, `10.4_treemap_ca.html` (interactif).

## Relancer

```powershell
docker compose up -d --build
```
Ouvrir http://localhost:8888, puis `notebooks/exercice_livraisons.ipynb` et lancer toutes les cellules (environ 4 minutes). Pour arrêter : `docker compose down`.

## Principaux résultats

| Question | Réponse |
|---|---|
| 2.1 | 271 617 commandes, 8 000 clients, 90 livreurs, 72 véhicules |
| 2.5 | 2 935 commandes non livrées au 31/12 : 1 194 abandonnées (retour), 1 741 en cours |
| 4.1 | 3 entrepôts ; 24 véhicules chacun |
| 5.3 | 273 593 périodes à pied |
| 5.5 | 0 événement `livree`/`echec` non rattaché |
| 5.6 | 246 258 livraisons (8,3 min en moyenne), 22 368 passages à l'entrepôt, 4 967 pauses |
| 5.8 | Remise signée : 4,24 min en moyenne ; échec : 2,02 min |
| 6.2 | Flotte : 521 789 km calculés (≈ 593 000 km réels en corrigeant les 12 %) |
| 6.5 | Trajet entre deux livraisons : 1,57 km en moyenne, 0,84 km en médiane |
| 7.2 / 7.3 | Panier moyen 207,36 € ; panier médian 122,80 € |
| 8.1 | 198 280 commandes livrées le lendemain (74 %) |
| 8.4 | Échecs : absent 8 697, accès impossible 1 372, refus 1 151 |
| 9.9 | Les clients de 5 000 à 20 000 € font 48 % du chiffre d'affaires |

### Choix d'interprétation

- **5.4** : avec la marge d'une minute, un événement pourrait tomber dans deux livraisons voisines ; il est rattaché à la plus proche. En pratique, aucun cas.
- **5.9** : « livraisons signées » = nombre d'événements `livree` (commandes remises).
- **7.x** : le chiffre d'affaires compte toutes les commandes passées, y compris celles retournées ensuite.
- **8.2** : la part est donnée sur les commandes du mois et sur les seules commandes livrées.
- **9.4** : commune au centre le plus proche (`communes.csv`). **10.2** : la carte place chaque signature dans le contour exact de sa commune (`communes.geojson`).
- **11.1** n'existe pas dans l'énoncé : la cellule ajoutée sauvegarde les tables en Parquet. **11.2** : proposition de collections MongoDB (`commandes`, `clients`, `tournees`, `vehicules`/`entrepots`) en fin de notebook.
