import json
import logging
from datetime import datetime, timedelta

import requests

from airflow import DAG
from airflow.operators.python import PythonOperator

# ─────────────────────────────────────────────────────────────
# Configuration des villes cibles
# ─────────────────────────────────────────────────────────────
VILLES = [
    {"nom": "Paris",     "lat": 48.8566, "lon": 2.3522},
    {"nom": "Lyon",      "lat": 45.7640, "lon": 4.8357},
    {"nom": "Marseille", "lat": 43.2965, "lon": 5.3698},
    {"nom": "Bordeaux",  "lat": 44.8378, "lon": -0.5792},
    {"nom": "Lille",     "lat": 50.6292, "lon": 3.0573},
]

# Champs horaires demandés à l'API (justification dans la doc)
CHAMPS_API = [
    "temperature_2m",        # Température air à 2 m (°C) — KPI principal
    "relativehumidity_2m",   # Humidité relative (%) — confort / agriculture
    "precipitation",         # Précipitations (mm) — risque météo
    "windspeed_10m",         # Vitesse vent à 10 m (km/h) — sécurité
    "weathercode",           # Code WMO — catégorisation automatique
]

# ─────────────────────────────────────────────────────────────
# Paramètres DAG
# ─────────────────────────────────────────────────────────────
default_args = {
    "owner": "etudiant",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "email_on_failure": False,
}


# ─────────────────────────────────────────────────────────────
# Fonctions métier
# ─────────────────────────────────────────────────────────────

def _appeler_api_ville(ville: dict) -> dict:
    """
    Appelle l'API Open-Meteo pour une ville et retourne
    la réponse brute JSON telle quelle — aucune transformation ici.
    Séparation stricte : cette fonction ne fait qu'extraire.
    """
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": ville["lat"],
        "longitude": ville["lon"],
        "hourly": ",".join(CHAMPS_API),
        "forecast_days": 1,       # Uniquement le jour J
        "timezone": "Europe/Paris",
    }
    response = requests.get(url, params=params, timeout=10)
    response.raise_for_status()  # Lève une exception si HTTP != 2xx
    return response.json()       # Réponse brute → pas encore modifiée


def extraire_meteo_villes(**context):
    """
    Tâche 1 — Extraction
    Itère sur les 5 villes, appelle l'API pour chacune,
    stocke les réponses brutes dans XCom.
    Aucune transformation : on conserve la structure originale de l'API.
    """
    resultats_bruts = {}

    for ville in VILLES:
        logging.info(f"[EXTRACT] Appel API pour : {ville['nom']}")
        try:
            data_brute = _appeler_api_ville(ville)
            resultats_bruts[ville["nom"]] = data_brute
            logging.info(f"[EXTRACT] ✓ {ville['nom']} — réponse reçue")
        except requests.RequestException as e:
            logging.error(f"[EXTRACT] ✗ {ville['nom']} — erreur API : {e}")
            resultats_bruts[ville["nom"]] = None  # On continue les autres villes

    context["ti"].xcom_push(key="meteo_brute", value=resultats_bruts)
    logging.info(f"[EXTRACT] Extraction terminée pour {len(resultats_bruts)} villes.")


def _categoriser_weathercode(code: int) -> str:
    """
    Convertit le code WMO (weathercode) en libellé lisible.
    Référence : https://open-meteo.com/en/docs#weathervariables
    """
    if code == 0:
        return "Ciel dégagé"
    elif code in (1, 2, 3):
        return "Partiellement nuageux"
    elif code in range(51, 68):
        return "Bruine / Pluie légère"
    elif code in range(71, 78):
        return "Neige"
    elif code in range(80, 83):
        return "Averses"
    elif code in range(95, 100):
        return "Orage"
    else:
        return "Nuageux"


def _transformer_ville(nom: str, data_brute: dict) -> dict:
    """
    Transforme la réponse brute d'une ville en structure propre.
    On ne garde que l'heure courante (index 0 = première heure du jour).
    Retourne un dict plat, prêt pour insertion en base ou dashboard.
    """
    if data_brute is None:
        return {"ville": nom, "erreur": "données indisponibles"}

    hourly = data_brute.get("hourly", {})
    # Index 0 = première heure disponible du jour (00h00 ou heure courante)
    idx = 0

    return {
        "ville": nom,
        "horodatage": hourly.get("time", [None])[idx],
        "temperature_c": hourly.get("temperature_2m", [None])[idx],
        "humidite_pct": hourly.get("relativehumidity_2m", [None])[idx],
        "precipitation_mm": hourly.get("precipitation", [None])[idx],
        "vent_kmh": hourly.get("windspeed_10m", [None])[idx],
        "meteo_libelle": _categoriser_weathercode(
            hourly.get("weathercode", [0])[idx] or 0
        ),
        # Métadonnées de traçabilité
        "source": "Open-Meteo",
        "traite_le": datetime.utcnow().isoformat(),
    }


def transformer_meteo_villes(**context):
    """
    Tâche 2 — Transformation
    Récupère les données brutes (XCom), applique le filtrage
    et la structuration pour chaque ville.
    Produit un tableau de dicts homogènes, exploitable directement
    par une tâche cible (BDD, S3, dashboard…).
    """
    meteo_brute = context["ti"].xcom_pull(
        task_ids="extraire_meteo_villes", key="meteo_brute"
    )

    donnees_preparees = []
    for nom, data_brute in meteo_brute.items():
        logging.info(f"[TRANSFORM] Traitement de : {nom}")
        record = _transformer_ville(nom, data_brute)
        donnees_preparees.append(record)
        logging.info(f"[TRANSFORM] ✓ {nom} → {record}")

    context["ti"].xcom_push(key="meteo_preparee", value=donnees_preparees)
    logging.info(f"[TRANSFORM] {len(donnees_preparees)} villes transformées.")


def afficher_apercu_donnees(**context):
    """
    Tâche 3 — Aperçu / Validation
    Récupère les données préparées et les affiche proprement dans les logs.
    En production, cette tâche serait remplacée par :
    - un insert en base (PostgresOperator / SQLAlchemyHook)
    - un upload S3 (S3Hook)
    - un appel webhook vers un dashboard
    """
    donnees = context["ti"].xcom_pull(
        task_ids="transformer_meteo_villes", key="meteo_preparee"
    )

    logging.info("=" * 60)
    logging.info("APERÇU DES DONNÉES MÉTÉO PRÉPARÉES")
    logging.info("=" * 60)

    for record in donnees:
        logging.info(f"\n🏙  Ville        : {record.get('ville')}")
        logging.info(f"   Horodatage   : {record.get('horodatage')}")
        logging.info(f"   Température  : {record.get('temperature_c')} °C")
        logging.info(f"   Humidité     : {record.get('humidite_pct')} %")
        logging.info(f"   Précip.      : {record.get('precipitation_mm')} mm")
        logging.info(f"   Vent         : {record.get('vent_kmh')} km/h")
        logging.info(f"   Météo        : {record.get('meteo_libelle')}")
        logging.info(f"   Source       : {record.get('source')}")
        logging.info(f"   Traité le    : {record.get('traite_le')}")
        logging.info("-" * 40)

    logging.info(f"\n✅ {len(donnees)} enregistrements prêts pour la tâche cible.")

    # Aperçu JSON compact également disponible
    print(json.dumps(donnees, ensure_ascii=False, indent=2))


# ─────────────────────────────────────────────────────────────
# Définition du DAG
# ─────────────────────────────────────────────────────────────
with DAG(
    dag_id="tp2_ingestion_meteo_open_meteo",
    description="Ingestion API météo Open-Meteo pour 5 villes françaises",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule=None,          # Déclenchement manuel (Airflow 3.x)
    catchup=False,
    tags=["tp", "meteo", "api", "etl"],
) as dag:

    # Tâche 1 : Extraction API
    extraire = PythonOperator(
        task_id="extraire_meteo_villes",
        python_callable=extraire_meteo_villes,
        doc_md="**Extract** : appels HTTP Open-Meteo pour 5 villes, données brutes en XCom.",
    )

    # Tâche 2 : Transformation
    transformer = PythonOperator(
        task_id="transformer_meteo_villes",
        python_callable=transformer_meteo_villes,
        doc_md="**Transform** : filtrage des champs, structuration, libellé météo.",
    )

    # Tâche 3 : Aperçu / validation
    apercu = PythonOperator(
        task_id="afficher_apercu_donnees",
        python_callable=afficher_apercu_donnees,
        doc_md="**Load (stub)** : log de l'aperçu des données préparées.",
    )

    # Dépendances explicites
    extraire >> transformer >> apercu