"""Configuration Superset de TelecomBDA (chargée automatiquement : /app/pythonpath/superset_config.py)."""
import os

# Clé obligatoire (Superset refuse de démarrer avec la clé par défaut). À changer hors projet école.
SECRET_KEY = os.getenv("SUPERSET_SECRET_KEY", "telecombda-superset-2026-cle-longue-et-unique-pour-le-projet")

# Métadonnées Superset (dashboards, graphiques, utilisateurs) : SQLite dans le volume superset_home.
SQLALCHEMY_DATABASE_URI = "sqlite:////app/superset_home/superset.db"

# Interface en français par défaut.
BABEL_DEFAULT_LOCALE = "fr"
LANGUAGES = {"fr": {"flag": "fr", "name": "Français"}, "en": {"flag": "us", "name": "English"}}

# Requêtes Spark SQL : on laisse le temps aux agrégations sur les CDR.
SQLLAB_TIMEOUT = 300
SUPERSET_WEBSERVER_TIMEOUT = 300

# Cache simple en mémoire : un dashboard rechargé ne relance pas toutes les requêtes.
DATA_CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 600}

FEATURE_FLAGS = {"DASHBOARD_NATIVE_FILTERS": True, "DASHBOARD_CROSS_FILTERS": True}
TALISMAN_ENABLED = False   # usage local uniquement