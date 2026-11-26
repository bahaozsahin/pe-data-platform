import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://superset:{os.environ['SUPERSET_DB_PASSWORD']}@postgres:5432/superset"
)
# Single local user: no Redis/Celery. Cached results live on local disk.
CACHE_CONFIG = {
    "CACHE_TYPE": "FileSystemCache",
    "CACHE_DIR": "/tmp/superset_cache",
    "CACHE_DEFAULT_TIMEOUT": 3600,
}
DATA_CACHE_CONFIG = CACHE_CONFIG
