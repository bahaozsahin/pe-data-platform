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


def DB_CONNECTION_MUTATOR(uri, params, username, security_manager, source):
    """Add the warehouse password at connect time, so Superset never stores or exports it."""
    if (uri.username, uri.host) == ("bi_reader", "postgres"):
        uri = uri.set(password=os.environ["BI_READER_PASSWORD"])
    return uri, params
