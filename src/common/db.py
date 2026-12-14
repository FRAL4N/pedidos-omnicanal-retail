"""Acceso a PostgreSQL a través de PgBouncer (Database Middleware).

Con pool_mode=transaction no pueden usarse sentencias preparadas del lado servidor,
por eso prepare_threshold=None. Cada módulo mantiene como máximo DB_POOL_MAX conexiones
hacia PgBouncer y usa su propio usuario de base de datos."""
import time

from psycopg_pool import ConnectionPool

from . import config
from .log import get_logger

log = get_logger("db")


def make_pool(max_size: int | None = None) -> ConnectionPool:
    conninfo = (
        f"host={config.DB_HOST} port={config.DB_PORT} dbname={config.DB_NAME} "
        f"user={config.DB_USER} password={config.DB_PASSWORD} connect_timeout=5"
    )
    pool = ConnectionPool(
        conninfo,
        min_size=1,
        max_size=max_size or config.DB_POOL_MAX,
        kwargs={"prepare_threshold": None},
        open=False,
        timeout=10,
    )
    while True:
        try:
            pool.open(wait=True, timeout=10)
            log.info("evento=db_conectada host=%s:%s usuario=%s", config.DB_HOST, config.DB_PORT, config.DB_USER)
            return pool
        except Exception as exc:  # BD aún no disponible
            log.warning("evento=db_no_disponible error=%s reintento_en=3s", exc)
            time.sleep(3)
            pool = ConnectionPool(conninfo, min_size=1, max_size=max_size or config.DB_POOL_MAX,
                                  kwargs={"prepare_threshold": None}, open=False, timeout=10)
