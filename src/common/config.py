"""Configuración común (se lee de variables de entorno)."""
import os


def env(name: str, default: str | None = None) -> str | None:
    return os.environ.get(name, default)


AMQP_URL = env("AMQP_URL", "amqp://app:app@localhost:5672/%2F")

DB_HOST = env("DB_HOST", "localhost")
DB_PORT = int(env("DB_PORT", "6432"))          # siempre PgBouncer, nunca postgres:5432
DB_NAME = env("DB_NAME", "pedidosdb")
DB_USER = env("DB_USER", "m1")
DB_PASSWORD = env("DB_PASSWORD", "m1pass")
DB_POOL_MAX = int(env("DB_POOL_MAX", "5"))      # máx. 5 conexiones por módulo (Tabla 11)

PREFETCH = int(env("PREFETCH", "10"))
MAX_RETRIES = int(env("MAX_RETRIES", "3"))
RETRY_DELAYS = tuple(int(x) for x in env("RETRY_DELAYS", "1,5,15").split(","))

ERP_URL = env("ERP_URL", "http://erp-mock:9000")
ERP_TIMEOUT = float(env("ERP_TIMEOUT", "3"))
