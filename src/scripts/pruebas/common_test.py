"""Utilidades compartidas por pruebas.py y carga.py (solo librería estándar + psycopg + pika)."""
import base64
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

SRC = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(SRC))

API = os.environ.get("API_URL", "http://localhost:8080")
ERP = os.environ.get("ERP_PUBLIC_URL", "http://localhost:9000")
RABBIT_API = os.environ.get("RABBIT_API", "http://localhost:15672")
AMQP_URL = os.environ.get("AMQP_URL", "amqp://app:app@localhost:5672/%2F")
# Se conecta DIRECTO a PostgreSQL (puerto 5432) como superusuario solo para verificar resultados.
PG_DSN = os.environ.get("PG_DSN", "host=localhost port=5432 dbname=pedidosdb user=postgres password=postgres")
SECRETS = {"pos": "pos-secret", "web": "web-secret", "app": "app-secret"}
_tokens: dict[str, str] = {}


def http(method, url, body=None, headers=None, timeout=10):
    data = json.dumps(body).encode() if body is not None else None
    h = {"Content-Type": "application/json", **(headers or {})}
    req = urllib.request.Request(url, data=data, method=method, headers=h)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            return r.status, (json.loads(raw) if raw else None), dict(r.headers)
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            return e.code, json.loads(raw), dict(e.headers)
        except ValueError:
            return e.code, raw.decode(errors="replace"), dict(e.headers)


def token(canal="web"):
    if canal not in _tokens:
        _, j, _ = http("POST", f"{API}/auth/token", {"client_id": canal, "client_secret": SECRETS[canal]})
        _tokens[canal] = j["access_token"]
    return _tokens[canal]


def auth(canal="web"):
    return {"Authorization": f"Bearer {token(canal)}"}


def pedido_body(sku="SKU-001", cantidad=1, precio=10.0, canal="WEB", id_pedido=None):
    b = {"canal": canal, "cliente": {"id_cliente": "C-TEST", "nombre": "Cliente de prueba"},
         "items": [{"sku": sku, "cantidad": cantidad, "precio_unitario": precio}]}
    if id_pedido:
        b["id_pedido"] = id_pedido
    return b


def enviar_pedido(**kw):
    canal = kw.get("canal", "WEB")
    return http("POST", f"{API}/pedidos", pedido_body(**kw), auth(canal.lower()))


def estado(id_pedido, canal="web"):
    s, j, _ = http("GET", f"{API}/pedidos/{id_pedido}", headers=auth(canal))
    return j.get("estado") if s == 200 else f"HTTP{s}"


def esperar_estado(id_pedido, objetivo, timeout=15):
    t0, vistos = time.time(), []
    while time.time() - t0 < timeout:
        e = estado(id_pedido)
        if not vistos or vistos[-1] != e:
            vistos.append(e)
        if e == objetivo:
            return True, vistos, time.time() - t0
        time.sleep(0.05)
    return False, vistos, time.time() - t0


def cola(nombre):
    """(listos, sin_confirmar) de una cola, vía API de administración de RabbitMQ."""
    cred = base64.b64encode(b"app:app").decode()
    s, j, _ = http("GET", f"{RABBIT_API}/api/queues/%2F/{nombre}", headers={"Authorization": f"Basic {cred}"})
    return (j.get("messages_ready", 0), j.get("messages_unacknowledged", 0)) if s == 200 else (None, None)


def db():
    import psycopg
    return psycopg.connect(PG_DSN, autocommit=True)


def percentil(datos, p):
    d = sorted(datos)
    return d[min(len(d) - 1, int(len(d) * p))] if d else None
