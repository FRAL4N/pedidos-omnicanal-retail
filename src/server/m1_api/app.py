"""M1 · API de Pedidos (punto de entrada único para app, web y POS).

POST /auth/token     -> JWT (OAuth2 client-credentials simplificado)
POST /pedidos        -> valida, guarda en PostgreSQL, publica pedido.creado (con confirmación del broker)
                        y responde 202 Accepted sin esperar a Inventario, Facturación, Envíos ni al ERP
GET  /pedidos/{id}   -> estado (RECIBIDO / RESERVADO / SIN_STOCK / FACTURADO / ENVIADO), RF-08
GET  /health, /metricas
"""
import threading
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import jwt
from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse, JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from jsonschema import ValidationError

from common import config, schema
from common.db import make_pool
from common.errors import PublishError
from common.log import get_logger
from common.mq import PublisherPool

log = get_logger("m1-api")

JWT_SECRET = config.env("JWT_SECRET", "cambia-este-secreto-en-produccion")
JWT_ALG = "HS256"
# canal -> secreto (demostración; en producción: proveedor OAuth2 / gestor de secretos)
CLIENTES = {"pos": "pos-secret", "web": "web-secret", "app": "app-secret"}

state: dict = {}
latencias_ms: deque = deque(maxlen=2000)
lat_lock = threading.Lock()
bearer = HTTPBearer(auto_error=False)


@asynccontextmanager
async def lifespan(app: FastAPI):
    state["pool"] = make_pool()
    state["pub"] = PublisherPool(size=4)
    state["pub"].queue_depths()            # declara la topología y comprueba el broker
    log.info("evento=m1_listo")
    yield


app = FastAPI(title="M1 · API de Pedidos", version="1.0", lifespan=lifespan)


# --------------------------------------------------------------------------- seguridad
def autenticar(cred: HTTPAuthorizationCredentials | None = Depends(bearer)) -> str:
    if cred is None:
        raise HTTPException(401, "Falta el token Bearer", headers={"WWW-Authenticate": "Bearer"})
    try:
        return jwt.decode(cred.credentials, JWT_SECRET, algorithms=[JWT_ALG])["sub"]
    except jwt.PyJWTError as exc:
        raise HTTPException(401, f"Token inválido: {exc}", headers={"WWW-Authenticate": "Bearer"})


@app.post("/auth/token")
def token(body: dict):
    cid, secret = body.get("client_id"), body.get("client_secret")
    if CLIENTES.get(cid) is None or CLIENTES[cid] != secret:
        raise HTTPException(401, "Credenciales inválidas")
    exp = datetime.now(timezone.utc) + timedelta(hours=1)
    return {"access_token": jwt.encode({"sub": cid, "exp": exp}, JWT_SECRET, algorithm=JWT_ALG),
            "token_type": "Bearer", "expires_in": 3600}


# --------------------------------------------------------------------------- pedidos
@app.post("/pedidos", status_code=202)
def crear_pedido(body: dict, response: Response, canal_token: str = Depends(autenticar)):
    t0 = time.perf_counter()
    items = body.get("items")
    if isinstance(items, list) and all(isinstance(i, dict) and isinstance(i.get("cantidad"), int)
                                       and isinstance(i.get("precio_unitario"), (int, float)) for i in items):
        total = float(sum(Decimal(str(i["precio_unitario"])) * i["cantidad"] for i in items))
    else:
        total = body.get("total", 0)
    evento = {
        "id_pedido": body.get("id_pedido") or str(uuid.uuid4()),
        "version": "1.0",
        "canal": body.get("canal", canal_token).upper(),
        "cliente": body.get("cliente"),
        "items": items,
        "total": round(total, 2) if isinstance(total, (int, float)) else total,
        "moneda": body.get("moneda", "PEN"),
        "creado_en": datetime.now(timezone.utc).isoformat(),
    }
    try:                                         # contrato JSON Schema (v1.0)
        schema.validar(evento, "pedido.creado.v1.json")
    except ValidationError as exc:
        ruta = "/".join(str(p) for p in exc.absolute_path) or "(raíz)"
        raise HTTPException(422, f"Pedido inválido en '{ruta}': {exc.message}")

    idp = evento["id_pedido"]
    with state["pool"].connection() as conn:     # 1) persistir (idempotente por id_pedido)
        cur = conn.cursor()
        cur.execute(
            "INSERT INTO pedidos.pedido (id_pedido, canal, id_cliente, nombre_cliente, total, moneda, creado_en) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (id_pedido) DO NOTHING",
            (idp, evento["canal"], evento["cliente"]["id_cliente"], evento["cliente"]["nombre"],
             evento["total"], evento["moneda"], evento["creado_en"]),
        )
        if cur.rowcount == 1:
            cur.executemany(
                "INSERT INTO pedidos.pedido_item (id_pedido, sku, cantidad, precio_unitario) VALUES (%s,%s,%s,%s)",
                [(idp, i["sku"], i["cantidad"], i["precio_unitario"]) for i in evento["items"]],
            )
    try:                                         # 2) publicar y esperar la confirmación del broker
        state["pub"].publish("pedido.creado", evento, message_id=idp, headers={"x-origen": "m1", "canal": evento["canal"]})
    except PublishError as exc:
        log.error("evento=publicacion_fallida id_pedido=%s error=%s", idp, exc)
        raise HTTPException(503, "Broker no disponible: reintente con el mismo id_pedido", headers={"Retry-After": "5"})

    ms = (time.perf_counter() - t0) * 1000
    with lat_lock:
        latencias_ms.append(ms)
    response.headers["X-Process-Time-ms"] = f"{ms:.1f}"
    log.info("evento=pedido_aceptado id_pedido=%s canal=%s total=%s ms=%.1f", idp, evento["canal"], evento["total"], ms)
    return {"id_pedido": idp, "estado": "RECIBIDO"}


ESTADO_SQL = """
SELECT p.id_pedido,
       CASE WHEN e.id_envio   IS NOT NULL THEN 'ENVIADO'
            WHEN f.id_factura IS NOT NULL THEN 'FACTURADO'
            WHEN r.estado = 'RESERVADO'   THEN 'RESERVADO'
            WHEN r.estado = 'SIN_STOCK'   THEN 'SIN_STOCK'
            ELSE 'RECIBIDO' END AS estado,
       f.numero
FROM pedidos.pedido p
LEFT JOIN inventario.reserva     r ON r.id_pedido = p.id_pedido
LEFT JOIN facturacion.factura    f ON f.id_pedido = p.id_pedido
LEFT JOIN envios.orden_despacho  e ON e.id_pedido = p.id_pedido
WHERE p.id_pedido = %s
"""


@app.get("/pedidos/{id_pedido}")
def estado_pedido(id_pedido: uuid.UUID, _: str = Depends(autenticar)):
    with state["pool"].connection() as conn:     # lectura directa en PostgreSQL, sin tocar RabbitMQ
        fila = conn.execute(ESTADO_SQL, (str(id_pedido),)).fetchone()
    if fila is None:
        raise HTTPException(404, "Pedido no encontrado")
    out = {"id_pedido": str(fila[0]), "estado": fila[1]}
    if fila[2]:
        out["factura"] = fila[2]
    return out


# --------------------------------------------------------------------------- observabilidad
@app.get("/health")
def health():
    return {"estado": "ok"}


@app.get("/metricas")
def metricas():
    with lat_lock:
        datos = sorted(latencias_ms)
    pct = lambda p: round(datos[min(len(datos) - 1, int(len(datos) * p))], 2) if datos else None
    try:
        colas = state["pub"].queue_depths()
    except Exception as exc:
        colas = {"error": str(exc)}
    return {"pedidos_medidos": len(datos), "latencia_ms": {"p50": pct(0.50), "p95": pct(0.95), "p99": pct(0.99)},
            "mensajes_en_cola": colas}


STATIC = Path(__file__).parent / "static"


@app.get("/", include_in_schema=False)
def index():
    return FileResponse(STATIC / "index.html")
