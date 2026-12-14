"""Cliente RabbitMQ: publicación con confirmaciones y consumidor con ACK manual,
reintentos con espera creciente, circuit breaker y paso a la DLQ.

Garantía resultante: entrega *at-least-once*. Los duplicados que pueda producir
(reentrega tras una caída) los absorben los consumidores idempotentes."""
import json
import queue
import threading
import time

import pika
from pika.exceptions import AMQPError

from . import config, topology
from .errors import PoisonMessage, PublishError, ServiceUnavailable
from .log import get_logger

log = get_logger("mq")


def connect(heartbeat: int = 60) -> pika.BlockingConnection:
    """Abre una conexión; reintenta hasta que el broker esté disponible."""
    params = pika.URLParameters(config.AMQP_URL)
    params.heartbeat = heartbeat
    params.blocked_connection_timeout = 30
    while True:
        try:
            return pika.BlockingConnection(params)
        except AMQPError as exc:
            log.warning("evento=broker_no_disponible error=%s reintento_en=3s", exc)
            time.sleep(3)


# --------------------------------------------------------------------------- productor
class Publisher:
    """Canal con *publisher confirms*: publish() solo retorna cuando el broker confirmó
    que el mensaje persistente quedó guardado. Reconecta si la conexión se perdió."""

    def __init__(self, name: str = "publisher"):
        self.name = name
        self._lock = threading.Lock()
        self._conn = None
        self._ch = None

    def _ensure(self):
        if self._conn is None or self._conn.is_closed or self._ch is None or self._ch.is_closed:
            self._conn = connect(heartbeat=0)
            self._ch = self._conn.channel()
            topology.declare(self._ch)
            self._ch.confirm_delivery()

    def _reset(self):
        try:
            if self._conn and self._conn.is_open:
                self._conn.close()
        except Exception:
            pass
        self._conn = self._ch = None

    def publish(self, routing_key: str, body: bytes | dict, message_id: str,
                headers: dict | None = None, exchange: str = topology.EXCHANGE) -> None:
        if isinstance(body, dict):
            body = json.dumps(body, ensure_ascii=False).encode("utf-8")
        props = pika.BasicProperties(
            delivery_mode=2,                      # persistente: se escribe en disco
            content_type="application/json",
            message_id=message_id,                # message_id = id_pedido
            timestamp=int(time.time()),
            headers=headers or {},
        )
        with self._lock:
            for attempt in (1, 2):
                try:
                    self._ensure()
                    self._ch.basic_publish(exchange, routing_key, body, props, mandatory=False)
                    return
                except (AMQPError, OSError) as exc:
                    self._reset()
                    if attempt == 2:
                        raise PublishError(f"el broker no confirmó la publicación: {exc!r}") from exc

    def queue_depths(self) -> dict[str, int]:
        """Mensajes en cada cola (observabilidad). Usa declaración pasiva."""
        out = {}
        with self._lock:
            self._ensure()
            for q in [*topology.QUEUES, topology.DLQ]:
                out[q] = self._ch.queue_declare(q, passive=True).method.message_count
        return out


class PublisherPool:
    """Varios Publisher para no serializar a los clientes HTTP concurrentes de M1."""

    def __init__(self, size: int = 4):
        self._q: queue.Queue[Publisher] = queue.Queue()
        for i in range(size):
            self._q.put(Publisher(f"pub-{i}"))

    def publish(self, *args, **kwargs):
        p = self._q.get()
        try:
            p.publish(*args, **kwargs)
        finally:
            self._q.put(p)

    def queue_depths(self):
        p = self._q.get()
        try:
            return p.queue_depths()
        finally:
            self._q.put(p)


# --------------------------------------------------------------------------- consumidor
def run_consumer(name: str, queue_name: str, handler, validator=None,
                 prefetch: int = config.PREFETCH) -> None:
    """Bucle de consumo.  handler(msg, routing_key) debe ser idempotente.

    Qué ocurre con cada mensaje:
      * OK                       -> basic.ack
      * JSON roto / esquema malo -> basic.nack(requeue=false) -> DLX -> q.dlq   (sin reintentos)
      * ServiceUnavailable       -> espera con backoff y basic.nack(requeue=true) (el mensaje espera en la cola)
      * otro error               -> hasta MAX_RETRIES reintentos (1 s, 5 s, 15 s, cabecera x-retry-count);
                                    agotados -> DLQ
    """
    clog = get_logger(name)
    pub = Publisher(f"{name}-retry")
    state = {"unavailable_streak": 0}

    def to_dlq(ch, method, motivo: str, id_pedido: str):
        clog.error("evento=a_dlq id_pedido=%s cola=%s motivo=%s", id_pedido, queue_name, motivo)
        ch.basic_nack(method.delivery_tag, requeue=False)

    def on_message(ch, method, props, body):
        headers = props.headers or {}
        retry = int(headers.get("x-retry-count", 0))
        # tras un reintento el mensaje vuelve por el exchange por defecto: la clave original viaja en una cabecera
        rk = headers.get("x-rk-original") or method.routing_key
        id_pedido = props.message_id or "?"
        t0 = time.perf_counter()
        try:
            try:
                msg = json.loads(body)
            except (ValueError, UnicodeDecodeError) as exc:
                raise PoisonMessage(f"JSON ilegible: {exc}") from exc
            if not isinstance(msg, dict):
                raise PoisonMessage("el mensaje no es un objeto JSON")
            id_pedido = msg.get("id_pedido", id_pedido)
            if validator:
                validator(msg, rk)
            handler(msg, rk)
        except PoisonMessage as exc:
            return to_dlq(ch, method, str(exc), id_pedido)
        except ServiceUnavailable as exc:
            state["unavailable_streak"] += 1
            delays = config.RETRY_DELAYS
            wait = delays[min(state["unavailable_streak"] - 1, len(delays) - 1)]
            clog.warning("evento=dependencia_caida id_pedido=%s cola=%s error=%s espera=%ss (el mensaje sigue en la cola)",
                         id_pedido, queue_name, exc, wait)
            time.sleep(wait)
            return ch.basic_nack(method.delivery_tag, requeue=True)
        except Exception as exc:  # fallo transitorio inesperado
            if retry >= config.MAX_RETRIES:
                return to_dlq(ch, method, f"reintentos agotados ({retry}): {exc!r}", id_pedido)
            wait = config.RETRY_DELAYS[min(retry, len(config.RETRY_DELAYS) - 1)]
            clog.warning("evento=reintento id_pedido=%s cola=%s intento=%s/%s espera=%ss error=%r",
                         id_pedido, queue_name, retry + 1, config.MAX_RETRIES, wait, exc)
            time.sleep(wait)
            try:
                hdrs = dict(headers)
                hdrs["x-retry-count"] = retry + 1
                hdrs["x-rk-original"] = rk
                # exchange por defecto: la routing key es el nombre de la cola
                pub.publish(queue_name, body, message_id=id_pedido, headers=hdrs, exchange="")
                return ch.basic_ack(method.delivery_tag)
            except PublishError:
                return ch.basic_nack(method.delivery_tag, requeue=True)
        state["unavailable_streak"] = 0
        ch.basic_ack(method.delivery_tag)          # ACK manual: solo tras confirmar la transacción
        clog.info("evento=procesado id_pedido=%s cola=%s rk=%s ms=%.1f",
                  id_pedido, queue_name, rk, (time.perf_counter() - t0) * 1000)

    while True:
        try:
            conn = connect(heartbeat=60)
            ch = conn.channel()
            topology.declare(ch)
            ch.basic_qos(prefetch_count=prefetch)
            ch.basic_consume(queue_name, on_message, auto_ack=False)
            clog.info("evento=consumidor_listo cola=%s prefetch=%s", queue_name, prefetch)
            ch.start_consuming()
        except (AMQPError, OSError) as exc:
            clog.warning("evento=conexion_perdida error=%r reintento_en=3s", exc)
            time.sleep(3)
