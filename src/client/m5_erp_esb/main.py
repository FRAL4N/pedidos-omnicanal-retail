"""M5 · Integración ERP (ESB). Consume q.erp (pedido.confirmado y factura.emitida),
traduce JSON -> XML (validado contra XSD) y lo entrega al ERP legacy por HTTP.

Clasificación de fallos (es lo que da tolerancia a la caída del ERP):
  * ERP inalcanzable / timeout / 502-503-504 -> ServiceUnavailable: el mensaje NO se pierde ni
    consume reintentos; vuelve a q.erp y M5 espera con backoff (circuit breaker). Los canales de
    venta siguen funcionando porque nunca dependen del ERP.
  * ERP responde 5xx distinto             -> fallo transitorio: 3 reintentos (1, 5, 15 s) y DLQ.
  * ERP responde 4xx / XML inválido       -> mensaje veneno: directo a q.dlq."""
import urllib.error
import urllib.request

from lxml import etree

from common import config, schema, xmlerp
from common.db import make_pool
from common.errors import PoisonMessage, ServiceUnavailable
from common.log import get_logger
from common.mq import run_consumer

log = get_logger("m5-erp-esb")

RUTAS = {
    "pedido.confirmado": ("PEDIDO", "/erp/pedidos", xmlerp.pedido_a_xml, "pedido.confirmado.v1.json"),
    "factura.emitida": ("FACTURA", "/erp/facturas", xmlerp.factura_a_xml, "factura.emitida.v1.json"),
}


def enviar_al_erp(path: str, xml: bytes) -> int:
    req = urllib.request.Request(config.ERP_URL + path, data=xml, method="POST",
                                 headers={"Content-Type": "application/xml; charset=utf-8"})
    try:
        with urllib.request.urlopen(req, timeout=config.ERP_TIMEOUT) as resp:
            return resp.status
    except urllib.error.HTTPError as exc:
        if exc.code in (502, 503, 504):
            raise ServiceUnavailable(f"ERP respondió {exc.code}") from exc
        if 400 <= exc.code < 500:
            raise PoisonMessage(f"ERP rechazó el XML con {exc.code}") from exc
        raise RuntimeError(f"ERP respondió {exc.code}") from exc      # otro 5xx: reintentable
    except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as exc:
        raise ServiceUnavailable(f"ERP inalcanzable: {exc}") from exc


def main():
    pool = make_pool()

    def validator(msg: dict, rk: str):
        if rk not in RUTAS:
            raise PoisonMessage(f"routing key inesperada en q.erp: {rk}")
        schema.validar_o_rechazar(msg, RUTAS[rk][3])

    def anotar(id_pedido: str, tipo: str, entregado: bool, error: str | None = None):
        with pool.connection() as conn:
            conn.execute(
                "INSERT INTO integracion.entrega_erp (id_pedido, tipo_mensaje, intentos, estado, ultimo_error) "
                "VALUES (%s, %s, 1, %s, %s) "
                "ON CONFLICT (id_pedido, tipo_mensaje) DO UPDATE SET intentos = integracion.entrega_erp.intentos + 1, "
                "estado = EXCLUDED.estado, ultimo_error = EXCLUDED.ultimo_error, actualizado_en = now()",
                (id_pedido, tipo, "ENTREGADO" if entregado else "PENDIENTE", error),
            )

    def handler(msg: dict, rk: str):
        tipo, path, traducir, _ = RUTAS[rk]
        with pool.connection() as conn:
            fila = conn.execute("SELECT estado FROM integracion.entrega_erp WHERE id_pedido=%s AND tipo_mensaje=%s",
                                (msg["id_pedido"], tipo)).fetchone()
        if fila and fila[0] == "ENTREGADO":
            log.info("evento=duplicado_ignorado id_pedido=%s tipo=%s", msg["id_pedido"], tipo)
            return
        try:
            xml = traducir(msg)                                    # JSON -> XML + validación XSD
        except etree.DocumentInvalid as exc:
            raise PoisonMessage(f"XML no cumple el XSD: {exc}") from exc
        try:
            status = enviar_al_erp(path, xml)
        except (ServiceUnavailable, PoisonMessage, RuntimeError) as exc:
            anotar(msg["id_pedido"], tipo, False, str(exc))
            raise
        anotar(msg["id_pedido"], tipo, True)
        log.info("evento=entregado_erp id_pedido=%s tipo=%s http=%s", msg["id_pedido"], tipo, status)

    run_consumer("m5-erp-esb", "q.erp", handler, validator=validator)


if __name__ == "__main__":
    main()
