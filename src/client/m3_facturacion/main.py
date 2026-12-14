"""M3 · Facturación. Consume q.facturacion (pedido.confirmado), emite un único comprobante
por pedido y publica factura.emitida solo la primera vez.

Como RabbitMQ entrega *al menos una vez*, el mismo pedido puede llegar repetido:
UNIQUE(id_pedido) + INSERT ... ON CONFLICT DO NOTHING garantizan un solo comprobante."""
from datetime import timezone

from common import schema
from common.db import make_pool
from common.log import get_logger
from common.mq import Publisher, run_consumer

log = get_logger("m3-facturacion")


def main():
    pool = make_pool()
    pub = Publisher("m3")

    def emitir(msg: dict):
        with pool.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT id_factura, numero, emitida_en, publicada FROM facturacion.factura WHERE id_pedido=%s",
                        (msg["id_pedido"],))
            fila = cur.fetchone()
            if fila is None:
                cur.execute(
                    "INSERT INTO facturacion.factura (id_pedido, total) VALUES (%s, %s) "
                    "ON CONFLICT (id_pedido) DO NOTHING RETURNING id_factura, numero, emitida_en, publicada",
                    (msg["id_pedido"], msg["total"]),
                )
                fila = cur.fetchone()
                if fila is None:                            # otra instancia ganó la carrera
                    cur.execute("SELECT id_factura, numero, emitida_en, publicada FROM facturacion.factura WHERE id_pedido=%s",
                                (msg["id_pedido"],))
                    fila = cur.fetchone()
            return fila

    def handler(msg: dict, rk: str):
        _id, numero, emitida_en, publicada = emitir(msg)
        if publicada:
            log.info("evento=duplicado_ignorado id_pedido=%s factura=%s", msg["id_pedido"], numero)
            return
        evento = {
            "id_pedido": msg["id_pedido"], "version": "1.0", "numero": numero,
            "total": msg["total"], "moneda": msg["moneda"],
            "emitida_en": emitida_en.astimezone(timezone.utc).isoformat(), "cliente": msg["cliente"],
        }
        pub.publish("factura.emitida", evento, message_id=msg["id_pedido"], headers={"x-origen": "m3"})
        with pool.connection() as conn:
            conn.execute("UPDATE facturacion.factura SET publicada=TRUE WHERE id_pedido=%s", (msg["id_pedido"],))
        log.info("evento=factura_emitida id_pedido=%s numero=%s", msg["id_pedido"], numero)

    run_consumer("m3-facturacion", "q.facturacion", handler,
                 validator=lambda m, rk: schema.validar_o_rechazar(m, "pedido.confirmado.v1.json"))


if __name__ == "__main__":
    main()
