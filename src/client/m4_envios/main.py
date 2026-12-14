"""M4 · Envíos. Consume el mismo evento pedido.confirmado que Facturación, pero desde su
propia cola (q.envios): ambos avanzan en paralelo sin esperarse. Confirma el mensaje
solo cuando la orden de despacho ya está guardada."""
from datetime import timezone

from common import schema
from common.db import make_pool
from common.log import get_logger
from common.mq import Publisher, run_consumer

log = get_logger("m4-envios")


def main():
    pool = make_pool()
    pub = Publisher("m4")

    def registrar(msg: dict):
        with pool.connection() as conn:
            cur = conn.cursor()
            cur.execute("INSERT INTO envios.orden_despacho (id_pedido) VALUES (%s) "
                        "ON CONFLICT (id_pedido) DO NOTHING RETURNING id_envio, estado, creado_en, publicado",
                        (msg["id_pedido"],))
            fila = cur.fetchone()
            if fila is None:
                cur.execute("SELECT id_envio, estado, creado_en, publicado FROM envios.orden_despacho WHERE id_pedido=%s",
                            (msg["id_pedido"],))
                fila = cur.fetchone()
            return fila

    def handler(msg: dict, rk: str):
        id_envio, estado, creado_en, publicado = registrar(msg)
        if publicado:
            log.info("evento=duplicado_ignorado id_pedido=%s envio=%s", msg["id_pedido"], id_envio)
            return
        evento = {"id_pedido": msg["id_pedido"], "version": "1.0", "id_envio": id_envio,
                  "estado": estado, "creado_en": creado_en.astimezone(timezone.utc).isoformat()}
        pub.publish("envio.registrado", evento, message_id=msg["id_pedido"], headers={"x-origen": "m4"})
        with pool.connection() as conn:
            conn.execute("UPDATE envios.orden_despacho SET publicado=TRUE WHERE id_pedido=%s", (msg["id_pedido"],))
        log.info("evento=envio_registrado id_pedido=%s id_envio=%s", msg["id_pedido"], id_envio)

    run_consumer("m4-envios", "q.envios", handler,
                 validator=lambda m, rk: schema.validar_o_rechazar(m, "pedido.confirmado.v1.json"))


if __name__ == "__main__":
    main()
