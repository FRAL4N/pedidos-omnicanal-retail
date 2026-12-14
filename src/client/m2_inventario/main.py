"""M2 · Inventario. Consume q.inventario (pedido.creado), descuenta stock de forma atómica
y publica pedido.confirmado o pedido.sin_stock.

Idempotencia: la fila inventario.reserva (PK id_pedido) actúa como "reclamo" del pedido.
Si el mismo id_pedido llega dos veces no se descuenta dos veces. El flag `publicado`
evita perder el evento si el módulo cae entre el COMMIT y la publicación (y evita
republicarlo si ya salió)."""
from datetime import timezone

from common import schema
from common.db import make_pool
from common.log import get_logger
from common.mq import Publisher, run_consumer

log = get_logger("m2-inventario")


class _SinStock(Exception):
    pass


def main():
    pool = make_pool()
    pub = Publisher("m2")

    def reservar(msg: dict):
        """Una transacción: reclama el pedido y descuenta el stock. Devuelve (estado, reservado_en, publicado)."""
        with pool.connection() as conn:                     # COMMIT al salir sin error
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO inventario.reserva (id_pedido, estado) VALUES (%s, 'RESERVADO') "
                "ON CONFLICT (id_pedido) DO NOTHING RETURNING reservado_en",
                (msg["id_pedido"],),
            )
            nuevo = cur.fetchone()
            if nuevo is None:                               # duplicado: devolver lo ya decidido
                cur.execute("SELECT estado, reservado_en, publicado FROM inventario.reserva WHERE id_pedido=%s",
                            (msg["id_pedido"],))
                return cur.fetchone()
            estado = "RESERVADO"
            try:
                with conn.transaction():                    # savepoint: si falta stock se deshace todo el descuento
                    for it in sorted(msg["items"], key=lambda i: i["sku"]):   # orden fijo: evita interbloqueos
                        cur.execute(
                            "UPDATE inventario.producto SET stock_disponible = stock_disponible - %s "
                            "WHERE sku = %s AND stock_disponible >= %s",
                            (it["cantidad"], it["sku"], it["cantidad"]),
                        )
                        if cur.rowcount != 1:
                            raise _SinStock(it["sku"])
            except _SinStock as exc:
                estado = "SIN_STOCK"
                log.info("evento=sin_stock id_pedido=%s sku=%s", msg["id_pedido"], exc)
                cur.execute("UPDATE inventario.reserva SET estado='SIN_STOCK' WHERE id_pedido=%s", (msg["id_pedido"],))
            return estado, nuevo[0], False

    def handler(msg: dict, rk: str):
        estado, reservado_en, publicado = reservar(msg)
        if publicado:
            log.info("evento=duplicado_ignorado id_pedido=%s estado=%s", msg["id_pedido"], estado)
            return
        evento = dict(msg, reservado_en=reservado_en.astimezone(timezone.utc).isoformat())
        if estado == "RESERVADO":
            evento["estado"] = "CONFIRMADO"
            clave = "pedido.confirmado"
        else:
            evento["estado"] = "SIN_STOCK"
            clave = "pedido.sin_stock"
        pub.publish(clave, evento, message_id=msg["id_pedido"], headers={"x-origen": "m2"})
        with pool.connection() as conn:
            conn.execute("UPDATE inventario.reserva SET publicado=TRUE WHERE id_pedido=%s", (msg["id_pedido"],))
        log.info("evento=reserva id_pedido=%s estado=%s publica=%s", msg["id_pedido"], estado, clave)

    run_consumer("m2-inventario", "q.inventario", handler,
                 validator=lambda m, rk: schema.validar_o_rechazar(m, "pedido.creado.v1.json"))


if __name__ == "__main__":
    main()
