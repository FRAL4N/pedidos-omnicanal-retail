"""Topología de RabbitMQ (Tabla 8). Es idempotente: todos los módulos la declaran al
arrancar, así el orden de arranque no importa y los argumentos son idénticos."""

EXCHANGE = "pedidos"          # topic, durable
DLX = "pedidos.dlx"           # fanout, durable (dead letter exchange)
DLQ = "q.dlq"

# cola -> routing keys con las que se enlaza al exchange "pedidos"
QUEUES = {
    "q.inventario": ["pedido.creado"],
    "q.facturacion": ["pedido.confirmado"],
    "q.envios": ["pedido.confirmado"],
    "q.erp": ["pedido.confirmado", "factura.emitida"],
}


def declare(ch) -> None:
    ch.exchange_declare(EXCHANGE, exchange_type="topic", durable=True)
    ch.exchange_declare(DLX, exchange_type="fanout", durable=True)
    ch.queue_declare(DLQ, durable=True)
    ch.queue_bind(DLQ, DLX)
    for queue, keys in QUEUES.items():
        ch.queue_declare(queue, durable=True, arguments={"x-dead-letter-exchange": DLX})
        for key in keys:
            ch.queue_bind(queue, EXCHANGE, routing_key=key)
