"""Clasificación de errores: de ella depende qué hace el consumidor con el mensaje."""


class PoisonMessage(Exception):
    """Mensaje que nunca podrá procesarse (JSON roto, esquema inválido, rechazo definitivo).
    Se rechaza sin reintentos: basic.nack(requeue=false) -> pedidos.dlx -> q.dlq."""


class ServiceUnavailable(Exception):
    """Dependencia externa caída (p. ej. el ERP). No consume reintentos: el mensaje
    vuelve a la cola y el consumidor espera con backoff (circuit breaker)."""


class PublishError(Exception):
    """El broker no confirmó la publicación."""
