# Integración de pedidos omnicanal · RabbitMQ + PostgreSQL + PgBouncer

Prototipo del Proyecto Integrador de Sistemas Distribuidos (Caso 3 · E-commerce).
Tres canales de venta (POS, Web, App) envían pedidos a **M1**; el resto del flujo es asíncrono
mediante un bróker de mensajes y termina en un **ERP legacy** que solo entiende XML.

```
Canales ─HTTP/JWT─▶ M1 API ──pedido.creado──▶ [q.inventario] ─▶ M2 Inventario
                      │                                            │ pedido.confirmado
                      │                       ┌────────────────────┼───────────────────┐
                      ▼                       ▼                    ▼                   ▼
                 PostgreSQL            [q.facturacion]         [q.envios]           [q.erp] ─▶ M5 ESB ─XML─▶ ERP
              (vía PgBouncer)           M3 Facturación          M4 Envíos              ▲
                                              └──── factura.emitida ───────────────────┘
                 Fallos: nack(requeue=false) ─▶ pedidos.dlx ─▶ q.dlq
```

## Requisitos
Docker Desktop (o Docker Engine + Compose v2). Para las pruebas: Python 3.10+.

## Ejecutar
```bash
docker compose up --build
```
| Qué | Dónde |
|---|---|
| Página de prueba de los 3 canales | http://localhost:8080 |
| API (Swagger) | http://localhost:8080/docs |
| RabbitMQ (usuario/clave `app`/`app`) | http://localhost:15672 |
| ERP simulado | http://localhost:9000/erp/recibidos |

Usuarios de la API (`POST /auth/token`): `pos/pos-secret`, `web/web-secret`, `app/app-secret`.

## Probar (Capítulo IV)
```bash
pip install -r src/scripts/pruebas/requirements-test.txt
cd src/scripts/pruebas
python pruebas.py            # P-01 … P-09 → ../../../resultados_pruebas.json
python carga.py --pedidos 500 --hilos 20
```
`pruebas.py` ejecuta `docker compose stop/start erp-mock` desde la raíz del repositorio (prueba P-05).
Si no usas Docker, define `ERP_STOP_CMD` y `ERP_START_CMD`.

Demostración manual de la caída del ERP:
```bash
docker compose stop erp-mock     # enviar pedidos desde la web: siguen aceptándose y llegan a ENVIADO
                                 # en RabbitMQ la cola q.erp acumula mensajes
docker compose start erp-mock    # M5 los entrega solos
docker compose logs -f m5-erp-esb
```

## Estructura
```
docker-compose.yml
src/
  contracts/   contratos versionados: JSON Schema (pedido.creado, pedido.confirmado, factura.emitida) y XSD del ERP
  common/      librería compartida: topología RabbitMQ, productor con confirmaciones, consumidor con
               reintentos/DLQ/circuit breaker, pool de BD, validación de esquemas, traductor JSON→XML
  server/      m1_api (FastAPI + página web) · erp_mock (ERP simulado)
  client/      m2_inventario · m3_facturacion · m4_envios · m5_erp_esb (consumidores)
  scripts/     sql/01_schema.sql · pgbouncer/ · pruebas/ (pruebas.py, carga.py)
```

## Decisiones de diseño
* **Entrega at-least-once + consumidores idempotentes** (PK/UNIQUE por `id_pedido` + `ON CONFLICT DO NOTHING`).
* **Confirmación de publicación** (publisher confirms) y **ACK manual** tras el COMMIT.
* **Bandera `publicado/publicada`** en cada tabla de resultado: si un módulo cae entre el COMMIT y la publicación, al reentregarse el mensaje se publica el evento pendiente; si ya salió, se ignora.
* **ERP caído ≠ mensaje defectuoso**: indisponibilidad (sin conexión, 502/503/504) → el mensaje espera en `q.erp` con backoff 1-5-15 s; error 5xx → 3 reintentos y DLQ; XML rechazado (4xx) o JSON inválido → DLQ directa.
* **PgBouncer en `pool_mode=transaction`**: las conexiones usan `prepare_threshold=None`; máximo 5 conexiones por módulo.
* **Un esquema y un rol de BD por módulo**; M1 solo tiene `SELECT` sobre las tablas de resultado para calcular el estado.
* Las contraseñas y el secreto JWT son de demostración; en producción irían en un gestor de secretos y con TLS.
