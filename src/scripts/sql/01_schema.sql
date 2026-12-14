-- Esquema por módulo (database-per-service lógico sobre una sola instancia de PostgreSQL).
-- Se ejecuta una sola vez al crear el volumen de postgres (docker-entrypoint-initdb.d).
-- Contraseñas de demostración: en producción vendrían de un gestor de secretos.

-- ===== Roles: uno por módulo =====
CREATE ROLE m1 LOGIN PASSWORD 'm1pass';
CREATE ROLE m2 LOGIN PASSWORD 'm2pass';
CREATE ROLE m3 LOGIN PASSWORD 'm3pass';
CREATE ROLE m4 LOGIN PASSWORD 'm4pass';
CREATE ROLE m5 LOGIN PASSWORD 'm5pass';

-- ===== Esquemas: cada módulo es dueño del suyo =====
CREATE SCHEMA pedidos      AUTHORIZATION m1;
CREATE SCHEMA inventario   AUTHORIZATION m2;
CREATE SCHEMA facturacion  AUTHORIZATION m3;
CREATE SCHEMA envios       AUTHORIZATION m4;
CREATE SCHEMA integracion  AUTHORIZATION m5;

-- ===== M1: pedidos =====
CREATE TABLE pedidos.pedido (
    id_pedido       UUID PRIMARY KEY,
    canal           TEXT        NOT NULL CHECK (canal IN ('POS','WEB','APP')),
    id_cliente      TEXT        NOT NULL,
    nombre_cliente  TEXT        NOT NULL,
    total           NUMERIC(12,2) NOT NULL CHECK (total >= 0),
    moneda          CHAR(3)     NOT NULL DEFAULT 'PEN',
    creado_en       TIMESTAMPTZ NOT NULL
);
CREATE TABLE pedidos.pedido_item (
    id_item         BIGSERIAL PRIMARY KEY,
    id_pedido       UUID    NOT NULL REFERENCES pedidos.pedido(id_pedido),
    sku             TEXT    NOT NULL,
    cantidad        INTEGER NOT NULL CHECK (cantidad > 0),
    precio_unitario NUMERIC(12,2) NOT NULL CHECK (precio_unitario >= 0)
);
CREATE INDEX ON pedidos.pedido_item (id_pedido);

-- ===== M2: inventario =====
CREATE TABLE inventario.producto (
    sku              TEXT PRIMARY KEY,
    nombre           TEXT    NOT NULL,
    stock_disponible INTEGER NOT NULL CHECK (stock_disponible >= 0)
);
-- reserva: PK(id_pedido) = idempotencia; "publicado" marca que el evento de resultado ya salió al broker
CREATE TABLE inventario.reserva (
    id_pedido    UUID PRIMARY KEY,
    estado       TEXT        NOT NULL CHECK (estado IN ('RESERVADO','SIN_STOCK')),
    reservado_en TIMESTAMPTZ NOT NULL DEFAULT now(),
    publicado    BOOLEAN     NOT NULL DEFAULT FALSE
);

-- ===== M3: facturación =====
CREATE TABLE facturacion.factura (
    id_factura  BIGSERIAL PRIMARY KEY,
    id_pedido   UUID        NOT NULL UNIQUE,          -- un comprobante por pedido
    numero      TEXT GENERATED ALWAYS AS ('F001-' || lpad(id_factura::text, 8, '0')) STORED,
    total       NUMERIC(12,2) NOT NULL,
    emitida_en  TIMESTAMPTZ NOT NULL DEFAULT now(),
    publicada   BOOLEAN     NOT NULL DEFAULT FALSE
);

-- ===== M4: envíos =====
CREATE TABLE envios.orden_despacho (
    id_envio   BIGSERIAL PRIMARY KEY,
    id_pedido  UUID        NOT NULL UNIQUE,
    estado     TEXT        NOT NULL DEFAULT 'PENDIENTE_DESPACHO',
    creado_en  TIMESTAMPTZ NOT NULL DEFAULT now(),
    publicado  BOOLEAN     NOT NULL DEFAULT FALSE
);

-- ===== M5: integración con el ERP =====
CREATE TABLE integracion.entrega_erp (
    id_pedido      UUID NOT NULL,
    tipo_mensaje   TEXT NOT NULL CHECK (tipo_mensaje IN ('PEDIDO','FACTURA')),
    intentos       INTEGER NOT NULL DEFAULT 0,
    estado         TEXT NOT NULL DEFAULT 'PENDIENTE' CHECK (estado IN ('PENDIENTE','ENTREGADO')),
    ultimo_error   TEXT,
    actualizado_en TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (id_pedido, tipo_mensaje)
);

-- ===== Permisos: cada módulo solo escribe en lo suyo =====
-- (las tablas las crea el superusuario de init; se las damos a su módulo dueño)
ALTER TABLE pedidos.pedido                                   OWNER TO m1;
ALTER TABLE pedidos.pedido_item                              OWNER TO m1;
ALTER TABLE inventario.producto                              OWNER TO m2;
ALTER TABLE inventario.reserva                               OWNER TO m2;
ALTER TABLE facturacion.factura                              OWNER TO m3;
ALTER TABLE envios.orden_despacho                            OWNER TO m4;
ALTER TABLE integracion.entrega_erp                          OWNER TO m5;
ALTER SEQUENCE pedidos.pedido_item_id_item_seq               OWNER TO m1;
ALTER SEQUENCE facturacion.factura_id_factura_seq            OWNER TO m3;
ALTER SEQUENCE envios.orden_despacho_id_envio_seq            OWNER TO m4;

-- M1 solo lee (SELECT) los esquemas de los demás para calcular el estado del pedido (RF-08)
GRANT USAGE  ON SCHEMA inventario, facturacion, envios TO m1;
GRANT SELECT ON inventario.reserva, facturacion.factura, envios.orden_despacho TO m1;

-- ===== Datos de prueba (conjunto reducido de productos) =====
INSERT INTO inventario.producto (sku, nombre, stock_disponible) VALUES
 ('SKU-001', 'Polo básico algodón',      1000000),
 ('SKU-002', 'Jean slim fit',            1000000),
 ('SKU-003', 'Zapatillas urbanas',       1000000),
 ('SKU-004', 'Casaca impermeable',       1000000),
 ('SKU-005', 'Mochila 20L',              1000000),
 ('SKU-014', 'Gorra deportiva',          1000000),
 ('SKU-ESCASO', 'Edición limitada (1 u.)', 1);
