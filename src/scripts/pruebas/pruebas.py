"""Pruebas funcionales P-01 … P-09 del Capítulo IV. Requiere el sistema levantado.

    pip install -r requirements-test.txt
    python pruebas.py                 # P-01 … P-09 (P-08 con 300 pedidos)
    python pruebas.py P-04 P-06       # solo algunas

P-05 apaga y enciende el ERP simulado con los comandos de ERP_STOP_CMD / ERP_START_CMD
(por defecto `docker compose stop|start erp-mock`, ejecutados desde la raíz del repositorio).
"""
import json
import os
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone

from common_test import (API, ERP, SRC, AMQP_URL, cola, db, enviar_pedido, esperar_estado, estado, http,
                         percentil)

RAIZ = SRC.parent
STOP = os.environ.get("ERP_STOP_CMD", "docker compose stop erp-mock")
START = os.environ.get("ERP_START_CMD", "docker compose start erp-mock")
RESULTADOS = []


def prueba(codigo, titulo):
    def deco(fn):
        fn.codigo, fn.titulo = codigo, titulo
        return fn
    return deco


def sql(q, *args):
    with db() as c:
        return c.execute(q, args).fetchall()


def erp_resumen():
    try:
        return http("GET", f"{ERP}/erp/recibidos")[1]
    except Exception:
        return None


def publicar_directo(routing_key, cuerpo: bytes, message_id="manual"):
    import pika
    conn = pika.BlockingConnection(pika.URLParameters(AMQP_URL))
    ch = conn.channel()
    ch.confirm_delivery()
    ch.basic_publish("pedidos", routing_key, cuerpo,
                     pika.BasicProperties(delivery_mode=2, message_id=message_id, content_type="application/json"))
    conn.close()


def confirmado(id_pedido, sku="SKU-001", cantidad=1, precio=10.0):
    ahora = datetime.now(timezone.utc).isoformat()
    return {"id_pedido": id_pedido, "version": "1.0", "canal": "WEB",
            "cliente": {"id_cliente": "C-TEST", "nombre": "Cliente de prueba"},
            "items": [{"sku": sku, "cantidad": cantidad, "precio_unitario": precio}],
            "total": round(cantidad * precio, 2), "moneda": "PEN", "creado_en": ahora,
            "estado": "CONFIRMADO", "reservado_en": ahora}


# ----------------------------------------------------------------------------------------------
@prueba("P-01", "Pedido válido desde Caja/POS, Tienda Web y App")
def p01():
    ids = {}
    for canal in ("POS", "WEB", "APP"):
        s, j, h = enviar_pedido(canal=canal)
        assert s == 202 and j["estado"] == "RECIBIDO", f"{canal}: HTTP {s} {j}"
        ids[canal] = j["id_pedido"]
    for canal, i in ids.items():
        assert esperar_estado(i, "ENVIADO")[0], f"{canal}: no llegó a ENVIADO"
    canales = dict(sql("SELECT canal, count(*) FROM pedidos.pedido WHERE id_pedido = ANY(%s::uuid[]) GROUP BY canal", list(ids.values())))
    assert set(canales) == {"POS", "WEB", "APP"}, canales
    return f"3 canales aceptados con 202; cada uno terminó en ENVIADO ({', '.join(f'{k}={v[:8]}' for k, v in ids.items())})"


@prueba("P-02", "Pedido completo: recibido → reservado → facturado → enviado")
def p02():
    antes = erp_resumen() or {"pedidos": {"distintos": 0}, "facturas": {"distintos": 0}}
    s, j, h = enviar_pedido(sku="SKU-002", cantidad=2, precio=129.0)
    assert s == 202
    idp = j["id_pedido"]
    ok, vistos, seg = esperar_estado(idp, "ENVIADO")
    assert ok, f"estados vistos: {vistos}"
    fac = sql("SELECT numero FROM facturacion.factura WHERE id_pedido=%s", idp)
    assert len(fac) == 1
    time.sleep(1)
    ent = dict(((t), e) for t, e in sql("SELECT tipo_mensaje, estado FROM integracion.entrega_erp WHERE id_pedido=%s", idp))
    assert ent == {"PEDIDO": "ENTREGADO", "FACTURA": "ENTREGADO"}, ent
    return (f"estados observados {' → '.join(vistos)}; factura {fac[0][0]}; ERP recibió pedido y factura; "
            f"tiempo hasta ENVIADO ≈ {seg*1000:.0f} ms; confirmación al cliente {h.get('x-process-time-ms')} ms")


@prueba("P-03", "M5 transforma JSON → XML y el ERP simulado responde 200 OK")
def p03():
    from common import xmlerp
    ejemplo = json.load(open(SRC / "contracts" / "ejemplo.pedido.creado.json", encoding="utf-8"))
    ejemplo.update(estado="CONFIRMADO", reservado_en=ejemplo["creado_en"])
    xml = xmlerp.pedido_a_xml(ejemplo).decode()          # valida contra pedido.erp.v1.xsd
    assert "<Total>214.80</Total>" in xml and '<Linea numero="2">' in xml
    import urllib.error
    import urllib.request
    req = urllib.request.Request(f"{ERP}/erp/pedidos", data=xml.encode(), method="POST",
                                 headers={"Content-Type": "application/xml"})
    with urllib.request.urlopen(req, timeout=5) as r:
        assert r.status == 200
    mal = urllib.request.Request(f"{ERP}/erp/pedidos", data=b"<Pedido>", method="POST")
    try:
        urllib.request.urlopen(mal, timeout=5)
        raise AssertionError("el ERP aceptó un XML mal formado")
    except urllib.error.HTTPError as e:
        assert e.code == 400
    return "XML válido contra el XSD (Total 214.80, 2 líneas); el ERP responde 200 OK y rechaza con 400 un XML mal formado"


@prueba("P-04", "JSON roto o inválido termina en q.dlq")
def p04():
    antes = cola("q.dlq")[0] or 0
    publicar_directo("pedido.creado", b"{esto no es json", "roto-1")
    publicar_directo("pedido.creado", json.dumps({"hola": "mundo"}).encode(), "invalido-1")
    t0 = time.time()
    while time.time() - t0 < 10 and (cola("q.dlq")[0] or 0) < antes + 2:
        time.sleep(0.2)
    despues = cola("q.dlq")[0] or 0
    assert despues >= antes + 2, f"q.dlq {antes} → {despues}"
    assert cola("q.inventario") == (0, 0), "el mensaje veneno bloqueó q.inventario"
    return f"q.dlq pasó de {antes} a {despues} mensajes; q.inventario quedó vacía (el mensaje veneno no bloquea la cola)"


@prueba("P-05", "Caída del ERP: los pedidos esperan en q.erp y se entregan al volver")
def p05():
    subprocess.run(STOP, shell=True, cwd=RAIZ, check=True, capture_output=True)
    try:
        time.sleep(1)
        t0 = time.time()
        ids = []
        for _ in range(5):
            s, j, _h = enviar_pedido(sku="SKU-003", cantidad=1, precio=249.9)
            assert s == 202, "los canales de venta dejaron de aceptar pedidos con el ERP caído"
            ids.append(j["id_pedido"])
        seg_aceptar = time.time() - t0
        assert all(esperar_estado(i, "ENVIADO", 15)[0] for i in ids), "Inventario/Facturación/Envíos dependieron del ERP"
        # la API de administración de RabbitMQ refresca sus estadísticas cada ~5 s: se consulta hasta verlas
        espera, tope = 0, time.time() + 20
        while time.time() < tope and espera < 10:
            listos, sin_ack = cola("q.erp")
            espera = (listos or 0) + (sin_ack or 0)
            time.sleep(1)
        assert espera >= 10, f"q.erp tiene {espera} mensajes; se esperaban ≥10 (5 pedidos + 5 facturas)"
    finally:
        subprocess.run(START, shell=True, cwd=RAIZ, check=True, capture_output=True)
    t1 = time.time()
    while time.time() - t1 < 60:
        r = erp_resumen()
        if r and r["pedidos"]["distintos"] >= 5 and r["facturas"]["distintos"] >= 5 and sum(cola("q.erp")) == 0:
            break
        time.sleep(1)
    r = erp_resumen()
    assert r and r["pedidos"]["distintos"] >= 5 and r["facturas"]["distintos"] >= 5, f"ERP recibió {r}"
    pendientes = sql("SELECT count(*) FROM integracion.entrega_erp WHERE id_pedido = ANY(%s::uuid[]) AND estado<>'ENTREGADO'", ids)[0][0]
    assert pendientes == 0
    return (f"ERP apagado: 5 pedidos aceptados en {seg_aceptar*1000:.0f} ms (202) y llegaron a ENVIADO; q.erp acumuló {espera} mensajes; "
            f"al volver el ERP se entregaron los 5 pedidos y 5 facturas en {time.time()-t1:.0f} s, 0 perdidos")


@prueba("P-06", "Pedido repetido: no se descuenta stock ni se factura dos veces")
def p06():
    # (a) el mismo id_pedido enviado 3 veces por la API
    stock0 = sql("SELECT stock_disponible FROM inventario.producto WHERE sku='SKU-004'")[0][0]
    idp = str(uuid.uuid4())
    for _ in range(3):
        s, _j, _h = enviar_pedido(sku="SKU-004", cantidad=3, precio=100.0, id_pedido=idp)
        assert s == 202
    assert esperar_estado(idp, "ENVIADO")[0]
    time.sleep(1.5)
    stock1 = sql("SELECT stock_disponible FROM inventario.producto WHERE sku='SKU-004'")[0][0]
    n_ped = sql("SELECT count(*) FROM pedidos.pedido WHERE id_pedido=%s", idp)[0][0]
    n_res = sql("SELECT count(*) FROM inventario.reserva WHERE id_pedido=%s", idp)[0][0]
    n_fac = sql("SELECT count(*) FROM facturacion.factura WHERE id_pedido=%s", idp)[0][0]
    assert (n_ped, n_res, n_fac) == (1, 1, 1), (n_ped, n_res, n_fac)
    assert stock0 - stock1 == 3, f"stock bajó {stock0 - stock1}, esperado 3"
    # (b) el mismo pedido.confirmado entregado 3 veces directamente a las colas (at-least-once)
    idc = str(uuid.uuid4())
    cuerpo = json.dumps(confirmado(idc)).encode()
    for _ in range(3):
        publicar_directo("pedido.confirmado", cuerpo, idc)
    time.sleep(3)
    f_fac = sql("SELECT count(*) FROM facturacion.factura WHERE id_pedido=%s", idc)[0][0]
    f_env = sql("SELECT count(*) FROM envios.orden_despacho WHERE id_pedido=%s", idc)[0][0]
    f_erp = sql("SELECT count(*) FROM integracion.entrega_erp WHERE id_pedido=%s AND estado='ENTREGADO'", idc)[0][0]
    veces = (erp_resumen() or {}).get("pedidos", {})
    assert (f_fac, f_env) == (1, 1), (f_fac, f_env)
    return (f"(a) mismo id_pedido ×3 por la API: 1 pedido, 1 reserva, 1 factura, stock descontado una vez (−3). "
            f"(b) pedido.confirmado entregado ×3: {f_fac} factura, {f_env} orden de despacho, {f_erp} entregas al ERP")


@prueba("P-07", "Consulta de estado en cada etapa (RF-08)")
def p07():
    idp = str(uuid.uuid4())
    seq = []
    with db() as c:
        c.execute("INSERT INTO pedidos.pedido VALUES (%s,'WEB','C-T','T',10,'PEN',now())", (idp,))
        seq.append(estado(idp))
        c.execute("INSERT INTO inventario.reserva (id_pedido, estado) VALUES (%s,'RESERVADO')", (idp,))
        seq.append(estado(idp))
        c.execute("INSERT INTO facturacion.factura (id_pedido, total) VALUES (%s,10)", (idp,))
        seq.append(estado(idp))
        c.execute("INSERT INTO envios.orden_despacho (id_pedido) VALUES (%s)", (idp,))
        seq.append(estado(idp))
    assert seq == ["RECIBIDO", "RESERVADO", "FACTURADO", "ENVIADO"], seq
    assert estado(str(uuid.uuid4())) == "HTTP404"
    s, _, _ = http("GET", f"{API}/pedidos/{idp}")
    assert s == 401, "la consulta no exige token"
    return f"GET /pedidos/{{id}} devolvió {' → '.join(seq)}; pedido inexistente = 404; sin token = 401"


@prueba("P-08", "Carga: latencia p95, throughput y mensajes perdidos")
def p08():
    import carga
    r = carga.ejecutar(pedidos=int(os.environ.get("P08_PEDIDOS", 300)), hilos=int(os.environ.get("P08_HILOS", 20)), silencioso=True)
    assert r["perdidos"] == 0, r
    return (f"{r['aceptados']} pedidos con {r['hilos']} hilos: {r['throughput_rps']} pedidos/s, latencia p50 {r['p50_ms']} ms, "
            f"p95 {r['p95_ms']} ms, p99 {r['p99_ms']} ms; todos facturados en {r['segundos_hasta_facturar_todos']} s; perdidos = {r['perdidos']}")


@prueba("P-09", "Stock insuficiente: pedido.sin_stock, sin factura ni envío")
def p09():
    stock0 = sql("SELECT stock_disponible FROM inventario.producto WHERE sku='SKU-ESCASO'")[0][0]
    s, j, _ = enviar_pedido(sku="SKU-ESCASO", cantidad=2, precio=500.0)    # stock = 1 < 2
    assert s == 202
    idp = j["id_pedido"]
    ok, vistos, _ = esperar_estado(idp, "SIN_STOCK")
    assert ok, vistos
    time.sleep(1.5)
    stock1 = sql("SELECT stock_disponible FROM inventario.producto WHERE sku='SKU-ESCASO'")[0][0]
    fac = sql("SELECT count(*) FROM facturacion.factura WHERE id_pedido=%s", idp)[0][0]
    env = sql("SELECT count(*) FROM envios.orden_despacho WHERE id_pedido=%s", idp)[0][0]
    assert (fac, env) == (0, 0) and stock0 == stock1, (fac, env, stock0, stock1)
    return f"estado SIN_STOCK; 0 facturas, 0 despachos; el stock de SKU-ESCASO no cambió ({stock1}) → la reserva parcial se revirtió"


if __name__ == "__main__":
    todas = [p01, p02, p03, p04, p05, p06, p07, p08, p09]
    pedidas = set(a.upper() for a in sys.argv[1:])
    for fn in todas:
        if pedidas and fn.codigo not in pedidas:
            continue
        t0 = time.time()
        try:
            detalle, ok = fn(), True
        except Exception as exc:  # noqa
            detalle, ok = f"{type(exc).__name__}: {exc}", False
        RESULTADOS.append({"codigo": fn.codigo, "prueba": fn.titulo, "resultado": "OK" if ok else "FALLÓ",
                           "detalle": detalle, "segundos": round(time.time() - t0, 1)})
        print(f"[{'OK   ' if ok else 'FALLÓ'}] {fn.codigo} {fn.titulo}\n        {detalle}")
    json.dump(RESULTADOS, open(RAIZ / "resultados_pruebas.json", "w", encoding="utf-8"), ensure_ascii=False, indent=2)
    fallos = [r for r in RESULTADOS if r["resultado"] != "OK"]
    print(f"\n{len(RESULTADOS) - len(fallos)}/{len(RESULTADOS)} pruebas correctas → resultados_pruebas.json")
    sys.exit(1 if fallos else 0)
