"""Prueba de carga (P-08): mide latencia de confirmación, throughput y mensajes perdidos.

    python carga.py --pedidos 500 --hilos 20

Alternativa gráfica: importar un plan en JMeter o una colección en Postman apuntando a
POST /pedidos (el script hace lo mismo y además verifica en PostgreSQL que nada se perdió)."""
import argparse
import http.client
import json
import random
import threading
import time
import uuid
from urllib.parse import urlparse

from common_test import API, auth, db, percentil


def ejecutar(pedidos=500, hilos=20, silencioso=False):
    u = urlparse(API)
    canales = ["pos", "web", "app"]
    tokens = {c: auth(c)["Authorization"] for c in canales}
    lat, ids, errores = [], [], []
    lock = threading.Lock()
    cuota = [pedidos]
    skus = [("SKU-001", 89.9), ("SKU-002", 129.0), ("SKU-003", 249.9), ("SKU-014", 35.0)]

    def worker():
        conn = http.client.HTTPConnection(u.hostname, u.port, timeout=30)       # conexión persistente
        while True:
            with lock:
                if cuota[0] <= 0:
                    return
                cuota[0] -= 1
            canal = random.choice(canales)
            sku, precio = random.choice(skus)
            body = json.dumps({"canal": canal.upper(), "id_pedido": str(uuid.uuid4()),
                               "cliente": {"id_cliente": f"C-{random.randint(1, 500)}", "nombre": "Carga"},
                               "items": [{"sku": sku, "cantidad": random.randint(1, 3), "precio_unitario": precio}]})
            t0 = time.perf_counter()
            try:
                conn.request("POST", "/pedidos", body, {"Content-Type": "application/json", "Authorization": tokens[canal]})
                r = conn.getresponse()
                r.read()
                ms = (time.perf_counter() - t0) * 1000
                with lock:
                    if r.status == 202:
                        lat.append(ms)
                        ids.append(json.loads(body)["id_pedido"])
                    else:
                        errores.append(r.status)
            except Exception as exc:  # noqa
                with lock:
                    errores.append(repr(exc))
                conn = http.client.HTTPConnection(u.hostname, u.port, timeout=30)

    t0 = time.perf_counter()
    th = [threading.Thread(target=worker) for _ in range(hilos)]
    [t.start() for t in th]
    [t.join() for t in th]
    dur = time.perf_counter() - t0

    # ¿Se perdió algo? Esperar a que todos los pedidos aceptados lleguen a facturación, envío y ERP.
    t1, fact, env, erp = time.time(), 0, 0, 0
    with db() as c:
        while time.time() - t1 < 120:
            fact = c.execute("SELECT count(*) FROM facturacion.factura WHERE id_pedido = ANY(%s::uuid[])", (ids,)).fetchone()[0]
            env = c.execute("SELECT count(*) FROM envios.orden_despacho WHERE id_pedido = ANY(%s::uuid[])", (ids,)).fetchone()[0]
            erp = c.execute("SELECT count(*) FROM integracion.entrega_erp WHERE id_pedido = ANY(%s::uuid[]) AND estado='ENTREGADO'",
                            (ids,)).fetchone()[0]
            if fact == len(ids) and env == len(ids) and erp == 2 * len(ids):
                break
            time.sleep(0.5)
    espera = time.time() - t1
    res = {
        "pedidos_enviados": pedidos, "hilos": hilos, "aceptados": len(ids), "rechazados": len(errores),
        "duracion_s": round(dur, 2), "throughput_rps": round(len(ids) / dur, 1),
        "p50_ms": round(percentil(lat, .50), 1), "p95_ms": round(percentil(lat, .95), 1),
        "p99_ms": round(percentil(lat, .99), 1), "max_ms": round(max(lat), 1),
        "facturados": fact, "despachos": env, "entregas_erp": erp,
        "segundos_hasta_facturar_todos": round(espera + dur, 1),
        "perdidos": len(ids) - min(fact, env),
    }
    if not silencioso:
        print(json.dumps(res, indent=2, ensure_ascii=False))
    return res


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--pedidos", type=int, default=500)
    ap.add_argument("--hilos", type=int, default=20)
    a = ap.parse_args()
    ejecutar(a.pedidos, a.hilos)
