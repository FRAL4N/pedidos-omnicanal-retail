"""ERP simulado: recibe el XML y responde 200 OK. Sin dependencias externas.
Sirve para demostrar la caída del ERP (docker compose stop erp-mock) sin tocar un ERP real."""
import json
import threading
import xml.etree.ElementTree as ET
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LOCK = threading.Lock()
RECIBIDOS = {"pedidos": {}, "facturas": {}}      # id_pedido -> veces recibido
MODO = {"valor": "ok"}   # ok | caido (503: indisponible) | error (500: fallo interno reintentable)


def _id_pedido(root: ET.Element) -> str | None:
    for el in root.iter():
        if el.tag.split("}")[-1] == "IdPedido":
            return el.text
    return None


class Handler(BaseHTTPRequestHandler):
    def _send(self, code: int, body: str, ctype="application/xml; charset=utf-8"):
        data = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/health":
            return self._send(200, "ok", "text/plain")
        if self.path == "/erp/recibidos":
            with LOCK:
                resumen = {k: {"distintos": len(v), "total_recepciones": sum(v.values())} for k, v in RECIBIDOS.items()}
            return self._send(200, json.dumps(resumen), "application/json")
        self._send(404, "no encontrado", "text/plain")

    def do_POST(self):
        n = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(n)
        if self.path.startswith("/admin/modo/"):
            MODO["valor"] = self.path.rsplit("/", 1)[-1]
            return self._send(200, MODO["valor"], "text/plain")
        if MODO["valor"] == "caido":
            return self._send(503, "<Error>ERP en mantenimiento</Error>")
        if MODO["valor"] == "error":
            return self._send(500, "<Error>fallo interno</Error>")
        tipo = {"/erp/pedidos": "pedidos", "/erp/facturas": "facturas"}.get(self.path)
        if not tipo:
            return self._send(404, "<Error>ruta desconocida</Error>")
        try:
            root = ET.fromstring(body)
        except ET.ParseError:
            return self._send(400, "<Error>XML mal formado</Error>")
        with LOCK:
            idp = _id_pedido(root) or "?"
            RECIBIDOS[tipo][idp] = RECIBIDOS[tipo].get(idp, 0) + 1
        self._send(200, "<Respuesta><Estado>OK</Estado></Respuesta>")

    def log_message(self, fmt, *args):
        print("erp-mock", self.address_string(), fmt % args, flush=True)


if __name__ == "__main__":
    print("ERP simulado escuchando en :9000", flush=True)
    ThreadingHTTPServer(("0.0.0.0", 9000), Handler).serve_forever()
