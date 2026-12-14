"""Traductor de mensajes (Message Translator): JSON de negocio -> XML del ERP legacy.
El XML generado se valida contra su XSD antes de enviarse (contrato versionado)."""
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

from lxml import etree

CONTRACTS = Path(__file__).resolve().parents[1] / "contracts"
NS_PEDIDO = "urn:retail:erp:pedido:v1"
NS_FACTURA = "urn:retail:erp:factura:v1"
_xsd: dict[str, etree.XMLSchema] = {}


def _dec(x) -> str:
    return str(Decimal(str(x)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def _sub(parent, ns, tag, text=None, **attrs):
    el = etree.SubElement(parent, f"{{{ns}}}{tag}", **attrs)
    if text is not None:
        el.text = str(text)
    return el


def _validar(root, xsd_file: str) -> bytes:
    if xsd_file not in _xsd:
        _xsd[xsd_file] = etree.XMLSchema(etree.parse(str(CONTRACTS / xsd_file)))
    _xsd[xsd_file].assertValid(root)           # lanza DocumentInvalid si no cumple
    return etree.tostring(root, xml_declaration=True, encoding="UTF-8", pretty_print=True)


def pedido_a_xml(m: dict) -> bytes:
    root = etree.Element(f"{{{NS_PEDIDO}}}Pedido", nsmap={None: NS_PEDIDO})
    cab = _sub(root, NS_PEDIDO, "Cabecera")
    _sub(cab, NS_PEDIDO, "IdPedido", m["id_pedido"])
    _sub(cab, NS_PEDIDO, "Canal", m["canal"])
    _sub(cab, NS_PEDIDO, "Estado", m.get("estado", "CONFIRMADO"))
    _sub(cab, NS_PEDIDO, "FechaCreacion", m["creado_en"])
    _sub(cab, NS_PEDIDO, "Moneda", m["moneda"])
    _sub(cab, NS_PEDIDO, "Total", _dec(m["total"]))
    cli = _sub(root, NS_PEDIDO, "Cliente")
    _sub(cli, NS_PEDIDO, "Id", m["cliente"]["id_cliente"])
    _sub(cli, NS_PEDIDO, "Nombre", m["cliente"]["nombre"])
    det = _sub(root, NS_PEDIDO, "Detalle")
    for i, it in enumerate(m["items"], start=1):
        ln = _sub(det, NS_PEDIDO, "Linea", numero=str(i))
        _sub(ln, NS_PEDIDO, "Sku", it["sku"])
        _sub(ln, NS_PEDIDO, "Cantidad", it["cantidad"])
        _sub(ln, NS_PEDIDO, "PrecioUnitario", _dec(it["precio_unitario"]))
    return _validar(root, "pedido.erp.v1.xsd")


def factura_a_xml(m: dict) -> bytes:
    root = etree.Element(f"{{{NS_FACTURA}}}Factura", nsmap={None: NS_FACTURA})
    _sub(root, NS_FACTURA, "Numero", m["numero"])
    _sub(root, NS_FACTURA, "IdPedido", m["id_pedido"])
    _sub(root, NS_FACTURA, "FechaEmision", m["emitida_en"])
    _sub(root, NS_FACTURA, "Moneda", m["moneda"])
    _sub(root, NS_FACTURA, "Total", _dec(m["total"]))
    cli = _sub(root, NS_FACTURA, "Cliente")
    _sub(cli, NS_FACTURA, "Id", m["cliente"]["id_cliente"])
    _sub(cli, NS_FACTURA, "Nombre", m["cliente"]["nombre"])
    return _validar(root, "factura.erp.v1.xsd")
