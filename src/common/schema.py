"""Validación de mensajes contra los contratos versionados (JSON Schema 2020-12)."""
import json
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker, ValidationError

from .errors import PoisonMessage

CONTRACTS = Path(__file__).resolve().parents[1] / "contracts"
_cache: dict[str, Draft202012Validator] = {}


def _validator(name: str) -> Draft202012Validator:
    if name not in _cache:
        schema = json.loads((CONTRACTS / name).read_text(encoding="utf-8"))
        _cache[name] = Draft202012Validator(schema, format_checker=FormatChecker())
    return _cache[name]


def validar(msg: dict, schema_file: str) -> None:
    """Lanza ValidationError si el mensaje no cumple el contrato."""
    _validator(schema_file).validate(msg)


def validar_o_rechazar(msg: dict, schema_file: str) -> None:
    """Variante para consumidores: un mensaje inválido es 'veneno' (va directo a la DLQ)."""
    try:
        validar(msg, schema_file)
    except ValidationError as exc:
        ruta = "/".join(str(p) for p in exc.absolute_path) or "(raíz)"
        raise PoisonMessage(f"esquema {schema_file} inválido en {ruta}: {exc.message}") from exc
