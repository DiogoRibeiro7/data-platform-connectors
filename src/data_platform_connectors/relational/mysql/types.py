"""Map the platform's logical column types to MySQL/TiDB column types and back to families."""

from __future__ import annotations

import re

_DECIMAL = re.compile(r"DECIMAL\((\d{1,2}),\s*(\d{1,2})\)")
KEY_VARCHAR = 255  # bytes per key part stay within TiDB's 3072-byte index limit for 3 parts

_TYPES: dict[str, str] = {
    "VARCHAR": "TEXT",
    "SMALLINT": "SMALLINT",
    "INTEGER": "INT",
    "BIGINT": "BIGINT",
    "DOUBLE": "DOUBLE",
    "DATE": "DATE",
    "BOOLEAN": "BOOLEAN",
    "TIMESTAMP": "DATETIME(6)",
    "JSON": "JSON",
}


def mysql_type(logical: str, *, key: bool = False) -> str:
    """The MySQL column type for one logical type; key text columns get a bounded VARCHAR."""
    normalised = logical.strip().upper()
    if normalised == "VARCHAR" and key:
        return f"VARCHAR({KEY_VARCHAR})"
    if normalised in _TYPES:
        return _TYPES[normalised]
    match = _DECIMAL.fullmatch(normalised)
    if match and 1 <= int(match.group(1)) <= 65 and int(match.group(2)) <= int(match.group(1)):
        return f"DECIMAL({match.group(1)},{match.group(2)})"
    raise ValueError(f"No MySQL mapping for logical type {logical!r}.")


def family(column_type: str) -> str:
    """Reduce a MySQL ``COLUMN_TYPE`` (or a type from :func:`mysql_type`) to its family."""
    kind = column_type.strip().lower()
    if kind in {"boolean", "bool", "tinyint(1)"}:
        return "bool"
    head = re.split(r"[\s(]", kind, maxsplit=1)[0]
    families = {
        "char": "text",
        "varchar": "text",
        "text": "text",
        "tinytext": "text",
        "mediumtext": "text",
        "longtext": "text",
        "tinyint": "int",
        "smallint": "int",
        "mediumint": "int",
        "int": "int",
        "integer": "int",
        "bigint": "int",
        "double": "float",
        "float": "float",
        "real": "float",
        "decimal": "decimal",
        "date": "date",
        "datetime": "datetime",
        "timestamp": "datetime",
        "json": "json",
        "vector": "vector",
    }
    return families.get(head, "other")
