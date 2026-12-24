# libs/observability/helper.py

import logging
from datetime import date, datetime
from enum import Enum
from pathlib import Path
from typing import Any, List, Optional
from uuid import UUID

logger = logging.getLogger(__name__)

def _format_warning_line(prefix: str, label: str, exc: BaseException, max_len: int) -> str:
    msg = f"⚠️ {type(exc).__name__}: {exc}".replace("\r", "\\r").replace("\n", "\\n")
    limit = max(0, max_len)
    if len(msg) > limit:
        msg = f"{msg[:limit]}..."
    return f"{prefix}├── {label}: {msg}"


def _normalize_value(value: Any, max_len: int) -> Any:
    """Wandelt Exceptions und häufige nicht-JSON-Typen in baumtaugliche Python-Werte um."""
    if isinstance(value, BaseException):
        msg = str(value).replace("\r", "\\r").replace("\n", "\\n")
        return f"{type(value).__name__}: {msg}" if msg else type(value).__name__

    # 1) Pydantic-Modell: mode="python" statt mode="json", damit Exceptions/Objekte nicht crashen
    model_dump = getattr(value, "model_dump", None)
    if callable(model_dump):
        try:
            return model_dump(mode="python")
        except Exception as exc:
            logger.warning("model_dump fehlgeschlagen für %s: %s", type(value).__name__, exc)
            return f"⚠️ model_dump-Fehler ({type(exc).__name__}: {exc})"

    # 2) Häufige nicht-JSON-Typen explizit normalisieren
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, bytes):
        return f"<bytes len={len(value)}>"
    if callable(value):
        qualname = getattr(value, "__qualname__", repr(value))
        return f"<callable {qualname}>"
    if isinstance(value, (set, frozenset, tuple)):
        return list(value)

    # 3) Beliebige Objekte mit __dict__
    if (
        hasattr(value, "__dict__")
        and not isinstance(value, (dict, list, str, int, float, bool))
        and value is not None
    ):
        try:
            return vars(value)
        except Exception as exc:
            logger.warning("vars() fehlgeschlagen für %s: %s", type(value).__name__, exc)
            return f"⚠️ vars-Fehler ({type(exc).__name__}: {exc})"

    return value


def _format_scalar(value: Any, max_len: int) -> str:
    """Formatiert skalare und häufige Sonderwerte mit max_len-Begrenzung."""
    try:
        if isinstance(value, BaseException):
            value = _normalize_value(value, max_len=max_len)

        if isinstance(value, str):
            clean_value = value.replace("\r", "\\r").replace("\n", "\\n")
            limit = max(0, max_len)
            if len(clean_value) <= limit:
                return f'"{clean_value}"'
            return f'"{clean_value[:limit]}..." | (len={len(clean_value)})'

        if isinstance(value, (int, float, bool)) or value is None:
            return str(value)

        if isinstance(value, Enum):
            return _format_scalar(value.value, max_len=max_len)
        if isinstance(value, (Path, UUID)):
            return _format_scalar(str(value), max_len=max_len)
        if isinstance(value, (datetime, date)):
            return _format_scalar(value.isoformat(), max_len=max_len)
        if isinstance(value, bytes):
            return f"<bytes len={len(value)}>"
        if callable(value):
            return f"<callable {getattr(value, '__qualname__', repr(value))}>"

        text = str(value).replace("\r", "\\r").replace("\n", "\\n")
        limit = max(0, max_len)
        if len(text) > limit:
            text = f"{text[:limit]}..."
        return f"{type(value).__name__}({text})"
    except Exception as exc:
        logger.warning("Skalar-Formatierung fehlgeschlagen: %s", exc)
        return f"⚠️ <Format-Fehler {type(exc).__name__}: {exc}>"


def format_dict_tree(
    data: Any,
    indent: int = 0,
    max_len: int = 50,
    max_list_items: Optional[int] = None,
) -> str:
    """Erzeugt eine Baumstruktur-Textrepräsentation eines Dicts, einer Liste, eines Werts oder Objekts."""
    lines: List[str] = []
    prefix = "  " * indent

    try:
        data = _normalize_value(data, max_len=max_len)
    except Exception as exc:
        logger.warning("Top-Level-Normalisierung fehlgeschlagen: %s", exc)
        return _format_warning_line(prefix, "<root>", exc, max_len=max_len)

    if isinstance(data, list):
        count = len(data)
        lines.append(f"{prefix}list({count} item{'s' if count != 1 else ''})")
        if data:
            limit = count if max_list_items is None else max(0, max_list_items)
            for idx, item in enumerate(data[:limit]):
                try:
                    norm_item = _normalize_value(item, max_len=max_len)
                    if isinstance(norm_item, (dict, list)):
                        lines.append(f"{prefix}├── [{idx}]:")
                        lines.append(
                            format_dict_tree(
                                norm_item,
                                indent + 1,
                                max_len=max_len,
                                max_list_items=max_list_items,
                            )
                        )
                    else:
                        formatted = _format_scalar(norm_item, max_len=max_len)
                        lines.append(f"{prefix}├── [{idx}]: {formatted}")
                except Exception as exc:
                    logger.warning("Listen-Element [%s] fehlgeschlagen: %s", idx, exc)
                    lines.append(
                        _format_warning_line(prefix, f"[{idx}]", exc, max_len=max_len)
                    )
            remaining = count - limit
            if remaining > 0:
                lines.append(
                    f"{prefix}└── ... (+{remaining} more item{'s' if remaining != 1 else ''})"
                )
        return "\n".join(lines)

    if isinstance(data, dict):
        for key, value in data.items():
            key_label = str(key)
            try:
                norm_value = _normalize_value(value, max_len=max_len)
                if isinstance(norm_value, dict):
                    lines.append(f"{prefix}├── {key_label}:")
                    lines.append(
                        format_dict_tree(
                            norm_value,
                            indent + 1,
                            max_len=max_len,
                            max_list_items=max_list_items,
                        )
                    )
                elif isinstance(norm_value, list):
                    count = len(norm_value)
                    lines.append(
                        f"{prefix}├── {key_label}: list({count} item{'s' if count != 1 else ''})"
                    )
                    if norm_value:
                        limit = count if max_list_items is None else max(0, max_list_items)
                        item_prefix = f"{prefix}  "
                        for idx, item in enumerate(norm_value[:limit]):
                            try:
                                norm_item = _normalize_value(item, max_len=max_len)
                                if isinstance(norm_item, (dict, list)):
                                    lines.append(f"{item_prefix}├── [{idx}]:")
                                    lines.append(
                                        format_dict_tree(
                                            norm_item,
                                            indent + 2,
                                            max_len=max_len,
                                            max_list_items=max_list_items,
                                        )
                                    )
                                else:
                                    formatted = _format_scalar(norm_item, max_len=max_len)
                                    lines.append(f"{item_prefix}├── [{idx}]: {formatted}")
                            except Exception as exc:
                                logger.warning(
                                    "Eintrag %s[%s] fehlgeschlagen: %s",
                                    key_label,
                                    idx,
                                    exc,
                                )
                                lines.append(
                                    _format_warning_line(
                                        item_prefix, f"[{idx}]", exc, max_len=max_len
                                    )
                                )
                        remaining = count - limit
                        if remaining > 0:
                            lines.append(
                                f"{item_prefix}└── ... (+{remaining} more item{'s' if remaining != 1 else ''})"
                            )
                else:
                    formatted = _format_scalar(norm_value, max_len=max_len)
                    lines.append(f"{prefix}├── {key_label}: {formatted}")
            except Exception as exc:
                logger.warning("Key '%s' in format_dict_tree fehlgeschlagen: %s", key_label, exc)
                lines.append(
                    _format_warning_line(prefix, key_label, exc, max_len=max_len)
                )
        return "\n".join(lines)

    # Fallback, falls data selbst ein einzelner Skalar/Wert war
    return f"{prefix}{_format_scalar(data, max_len=max_len)}"