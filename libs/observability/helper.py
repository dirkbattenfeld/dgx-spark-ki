# libs/observability/helper.py

from typing import Any, List, Optional


def _format_scalar(value: Any, max_len: int) -> str:
    """Formatiert einen skalaren Wert (str, int, float, bool, None) mit max_len-Begrenzung."""
    if isinstance(value, str):
        clean_value = value.replace("\r", "\\r").replace("\n", "\\n")
        limit = max(0, max_len)
        if len(clean_value) <= limit:
            return f'"{clean_value}"'
        return f'"{clean_value[:limit]}..." | (len={len(clean_value)})'
    if isinstance(value, (int, float, bool)) or value is None:
        return str(value)
    return type(value).__name__


def format_dict_tree(
    data: Any,
    indent: int = 0,
    max_len: int = 50,
    max_list_items: Optional[int] = None,
) -> str:
    """Erzeugt eine Baumstruktur-Textrepräsentation eines Dicts, einer Liste, eines Werts oder Objekts."""
    lines: List[str] = []
    prefix = "  " * indent

    # Pydantic-Modell oder Objekt mit __dict__ normalisieren
    if hasattr(data, "model_dump") and callable(data.model_dump):
        data = data.model_dump(mode="json")
    elif (
        hasattr(data, "__dict__")
        and not isinstance(data, (dict, list, tuple, set, str, int, float, bool))
        and data is not None
    ):
        data = vars(data)

    if isinstance(data, list):
        count = len(data)
        lines.append(f"{prefix}list({count} item{'s' if count != 1 else ''})")
        if data:
            limit = count if max_list_items is None else max(0, max_list_items)
            for idx, item in enumerate(data[:limit]):
                if isinstance(item, (dict, list)) or (
                    hasattr(item, "model_dump") and callable(item.model_dump)
                ):
                    lines.append(f"{prefix}├── [{idx}]:")
                    lines.append(
                        format_dict_tree(
                            item,
                            indent + 1,
                            max_len=max_len,
                            max_list_items=max_list_items,
                        )
                    )
                else:
                    formatted = _format_scalar(item, max_len=max_len)
                    lines.append(f"{prefix}├── [{idx}]: {formatted}")
            remaining = count - limit
            if remaining > 0:
                lines.append(
                    f"{prefix}└── ... (+{remaining} more item{'s' if remaining != 1 else ''})"
                )
        return "\n".join(lines)

    if isinstance(data, dict):
        for key, value in data.items():
            if hasattr(value, "model_dump") and callable(value.model_dump):
                value = value.model_dump(mode="json")
            elif (
                hasattr(value, "__dict__")
                and not isinstance(value, (dict, list, tuple, set, str, int, float, bool))
                and value is not None
            ):
                value = vars(value)

            if isinstance(value, dict):
                lines.append(f"{prefix}├── {key}:")
                lines.append(
                    format_dict_tree(
                        value,
                        indent + 1,
                        max_len=max_len,
                        max_list_items=max_list_items,
                    )
                )
            elif isinstance(value, list):
                count = len(value)
                lines.append(
                    f"{prefix}├── {key}: list({count} item{'s' if count != 1 else ''})"
                )
                if value:
                    limit = count if max_list_items is None else max(0, max_list_items)
                    item_prefix = f"{prefix}  "
                    for idx, item in enumerate(value[:limit]):
                        if isinstance(item, (dict, list)) or (
                            hasattr(item, "model_dump") and callable(item.model_dump)
                        ):
                            lines.append(f"{item_prefix}├── [{idx}]:")
                            lines.append(
                                format_dict_tree(
                                    item,
                                    indent + 2,
                                    max_len=max_len,
                                    max_list_items=max_list_items,
                                )
                            )
                        else:
                            formatted = _format_scalar(item, max_len=max_len)
                            lines.append(f"{item_prefix}├── [{idx}]: {formatted}")
                    remaining = count - limit
                    if remaining > 0:
                        lines.append(
                            f"{item_prefix}└── ... (+{remaining} more item{'s' if remaining != 1 else ''})"
                        )
            else:
                formatted = _format_scalar(value, max_len=max_len)
                lines.append(f"{prefix}├── {key}: {formatted}")

    return "\n".join(lines)
