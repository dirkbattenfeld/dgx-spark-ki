# libs/observability/helper.py

from typing import Any, List, Optional


def format_dict_tree(
    data: Any,
    indent: int = 0,
    max_len: int = 50,
    max_list_items: Optional[int] = None,
) -> str:
    """Erzeugt eine Baumstruktur-Textrepräsentation eines Dicts, einer Liste oder eines Objekts."""
    lines: List[str] = []
    prefix = "  " * indent

    # Falls ein Pydantic-Modell oder Objekt übergeben wird, in ein Dict überführen
    if hasattr(data, "model_dump") and callable(data.model_dump):
        data = data.model_dump(mode="json")
    elif hasattr(data, "__dict__") and not isinstance(data, (dict, list, str, int, float, bool)) and data is not None:
        data = vars(data)

    if isinstance(data, list):
        count = len(data)
        lines.append(f"{prefix}list({count} item{'s' if count != 1 else ''})")
        if data:
            limit = count if max_list_items is None else max(0, max_list_items)
            for idx, item in enumerate(data[:limit]):
                lines.append(f"{prefix}├── [{idx}]:")
                lines.append(
                    format_dict_tree(
                        item,
                        indent + 1,
                        max_len=max_len,
                        max_list_items=max_list_items,
                    )
                )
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
            elif hasattr(value, "__dict__") and not isinstance(value, (dict, list, str, int, float, bool)) and value is not None:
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
                    for idx, item in enumerate(value[:limit]):
                        lines.append(f"{prefix}  ├── [{idx}]:")
                        lines.append(
                            format_dict_tree(
                                item,
                                indent + 2,
                                max_len=max_len,
                                max_list_items=max_list_items,
                            )
                        )
                    remaining = count - limit
                    if remaining > 0:
                        lines.append(
                            f"{prefix}  └── ... (+{remaining} more item{'s' if remaining != 1 else ''})"
                        )
            elif isinstance(value, str):
                clean_value = value.replace("\r", "\\r").replace("\n", "\\n")
                if len(clean_value) <= max_len:
                    lines.append(f'{prefix}├── {key}: "{clean_value}"')
                else:
                    lines.append(
                        f'{prefix}├── {key}: "{clean_value[:max_len]}..." | (len={len(value)})'
                    )
            elif isinstance(value, (int, float, bool)) or value is None:
                lines.append(f"{prefix}├── {key}: {value}")
            else:
                lines.append(f"{prefix}├── {key}: {type(value).__name__}")

    return "\n".join(lines)

def format_dict_tree_alt(
    data,
    indent: int = 0,
    max_len: int = 50,
    max_list_items: Optional[int] = None,
) -> str:
    """Erzeugt eine Baumstruktur-Textrepräsentation eines Dicts oder einer Liste für Logger."""
    lines = []
    prefix = "  " * indent

    # Top-Level List-Handling
    if isinstance(data, list):
        count = len(data)
        lines.append(f"{prefix}list({count} item{'s' if count != 1 else ''})")
        if data:
            limit = count if max_list_items is None else max(0, max_list_items)
            shown_items = data[:limit]
            for idx, item in enumerate(shown_items):
                lines.append(f"{prefix}├── [{idx}]:")
                lines.append(
                    format_dict_tree(
                        item,
                        indent + 1,
                        max_len=max_len,
                        max_list_items=max_list_items,
                    )
                )
            remaining = count - len(shown_items)
            if remaining > 0:
                lines.append(
                    f"{prefix}└── ... (+{remaining} more item{'s' if remaining != 1 else ''})"
                )
        return "\n".join(lines)

    # Standard Dict-Handling
    if isinstance(data, dict):
        for key, value in data.items():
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
                    shown_items = value[:limit]
                    for idx, item in enumerate(shown_items):
                        lines.append(f"{prefix}  ├── [{idx}]:")
                        lines.append(
                            format_dict_tree(
                                item,
                                indent + 2,
                                max_len=max_len,
                                max_list_items=max_list_items,
                            )
                        )
                    remaining = count - len(shown_items)
                    if remaining > 0:
                        lines.append(
                            f"{prefix}  └── ... (+{remaining} more item{'s' if remaining != 1 else ''})"
                        )
            elif isinstance(value, str):
                # Echte Zeilenumbrüche maskieren, damit der Baum nicht bricht
                clean_value = value.replace("\r", "\\r").replace("\n", "\\n")
                length = len(clean_value)

                if length <= max_len:
                    lines.append(f'{prefix}├── {key}: "{clean_value}"')
                else:
                    truncated = clean_value[:max_len]
                    lines.append(f'{prefix}├── {key}: "{truncated}..." | (len={len(value)})')
            elif isinstance(value, (int, float, bool)) or value is None:
                lines.append(f"{prefix}├── {key}: {value}")
            else:
                lines.append(f"{prefix}├── {key}: {type(value).__name__}")

    return "\n".join(lines)


def format_dict_tree_alt2(data, indent=0, max_len=50) -> str:
    """Erzeugt eine Baumstruktur-Textrepräsentation eines Dicts oder einer Liste für Logger."""
    lines = []
    prefix = "  " * indent

    # Top-Level List-Handling
    if isinstance(data, list):
        count = len(data)
        lines.append(f"{prefix}list({count} item{'s' if count != 1 else ''})")
        if data:
            lines.append(f"{prefix}└── [item schema]:")
            lines.append(format_dict_tree(data[0], indent + 1, max_len=max_len))
        return "\n".join(lines)

    # Standard Dict-Handling
    if isinstance(data, dict):
        for key, value in data.items():
            if isinstance(value, dict):
                lines.append(f"{prefix}├── {key}:")
                lines.append(format_dict_tree(value, indent + 1, max_len=max_len))
            elif isinstance(value, list):
                count = len(value)
                lines.append(f"{prefix}├── {key}: list({count} item{'s' if count != 1 else ''})")
                if value:
                    lines.append(f"{prefix}  └── [item schema]:")
                    lines.append(format_dict_tree(value[0], indent + 2, max_len=max_len))
            elif isinstance(value, str):
                # Echte Zeilenumbrüche maskieren, damit der Baum nicht bricht
                clean_value = value.replace("\r", "\\r").replace("\n", "\\n")
                length = len(clean_value)
                
                if length <= max_len:
                    lines.append(f"{prefix}├── {key}: \"{clean_value}\"")
                else:
                    truncated = clean_value[:max_len]
                    lines.append(f"{prefix}├── {key}: \"{truncated}...\" | (len={len(value)})")
            elif isinstance(value, (int, float, bool)) or value is None:
                lines.append(f"{prefix}├── {key}: {value}")
            else:
                lines.append(f"{prefix}├── {key}: {type(value).__name__}")

    return "\n".join(lines)

