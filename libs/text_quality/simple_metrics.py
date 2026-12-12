import math
import re
from typing import Any

_WORD_RE = re.compile(r"[A-Za-zÄÖÜäöüß]+", re.UNICODE)
_TOKEN_RE = re.compile(r"\S+", re.UNICODE)
_ALNUM_TOKEN_RE = re.compile(r"^[A-Za-zÄÖÜäöüß0-9_-]+$", re.UNICODE)
_CONSONANT_RUN_RE = re.compile(r"[bcdfghjklmnpqrstvwxyzBCDFGHJKLMNPQRSTVWXYZ]{5,}")


def _round_ratio(numerator: float, denominator: float, digits: int = 4) -> float:
    if denominator <= 0:
        return 0.0
    return round(numerator / denominator, digits)


def compute_simple_text_metrics(text: str) -> dict[str, Any]:
    """
    Berechnet einfache, deterministische Kennzahlen zur Text- und Salat-Erkennung
    auf einem beliebigen String. Führt keine harten Filter-Entscheidungen aus.
    """
    cleaned = text or ""
    non_whitespace_chars = [ch for ch in cleaned if not ch.isspace()]
    total_non_ws = len(non_whitespace_chars)

    if total_non_ws == 0:
        return {
            "char_count": len(cleaned),
            "non_whitespace_chars": 0,
            "word_count": 0,
            "token_count": 0,
            "alpha_ratio": 0.0,
            "digit_ratio": 0.0,
            "punctuation_ratio": 0.0,
            "replacement_char_count": 0,
            "replacement_char_ratio": 0.0,
            "control_char_count": 0,
            "avg_word_length": 0.0,
            "short_word_ratio": 0.0,
            "long_word_ratio": 0.0,
            "consonant_cluster_ratio": 0.0,
            "alnum_token_ratio": 0.0,
            "plausibility_score": 0.0,
            "flags": ["empty_text"],
        }

    alpha_count = sum(1 for ch in non_whitespace_chars if ch.isalpha())
    digit_count = sum(1 for ch in non_whitespace_chars if ch.isdigit())
    replacement_count = sum(1 for ch in cleaned if ch == "\ufffd")
    control_count = sum(
        1 for ch in cleaned if ord(ch) < 32 and ch not in ("\n", "\r", "\t")
    )
    punct_count = max(0, total_non_ws - alpha_count - digit_count)

    words = _WORD_RE.findall(cleaned)
    tokens = _TOKEN_RE.findall(cleaned)
    word_count = len(words)
    token_count = len(tokens)

    word_lengths = [len(w) for w in words]
    avg_word_length = (
        round(sum(word_lengths) / word_count, 2) if word_count > 0 else 0.0
    )
    short_words = sum(1 for length in word_lengths if length <= 2)
    long_words = sum(1 for length in word_lengths if length >= 18)

    consonant_cluster_words = sum(1 for w in words if _CONSONANT_RUN_RE.search(w))
    alnum_tokens = sum(1 for tok in tokens if _ALNUM_TOKEN_RE.match(tok))

    alpha_ratio = _round_ratio(alpha_count, total_non_ws)
    digit_ratio = _round_ratio(digit_count, total_non_ws)
    punctuation_ratio = _round_ratio(punct_count, total_non_ws)
    replacement_char_ratio = _round_ratio(replacement_count, total_non_ws)
    short_word_ratio = _round_ratio(short_words, word_count)
    long_word_ratio = _round_ratio(long_words, word_count)
    consonant_cluster_ratio = _round_ratio(consonant_cluster_words, word_count)
    alnum_token_ratio = _round_ratio(alnum_tokens, token_count)

    # Heuristischer Plausibilitäts-Score im Bereich [0.0, 1.0]:
    # Belohnt lesbaren Buchstabenanteil und normale Wortlängen, straft Ersatzzeichen,
    # extrem hohe Sonderzeichenanteile, viele 1-2-Zeichen-Fragmente und Konsonantenhaufen ab.
    score = (
        0.55 * min(1.0, alpha_ratio / 0.65)
        + 0.20 * min(1.0, word_count / 12.0)
        + 0.15 * max(0.0, 1.0 - short_word_ratio)
        + 0.10 * max(0.0, 1.0 - consonant_cluster_ratio)
    )
    score -= min(0.5, replacement_char_ratio * 10.0)
    if punctuation_ratio > 0.45:
        score -= min(0.3, (punctuation_ratio - 0.45) * 0.8)
    if control_count > 0:
        score -= 0.15

    plausibility_score = round(max(0.0, min(1.0, score)), 4)
    if not math.isfinite(plausibility_score):
        plausibility_score = 0.0

    flags: list[str] = []
    if word_count < 4 or total_non_ws < 25:
        flags.append("very_short")
    if replacement_count > 0:
        flags.append("replacement_chars")
    if control_count > 0:
        flags.append("control_chars")
    if punctuation_ratio > 0.45:
        flags.append("high_punctuation")
    if short_word_ratio > 0.55 and word_count >= 5:
        flags.append("fragmented_words")
    if consonant_cluster_ratio > 0.20:
        flags.append("consonant_clusters")
    if plausibility_score < 0.45:
        flags.append("low_plausibility")

    return {
        "char_count": len(cleaned),
        "non_whitespace_chars": total_non_ws,
        "word_count": word_count,
        "token_count": token_count,
        "alpha_ratio": alpha_ratio,
        "digit_ratio": digit_ratio,
        "punctuation_ratio": punctuation_ratio,
        "replacement_char_count": replacement_count,
        "replacement_char_ratio": replacement_char_ratio,
        "control_char_count": control_count,
        "avg_word_length": avg_word_length,
        "short_word_ratio": short_word_ratio,
        "long_word_ratio": long_word_ratio,
        "consonant_cluster_ratio": consonant_cluster_ratio,
        "alnum_token_ratio": alnum_token_ratio,
        "plausibility_score": plausibility_score,
        "flags": flags,
    }
