#!/usr/bin/env python3
"""Linter determinístico do português técnico simplificado.

Uso: lint.py [--strict] arquivo.md [...]
Sai com 1 quando há erro. Com --strict, aviso também reprova.
"""
import re
import sys
import unicodedata

MAX_WORDS = 25
MAX_SENTENCES = 5

BANNED_WORDS = {
    "utilizar": "usar", "utiliza": "usa", "utilizado": "usado", "utilizando": "usando",
    "utilização": "uso", "realizar": "fazer", "efetuar": "fazer", "visando": "para",
    "robusto": "(corte)", "robusta": "(corte)", "poderoso": "(corte)", "poderosa": "(corte)",
    "extremamente": "(corte)", "simplesmente": "(corte)", "basicamente": "(corte)",
    "obviamente": "(corte)", "facilmente": "(corte)", "através": "por / com",
    "alavancar": "usar", "outrossim": "(corte)", "supracitado": "(repita o nome)",
}
BANNED_PHRASES = {
    "com o objetivo de": "para", "a fim de": "para", "no intuito de": "para",
    "devido ao fato de": "porque", "é importante notar que": "(corte)",
    "vale ressaltar": "(corte)", "no que diz respeito a": "sobre",
    "uma vez que": "porque", "de forma a": "para",
}
PASSIVE_VOICE = re.compile(
    r"\b(é|são|foi|foram|será|serão|seja|sejam|ser)\s+(\w+(?:ado|ada|ados|adas|ido|ida|idos|idas))\b", re.I)
GERUND_CHAIN = re.compile(r"\b(\w+(?:ando|endo|indo))\b.{0,40}\b(\w+(?:ando|endo|indo))\b", re.I)
ABBREVIATIONS = re.compile(r"\b(ex|etc|sr|sra|dr|dra|nº|p|pág|vs|aprox)\.", re.I)


def is_emoji(c):
    return unicodedata.category(c) == "So" and ord(c) > 0x2BFF or 0x1F000 <= ord(c) <= 0x1FAFF


def blocks(text):
    """Devolve (linha, tipo, texto) para cada parágrafo ou item de lista."""
    lines = text.split("\n")
    i, n = 0, len(lines)
    if n and lines[0].strip() == "---":
        i = 1
        while i < n and lines[i].strip() != "---":
            i += 1
        i += 1
    fence, in_comment, current, start = None, False, [], 0

    def flush():
        nonlocal current
        if current:
            yield start, " ".join(current)
        current = []

    while i < n:
        raw = lines[i]
        s = raw.strip()
        i += 1
        if fence:
            if s.startswith(fence) and not s.strip(fence[0]):
                fence = None
            continue
        m = re.match(r"^(`{3,}|~{3,})", s)
        if m:
            yield from flush()
            fence = m.group(1)
            continue
        if in_comment or s.startswith("<!--"):
            yield from flush()
            in_comment = "-->" not in s
            continue
        if not s or s.startswith(("#", "|", "<", "---", "[!", "![")):
            yield from flush()
            if s.startswith("|") and not re.match(r"^[|\s:-]+$", s):
                for cell in re.split(r"(?<!\\)\|", s.strip("|")):
                    yield i, cell.strip()
            elif s.startswith("#"):
                yield i, s.lstrip("# ")
            continue
        item = re.match(r"^(?:[-*+]|\d+[.)])\s+(.*)$", s)
        if item:
            yield from flush()
            start, current = i, [re.sub(r"^\[[ x]\]\s*", "", item.group(1))]
            continue
        s = re.sub(r"^>\s?", "", s)
        if not current:
            start = i
        current.append(s)
    yield from flush()


def strip_markup(t):
    t = re.sub(r"`[^`]*`", "código", t)
    t = re.sub(r"!?\[([^\]]*)\]\([^)]*\)", r"\1", t)
    t = re.sub(r"https?://\S+", "endereço", t)
    return re.sub(r"[*_]{1,3}(\S(?:.*?\S)?)[*_]{1,3}", r"\1", t)


def sentences(t):
    t = ABBREVIATIONS.sub(lambda m: m.group(0)[:-1], t)
    t = re.sub(r"(\d)\.(\d)", r"\1,\2", t)
    return [f.strip() for f in re.split(r"(?<=[.!?:;])\s+", t) if f.strip()]


def check(path, text):
    errors, warnings = [], []
    for line, raw in blocks(text):
        t = strip_markup(raw)
        where = f"{path}:{line}"
        if "—" in t or "–" in t:
            errors.append(f"{where}: travessão ou meia-risca")
        if any(is_emoji(c) for c in t):
            errors.append(f"{where}: emoji")
        fs = sentences(t)
        for f in fs:
            words = re.findall(r"[\wÀ-ÿ][\wÀ-ÿ'/.-]*", f)
            if len(words) > MAX_WORDS:
                errors.append(f"{where}: frase com {len(words)} palavras: \"{f[:60]}...\"")
        finished = [f for f in fs if f[-1] in ".!?"]
        if len(finished) > MAX_SENTENCES:
            warnings.append(f"{where}: parágrafo com {len(finished)} frases")
        lowered = t.lower()
        for p in re.findall(r"[\wÀ-ÿ]+", lowered):
            if p in BANNED_WORDS:
                errors.append(f"{where}: \"{p}\" -> {BANNED_WORDS[p]}")
        for e, replacement in BANNED_PHRASES.items():
            if e in lowered:
                errors.append(f"{where}: \"{e}\" -> {replacement}")
        for m in PASSIVE_VOICE.finditer(t):
            warnings.append(f"{where}: voz passiva provável: \"{m.group(0)}\"")
        if GERUND_CHAIN.search(t):
            warnings.append(f"{where}: gerúndio em cadeia")
    return errors, warnings


def main(argv):
    strict = "--strict" in argv
    files = [a for a in argv if not a.startswith("--")]
    if not files:
        print(__doc__)
        return 2
    error_count = warning_count = 0
    for a in files:
        with open(a, encoding="utf-8") as f:
            errors, warnings = check(a, f.read())
        for e in errors:
            print("erro  ", e)
        for w in warnings:
            print("aviso ", w)
        error_count += len(errors)
        warning_count += len(warnings)
    print(f"{len(files)} arquivo(s), {error_count} erro(s), {warning_count} aviso(s)")
    return 1 if error_count or (strict and warning_count) else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
