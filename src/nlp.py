"""spaCy helpers executed inside Spark Python workers.

Kept in its own module (shipped with `addPyFile`) so the spaCy model is loaded
once per worker process and cached, instead of being pickled with every task.
"""

from __future__ import annotations

import re
from functools import lru_cache
from typing import Iterable

# Pipes NER does not need; disabling them makes spaCy several times faster.
_DISABLED_PIPES = ["parser", "lemmatizer", "tagger", "attribute_ruler", "senter"]
_URL_RE = re.compile(r"https?://\S+|www\.\S+")
_WS_RE = re.compile(r"\s+")
_SEP = "␟"  # "label<SEP>text" encoding for passing (label, text) pairs through Arrow


@lru_cache(maxsize=4)
def get_nlp(model: str):
    import spacy

    return spacy.load(model, disable=_DISABLED_PIPES)


def clean_text(text: str) -> str:
    text = _URL_RE.sub(" ", text or "")
    return _WS_RE.sub(" ", text).strip()


def normalize_entity(text: str) -> str:
    text = _WS_RE.sub(" ", text).strip(" \"'`*_-.,:;!?()[]{}")
    if text.lower().startswith("the "):
        text = text[4:]
    if text.endswith(("'s", "’s")):
        text = text[:-2]
    return text.strip()


def extract_entities(
    texts: Iterable[str], model: str, labels: frozenset[str], batch_size: int = 64
) -> list[list[str]]:
    """Return, for each text, a list of "LABEL<SEP>entity" strings."""
    nlp = get_nlp(model)
    cleaned = [clean_text(t)[:5000] for t in texts]  # cap very long comments
    results: list[list[str]] = []
    for doc in nlp.pipe(cleaned, batch_size=batch_size):
        found = []
        for ent in doc.ents:
            if labels and ent.label_ not in labels:
                continue
            name = normalize_entity(ent.text)
            if len(name) < 2 or not any(c.isalpha() for c in name):
                continue
            found.append(f"{ent.label_}{_SEP}{name}")
        results.append(found)
    return results
