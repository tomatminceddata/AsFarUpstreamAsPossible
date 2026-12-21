#!/usr/bin/env python3
"""
link_key.py — one identity per article: its normalised URL.

    lower(scheme) + "://" + lower(host) + path without trailing "/" + ("?" + query)

The path is NOT lowercased: paths are case-sensitive, and lowercasing them would
make different articles collide. The fragment (#...) is dropped.
Imported by step3_load_articles.py and step3_load_graph.py, so both build the
same key.
"""

from __future__ import annotations

from urllib.parse import urlsplit

__all__ = ["link_key", "normalise_url"]


def link_key(url: str | None) -> str:
    """Lowercase scheme and host; strip the trailing slash. Leave the path alone."""
    s = urlsplit((url or "").strip())
    query = f"?{s.query}" if s.query else ""
    return f"{s.scheme.lower()}://{s.netloc.lower()}{s.path.rstrip('/')}{query}"


# the name the loaders call it by
normalise_url = link_key
