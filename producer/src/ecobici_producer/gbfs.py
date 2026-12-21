"""Cliente GBFS: auto-discovery y descarga de feeds."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

log = logging.getLogger(__name__)


class GBFSError(RuntimeError):
    pass


@dataclass(frozen=True)
class FeedResponse:
    name: str
    last_updated: int
    ttl: int
    data: dict[str, Any]


def _session() -> requests.Session:
    retry = Retry(
        total=5,
        backoff_factor=1.0,  # 1s, 2s, 4s, 8s...
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
        respect_retry_after_header=True,
    )
    s = requests.Session()
    s.mount("https://", HTTPAdapter(max_retries=retry))
    s.mount("http://", HTTPAdapter(max_retries=retry))
    s.headers.update({"User-Agent": "ecobici-streaming/0.1 (portfolio project)"})
    return s


def resolve_feeds(discovery: dict[str, Any], language: str) -> dict[str, str]:
    """Devuelve {nombre_feed: url} a partir del gbfs.json.

    GBFS 1.x/2.x agrupa los feeds por idioma (data.<lang>.feeds); GBFS 3.0
    los pone directo en data.feeds. Si el idioma pedido no existe, usa el primero.
    """
    data = discovery.get("data")
    if not isinstance(data, dict):
        raise GBFSError("gbfs.json sin objeto 'data'")

    if "feeds" in data:  # GBFS 3.0
        feeds = data["feeds"]
    else:
        if not data:
            raise GBFSError("gbfs.json sin idiomas")
        lang = language if language in data else next(iter(data))
        if lang != language:
            log.warning("Idioma %r no disponible; usando %r", language, lang)
        feeds = data[lang].get("feeds", [])

    resolved = {f["name"]: f["url"] for f in feeds if "name" in f and "url" in f}
    if not resolved:
        raise GBFSError("gbfs.json no lista ningún feed")
    return resolved


class GBFSClient:
    def __init__(self, discovery_url: str, language: str = "es", timeout: float = 10.0):
        self.discovery_url = discovery_url
        self.language = language
        self.timeout = timeout
        self._http = _session()
        self._feeds: dict[str, str] = {}

    def _get_json(self, url: str) -> dict[str, Any]:
        resp = self._http.get(url, timeout=self.timeout)
        resp.raise_for_status()
        return resp.json()

    def discover(self) -> dict[str, str]:
        self._feeds = resolve_feeds(self._get_json(self.discovery_url), self.language)
        log.info("Feeds descubiertos: %s", ", ".join(sorted(self._feeds)))
        return self._feeds

    def reset(self) -> None:
        self._feeds = {}

    def fetch(self, name: str) -> FeedResponse:
        if not self._feeds:
            self.discover()
        url = self._feeds.get(name)
        if url is None:
            raise GBFSError(f"El sistema no publica el feed {name!r}")
        payload = self._get_json(url)
        return FeedResponse(
            name=name,
            last_updated=int(payload.get("last_updated", 0)),
            ttl=int(payload.get("ttl", 0)),
            data=payload.get("data", {}),
        )
