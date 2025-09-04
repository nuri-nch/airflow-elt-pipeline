

"""
extractors.py
Utilidades para extracción desde APIs y scraping web:
- Parametrización de endpoints/URLs
- Manejo de errores y reintentos
- Guardado local en JSONL/Parquet
"""

import time, json, logging
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional
import requests
from requests.adapters import HTTPAdapter, Retry
from urllib.parse import urljoin
from bs4 import BeautifulSoup
import pandas as pd

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOG = logging.getLogger("extractors")

# ---------- Helpers ----------
def _build_session(timeout: int = 30, retries: int = 3, backoff_factor: float = 0.5) -> requests.Session:
    s = requests.Session()
    retry = Retry(total=retries, backoff_factor=backoff_factor,
                  status_forcelist=[429, 500, 502, 503, 504])
    adapter = HTTPAdapter(max_retries=retry)
    s.mount("http://", adapter)
    s.mount("https://", adapter)
    s.headers.update({"User-Agent": "DataEng-Extractor/1.0"})
    return s

def to_jsonl(path: str, records: List[Dict[str, Any]]) -> None:
    with open(path, "w", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")

def to_parquet(path: str, records: List[Dict[str, Any]]) -> None:
    df = pd.DataFrame(records)
    df.to_parquet(path, index=False)

# ---------- API Client ----------
@dataclass
class APIConfig:
    base_url: str
    endpoint: str
    method: str = "GET"
    params: Dict[str, Any] = field(default_factory=dict)
    headers: Dict[str, str] = field(default_factory=dict)
    pagination_param: Optional[str] = None
    page_start: int = 1
    page_limit: Optional[int] = None
    json_path: Optional[List[str]] = None

class APIClient:
    def __init__(self, cfg: APIConfig, timeout: int = 30, retries: int = 3):
        self.cfg = cfg
        self.session = _build_session(timeout=timeout, retries=retries)

    def _full_url(self) -> str:
        return urljoin(self.cfg.base_url.rstrip("/") + "/", self.cfg.endpoint.lstrip("/"))

    def fetch(self) -> List[Dict[str, Any]]:
        url = self._full_url()
        params = dict(self.cfg.params)
        collected: List[Dict[str, Any]] = []
        page = self.cfg.page_start

        while True:
            if self.cfg.pagination_param:
                params[self.cfg.pagination_param] = page
            LOG.info(f"GET {url} params={params}")
            resp = self.session.request(self.cfg.method, url, params=params, headers=self.cfg.headers)
            resp.raise_for_status()
            payload = resp.json()

            items = payload.get("data") or payload.get("results") or payload
            if isinstance(items, list):
                collected.extend(items)

            if self.cfg.pagination_param:
                page += 1
                if self.cfg.page_limit and page > self.cfg.page_limit:
                    break
                if not items:
                    break
            else:
                break
        return collected

# ---------- Web Scraper ----------
@dataclass
class ScrapeConfig:
    url: str
    css_item_selector: Optional[str] = None
    fields: Dict[str, str] = field(default_factory=dict)

class WebScraper:
    def __init__(self, cfg: ScrapeConfig, timeout: int = 30, retries: int = 3):
        self.cfg = cfg
        self.session = _build_session(timeout=timeout, retries=retries)

    def fetch_html(self) -> str:
        LOG.info(f"GET {self.cfg.url}")
        r = self.session.get(self.cfg.url)
        r.raise_for_status()
        return r.text

    def parse_items(self, html: str) -> List[Dict[str, Any]]:
        soup = BeautifulSoup(html, "html.parser")
        items: List[Dict[str, Any]] = []
        for el in soup.select(self.cfg.css_item_selector):
            rec = {}
            for field, selector in self.cfg.fields.items():
                node = el.select_one(selector)
                rec[field] = node.get_text(strip=True) if node else None
            items.append(rec)
        return items