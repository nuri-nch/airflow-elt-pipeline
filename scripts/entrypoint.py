# scripts/entrypoint.py
import os, json
from pathlib import Path
from scripts.extractors import (
    APIConfig, APIClient,
    ScrapeConfig, WebScraper,
    to_jsonl, to_parquet
)

RAW_DIR = Path(os.environ.get("RAW_DIR", "data/raw"))
RAW_DIR.mkdir(parents=True, exist_ok=True)

MODE = os.environ.get("MODE", "api")  # "api" o "scrape"
WRITE_PARQUET = os.environ.get("WRITE_PARQUET", "true").lower() == "true"

def run_api():
    cfg = APIConfig(
        base_url=os.environ.get("API_BASE_URL", "https://api.ejemplo.com"),
        endpoint=os.environ.get("API_ENDPOINT", "/v1/listings"),
        method=os.environ.get("API_METHOD", "GET"),
        params=json.loads(os.environ.get("API_PARAMS", '{"city":"mendoza","limit":10}')),
        headers=json.loads(os.environ.get("API_HEADERS", "{}")),
        pagination_param=os.environ.get("API_PAGINATION_PARAM", "page") or None,
        page_start=int(os.environ.get("API_PAGE_START", "1")),
        page_limit=int(os.environ.get("API_PAGE_LIMIT", "2")) if os.environ.get("API_PAGE_LIMIT") else None,
    )
    client = APIClient(cfg, timeout=30, retries=3)
    # Para probar sin internet (mock). Con API real: descomenta la línea de fetch.
    # items = client.fetch()
    items = [{"id": 1, "price": 100}, {"id": 2, "price": 150}]
    to_jsonl(str(RAW_DIR / "api_data.jsonl"), items)
    if WRITE_PARQUET:
        to_parquet(str(RAW_DIR / "api_data.parquet"), items)
    print("✅ API: datos guardados en", RAW_DIR)

def run_scrape():
    cfg = ScrapeConfig(
        url=os.environ.get("SCRAPE_URL", "https://www.ejemplo.com/listings"),
        css_item_selector=os.environ.get("SCRAPE_ITEM_SELECTOR", ".card"),
        fields=json.loads(os.environ.get("SCRAPE_FIELDS", '{"title":".card-title","price":".card-price"}'))
    )
    scraper = WebScraper(cfg)
    # Mock HTML para correr sin internet
    html = """
    <html><body>
    <div class="card"><div class="card-title">Depto Centro</div><div class="card-price">$100</div></div>
    <div class="card"><div class="card-title">Casa Parque</div><div class="card-price">$150</div></div>
    </body></html>
    """
    items = scraper.parse_items(html)
    to_jsonl(str(RAW_DIR / "scrape_data.jsonl"), items)
    print("✅ SCRAPE: datos guardados en", RAW_DIR)

if __name__ == "__main__":
    if MODE == "api":
        run_api()
    elif MODE == "scrape":
        run_scrape()
    else:
        raise SystemExit("MODE inválido. Usa 'api' o 'scrape'.")
