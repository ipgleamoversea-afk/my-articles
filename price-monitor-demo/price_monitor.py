

```python
import argparse
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from decimal import Decimal
from html.parser import HTMLParser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
import sqlite3
from threading import Thread
from urllib.parse import urlsplit

import requests


class Rejected(Exception):
    pass


def money(value):
    # Reject ambiguous formatting, booleans, and non-finite values.
    if isinstance(value, bool) or not isinstance(value, (str, int, Decimal)):
        raise Rejected("price_format")
    if not re.fullmatch(r"[0-9]{1,12}(\.[0-9]{1,4})?", str(value)):
        raise Rejected("price_format")
    result = Decimal(str(value))
    if result <= 0:
        raise Rejected("price_not_positive")
    return result


class StructuredData(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.active = False
        self.parts = []
        self.blocks = []

    def handle_starttag(self, tag, attrs):
        if tag == "script":
            self.active = dict(attrs).get("type", "").lower() == "application/ld+json"
            self.parts = []

    def handle_data(self, data):
        if self.active:
            self.parts.append(data)

    def handle_endtag(self, tag):
        if tag == "script" and self.active:
            self.blocks.append("".join(self.parts))
            self.active = False


def nodes(value):
    if isinstance(value, list):
        for item in value:
            yield from nodes(item)
    elif isinstance(value, dict):
        yield value
        yield from nodes(value.get("@graph", []))


def has_type(value, name):
    types = value.get("@type", [])
    if not isinstance(types, list):
        types = [types]
    return any(t in (name, f"https://schema.org/{name}",
                     f"http://schema.org/{name}") for t in types)


def extract(html, sku, currency):
    parser = StructuredData()
    parser.feed(html)
    products = []
    for block in parser.blocks:
        try:
            data = json.loads(block, parse_float=Decimal)
        except (ValueError, RecursionError):
            raise Rejected("invalid_json_ld") from None
        products.extend(p for p in nodes(data)
                        if has_type(p, "Product") and p.get("sku") == sku)
    if len(products) != 1:
        raise Rejected("product_missing_or_ambiguous")
    offers = products[0].get("offers", [])
    offers = offers if isinstance(offers, list) else [offers]
    if len(offers) != 1 or not isinstance(offers[0], dict):
        raise Rejected("offer_missing_or_ambiguous")
    offer = offers[0]
    if not has_type(offer, "Offer"):
        raise Rejected("unsupported_offer_type")
    if offer.get("priceCurrency") != currency:
        raise Rejected("currency_mismatch")
    if offer.get("availability") not in (
            "https://schema.org/InStock", "http://schema.org/InStock"):
        raise Rejected("not_confirmed_in_stock")
    return money(offer.get("price"))


def url_ok(value):
    try:
        parsed = urlsplit(value)
        return (parsed.scheme in {"http", "https"} and bool(parsed.hostname)
                and parsed.port != 0)
    except ValueError:
        return False


def fetch(url, proxy):
    with requests.Session() as session:
        session.trust_env = False
        session.verify = os.environ.get("REQUESTS_CA_BUNDLE") or True
        proxies = {"http": proxy, "https": proxy} if proxy else {}
        with session.get(url, proxies=proxies, timeout=(5, 15),
                         allow_redirects=False, stream=True) as response:
            if response.status_code != 200:
                raise Rejected(f"http_{response.status_code}")
            kind = response.headers.get("Content-Type", "").split(";")[0].strip().lower()
            if kind != "text/html":
                raise Rejected("not_html")
            body = bytearray()
            for chunk in response.iter_content(16384):
                body.extend(chunk)
                if len(body) > 1024 * 1024:
                    raise Rejected("decoded_body_too_large")
            return body.decode("utf-8-sig"), len(body)


def record(db, source, sku, market, currency, price, threshold):
    # One writer at a time. Store only accepted observations.
    with closing(sqlite3.connect(db, timeout=5)) as con, con:
        con.execute("""CREATE TABLE IF NOT EXISTS observations (
            id INTEGER PRIMARY KEY, observed_at TEXT NOT NULL,
            source TEXT NOT NULL, sku TEXT NOT NULL, market TEXT NOT NULL,
            currency TEXT NOT NULL, price TEXT NOT NULL)""")
        con.execute("BEGIN IMMEDIATE")
        key = (source, sku, market, currency)
        previous = con.execute("""SELECT price, observed_at FROM observations
            WHERE source=? AND sku=? AND market=? AND currency=?
            ORDER BY id DESC LIMIT 1""", key).fetchone()
        before = Decimal(previous[0]) if previous else None
        delta = ((price - before) / before * 100) if before else None
        now = datetime.now(timezone.utc).isoformat()
        con.execute("""INSERT INTO observations
            (observed_at, source, sku, market, currency, price)
            VALUES (?, ?, ?, ?, ?, ?)""", (now, *key, str(price)))
    return {"price": str(price), "currency": currency,
            "previous_price": str(before) if before is not None else None,
            "previous_observed_at": previous[1] if previous else None,
            "change_pct": f"{delta:.2f}" if delta is not None else None,
            "signal": "baseline" if delta is None else (
                "alert" if abs(delta) >= threshold and delta != 0 else "observed")}


@contextmanager
def demo_page(price):
    product = {"@context": "https://schema.org", "@type": "Product",
               "sku": "SKU-001", "offers": {"@type": "Offer",
               "price": str(price), "priceCurrency": "USD",
               "availability": "https://schema.org/InStock"}}
    body = ('<html><script type="application/ld+json">' +
            json.dumps(product) + '</script></html>').encode()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/product":
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    worker = Thread(target=server.serve_forever, daemon=True)
    worker.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/product"
    finally:
        server.shutdown()
        server.server_close()
        worker.join()


def run(args):
    threshold = money(args.threshold)
    if threshold > 100:
        raise Rejected("threshold_above_100")
    if args.demo:
        with demo_page(money(args.demo_price)) as url:
            html, size = fetch(url, None)
        source, sku, market, currency = "demo://SKU-001", "SKU-001", "US-demo", "USD"
    else:
        url, proxy, sku, market, currency = (
            os.environ.get(k, "") for k in
            ("TARGET_URL", "PROXY_URL", "EXPECTED_SKU", "MARKET_KEY", "EXPECTED_CURRENCY"))
        if not (url_ok(url) and url_ok(proxy) and sku and market
                and re.fullmatch(r"[A-Z]{3}", currency)):
            raise Rejected("missing_or_invalid_configuration")
        if urlsplit(url).username is not None:
            raise Rejected("target_credentials_not_supported")
        html, size = fetch(url, proxy)
        source = url
    price = extract(html, sku, currency)
    result = record(args.db, source, sku, market, currency, price, threshold)
    result["decoded_html_bytes"] = size
    print(json.dumps(result))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--demo", action="store_true")
    parser.add_argument("--demo-price", default="49.90")
    parser.add_argument("--threshold", default="5")
    parser.add_argument("--db", default="prices.sqlite3")
    args = parser.parse_args()
    try:
        run(args)
        return 0
    except Rejected as error:
        print(json.dumps({"status": "rejected", "reason": str(error)}))
    except requests.exceptions.RequestException:
        print('{"status":"rejected","reason":"network_or_proxy_failure"}')
    except (UnicodeError, ValueError, RecursionError):
        print('{"status":"rejected","reason":"invalid_input_or_document"}')
    except (OSError, sqlite3.Error):
        print('{"status":"rejected","reason":"local_io_failure"}')
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
```
