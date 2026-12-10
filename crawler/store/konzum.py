
import datetime
import csv
import logging
import re
import time
import urllib.parse
from typing import Any, Generator, List

import httpx
from bs4 import BeautifulSoup

from crawler.store.models import Product, Store
from .base import BaseCrawler, CrawlerBlocked

logger = logging.getLogger(__name__)


class KonzumCrawler(BaseCrawler):
    """APIKON Konzum CSV compatibility update."""

    CHAIN = "konzum"
    BASE_URL = "https://www.konzum.hr"
    INDEX_URL = f"{BASE_URL}/cjenici"

    REQUEST_DELAY = 1.0
    RETRY_STATUS = BaseCrawler.RETRY_STATUS | {404}

    CSV_ATTEMPTS = 2
    SWEEP_ROUNDS = 6
    SWEEP_PAUSE = 15.0

    REQUEST_BUDGET = 800
    REQUEST_BUDGET_PER_LIST = 4
    MAX_INDEX_PAGES = 30

    ANCHOR_PRICE_DATE = datetime.date(2025, 5, 2)
    NEW_ANCHOR_PRICE_COLUMN = "BAZNA CIJENA"

    PRICE_MAP = {
        "price": ("MALOPRODAJNA CIJENA", False),
        "unit_price": ("CIJENA ZA JEDINICU MJERE", True),
        "special_price": (
            "MPC ZA VRIJEME POSEBNOG OBLIKA PRODAJE", False
        ),
        "best_price_30": (
            "NAJNIŽA CIJENA U POSLJEDNIH 30 DANA", False
        ),
        "anchor_price": (
            "SIDRENA CIJENA NA 2.5.2025", False
        ),
        "new_anchor_price": (
            NEW_ANCHOR_PRICE_COLUMN, False
        ),
    }

    FIELD_MAP = {
        "product": ("NAZIV PROIZVODA", True),
        "product_id": ("ŠIFRA PROIZVODA", True),
        "brand": ("MARKA PROIZVODA", False),
        "quantity": ("NETO KOLIČINA", False),
        "unit": ("JEDINICA MJERE", False),
        "barcode": ("BARKOD", False),
        "category": ("KATEGORIJA PROIZVODA", False),
        "special_sale_type": (
            "NAZIV POSEBNOG OBLIKA PRODAJE", False
        ),
    }

    BOOL_MAP = {
        "on_special": ("POSEBAN OBLIK PRODAJE", False),
    }

    REQUIRED_COLUMNS = [
        "MALOPRODAJNA CIJENA",
        "CIJENA ZA JEDINICU MJERE",
        (
            "SIDRENA CIJENA NA 2.5.2025",
            NEW_ANCHOR_PRICE_COLUMN,
        ),
        "NAZIV PROIZVODA",
        "ŠIFRA PROIZVODA",
        "MARKA PROIZVODA",
        "JEDINICA MJERE",
        "BARKOD",
    ]

    OPTIONAL_COLUMNS = [
        "NETO KOLIČINA",
        "KATEGORIJA PROIZVODA",
        "MPC ZA VRIJEME POSEBNOG OBLIKA PRODAJE",
        "NAJNIŽA CIJENA U POSLJEDNIH 30 DANA",
        "POSEBAN OBLIK PRODAJE",
        "NAZIV POSEBNOG OBLIKA PRODAJE",
    ]

    ADDRESS_PATTERN = re.compile(r"(.*) (\d{5}) (.*)")
    FILE_DATE_PREFIX = re.compile(r"^\d{8}-")

    def fix_product_data(
        self, data: dict[str, Any]
    ) -> dict[str, Any]:

        new_anchor_price = data.pop(
            "new_anchor_price", None
        )
        on_special = data.pop("on_special", None)

        data = super().fix_product_data(data)

        if (
            data.get("anchor_price") is None
            and new_anchor_price is not None
        ):
            data["anchor_price"] = new_anchor_price
            data["anchor_price_date"] = None

        on_sale = on_special or data.get(
            "special_sale_type"
        )

        if on_sale and data.get("special_price") is None:
            data["special_price"] = data["price"]

        return data

    def parse_index(self, content: str) -> list[str]:

        soup = BeautifulSoup(content, "html.parser")
        urls = []

        for link in soup.select("a[href]"):
            url = urllib.parse.urljoin(
                self.BASE_URL,
                str(link.get("href")),
            )

            if urllib.parse.urlparse(
                url
            ).path.lower().endswith(".csv"):
                urls.append(url)

        return list(set(urls))

    def parse_store_info(self, url: str) -> Store:

        logger.debug(
            f"Parsing store information from URL: {url}"
        )

        file_name = urllib.parse.unquote(
            urllib.parse.urlparse(url).path
        )

        title = self.FILE_DATE_PREFIX.sub(
            "",
            file_name.rsplit("/", 1)[-1],
        )

        if not title:
            raise ValueError(
                f"No file name found in URL: {url}"
            )

        logger.debug(f"Decoded title: {title}")

        parts = [
            part.strip() for part in title.split(",")
        ]

        if len(parts) < 6:
            raise ValueError(
                f"Invalid CSV title format: {title}"
            )

        store_type = parts[0].lower()

        if store_type == "internet":
            store_type = "webshop"

        store_id = (
            parts[2] if len(parts) == 6 else parts[3]
        )

        m = self.ADDRESS_PATTERN.match(
            parts[1]
            if len(parts) == 6
            else f"{parts[1]} {parts[2]}"
        )

        if not m:
            raise ValueError(
                f"Could not parse address from: {parts[1]}"
            )

        street_address = m.group(1).strip().title()
        zipcode = m.group(2).strip()
        city = m.group(3).strip().title()

        store = Store(
            chain=self.CHAIN,
            store_type=store_type,
            store_id=store_id,
            name=f"{self.CHAIN.capitalize()} {city}",
            street_address=street_address,
            zipcode=zipcode,
            city=city,
            items=[],
        )

        logger.info(
            f"Parsed store: {store.store_type}, "
            f"{store.street_address}, "
            f"{store.zipcode}, {store.city}"
        )

        return store

    def get_index(
        self, date: datetime.date
    ) -> list[str]:

        url = f"{self.INDEX_URL}?date={date:%Y-%m-%d}"

        csv_urls = []
        pages_read = 0
        pages_failed = 0

        for page in range(
            1, self.MAX_INDEX_PAGES + 1
        ):

            page_url = f"{url}&page={page}"

            try:
                content = self.fetch_text(page_url)

            except httpx.HTTPError as e:
                logger.error(
                    f"Index page {page} failed, "
                    f"continuing: {e}"
                )
                pages_failed += 1
                continue

            csv_urls_on_page = self.parse_index(
                content
            )

            if not csv_urls_on_page:
                break

            pages_read += 1
            csv_urls.extend(csv_urls_on_page)

        else:
            logger.warning(
                f"Stopped at index page "
                f"{self.MAX_INDEX_PAGES} without "
                f"reaching an empty page"
            )

        if not pages_read:
            raise ValueError(
                f"No index page could be read for {date}"
            )

        if pages_failed:
            logger.warning(
                f"Read {pages_read} index page(s) "
                f"and lost {pages_failed}"
            )

        return csv_urls

    # APIKON CSV FORMAT FIX
    # Supports comma, semicolon and tab delimiters.
    # Required column validation remains active.

    def get_store_prices(
        self, csv_url: str
    ) -> List[Product]:

        content = self.fetch_text(
            csv_url,
            attempts=self.CSV_ATTEMPTS,
        )

        content = content.lstrip("\ufeff")

        if not content.strip():
            raise ValueError("Empty Konzum CSV")

        header = content.splitlines()[0]
        delimiter = None

        for candidate in (";", ",", "\t"):

            columns = next(
                csv.reader(
                    [header],
                    delimiter=candidate,
                )
            )

            normalized = {
                column.strip().casefold()
                for column in columns
            }

            if {
                "naziv proizvoda",
                "šifra proizvoda",
                "maloprodajna cijena",
            }.issubset(normalized):

                delimiter = candidate
                break

        if delimiter is None:
            raise ValueError(
                "Unsupported Konzum CSV header format"
            )

        logger.info(
            "APIKON_KONZUM_CSV_DELIMITER=%r",
            delimiter,
        )

        return self.parse_csv(
            content,
            delimiter=delimiter,
        )

    def iter_stores(
        self, date: datetime.date
    ) -> Generator[Store, None, None]:

        csv_links = self.get_index(date)
        collected = 0

        pending: list[tuple[str, Store]] = []

        for url in csv_links:
            try:
                pending.append(
                    (url, self.parse_store_info(url))
                )
            except Exception as e:
                logger.error(
                    f"Error processing store from "
                    f"{url}: {e}",
                    exc_info=True,
                )

        sweeps = 0
        dropped = 0
        index_requests = self.requests_made

        budget = max(
            self.REQUEST_BUDGET,
            self.REQUEST_BUDGET_PER_LIST
            * len(pending),
        )

        while pending:

            if sweeps:
                logger.info(
                    f"Sweep {sweeps}/{self.SWEEP_ROUNDS}: "
                    f"retrying {len(pending)} price "
                    f"list(s) after {self.SWEEP_PAUSE:.0f}s"
                )

                time.sleep(self.SWEEP_PAUSE)

            stop = False
            missing: list[tuple[str, Store]] = []

            for i, (url, store) in enumerate(pending):

                if (
                    self.requests_made - index_requests
                    >= budget
                ):
                    missing.extend(pending[i:])
                    stop = True

                    logger.error(
                        f"Request budget of {budget} "
                        f"exhausted with {len(missing)} "
                        f"price list(s) unresolved"
                    )

                    break

                try:
                    products = self.get_store_prices(url)

                except CrawlerBlocked as e:

                    missing.extend(pending[i:])
                    stop = True

                    logger.error(
                        f"Stopping the sweep: {e}"
                    )

                    break

                except httpx.HTTPError as e:

                    if not self.is_retryable(e):
                        logger.warning(
                            f"Not retrying {url}: {e}"
                        )
                        dropped += 1
                        continue

                    logger.debug(
                        f"No price list from {url} "
                        f"this round: {e}"
                    )

                    missing.append((url, store))
                    continue

                except Exception as e:

                    logger.error(
                        f"Failed to parse price list "
                        f"from {url}: {e}",
                        exc_info=True,
                    )

                    dropped += 1
                    continue

                if not products:

                    logger.warning(
                        f"Dropping {url}: "
                        f"parsed no products"
                    )

                    dropped += 1
                    continue

                collected += 1

                yield store.model_copy(
                    update={"items": products}
                )

            pending = missing

            if stop or sweeps >= self.SWEEP_ROUNDS:
                break

            sweeps += 1

        spent = self.requests_made - index_requests

        if pending:
            logger.error(
                f"Gave up on {len(pending)} of "
                f"{len(csv_links)} price list(s) "
                f"after {sweeps} sweep(s) "
                f"and {spent} price list requests"
            )

        if dropped:
            logger.error(
                f"Dropped {dropped} of {len(csv_links)} "
                f"price list(s) as unrecoverable; "
                f"they were not retried"
            )

        logger.info(
            f"Collected {collected} of "
            f"{len(csv_links)} store(s) "
            f"in {spent} price list requests"
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)

    crawler = KonzumCrawler()
    stores = crawler.crawl(datetime.date.today())

    if stores:
        print(stores[0])

        if stores[0].items:
            print(stores[0].items[0])
    else:
        logger.error("No Konzum stores collected")
