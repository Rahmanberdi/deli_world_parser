import asyncio
import aiohttp
import pandas as pd
import json
import logging
import time
from bs4 import BeautifulSoup
from urllib.parse import urljoin
from typing import List, Dict, Optional
from tqdm.asyncio import tqdm

# Silence verbose logs so the progress bar stays clean
logging.basicConfig(level=logging.ERROR)
logger = logging.getLogger(__name__)


class DeliWorldTurbo:
    def __init__(self, base_url="https://www.deliworld.com", concurrency=20, max_retries=3):
        self.base_url = base_url
        self.concurrency = concurrency
        self.max_retries = max_retries
        self.semaphore = asyncio.Semaphore(concurrency)
        self.headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36'
        }

    async def fetch_with_retry(self, session: aiohttp.ClientSession, url: str) -> Optional[str]:
        for attempt in range(self.max_retries):
            async with self.semaphore:
                try:
                    async with session.get(url, timeout=15) as response:
                        if response.status == 200:
                            return await response.text()
                        if response.status in [429, 500, 502, 503, 504]:
                            await asyncio.sleep((2 ** attempt) + (time.time() % 1))
                            continue
                        return None
                except (aiohttp.ClientError, asyncio.TimeoutError):
                    await asyncio.sleep(2 ** attempt)
        return None

    def parse_item(self, html: str, url: str) -> Dict:
        soup = BeautifulSoup(html, 'lxml')

        # 1. Image Extraction Logic
        image_elements = soup.select('img[itemprop="image"], .product-image img, .gallery-resource img, .MagicZoom img')
        image_urls = []
        for img in image_elements:
            src = img.get('src') or img.get('data-src') or img.get('data-lazy')
            if src:
                image_urls.append(urljoin(self.base_url, src))

        # Remove duplicates while preserving order
        image_urls = list(dict.fromkeys(image_urls))

        # 2. Specs Extraction
        specs = {}
        for tr in soup.select('table tr, .product-specs tr'):
            cols = tr.select('th, td')
            if len(cols) >= 2:
                key = cols[0].get_text(strip=True)
                val = cols[1].get_text(strip=True)
                if key: specs[key] = val

        return {
            'url': url,
            'name': (soup.select_one('h1, .product-name') or soup.select_one('title')).get_text(strip=True),
            'sku': (soup.select_one('.sku, [itemprop="sku"]') or soup.select_one('.product-sku')).get_text(
                strip=True) if soup.select_one('.sku, .product-sku, [itemprop="sku"]') else "N/A",
            'category': [li.get_text(strip=True) for li in soup.select('.breadcrumb li, .breadcrumbs span') if
                         li.get_text(strip=True)],
            'main_image': image_urls[0] if image_urls else None,
            'all_images': image_urls,
            'specifications': specs,
            'scraped_at': time.strftime("%Y-%m-%d %H:%M:%S")
        }

    async def run(self):
        async with aiohttp.ClientSession(headers=self.headers) as session:
            # Step 1: Discover
            print("🔍 Fetching Sitemap...")
            sitemap_html = await self.fetch_with_retry(session, urljoin(self.base_url, "/sitemap.html"))
            if not sitemap_html: return

            soup = BeautifulSoup(sitemap_html, 'lxml')
            urls = list(set([urljoin(self.base_url, a['href']) for a in soup.find_all('a', href=True)
                             if any(p in a['href'] for p in ['/product/', '/products/'])]))

            print(f"🚀 Found {len(urls)} products. Starting Async Scrape...")

            # Step 2: Concurrent Fetch
            tasks = [self.fetch_with_retry(session, url) for url in urls]
            raw_results = await tqdm.gather(*tasks, desc="Progress", unit="page")

            # Step 3: Parse
            final_data = [self.parse_item(html, urls[i]) for i, html in enumerate(raw_results) if html]

            # Step 4: Double Save (CSV & JSON)
            # Save JSON (Original Structure)
            with open("deli_data.json", "w", encoding='utf-8') as f:
                json.dump(final_data, f, ensure_ascii=False, indent=4)

            # Save CSV (Flattened for Excel)
            df = pd.DataFrame(final_data)
            for col in ['category', 'all_images', 'specifications']:
                df[col] = df[col].apply(lambda x: json.dumps(x, ensure_ascii=False))
            df.to_csv("deli_data.csv", index=False, encoding='utf-8-sig')

            print(f"\n✅ SUCCESS!")
            print(f"📁 JSON: deli_data.json ({len(final_data)} items)")
            print(f"📁 CSV:  deli_data.csv")


if __name__ == "__main__":
    parser = DeliWorldTurbo(concurrency=20)
    asyncio.run(parser.run())