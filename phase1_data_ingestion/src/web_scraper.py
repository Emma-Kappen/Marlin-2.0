"""
Web Scraping Module
Handles scraping of marine data from web sources using BeautifulSoup.
"""

import logging
from typing import List, Dict, Any
import requests
from bs4 import BeautifulSoup
from urllib.parse import urljoin, urlparse
import time

logger = logging.getLogger(__name__)


class WebScraper:
    """Scrape marine data from web sources."""

    def __init__(self, timeout: int = 10, rate_limit: float = 1.0):
        """
        Initialize web scraper.
        
        Args:
            timeout: Request timeout in seconds
            rate_limit: Delay between requests in seconds (for politeness)
        """
        self.timeout = timeout
        self.rate_limit = rate_limit
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Marine Data Ingestion Bot)'
        })

    def scrape_page(self, url: str) -> Dict[str, Any]:
        """
        Scrape a single web page.
        
        Args:
            url: URL to scrape
            
        Returns:
            Dictionary containing extracted data
        """
        try:
            response = self.session.get(url, timeout=self.timeout)
            response.raise_for_status()

            soup = BeautifulSoup(response.content, 'html.parser')

            extracted_data = {
                "url": url,
                "title": soup.title.string if soup.title else "",
                "text": self._extract_text(soup),
                "tables": self._extract_tables(soup),
                "links": self._extract_links(soup, url),
                "metadata": self._extract_metadata(soup)
            }

            logger.info(f"Successfully scraped {url}")
            return extracted_data

        except requests.RequestException as e:
            logger.error(f"Error scraping {url}: {str(e)}")
            return {"url": url, "error": str(e)}

    def _extract_text(self, soup: BeautifulSoup) -> str:
        """Extract main text content from page."""
        # Remove script and style elements
        for script in soup(["script", "style"]):
            script.decompose()
        
        text = soup.get_text()
        # Clean up whitespace
        lines = (line.strip() for line in text.splitlines())
        chunks = (phrase.strip() for line in lines for phrase in line.split("  "))
        return '\n'.join(chunk for chunk in chunks if chunk)

    def _extract_tables(self, soup: BeautifulSoup) -> List[List[List[str]]]:
        """Extract all tables from page."""
        tables = []
        for table in soup.find_all('table'):
            rows = []
            for tr in table.find_all('tr'):
                cells = []
                for td in tr.find_all(['td', 'th']):
                    cells.append(td.get_text(strip=True))
                if cells:
                    rows.append(cells)
            if rows:
                tables.append(rows)
        return tables

    def _extract_links(self, soup: BeautifulSoup, base_url: str) -> List[Dict[str, str]]:
        """Extract all links from page."""
        links = []
        for a in soup.find_all('a', href=True):
            url = urljoin(base_url, a['href'])
            links.append({
                "text": a.get_text(strip=True),
                "url": url
            })
        return links

    def _extract_metadata(self, soup: BeautifulSoup) -> Dict[str, str]:
        """Extract metadata from page."""
        metadata = {}
        
        # Extract common meta tags
        for meta in soup.find_all('meta'):
            name = meta.get('name') or meta.get('property')
            content = meta.get('content', '')
            if name and content:
                metadata[name] = content

        return metadata

    def scrape_multiple(self, urls: List[str]) -> List[Dict[str, Any]]:
        """
        Scrape multiple URLs with rate limiting.
        
        Args:
            urls: List of URLs to scrape
            
        Returns:
            List of extracted data dictionaries
        """
        results = []
        for i, url in enumerate(urls):
            result = self.scrape_page(url)
            results.append(result)
            
            # Rate limiting (except after last URL)
            if i < len(urls) - 1:
                time.sleep(self.rate_limit)

        logger.info(f"Scraped {len(results)} pages")
        return results

    def follow_links(self, start_url: str, max_depth: int = 2, 
                    max_pages: int = 10, domain_only: bool = True) -> List[Dict[str, Any]]:
        """
        Follow links from a starting URL (crawl).
        
        Args:
            start_url: Starting URL
            max_depth: Maximum crawl depth
            max_pages: Maximum number of pages to crawl
            domain_only: Only follow links on same domain
            
        Returns:
            List of scraped pages
        """
        visited = set()
        results = []
        to_visit = [(start_url, 0)]

        start_domain = urlparse(start_url).netloc

        while to_visit and len(results) < max_pages:
            url, depth = to_visit.pop(0)

            if url in visited or depth > max_depth:
                continue

            visited.add(url)
            result = self.scrape_page(url)
            results.append(result)

            # Extract and queue new links
            if "links" in result:
                for link in result["links"]:
                    new_url = link["url"]
                    new_domain = urlparse(new_url).netloc

                    if domain_only and new_domain != start_domain:
                        continue

                    if new_url not in visited:
                        to_visit.append((new_url, depth + 1))

            time.sleep(self.rate_limit)

        logger.info(f"Crawled {len(results)} pages from {start_url}")
        return results
