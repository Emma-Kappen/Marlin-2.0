"""
Phase 1 Data Ingestion Pipeline Orchestrator
Coordinates all data ingestion components.
"""

import logging
import json
from typing import Dict, List, Any, Optional
from pathlib import Path
from datetime import datetime

from .pdf_parser import PDFParser
from .web_scraper import WebScraper
from .api_integration import APIIntegration
from .kafka_manager import KafkaManager

logger = logging.getLogger(__name__)


class DataIngestionPipeline:
    """Orchestrate data ingestion from multiple sources."""

    def __init__(self, kafka_servers: Optional[List[str]] = None,
                 config_path: Optional[str] = None):
        """
        Initialize data ingestion pipeline.
        
        Args:
            kafka_servers: List of Kafka broker addresses
            config_path: Path to configuration file
        """
        self.kafka_servers = kafka_servers or ["localhost:9092"]
        self.config = self._load_config(config_path) if config_path else {}

        # Initialize components
        self.pdf_parser = PDFParser(include_ocr=self.config.get("ocr_enabled", False))
        self.web_scraper = WebScraper(
            timeout=self.config.get("scraper_timeout", 10),
            rate_limit=self.config.get("scraper_rate_limit", 1.0)
        )
        self.api_integration = APIIntegration(
            timeout=self.config.get("api_timeout", 30)
        )
        self.kafka_manager = KafkaManager(bootstrap_servers=self.kafka_servers)

        logger.info("Data Ingestion Pipeline initialized")

    def _load_config(self, config_path: str) -> Dict[str, Any]:
        """Load configuration from JSON file."""
        try:
            with open(config_path, 'r') as f:
                config = json.load(f)
                logger.info(f"Loaded configuration from {config_path}")
                return config
        except Exception as e:
            logger.warning(f"Failed to load config: {str(e)}")
            return {}

    def ingest_pdfs(self, pdf_directory: str, kafka_topic: str = "raw_pdfs") -> Dict[str, Any]:
        """
        Ingest PDF documents and publish to Kafka.
        
        Args:
            pdf_directory: Directory containing PDF files
            kafka_topic: Kafka topic to publish to
            
        Returns:
            Ingestion summary
        """
        logger.info(f"Starting PDF ingestion from {pdf_directory}")

        results = self.pdf_parser.batch_extract(pdf_directory)

        success_count = 0
        for result in results:
            if "error" not in result:
                self.kafka_manager.producer.publish_message(
                    kafka_topic,
                    {
                        "source": "pdf",
                        "timestamp": datetime.now().isoformat(),
                        "data": result
                    },
                    key=result.get("file")
                )
                success_count += 1

        summary = {
            "source": "pdf",
            "total_files": len(results),
            "successful": success_count,
            "kafka_topic": kafka_topic,
            "timestamp": datetime.now().isoformat()
        }

        logger.info(f"PDF ingestion complete: {success_count}/{len(results)} successful")
        return summary

    def ingest_web_sources(self, urls: List[str], kafka_topic: str = "raw_web") -> Dict[str, Any]:
        """
        Ingest data from web sources and publish to Kafka.
        
        Args:
            urls: List of URLs to scrape
            kafka_topic: Kafka topic to publish to
            
        Returns:
            Ingestion summary
        """
        logger.info(f"Starting web ingestion from {len(urls)} URLs")

        results = self.web_scraper.scrape_multiple(urls)

        success_count = 0
        for result in results:
            if "error" not in result:
                self.kafka_manager.producer.publish_message(
                    kafka_topic,
                    {
                        "source": "web",
                        "timestamp": datetime.now().isoformat(),
                        "data": result
                    },
                    key=result.get("url")
                )
                success_count += 1

        summary = {
            "source": "web",
            "total_urls": len(urls),
            "successful": success_count,
            "kafka_topic": kafka_topic,
            "timestamp": datetime.now().isoformat()
        }

        logger.info(f"Web ingestion complete: {success_count}/{len(urls)} successful")
        return summary

    def ingest_api_data(self, api_requests: List[Dict[str, Any]],
                       kafka_topic: str = "raw_api") -> Dict[str, Any]:
        """
        Ingest data from APIs and publish to Kafka.
        
        Args:
            api_requests: List of API request configurations
            kafka_topic: Kafka topic to publish to
            
        Returns:
            Ingestion summary
        """
        logger.info(f"Starting API ingestion from {len(api_requests)} endpoints")

        results = self.api_integration.batch_fetch(api_requests)

        success_count = 0
        for result in results:
            if result and result.get("status") == "success":
                self.kafka_manager.producer.publish_message(
                    kafka_topic,
                    {
                        "source": "api",
                        "timestamp": datetime.now().isoformat(),
                        "data": result
                    },
                    key=result.get("url")
                )
                success_count += 1

        summary = {
            "source": "api",
            "total_requests": len(api_requests),
            "successful": success_count,
            "kafka_topic": kafka_topic,
            "timestamp": datetime.now().isoformat()
        }

        logger.info(f"API ingestion complete: {success_count}/{len(api_requests)} successful")
        return summary

    def run_full_pipeline(self, config: Dict[str, Any]) -> Dict[str, Any]:
        """
        Run complete data ingestion pipeline.
        
        Args:
            config: Configuration dictionary with sources
                   Example:
                   {
                       "pdfs": {"directory": "/path/to/pdfs", "topic": "raw_pdfs"},
                       "web": {"urls": ["http://...", ...], "topic": "raw_web"},
                       "apis": [{"url": "...", "params": {...}}, ...],
                       "kafka_topic": "raw_api"
                   }
            
        Returns:
            Summary of all ingestion operations
        """
        logger.info("Starting full data ingestion pipeline")
        results = {
            "timestamp": datetime.now().isoformat(),
            "sources": {}
        }

        # Ingest PDFs
        if "pdfs" in config:
            pdf_config = config["pdfs"]
            results["sources"]["pdf"] = self.ingest_pdfs(
                pdf_config.get("directory"),
                pdf_config.get("topic", "raw_pdfs")
            )

        # Ingest web sources
        if "web" in config:
            web_config = config["web"]
            results["sources"]["web"] = self.ingest_web_sources(
                web_config.get("urls", []),
                web_config.get("topic", "raw_web")
            )

        # Ingest API data
        if "apis" in config:
            api_config = config["apis"]
            results["sources"]["api"] = self.ingest_api_data(
                api_config.get("requests", []),
                api_config.get("topic", "raw_api")
            )

        logger.info("Full pipeline complete")
        return results

    def close(self):
        """Close all connections and resources."""
        self.kafka_manager.close()
        logger.info("Pipeline closed")
