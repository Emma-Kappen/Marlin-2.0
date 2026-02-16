"""
Phase 1 Data Ingestion Package
"""

from .pdf_parser import PDFParser
from .web_scraper import WebScraper
from .api_integration import APIIntegration
from .kafka_manager import KafkaManager, KafkaProducerManager, KafkaConsumerManager
from .pipeline import DataIngestionPipeline

__all__ = [
    "PDFParser",
    "WebScraper",
    "APIIntegration",
    "KafkaManager",
    "KafkaProducerManager",
    "KafkaConsumerManager",
    "DataIngestionPipeline",
]

__version__ = "1.0.0"
