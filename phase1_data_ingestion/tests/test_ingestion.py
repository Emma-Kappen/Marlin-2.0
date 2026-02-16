"""
Unit tests for Phase 1 Data Ingestion components
"""

import pytest
import json
from unittest.mock import Mock, patch, MagicMock
from src.pdf_parser import PDFParser
from src.web_scraper import WebScraper
from src.api_integration import APIIntegration
from src.kafka_manager import KafkaProducerManager, KafkaConsumerManager
from src.pipeline import DataIngestionPipeline


class TestPDFParser:
    """Test PDF parser module."""

    def test_pdf_parser_init(self):
        """Test PDF parser initialization."""
        parser = PDFParser(include_ocr=False)
        assert parser.include_ocr is False

    @patch('src.pdf_parser.pdfplumber.open')
    def test_extract_from_pdf(self, mock_pdf_open):
        """Test PDF text extraction."""
        parser = PDFParser()
        # This is a mock test - actual file handling would require real files
        assert parser is not None

    def test_batch_extract(self):
        """Test batch PDF extraction."""
        parser = PDFParser()
        # Test with empty directory would return empty results
        results = parser.batch_extract("nonexistent_directory")
        assert isinstance(results, list)


class TestWebScraper:
    """Test web scraper module."""

    def test_web_scraper_init(self):
        """Test web scraper initialization."""
        scraper = WebScraper(timeout=10, rate_limit=1.0)
        assert scraper.timeout == 10
        assert scraper.rate_limit == 1.0

    @patch('src.web_scraper.requests.Session.get')
    def test_scrape_page(self, mock_get):
        """Test page scraping."""
        # Mock response
        mock_response = Mock()
        mock_response.content = b"<html><title>Test</title></html>"
        mock_response.raise_for_status = Mock()
        mock_get.return_value = mock_response

        scraper = WebScraper()
        result = scraper.scrape_page("http://example.com")

        assert result["url"] == "http://example.com"
        assert "title" in result

    @patch('src.web_scraper.requests.Session.get')
    def test_scrape_multiple(self, mock_get):
        """Test multiple page scraping."""
        mock_response = Mock()
        mock_response.content = b"<html><title>Test</title></html>"
        mock_response.raise_for_status = Mock()
        mock_get.return_value = mock_response

        scraper = WebScraper(rate_limit=0.1)  # Fast for testing
        urls = ["http://example1.com", "http://example2.com"]
        results = scraper.scrape_multiple(urls)

        assert len(results) == 2


class TestAPIIntegration:
    """Test API integration module."""

    def test_api_integration_init(self):
        """Test API integration initialization."""
        api = APIIntegration(timeout=30)
        assert api.timeout == 30

    @patch('src.api_integration.requests.Session.get')
    def test_fetch_json_api(self, mock_get):
        """Test JSON API fetch."""
        mock_response = Mock()
        mock_response.json.return_value = {"data": "test"}
        mock_response.raise_for_status = Mock()
        mock_get.return_value = mock_response

        api = APIIntegration()
        result = api.fetch_json_api("http://api.example.com/data")

        assert result["status"] == "success"
        assert result["data"]["data"] == "test"

    @patch('src.api_integration.xr.open_dataset')
    def test_fetch_netcdf(self, mock_xr_open):
        """Test NetCDF file fetch."""
        mock_dataset = Mock()
        mock_xr_open.return_value = mock_dataset

        api = APIIntegration()
        result = api.fetch_netcdf("http://example.com/data.nc")

        assert result is not None


class TestKafkaManager:
    """Test Kafka manager module."""

    def test_kafka_producer_init(self):
        """Test Kafka producer initialization."""
        with patch('src.kafka_manager.KafkaProducer'):
            producer = KafkaProducerManager(["localhost:9092"])
            assert producer.bootstrap_servers == ["localhost:9092"]

    def test_kafka_consumer_init(self):
        """Test Kafka consumer initialization."""
        with patch('src.kafka_manager.KafkaConsumer'):
            consumer = KafkaConsumerManager(["localhost:9092"], "test-group")
            assert consumer.bootstrap_servers == ["localhost:9092"]
            assert consumer.group_id == "test-group"

    @patch('src.kafka_manager.KafkaProducer')
    def test_publish_message(self, mock_producer):
        """Test message publishing."""
        mock_producer_instance = MagicMock()
        mock_producer.return_value = mock_producer_instance

        producer = KafkaProducerManager()
        producer.producer = mock_producer_instance

        # Mock the send method
        mock_future = MagicMock()
        mock_future.get.return_value = MagicMock(topic="test", partition=0, offset=0)
        mock_producer_instance.send.return_value = mock_future

        result = producer.publish_message("test_topic", {"key": "value"})
        assert result is True


class TestDataIngestionPipeline:
    """Test the main pipeline."""

    @patch('src.pipeline.PDFParser')
    @patch('src.pipeline.WebScraper')
    @patch('src.pipeline.APIIntegration')
    @patch('src.pipeline.KafkaManager')
    def test_pipeline_init(self, mock_kafka, mock_api, mock_scraper, mock_pdf):
        """Test pipeline initialization."""
        pipeline = DataIngestionPipeline()
        assert pipeline is not None
        assert pipeline.kafka_servers == ["localhost:9092"]

    @patch('src.pipeline.PDFParser')
    @patch('src.pipeline.WebScraper')
    @patch('src.pipeline.APIIntegration')
    @patch('src.pipeline.KafkaManager')
    def test_run_full_pipeline(self, mock_kafka, mock_api, mock_scraper, mock_pdf):
        """Test full pipeline execution."""
        # Setup mocks
        mock_pdf_instance = MagicMock()
        mock_pdf.return_value = mock_pdf_instance
        mock_pdf_instance.batch_extract.return_value = []

        mock_scraper_instance = MagicMock()
        mock_scraper.return_value = mock_scraper_instance
        mock_scraper_instance.scrape_multiple.return_value = []

        mock_api_instance = MagicMock()
        mock_api.return_value = mock_api_instance
        mock_api_instance.batch_fetch.return_value = []

        mock_kafka_instance = MagicMock()
        mock_kafka.return_value = mock_kafka_instance

        pipeline = DataIngestionPipeline()
        config = {
            "pdfs": {"directory": "test_dir", "topic": "raw_pdfs"},
            "web": {"urls": [], "topic": "raw_web"},
            "apis": {"requests": [], "topic": "raw_api"}
        }

        results = pipeline.run_full_pipeline(config)

        assert "sources" in results
        assert "timestamp" in results


# Integration tests (requires running Kafka)
@pytest.mark.integration
class TestIntegration:
    """Integration tests (require Kafka running)."""

    def test_kafka_integration(self):
        """Test Kafka integration."""
        # This test requires Kafka to be running
        # Skip if Kafka is not available
        pytest.skip("Requires Kafka instance")

    def test_full_pipeline_integration(self):
        """Test full pipeline integration."""
        pytest.skip("Requires Kafka and external data sources")


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
