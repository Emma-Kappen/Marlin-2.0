# Phase 1: Data Ingestion Module

## Overview
Phase 1 focuses on ingesting diverse marine data sources into a unified pipeline using Apache Kafka as the message broker. This module integrates data from PDFs, web sources, APIs, and other oceanographic data formats.

## Features

### 1. PDF Parsing
- Extract text from PDF documents
- Extract tables from PDFs
- Optical Character Recognition (OCR) for scanned documents
- Batch processing of multiple PDFs

**Tools Used:** `pdfplumber`, `pytesseract`, `Tesseract OCR`

### 2. Web Scraping
- Scrape marine data from web pages
- Extract text, tables, and metadata
- Follow links and crawl websites
- Rate-limited requests for politeness

**Tools Used:** `BeautifulSoup`, `requests`

### 3. API Integration
- Fetch JSON data from REST APIs
- Load and process NetCDF files (oceanographic data)
- Support for various oceanographic data sources
- Batch API requests

**Tools Used:** `xarray`, `netCDF4`, `requests`, `pandas`

### 4. Real-time Streaming
- Publish data to Apache Kafka topics
- Consume data from Kafka in real-time
- Thread-friendly consumer implementation

**Tools Used:** `kafka-python`

## Project Structure

```
phase1_data_ingestion/
├── src/
│   ├── __init__.py              # Package initialization
│   ├── pdf_parser.py            # PDF extraction module
│   ├── web_scraper.py           # Web scraping module
│   ├── api_integration.py       # API integration module
│   ├── kafka_manager.py         # Kafka streaming module
│   └── pipeline.py              # Pipeline orchestrator
├── config/
│   └── config.json              # Configuration file
├── data/
│   ├── raw/                     # Raw input data
│   ├── processed/               # Processed data
│   └── cache/                   # Cached API responses
├── tests/                       # Unit tests
├── main.py                      # Example usage script
├── requirements.txt             # Python dependencies
└── README.md                    # This file
```

## Installation

### Prerequisites
- Python 3.8+
- Apache Kafka (for production use)
- Tesseract OCR (optional, for scanned PDFs)

### Setup

1. **Clone and navigate to the module:**
   ```bash
   cd phase1_data_ingestion
   ```

2. **Create a virtual environment:**
   ```bash
   python -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   ```

3. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

4. **Install Tesseract (Optional, for OCR):**
   - **Windows:** Download from https://github.com/UB-Mannheim/tesseract/wiki
   - **macOS:** `brew install tesseract`
   - **Linux:** `sudo apt-get install tesseract-ocr`

## Configuration

Edit `config/config.json` to customize:
- Kafka broker addresses
- API endpoints
- PDF and web scraping settings
- Data directories

Example:
```json
{
  "kafka": {
    "bootstrap_servers": ["localhost:9092"],
    "topics": {
      "raw_pdfs": "raw-marine-pdfs",
      "raw_web": "raw-marine-web",
      "raw_api": "raw-marine-api"
    }
  }
}
```

## Usage

### Basic Pipeline Usage

```python
from src.pipeline import DataIngestionPipeline

# Initialize pipeline
pipeline = DataIngestionPipeline(
    kafka_servers=["localhost:9092"],
    config_path="config/config.json"
)

# Run full pipeline
config = {
    "pdfs": {"directory": "data/raw/pdfs", "topic": "raw_pdfs"},
    "web": {"urls": ["https://example.com"], "topic": "raw_web"},
    "apis": {"requests": [...], "topic": "raw_api"}
}

results = pipeline.run_full_pipeline(config)
pipeline.close()
```

### Individual Component Usage

#### PDF Parsing
```python
from src.pdf_parser import PDFParser

parser = PDFParser(include_ocr=True)
data = parser.extract_from_pdf("document.pdf")
tables = parser.extract_tables_from_pdf("document.pdf")
```

#### Web Scraping
```python
from src.web_scraper import WebScraper

scraper = WebScraper(timeout=10, rate_limit=1.0)
result = scraper.scrape_page("https://example.com")
results = scraper.scrape_multiple(["url1", "url2"])
```

#### API Integration
```python
from src.api_integration import APIIntegration

api = APIIntegration(timeout=30)
data = api.fetch_json_api("https://api.example.com/data")
dataset = api.fetch_netcdf("https://example.com/ocean.nc")
```

#### Kafka Streaming
```python
from src.kafka_manager import KafkaManager

# Producer
manager = KafkaManager()
manager.producer.publish_message("topic", {"key": "value"})

# Consumer
def process_message(msg):
    print(msg)

manager.consumer.consume_messages(["topic"], process_message)
```

## Kafka Topics

Default topics created by the pipeline:

| Topic | Description |
|-------|------------|
| `raw_pdfs` | PDF document extraction results |
| `raw_web` | Web scraping results |
| `raw_api` | API data fetches |
| `raw_oceanographic` | Oceanographic data (NetCDF, etc.) |

## Running Kafka Locally

### Using Docker

```bash
# Start Kafka with Docker Compose
docker-compose up -d

# Verify Kafka is running
docker-compose ps
```

**docker-compose.yml** template:
```yaml
version: '3'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    depends_on:
      - zookeeper
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
    ports:
      - "9092:9092"
```

## Logging

Logs are written to both console and file (`phase1_ingestion.log`). Configure logging in `main.py`:

```python
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
```

## Testing

Run unit tests:
```bash
pytest tests/
pytest --cov=src tests/  # With coverage
```

## Data Flow

```
PDFs ──┐
Web ───┼──> [Parsers/Scrapers] ──> Kafka Topics ──> Phase 2 (Processing)
APIs ──┘
```

## Next Phase

Phase 2 focuses on:
- Data cleaning and standardization
- Storage in PostgreSQL + PostgreGIS
- Data validation and quality checks

## Troubleshooting

### Kafka Connection Errors
- Ensure Kafka is running: `kafka-broker-api-versions.sh --bootstrap-server localhost:9092`
- Check broker configuration in `config.json`

### PDF Parsing Issues
- Install Tesseract for scanned PDFs
- Check file permissions

### Web Scraping Issues
- Verify URL accessibility
- Check rate limiting settings
- Some sites might require user-agent headers

## References

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [pdfplumber Documentation](https://github.com/jsvine/pdfplumber)
- [BeautifulSoup Documentation](https://www.crummy.com/software/BeautifulSoup/bs4/doc/)
- [xarray Documentation](https://docs.xarray.dev/)

## License

MIT License

## Authors

Marlin Project Team
