# Phase 1 Quick Start Guide

Get the data ingestion pipeline up and running in minutes!

## Prerequisites

- Python 3.8 or higher
- pip package manager
- Docker (optional, for local Kafka)

## Installation (5 minutes)

### 1. Setup Python Environment

```bash
# Navigate to phase1 directory
cd phase1_data_ingestion

# Create virtual environment
python -m venv venv

# Activate virtual environment
# On Windows:
venv\Scripts\activate
# On macOS/Linux:
source venv/bin/activate
```

### 2. Install Dependencies

```bash
pip install -r requirements.txt
```

### 3. Start Kafka (Local Development)

```bash
# Make sure Docker is installed and running
docker-compose up -d

# Check Kafka is running
docker-compose ps

# View Kafka UI (optional): http://localhost:8080
```

## Quick Test

### 1. Test Web Scraping

Create `test_scraper.py`:

```python
from src.web_scraper import WebScraper

scraper = WebScraper(timeout=10, rate_limit=0.5)

# Scrape a single page
result = scraper.scrape_page("https://example.org")

print(f"Title: {result.get('title')}")
print(f"Found {len(result.get('tables', []))} tables")
print(f"Found {len(result.get('links', []))} links")
```

Run:
```bash
python test_scraper.py
```

### 2. Test API Integration

Create `test_api.py`:

```python
from src.api_integration import APIIntegration

api = APIIntegration()

# Fetch from a public API
result = api.fetch_json_api("https://jsonplaceholder.typicode.com/users/1")

print(f"Status: {result.get('status')}")
if result['status'] == 'success':
    print(f"User: {result['data']['name']}")
```

Run:
```bash
python test_api.py
```

### 3. Test Kafka Publishing

Create `test_kafka.py`:

```python
from src.kafka_manager import KafkaProducerManager, KafkaConsumerManager
import time

# Test producer
producer = KafkaProducerManager()

# Publish some test messages
for i in range(5):
    data = {"message": f"Test message {i}", "timestamp": time.time()}
    success = producer.publish_message("test-topic", data)
    print(f"Message {i}: {'✓' if success else '✗'}")

producer.close()

# Test consumer (in separate terminal)
# consumer = KafkaConsumerManager()
# consumer.consume_messages(["test-topic"], lambda msg: print(f"Received: {msg}"))
```

Run:
```bash
python test_kafka.py
```

## Running the Full Pipeline

### 1. Create Data Source Examples

Create sample directories and files:

```bash
mkdir -p data/raw/pdfs
mkdir -p data/raw/web
```

### 2. Configure Pipeline

Edit `config/config.json`:

```json
{
  "kafka": {
    "bootstrap_servers": ["localhost:9092"],
    "topics": {
      "raw_web": "raw-web-data",
      "raw_pdfs": "raw-pdf-data"
    }
  }
}
```

### 3. Update main.py

```python
# Add web sources to scrape
ingestion_config = {
    "web": {
        "urls": [
            "https://www.wikipedia.org/wiki/Marine_biology",
            "https://www.noaa.gov/education/resource-collections/ocean-coasts-education",
        ],
        "topic": "raw_web"
    }
}
```

### 4. Run Pipeline

```bash
python main.py
```

Output:
```
INFO - Starting Phase 1 Data Ingestion Pipeline
INFO - Starting web ingestion from 2 URLs
INFO - Successfully scraped ...
INFO - Web ingestion complete: 2/2 successful
...
```

## Monitoring

### View Kafka Topics and Messages

```bash
# List all topics
docker-compose exec kafka kafka-topics --list --bootstrap-server localhost:9092

# View messages in a topic
docker-compose exec kafka kafka-console-consumer --topic raw_web \
  --bootstrap-server localhost:9092 --from-beginning
```

### Access Kafka UI

Open browser: http://localhost:8080

## Data Flow

```
Web Source (Wikipedia)
    ↓
Web Scraper
    ↓
Kafka Topic (raw_web)
    ↓
[Ready for Phase 2 Processing]
```

## Next Steps

1. ✅ Verify all data sources are working
2. 📊 Configure additional API endpoints
3. 📁 Add PDF documents to `data/raw/pdfs/`
4. 🔄 Schedule regular data ingestions
5. ➡️ Proceed to Phase 2: Data Processing & Storage

## Troubleshooting

### Kafka Connection Issues

```bash
# Check if Kafka is running
docker-compose ps

# Restart Kafka
docker-compose restart kafka

# View logs
docker-compose logs kafka
```

### Missing Dependencies

```bash
# Reinstall all dependencies
pip install --upgrade -r requirements.txt
```

### OCR Issues (PDF Parsing)

If you need OCR capability:

**Windows:**
- Download: https://github.com/UB-Mannheim/tesseract/wiki
- Install and update path in config

**macOS:**
```bash
brew install tesseract
```

**Linux:**
```bash
sudo apt-get install tesseract-ocr
```

## Common Configurations

### High-Volume Ingestion

```json
{
  "data": {
    "batch_size": 1000
  },
  "kafka": {
    "acks": "1"
  }
}
```

### Reliable Delivery

```json
{
  "kafka": {
    "acks": "all",
    "retries": 3
  }
}
```

### Rate-Limited Scraping (Respectful)

```json
{
  "web": {
    "scraper_rate_limit": 2.0,
    "max_pages": 10
  }
}
```

## Support

For issues or questions:
1. Check README.md for detailed documentation
2. Review test cases in `tests/`
3. Check logs: `phase1_ingestion.log`

## Resources

- [Kafka Documentation](https://kafka.apache.org/documentation/)
- [BeautifulSoup Guide](https://www.crummy.com/software/BeautifulSoup/)
- [xarray Tutorial](https://docs.xarray.dev/en/stable/getting-started-guide/index.html)

Happy data ingestion! 🌊
