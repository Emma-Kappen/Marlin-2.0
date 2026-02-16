"""
Example usage of the Phase 1 Data Ingestion Pipeline
"""

import logging
import sys
from pathlib import Path

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('phase1_ingestion.log'),
        logging.StreamHandler(sys.stdout)
    ]
)

from src.pipeline import DataIngestionPipeline

logger = logging.getLogger(__name__)


def main():
    """Run the data ingestion pipeline."""

    # Initialize pipeline
    pipeline = DataIngestionPipeline(
        kafka_servers=["localhost:9092"],
        config_path="config/config.json"
    )

    # Configuration for the pipeline
    ingestion_config = {
        "pdfs": {
            "directory": "data/raw/pdfs",
            "topic": "raw_pdfs"
        },
        "web": {
            "urls": [
                # Add marine data web sources here
                # "https://www.example.com/marine-data",
                # "https://www.oceanography.org/data",
            ],
            "topic": "raw_web"
        },
        "apis": {
            "requests": [
                # Add API endpoints here
                # {
                #     "url": "https://api.example.com/oceanographic",
                #     "type": "json",
                #     "params": {
                #         "lat": "0",
                #         "lon": "0",
                #         "depth": "100"
                #     }
                # },
            ],
            "topic": "raw_api"
        }
    }

    try:
        logger.info("Starting Phase 1 Data Ingestion Pipeline")

        # Run the full pipeline
        results = pipeline.run_full_pipeline(ingestion_config)

        # Print results
        logger.info("Pipeline Results:")
        for source, summary in results.get("sources", {}).items():
            logger.info(f"\n{source.upper()}:")
            logger.info(f"\n  Total: {summary.get('total_files') or summary.get('total_urls') or summary.get('total_requests')}")
            logger.info(f"\n  Successful: {summary.get('successful')}")
            logger.info(f"\n  Kafka Topic: {summary.get('kafka_topic')}")
            logger.info(f"\n  Timestamp: {summary.get('timestamp')}")

    except Exception as e:
        logger.error(f"Pipeline error: {str(e)}", exc_info=True)

    finally:
        pipeline.close()
        logger.info("Pipeline closed")


if __name__ == "__main__":
    main()
