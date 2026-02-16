"""
PDF and Report Parsing Module
Handles extraction of marine data from PDF documents using pdfplumber and OCR.
"""

import logging
from typing import List, Dict, Any
from pathlib import Path
import pdfplumber
import pytesseract
from PIL import Image
import io

logger = logging.getLogger(__name__)


class PDFParser:
    """Parse marine data from PDF documents."""

    def __init__(self, include_ocr: bool = False):
        """
        Initialize PDF parser.
        
        Args:
            include_ocr: Whether to use OCR for scanned documents
        """
        self.include_ocr = include_ocr

    def extract_from_pdf(self, pdf_path: str) -> Dict[str, Any]:
        """
        Extract data from PDF file.
        
        Args:
            pdf_path: Path to PDF file
            
        Returns:
            Dictionary containing extracted text, tables, and metadata
        """
        try:
            extracted_data = {
                "file": str(pdf_path),
                "text": [],
                "tables": [],
                "metadata": {},
                "images": []
            }

            with pdfplumber.open(pdf_path) as pdf:
                # Extract metadata
                if pdf.metadata:
                    extracted_data["metadata"] = dict(pdf.metadata)

                # Process each page
                for page_num, page in enumerate(pdf.pages):
                    page_data = {
                        "page_number": page_num + 1,
                        "text": page.extract_text() or "",
                        "tables": page.extract_tables() or []
                    }

                    # Extract tables if found
                    if page_data["tables"]:
                        extracted_data["tables"].extend(page_data["tables"])

                    extracted_data["text"].append(page_data)

                    # Optional: OCR on scanned pages
                    if self.include_ocr and self._is_scanned_page(page):
                        ocr_text = self._ocr_page(page)
                        page_data["ocr_text"] = ocr_text

            logger.info(f"Successfully extracted from {pdf_path}")
            return extracted_data

        except Exception as e:
            logger.error(f"Error extracting from {pdf_path}: {str(e)}")
            return {"file": str(pdf_path), "error": str(e)}

    def _is_scanned_page(self, page) -> bool:
        """Check if page appears to be scanned."""
        text = page.extract_text() or ""
        return len(text.strip()) < 50

    def _ocr_page(self, page) -> str:
        """Extract text from page image using OCR."""
        try:
            # Convert page to image
            image = page.to_image()
            # Using pytesseract for OCR
            text = pytesseract.image_to_string(image.original)
            return text
        except Exception as e:
            logger.warning(f"OCR failed for page: {str(e)}")
            return ""

    def extract_tables_from_pdf(self, pdf_path: str) -> List[List[List[str]]]:
        """
        Extract only tables from PDF.
        
        Args:
            pdf_path: Path to PDF file
            
        Returns:
            List of tables from the PDF
        """
        tables = []
        try:
            with pdfplumber.open(pdf_path) as pdf:
                for page in pdf.pages:
                    page_tables = page.extract_tables()
                    if page_tables:
                        tables.extend(page_tables)
            logger.info(f"Extracted {len(tables)} tables from {pdf_path}")
        except Exception as e:
            logger.error(f"Error extracting tables: {str(e)}")
        return tables

    def batch_extract(self, pdf_directory: str) -> List[Dict[str, Any]]:
        """
        Extract data from multiple PDFs in a directory.
        
        Args:
            pdf_directory: Path to directory containing PDF files
            
        Returns:
            List of extracted data dictionaries
        """
        results = []
        pdf_dir = Path(pdf_directory)

        for pdf_file in pdf_dir.glob("*.pdf"):
            result = self.extract_from_pdf(str(pdf_file))
            results.append(result)

        logger.info(f"Batch extracted {len(results)} PDFs from {pdf_directory}")
        return results
