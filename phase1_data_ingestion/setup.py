"""
Setup script for Phase 1 Data Ingestion module
"""

from setuptools import setup, find_packages

with open("README.md", "r", encoding="utf-8") as fh:
    long_description = fh.read()

setup(
    name="marlin-phase1",
    version="1.0.0",
    author="Marlin Project Team",
    description="Phase 1 Data Ingestion module for Marlin marine data platform",
    long_description=long_description,
    long_description_content_type="text/markdown",
    packages=find_packages(),
    classifiers=[
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.8",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
        "License :: OSI Approved :: MIT License",
        "Operating System :: OS Independent",
        "Intended Audience :: Science/Research",
        "Topic :: Scientific/Engineering",
    ],
    python_requires=">=3.8",
    install_requires=[
        "pdfplumber>=0.10.0",
        "pytesseract>=0.3.9",
        "Pillow>=9.0.0",
        "beautifulsoup4>=4.11.0",
        "requests>=2.28.0",
        "lxml>=4.9.0",
        "xarray>=2022.0.0",
        "netCDF4>=1.6.0",
        "pandas>=1.5.0",
        "numpy>=1.23.0",
        "kafka-python>=2.0.0",
        "python-dotenv>=0.20.0",
    ],
    extras_require={
        "dev": [
            "pytest>=7.0.0",
            "pytest-cov>=4.0.0",
            "black>=22.0.0",
            "flake8>=4.0.0",
            "mypy>=0.950",
        ],
    },
    entry_points={
        "console_scripts": [
            "marlin-ingest=src.pipeline:main",
        ],
    },
)
