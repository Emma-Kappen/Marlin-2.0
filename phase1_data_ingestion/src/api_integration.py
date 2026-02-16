"""
API Integration Module
Handles fetching marine and oceanographic data from various APIs.
"""

import logging
from typing import Dict, List, Any, Optional
import requests
import xarray as xr
import pandas as pd
from pathlib import Path
import json

logger = logging.getLogger(__name__)


class APIIntegration:
    """Fetch data from oceanographic and marine data APIs."""

    def __init__(self, timeout: int = 30):
        """
        Initialize API integration.
        
        Args:
            timeout: Request timeout in seconds
        """
        self.timeout = timeout
        self.session = requests.Session()

    def fetch_json_api(self, url: str, params: Optional[Dict] = None,
                      headers: Optional[Dict] = None) -> Dict[str, Any]:
        """
        Fetch JSON data from an API.
        
        Args:
            url: API endpoint URL
            params: Query parameters
            headers: Custom headers
            
        Returns:
            Response data as dictionary
        """
        try:
            response = self.session.get(
                url,
                params=params,
                headers=headers,
                timeout=self.timeout
            )
            response.raise_for_status()
            
            data = response.json()
            logger.info(f"Successfully fetched from {url}")
            return {"status": "success", "data": data, "url": url}

        except requests.RequestException as e:
            logger.error(f"Error fetching from {url}: {str(e)}")
            return {"status": "error", "error": str(e), "url": url}

    def fetch_netcdf(self, url: str, cache_dir: Optional[str] = None) -> Optional[xr.Dataset]:
        """
        Fetch and load NetCDF data.
        
        Args:
            url: URL to NetCDF file (remote or local)
            cache_dir: Directory to cache downloaded files
            
        Returns:
            xarray Dataset or None if failed
        """
        try:
            # If cache directory specified, check for existing file
            if cache_dir:
                Path(cache_dir).mkdir(parents=True, exist_ok=True)
                file_name = url.split('/')[-1]
                cache_path = Path(cache_dir) / file_name

                if cache_path.exists():
                    logger.info(f"Loading from cache: {cache_path}")
                    return xr.open_dataset(cache_path)

            # Load from URL or file path
            dataset = xr.open_dataset(url)
            logger.info(f"Successfully loaded NetCDF from {url}")
            return dataset

        except Exception as e:
            logger.error(f"Error loading NetCDF from {url}: {str(e)}")
            return None

    def extract_netcdf_metadata(self, dataset: xr.Dataset) -> Dict[str, Any]:
        """
        Extract metadata from xarray Dataset.
        
        Args:
            dataset: xarray Dataset
            
        Returns:
            Dictionary containing metadata
        """
        metadata = {
            "dimensions": dict(dataset.dims),
            "variables": list(dataset.data_vars),
            "coordinates": list(dataset.coords),
            "attributes": dict(dataset.attrs)
        }
        return metadata

    def netcdf_to_pandas(self, dataset: xr.Dataset, 
                        variables: Optional[List[str]] = None) -> pd.DataFrame:
        """
        Convert NetCDF dataset to pandas DataFrame.
        
        Args:
            dataset: xarray Dataset
            variables: Specific variables to extract (None = all)
            
        Returns:
            pandas DataFrame
        """
        try:
            if variables is None:
                variables = list(dataset.data_vars)

            # Convert to dataframe
            df = dataset[variables].to_array().to_pandas()
            logger.info(f"Converted NetCDF to DataFrame with {len(df)} rows")
            return df

        except Exception as e:
            logger.error(f"Error converting NetCDF to pandas: {str(e)}")
            return pd.DataFrame()

    def fetch_oceanographic_data(self, lat_min: float, lat_max: float,
                                lon_min: float, lon_max: float,
                                start_date: str, end_date: str) -> Dict[str, Any]:
        """
        Fetch oceanographic data for a spatial-temporal region.
        Example: ERDDAP or NOAA API
        
        Args:
            lat_min, lat_max: Latitude bounds
            lon_min, lon_max: Longitude bounds
            start_date: Start date (YYYY-MM-DD)
            end_date: End date (YYYY-MM-DD)
            
        Returns:
            Oceanographic data
        """
        # Example using ERDDAP-like endpoint
        # This is a template - adjust URL based on actual API
        base_url = "https://coastwatch.pfeg.noaa.gov/erddap/griddap/jplG1SST"

        params = {
            "sst[(start_date):(end_date)][(lat_min):(lat_max)][(lon_min):(lon_max)]",
            "time,latitude,longitude"
        }

        # For demonstration - customize based on actual endpoint
        logger.info(
            f"Fetching oceanographic data: "
            f"lat=[{lat_min},{lat_max}], lon=[{lon_min},{lon_max}], "
            f"dates=[{start_date},{end_date}]"
        )

        return {"status": "template", "message": "Customize endpoint based on target API"}

    def fetch_fisheries_data(self, api_key: Optional[str] = None) -> Dict[str, Any]:
        """
        Fetch fisheries data.
        Example: Using a fisheries API (FAO, SeaLifeBase, etc.)
        
        Args:
            api_key: API key if required
            
        Returns:
            Fisheries data
        """
        # Template for fisheries API integration
        logger.info("Fetching fisheries data")
        return {"status": "template", "message": "Configure fisheries API endpoint"}

    def batch_fetch(self, requests_config: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Fetch from multiple APIs in batch.
        
        Args:
            requests_config: List of request configurations
            
        Returns:
            List of results
        """
        results = []
        for config in requests_config:
            url = config.get("url")
            params = config.get("params")
            data_type = config.get("type", "json")

            if data_type == "json":
                result = self.fetch_json_api(url, params)
            elif data_type == "netcdf":
                result = self.fetch_netcdf(url)
            else:
                result = None

            results.append(result)
            logger.info(f"Batch fetch completed: {len(results)}/{len(requests_config)}")

        return results
