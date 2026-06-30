"""Download a dataset from Kaggle via the HTTP API."""

import io
import logging
import os
import zipfile
from pathlib import Path

import requests

from configs import DatasetConfig

logger = logging.getLogger(__name__)

# /data is the container path (set via PIPELINE_DATA_DIR in Dockerfile); outside
# Docker that path needs root on Linux/Mac, so fall back to a repo-local dir.
DATA_DIR = os.environ.get("PIPELINE_DATA_DIR", "./data")


def download_dataset(config: DatasetConfig) -> str:
    """Download and unzip the dataset described by *config*; return path to the CSV file.

    Authenticates via KAGGLE_USERNAME + KAGGLE_KEY environment variables
    (HTTP Basic auth against the Kaggle REST API).
    """
    username = os.environ.get("KAGGLE_USERNAME")
    key = os.environ.get("KAGGLE_KEY")
    missing = [name for name, val in (("KAGGLE_USERNAME", username), ("KAGGLE_KEY", key)) if not val]
    if missing:
        raise EnvironmentError(
            f"Missing required environment variables: {missing}. "
            "Set them in .env or pass them to the container."
        )

    data_dir = Path(DATA_DIR)
    data_dir.mkdir(parents=True, exist_ok=True)

    logger.info("Downloading dataset from %s", config.source_url)
    response = requests.get(config.source_url, auth=(username, key), timeout=120)
    response.raise_for_status()

    with zipfile.ZipFile(io.BytesIO(response.content)) as zf:
        zf.extractall(data_dir)

    csv_files = sorted(data_dir.glob("*.csv"))
    if not csv_files:
        raise FileNotFoundError(
            f"No CSV files found in {data_dir} after download. "
            "Check your Kaggle credentials and dataset ID."
        )

    csv_path = str(csv_files[0])
    logger.info("Dataset ready at %s", csv_path)
    return csv_path
