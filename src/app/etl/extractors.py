# src/app/etl/extractors.py

from abc import ABC, abstractmethod
from pyspark.sql import SparkSession, DataFrame
from app.utils.logger import get_logger

logger = get_logger(__name__)


class BaseExtractor(ABC):
    """
    Strategy pattern for data extraction.

    Why Strategy here?
    Different data sources (JSON, Parquet, PostgreSQL, Kafka)
    require different reading logic, but the pipeline treats
    them all the same way. Swapping a JSON source for a database
    source requires zero changes in the pipeline code.
    """

    def __init__(self, spark: SparkSession):
        self.spark = spark

    @abstractmethod
    def extract(self) -> DataFrame:
        pass


class JsonExtractor(BaseExtractor):
    """Reads data from a JSON/JSONL file."""

    def __init__(self, spark: SparkSession, path: str):
        super().__init__(spark)
        self.path = path

    def extract(self) -> DataFrame:
        logger.info(f"Reading JSON from: {self.path}")
        df = self.spark.read.json(self.path)
        logger.info(f"Extracted {df.count()} rows from {self.path}")
        return df


class ParquetExtractor(BaseExtractor):
    """Reads data from a Parquet file."""

    def __init__(self, spark: SparkSession, path: str):
        super().__init__(spark)
        self.path = path

    def extract(self) -> DataFrame:
        logger.info(f"Reading Parquet from: {self.path}")
        df = self.spark.read.parquet(self.path)
        logger.info(f"Extracted {df.count()} rows from {self.path}")
        return df