# src/app/etl/loaders.py

from abc import ABC, abstractmethod
from pyspark.sql import DataFrame
from app.utils.logger import get_logger
import os

logger = get_logger(__name__)


class BaseLoader(ABC):
    """Strategy pattern for data loading."""

    @abstractmethod
    def load(self, df: DataFrame) -> None:
        pass


class ParquetLoader(BaseLoader):
    """Writes a DataFrame to Parquet format."""

    def __init__(self, path: str, partition_by: list = None):
        self.path = path
        self.partition_by = partition_by

    def load(self, df: DataFrame) -> None:
        logger.info(f"Writing Parquet to: {self.path}")

        writer = df.write.mode("overwrite")

        if self.partition_by:
            writer = writer.partitionBy(*self.partition_by)

        writer.parquet(self.path)
        logger.info(f"Data written successfully to {self.path}")