# src/app/etl/factory.py

from pyspark.sql import SparkSession
from app.etl.extractors import BaseExtractor, JsonExtractor, ParquetExtractor
from app.etl.transformers import BaseTransformer, RestaurantTransformer, OrderTransformer
from app.etl.loaders import BaseLoader, ParquetLoader
from app.utils.logger import get_logger

logger = get_logger(__name__)


class ETLFactory:
    """
    Factory pattern for creating ETL components.

    Why Factory here?
    The pipeline should not know which concrete class to instantiate.
    It just says: "give me an extractor for JSON" and the factory
    handles the rest. Adding a new source type (e.g., Delta, Kafka)
    only requires changes here, nowhere else.
    """

    @staticmethod
    def create_extractor(
        source_type: str,
        spark: SparkSession,
        path: str
    ) -> BaseExtractor:

        extractors = {
            "json": JsonExtractor,
            "parquet": ParquetExtractor,
        }

        if source_type not in extractors:
            raise ValueError(
                f"Unknown extractor type: '{source_type}'. "
                f"Available: {list(extractors.keys())}"
            )

        logger.info(f"Creating extractor: {source_type} for path: {path}")
        return extractors[source_type](spark, path)

    @staticmethod
    def create_transformer(entity: str) -> BaseTransformer:

        transformers = {
            "restaurant": RestaurantTransformer,
            "order": OrderTransformer,
        }

        if entity not in transformers:
            raise ValueError(
                f"Unknown transformer entity: '{entity}'. "
                f"Available: {list(transformers.keys())}"
            )

        logger.info(f"Creating transformer for entity: {entity}")
        return transformers[entity]()

    @staticmethod
    def create_loader(
        format_type: str,
        path: str,
        partition_by: list = None
    ) -> BaseLoader:

        loaders = {
            "parquet": ParquetLoader,
        }

        if format_type not in loaders:
            raise ValueError(
                f"Unknown loader format: '{format_type}'. "
                f"Available: {list(loaders.keys())}"
            )

        logger.info(f"Creating loader: {format_type} -> {path}")
        return loaders[format_type](path, partition_by)