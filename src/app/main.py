# src/app/main.py

import time
from app.core.session import SparkSessionManager
from app.core.pipeline import BasePipeline
from app.etl.factory import ETLFactory
from app.config import PipelineConfig
from app.utils.logger import get_logger

logger = get_logger(__name__)


class UberEatsPipeline(BasePipeline):
    """
    Concrete pipeline for UberEats data.

    Inherits the fixed sequence from BasePipeline (Template Method).
    Uses ETLFactory to get components (Factory).
    Each component is interchangeable (Strategy).
    SparkSession is shared and unique (Singleton).
    """

    def __init__(self):
        self.spark = SparkSessionManager.get_session()

    def extract(self) -> dict:
        restaurants_extractor = ETLFactory.create_extractor(
            "json", self.spark, PipelineConfig.RESTAURANTS_PATH
        )
        orders_extractor = ETLFactory.create_extractor(
            "json", self.spark, PipelineConfig.ORDERS_PATH
        )

        return {
            "restaurants": restaurants_extractor.extract(),
            "orders": orders_extractor.extract(),
        }

    def transform(self, data: dict) -> dict:
        restaurant_transformer = ETLFactory.create_transformer("restaurant")
        order_transformer = ETLFactory.create_transformer("order")

        return {
            "restaurants": restaurant_transformer.transform(data["restaurants"]),
            "orders": order_transformer.transform(data["orders"]),
        }

    def load(self, data: dict) -> None:
        restaurant_loader = ETLFactory.create_loader(
            "parquet",
            PipelineConfig.RESTAURANTS_OUTPUT,
            partition_by=["cuisine_type"]
        )
        order_loader = ETLFactory.create_loader(
            "parquet",
            PipelineConfig.ORDERS_OUTPUT,
            partition_by=["year", "month"]
        )

        restaurant_loader.load(data["restaurants"])
        order_loader.load(data["orders"])


def main():
    logger.info("=" * 50)
    logger.info("UberEats ETL Pipeline - Starting")
    logger.info("=" * 50)

    try:
        pipeline = UberEatsPipeline()
        results = pipeline.run()

        logger.info("=" * 50)
        logger.info(f"Pipeline completed: {results}")
        logger.info("=" * 50)

    finally:
        SparkSessionManager.stop_session()


if __name__ == "__main__":
    main()