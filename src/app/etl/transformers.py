# src/app/etl/transformers.py

from abc import ABC, abstractmethod
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from app.utils.logger import get_logger

logger = get_logger(__name__)


class BaseTransformer(ABC):
    """Strategy pattern for data transformation."""

    @abstractmethod
    def transform(self, df: DataFrame) -> DataFrame:
        pass


class RestaurantTransformer(BaseTransformer):
    """
    Cleans and enriches restaurant data.

    Transformations applied:
    - Standardize phone numbers (remove special chars)
    - Fill nulls with sensible defaults
    - Add rating_category derived column
    """

    def transform(self, df: DataFrame) -> DataFrame:
        logger.info("Applying RestaurantTransformer...")

        result = (
            df
            .withColumn(
                "phone_number",
                F.regexp_replace(F.col("phone_number"), r"[()\\s\\-]", "")
            )
            .fillna({
                "cuisine_type": "Unknown",
                "average_rating": 0.0,
                "num_reviews": 0,
            })
            .withColumn(
                "rating_category",
                F.when(F.col("average_rating") >= 4.5, "Excellent")
                 .when(F.col("average_rating") >= 4.0, "Very Good")
                 .when(F.col("average_rating") >= 3.5, "Good")
                 .when(F.col("average_rating") >= 3.0, "Average")
                 .otherwise("Below Average")
            )
        )

        logger.info("RestaurantTransformer applied successfully.")
        return result


class OrderTransformer(BaseTransformer):
    """
    Cleans and enriches order data.

    Transformations applied:
    - Parse order_date to timestamp
    - Extract year and month
    - Fill null amounts with 0
    """

    def transform(self, df: DataFrame) -> DataFrame:
        logger.info("Applying OrderTransformer...")

        result = (
            df
            .withColumn("order_timestamp", F.to_timestamp(F.col("order_date")))
            .withColumn("year", F.year(F.col("order_timestamp")))
            .withColumn("month", F.month(F.col("order_timestamp")))
            .fillna({"total_amount": 0.0})
        )

        logger.info("OrderTransformer applied successfully.")
        return result