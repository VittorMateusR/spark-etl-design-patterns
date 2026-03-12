import os

from pyspark.sql import SparkSession
from app.config import PipelineConfig
from app.utils.logger import get_logger

logger = get_logger(__name__)


class SparkSessionManager:
    """
    Singleton pattern for SparkSession management.

    Why Singleton here?
    Creating multiple SparkSessions in the same process wastes
    resources and can cause conflicts. This class guarantees
    only one session exists, no matter how many times it's called.
    """

    _instance: SparkSession = None

    @classmethod
    def get_session(cls) -> SparkSession:
        if cls._instance is None:
            logger.info("Creating new SparkSession...")
            cls._instance = cls._build_session()
            logger.info(f"SparkSession created: {cls._instance.sparkContext.appName}")
        else:
            logger.info("Reusing existing SparkSession.")
        return cls._instance

    @classmethod
    def _build_session(cls) -> SparkSession:
        master = os.getenv("SPARK_MASTER_URL", "local[*]")
        builder = (
            SparkSession.builder
            .appName(PipelineConfig.APP_NAME)
            .master(master)
            .config("spark.hadoop.fs.permissions.umask-mode", "000")
        )
        for key, value in PipelineConfig.SPARK_CONF.items():
            builder = builder.config(key, value)
        return builder.getOrCreate()

    @classmethod
    def stop_session(cls) -> None:
        if cls._instance is not None:
            cls._instance.stop()
            cls._instance = None
            logger.info("SparkSession stopped.")