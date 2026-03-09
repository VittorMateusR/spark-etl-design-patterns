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
        """Returns the existing session or creates a new one."""
        if cls._instance is None:
            logger.info("Creating new SparkSession...")
            cls._instance = cls._build_session()
            logger.info(f"SparkSession created: {cls._instance.sparkContext.appName}")
        else:
            logger.info("Reusing existing SparkSession.")

        return cls._instance

    @classmethod
    def _build_session(cls) -> SparkSession:
        """Builds and configures the SparkSession."""
        builder = (
            SparkSession.builder
            .appName(PipelineConfig.APP_NAME)
            .master(PipelineConfig.SPARK_MASTER)
            .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
            .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem")
            .config("spark.hadoop.fs.file.impl.disable.cache", "true")
        )

        for key, value in PipelineConfig.SPARK_CONF.items():
            builder = builder.config(key, value)

        return builder.getOrCreate()

    @classmethod
    def stop_session(cls) -> None:
        """Stops the session and clears the instance."""
        if cls._instance is not None:
            cls._instance.stop()
            cls._instance = None
            logger.info("SparkSession stopped.")