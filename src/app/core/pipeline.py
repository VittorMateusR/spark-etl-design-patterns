# src/app/core/pipeline.py

from abc import ABC, abstractmethod
import time
from app.utils.logger import get_logger

logger = get_logger(__name__)


class BasePipeline(ABC):
    """
    Template Method pattern for ETL pipelines.

    Why Template Method here?
    Every pipeline follows the same sequence: extract -> transform -> load.
    This base class locks that sequence in the `run()` method.
    Subclasses only define WHAT happens at each step, never the order.

    This prevents a common mistake: writing a pipeline where someone
    accidentally loads before transforming, or skips a step entirely.
    """

    def run(self) -> dict:
        """
        The template method. Defines the invariant sequence.
        Subclasses cannot override this method.
        """
        logger.info(f"Starting pipeline: {self.__class__.__name__}")
        start_time = time.time()

        results = {}

        try:
            logger.info("[1/3] Extracting data...")
            raw_data = self.extract()

            logger.info("[2/3] Transforming data...")
            transformed_data = self.transform(raw_data)

            logger.info("[3/3] Loading data...")
            self.load(transformed_data)

            results["status"] = "success"

        except Exception as e:
            logger.error(f"Pipeline failed: {e}")
            results["status"] = "failed"
            results["error"] = str(e)
            raise

        finally:
            elapsed = round(time.time() - start_time, 2)
            results["elapsed_seconds"] = elapsed
            logger.info(
                f"Pipeline {self.__class__.__name__} finished "
                f"with status={results['status']} in {elapsed}s"
            )

        return results

    @abstractmethod
    def extract(self) -> dict:
        """Extract data from source. Must return a dict of DataFrames."""
        pass

    @abstractmethod
    def transform(self, data: dict) -> dict:
        """Transform extracted data. Must return a dict of DataFrames."""
        pass

    @abstractmethod
    def load(self, data: dict) -> None:
        """Load transformed data to destination."""
        pass