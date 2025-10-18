from queue import Queue
from logger import logger


class DataDispatcher:
    """Routes incoming market data to a single main worker queue.

    This class is responsible for receiving market data and putting it into a
    registered queue for processing by other parts of the application.

    Attributes:
        _main_queue (Optional[Queue]): The main queue for all data dispatches.
    """

    def __init__(self):
        """Initializes the DataDispatcher."""
        self._main_queue = None  # The single queue for all dispatches
        logger.debug("DataDispatcher initialized, awaiting main queue registration.")

    def register_main_queue(self, q: Queue):
        """Registers the main queue where all data will be dispatched.

        Args:
            q: The main queue object, which can be `queue.Queue` or
                `multiprocessing.Queue`.
        """
        if self._main_queue is not None:
            logger.warning("Main queue is already registered. Overwriting.")
        self._main_queue = q
        logger.info("Main queue registered for DataDispatcher.")

    def dispatch(self, data: dict):
        """Dispatches a data item to the main queue.

        Args:
            data: The data item (e.g., a market data dictionary) to be
                dispatched.
        """
        if self._main_queue is None:
            logger.error("Attempted to dispatch data, but no main queue has been registered.")
            return

        try:
            self._main_queue.put(data)
            logger.debug(f"Dispatched data to main queue.")
        except Exception as e:
            logger.error(f"Error dispatching data to main queue: {e}", exc_info=True)

