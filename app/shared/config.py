"""Process set-up shared by the entry points: environment loading and logging."""
import logging

from dotenv import load_dotenv

LOG_FORMAT = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"


def load_environment() -> None:
    """Load a local .env file, if any, without overriding variables that are already set."""
    load_dotenv()


def configure_logging() -> None:
    """Send application logs at INFO and above to stderr, in the same format in every process."""
    logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
    logging.getLogger().setLevel(logging.INFO)
