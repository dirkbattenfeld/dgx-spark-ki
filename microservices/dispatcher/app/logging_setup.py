import logging
import logging.handlers
import sys


def setup_logging(log_file: str = "dispatcher.log", level: int = logging.INFO) -> logging.Logger:
    log_format = logging.Formatter(
        fmt="%(asctime)s.%(msecs)03d | %(levelname)-8s | %(name)-20s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    root_logger = logging.getLogger()
    root_logger.setLevel(level)

    # Doppelte Handler bei Reloads vermeiden
    if not root_logger.handlers:
        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setFormatter(log_format)

        file_handler = logging.handlers.RotatingFileHandler(
            log_file,
            maxBytes=10 * 1024 * 1024,
            backupCount=5,
            encoding="utf-8",
        )
        file_handler.setFormatter(log_format)

        root_logger.addHandler(console_handler)
        root_logger.addHandler(file_handler)

    return logging.getLogger("Dispatcher-Main")
