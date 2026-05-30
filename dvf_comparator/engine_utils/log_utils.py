"""
Dynamically change log levels at runtime
"""
import argparse
import logging
from dvf_comparator.server.internals.logger import log  # existing logger


def set_global_log_level(args: argparse.Namespace):
    """
    Dynamically change log level for all handlers of the existing logger.
    """
    if args.verbose:
        level = args.verbose
        level_map = {
            "debug": logging.DEBUG,
            "info": logging.INFO,
            "warning": logging.WARNING,
            "error": logging.ERROR,
        }
        chosen_level = level_map.get(level.lower(), logging.INFO)
        log.setLevel(chosen_level)

        # Update log format if provided
        new_formatter = logging.Formatter(
            args.log_format,
            datefmt=args.log_datefmt,
        )

        for handler in log.handlers:
            handler.setLevel(chosen_level)
            handler.setFormatter(new_formatter)
    else:
        log.setLevel(logging.CRITICAL + 1)
        for handler in log.handlers:
            handler.setLevel(logging.CRITICAL + 1)
