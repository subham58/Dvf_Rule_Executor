#!/usr/bin/env python3
import logging
import socket
import threading
import os


def setup_logger():
    """
    Initialize the logger
    """
    # Create logger
    logger = logging.getLogger(__name__)
    logger.setLevel(logging.DEBUG)

    # Create console handler and set level to INFO
    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.INFO)

    # Create formatter including request_id if available
    # formatter = logging.Formatter(
    #     '{"ts": "%(asctime)s.%(msecs)03d", "level": "%(levelname)s", "file": "%(pathname)s", "line": "%(lineno)d", "pid": "%(process)d", "host": "%(machine_name)s", "service": "%(service_name)s", "message": "%(message)s"}',
    #     datefmt='%Y-%m-%dT%H:%M:%S%z'
    # )
    formatter = logging.Formatter(
        "ts:%(asctime)s.%(msecs)03d, sev:%(levelname)s, file:%(pathname)s, line:%(lineno)d, msg: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S%z",
    )

    # Add formatter to the handler
    console_handler.setFormatter(formatter)

    # Add the handler to the logger
    logger.addHandler(console_handler)

    return logger


log = setup_logger()


def inject_request_id(record):
    """
    Inject the request id
    """
    # Add request ID to the log record
    # TODO - check how to defer use of g - after flask app creation
    # if g is not None:
    #     if hasattr(g, 'request_id'):
    #         record.request_id = getattr(g, 'request_id', 'server')
    # else:
    #     record.request_id = "mp-server"
    record.request_id = "server"

    # Add trace ID to the log record
    record.trace_id = "server"

    # Add machine name to the log record
    record.machine_name = socket.gethostname()

    # Add thread ID to the log record
    record.thread_id = threading.current_thread().ident

    # Get the parent directory name
    parent_dir = os.path.basename(
        os.path.dirname(os.path.dirname(os.path.dirname(__file__)))
    )

    # Add service name to the log record
    record.service_name = parent_dir

    record.pathname = record.pathname.replace(os.getcwd(), ".")
    return True


log.addFilter(inject_request_id)
