"""
This module defines custom exception classes for DVF-related errors.
"""

class DVFError(Exception):
    """Base class for all DVF-related errors."""


class ConsistencyError(DVFError):
    """Raised when DVF config and actual data are inconsistent."""


class MissingColumnError(ConsistencyError):
    """Raised when expected columns are missing in source/target datasets."""


class KeyValidationError(ConsistencyError):
    """Raised when key columns are null or duplicate or not present in yml."""


class CheckValidationError(ConsistencyError):
    """Raised when Check columns are null or duplicate or not present in yml."""


class ConfigError(DVFError):
    """Raised when DVF YAML rule config is invalid."""


class FormatError(DVFError):
    """Raised when excel/api/db data cannot be typecasted wrt yml data."""
