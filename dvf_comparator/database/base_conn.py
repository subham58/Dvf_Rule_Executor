"""
Creating objects based on input without hardcoding the class name.
"""
from typing import Any, Optional
class BaseConnectionManager:
    """
    Class based Base connection manager
    """
    def __init__(self):
        self.connection: Optional[Any] = None
        self.cursor: Optional[Any] = None
        self.config: Optional[dict] = None
    
    def __enter__(self):
        raise NotImplementedError()

    def __exit__(self, exc_type, exc_val, exc_tb):
        raise NotImplementedError()

    def get_session(self):
        """
        Get session
        """
        raise NotImplementedError()

    def is_using_pyspark(self):
        """
        Check if pyspark is being used
        """
        return False

    def close(self):
        """
        Check if sessions are closed
        """
        raise NotImplementedError()

    def try_create_snowpark(self) -> bool:
        """
        Default for unsupported connectors
        """
        return False
