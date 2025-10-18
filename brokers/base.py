import os
from typing import Dict, Any, Optional, List


class BrokerBase:
    """A base class for broker implementations.

    This class provides a minimal interface for brokers, handling common
    attributes like authentication status and access tokens. It is designed
    to be subclassed by specific broker implementations.

    Attributes:
        authenticated (bool): True if the broker is authenticated, False otherwise.
        access_token (Optional[str]): The access token for the authenticated session.
        env (os._Environ): The environment variables.
    """

    def __init__(self):
        """Initializes the BrokerBase."""
        self.authenticated = False
        self.access_token = None
        self.env = os.environ

    def authenticate(self) -> Optional[str]:
        """Authenticates with the broker.

        This method should be implemented by subclasses to handle the
        specific authentication flow of a broker.

        Returns:
            Optional[str]: The access token if authentication is successful,
                           None otherwise.

        Raises:
            NotImplementedError: If the method is not implemented by a subclass.
        """
        raise NotImplementedError("Subclasses must implement authenticate()")

    def list_functions(self) -> List[str]:
        """Lists the available public methods of the broker instance.

        This method excludes private methods (those starting with '_') and
        methods inherited from the base class.

        Returns:
            List[str]: A sorted list of public method names.
        """
        base_methods = set(dir(BrokerBase))
        all_methods = set(dir(self))
        public_methods = [
            m for m in all_methods - base_methods if not m.startswith("_")
        ]
        return sorted(public_methods) 