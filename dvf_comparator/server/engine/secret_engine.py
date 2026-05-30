"""
Vault Secret Engine
Handles fetching secrets from HashiCorp Vault (HCP or OSS) using AppRole.
"""

import os
import requests
from dotenv import load_dotenv
from dvf_comparator.server.internals.constants import RuleKeys as K

load_dotenv()


class VaultSecretEngine:
    """
    A class to interact with HashiCorp Vault for secret management.
    """

    def __init__(self):
        # Vault configuration
        self.vault_addr = os.getenv(K.Miscellaneous.VAULT_ADDRESS, "")
        self.vault_namespace = os.getenv(K.Miscellaneous.VAULT_NAMESPACE, "")
        self.role_id = os.getenv(K.Miscellaneous.VAULT_ROLE_ID, "")
        self.secret_id = os.getenv(K.Miscellaneous.VAULT_SECRET_ID, "")
        self.client_token = None

        if not all(
            [
                self.vault_addr,
                self.vault_namespace,
                self.role_id,
                self.secret_id,
            ]
        ):
            raise ValueError(
                "One or more of the following environment variables are missing: "
                "VAULT_ADDR, VAULT_NAMESPACE, VAULT_ROLE_ID, VAULT_SECRET_ID"
            )

    def authenticate(self):
        """Authenticate with Vault using AppRole and store the client token."""
        if self.client_token:
            return

        url = f"{self.vault_addr}/v1/{K.Miscellaneous.AUTH}/{K.Miscellaneous.APPROLE}/{K.Miscellaneous.LOGIN}"
        headers = {K.Miscellaneous.X_VAULT_NAMESPACE: self.vault_namespace}
        payload = {
            K.Miscellaneous.VAULT_ROLE_ID.lower(): self.role_id,
            K.Miscellaneous.VAULT_SECRET_ID.lower(): self.secret_id,
        }

        try:
            resp = requests.post(
                url, headers=headers, json=payload, timeout=10
            )
            resp.raise_for_status()
            self.client_token = resp.json()["auth"]["client_token"]
        except requests.RequestException as e:
            raise RuntimeError(f"Vault authentication failed: {e}") from e

    def get_secret(self, secret_path: str) -> dict:
        """
        Fetch a secret from Vault given the KV v2 path.

        Args:
            secret_path (str): Full Vault KV v2 path (e.g., /v1/dvf_comparator/data/snowflake)

        Returns:
            dict: Secret key-value pairs
        """
        self.authenticate()

        url = f"{self.vault_addr}{secret_path}"
        headers = {
            K.Miscellaneous.X_VAULT_TOKEN: self.client_token,
            K.Miscellaneous.X_VAULT_NAMESPACE: self.vault_namespace,
        }

        try:
            resp = requests.get(url, headers=headers, timeout=10)
            resp.raise_for_status()
            return resp.json()["data"]["data"]
        except requests.RequestException as e:
            raise RuntimeError(
                f"Failed to fetch secret from Vault at {secret_path}: {e}"
            ) from e
