"""
Credential management using OS credential store.
"""

from typing import Optional

import keyring


class CredentialManager:
    """Manages database credentials using the OS credential store"""

    SERVICE_NAME = "SQLWorkbench"
    # Temporary storage for passwords that shouldn't be saved permanently
    _temporary_passwords: dict[str, str] = {}

    @staticmethod
    def get_credential_key(connection_name: str, username: str) -> str:
        """Generate a unique key for storing credentials"""
        return f"{connection_name}::{username}"

    @classmethod
    def store_password(cls, connection_name: str, username: str, password: str) -> bool:
        """Store a password in the credential store"""
        try:
            key = cls.get_credential_key(connection_name, username)
            keyring.set_password(cls.SERVICE_NAME, key, password)
            # Remove from temporary storage if it exists
            temp_key = cls.get_credential_key(connection_name, username)
            cls._temporary_passwords.pop(temp_key, None)
            return True
        except Exception as e:
            print(f"Failed to store password: {e}")
            return False

    @classmethod
    def get_password(cls, connection_name: str, username: str) -> Optional[str]:
        """Retrieve a password from the credential store"""
        try:
            key = cls.get_credential_key(connection_name, username)
            return keyring.get_password(cls.SERVICE_NAME, key)
        except Exception as e:
            print(f"Failed to retrieve password: {e}")
            return None

    @classmethod
    def delete_password(cls, connection_name: str, username: str) -> bool:
        """Delete a password from the credential store"""
        try:
            key = cls.get_credential_key(connection_name, username)
            keyring.delete_password(cls.SERVICE_NAME, key)
            # Also remove from temporary storage
            temp_key = cls.get_credential_key(connection_name, username)
            cls._temporary_passwords.pop(temp_key, None)
            return True
        except Exception as e:
            print(f"Failed to delete password: {e}")
            return False

    @classmethod
    def store_temporary_password(
        cls, connection_name: str, username: str, password: str
    ) -> bool:
        """Store a password temporarily in memory"""
        try:
            key = cls.get_credential_key(connection_name, username)
            cls._temporary_passwords[key] = password
            return True
        except Exception as e:
            print(f"Failed to store temporary password: {e}")
            return False

    @classmethod
    def get_temporary_password(
        cls, connection_name: str, username: str
    ) -> Optional[str]:
        """Retrieve a temporary password from memory"""
        key = cls.get_credential_key(connection_name, username)
        return cls._temporary_passwords.get(key)

    @classmethod
    def clear_temporary_passwords(cls):
        """Clear all temporary passwords from memory"""
        cls._temporary_passwords.clear()

    @classmethod
    def delete_temporary_password(cls, connection_name: str, username: str):
        """Delete a temporary password from memory"""
        key = cls.get_credential_key(connection_name, username)
        cls._temporary_passwords.pop(key, None)
