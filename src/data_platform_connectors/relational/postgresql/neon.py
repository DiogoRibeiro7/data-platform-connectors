"""PostgreSQL connection URLs from an explicit, Neon-generated dotenv file.

A command-line tool takes the file's path explicitly (for example as ``--env-file``) and reads
it here. Database URLs contain credentials, so errors name the problem only, never a value.
"""

from __future__ import annotations

from pathlib import Path

from data_platform_core.config.dotenv import read_dotenv
from data_platform_core.config.errors import ConfigurationError


class NeonEnvironmentError(ValueError):
    """The selected Neon environment file cannot be read or is not valid dotenv."""


def neon_connection_urls(path: Path) -> dict[str, str]:
    """Read only PostgreSQL URLs from a Neon-generated dotenv file.

    The file is parsed by the platform's strict dotenv reader: no shell syntax,
    interpolation or duplicate keys, and errors name the file and line only, never
    content, because database URLs contain credentials. Auth and other Neon settings
    in the same file are parsed but discarded.

    Raises:
        NeonEnvironmentError: The file cannot be read or is malformed.
    """
    try:
        settings = read_dotenv(path)
    except ConfigurationError as error:
        if str(error).startswith("Cannot read"):
            raise NeonEnvironmentError("Cannot read the selected Neon environment file.") from None
        raise NeonEnvironmentError(f"Invalid Neon environment file: {error}") from None
    allowed = ("DATABASE_URL_UNPOOLED", "DATABASE_URL")
    return {name: settings[name] for name in allowed if settings.get(name)}
