"""Internal exception types shared by the CLI and public APIs."""

from __future__ import annotations


class UsageError(ValueError):
    """Raised when a caller supplies an invalid option or option combination."""
