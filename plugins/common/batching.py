"""Partition task inputs into stable batches for dynamic mapping."""

from typing import TypeVar

T = TypeVar("T")


def chunked(items: list[T], size: int) -> list[list[T]]:
    """Preserve input order and retain any incomplete final batch."""
    if size <= 0:
        raise ValueError("Batch size must be positive")
    return [items[index : index + size] for index in range(0, len(items), size)]
