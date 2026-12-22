"""The type of the `mlh` fixture."""

from collections.abc import Callable

# Exit code, output, complaints.
Run = Callable[..., tuple[int, str, str]]
