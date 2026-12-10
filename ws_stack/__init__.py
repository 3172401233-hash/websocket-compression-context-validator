"""Two-layer WebSocket proxy with strict permessage-deflate context isolation.

The package is deliberately standard-library only.  Every WebSocket hop owns
its own :mod:`zlib` compression state; a reconnect is a brand new hop and is
never allowed to inherit another connection's (or tenant's) deflate
dictionary.  See ``DESIGN.md`` for the threat model and invariants.
"""

from .limits import Limits
from .permessage_deflate import Deflater, Inflater, negotiate

__all__ = ["Limits", "Deflater", "Inflater", "negotiate"]
