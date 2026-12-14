"""Publish fully written ownership records without replacing a competing owner."""

import os
from pathlib import Path
import tempfile


def publish_exclusive(path: Path, data: bytes) -> None:
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=".sdk-publish-")
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        if os.name == "nt":
            os.rename(name, path)  # Windows rename refuses to replace an existing name.
        else:
            os.link(name, path)
    finally:
        Path(name).unlink(missing_ok=True)
