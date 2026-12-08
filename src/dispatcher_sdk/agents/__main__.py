"""Module entrypoint for `python -m dispatcher_sdk.agents`."""

from .cli import main

if __name__ == "__main__":
    raise SystemExit(main())
