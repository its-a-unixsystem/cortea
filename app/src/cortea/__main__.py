"""Module entrypoint for `python -m cortea`."""

from __future__ import annotations

from cortea.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
