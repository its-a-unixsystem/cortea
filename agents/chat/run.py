"""Start the chat app from anywhere: python agents/chat/run.py [--server.port 8501]

Streamlit reads its theme from .streamlit/config.toml in the working directory, so
this launcher switches to agents/chat first.
"""
import os
import sys
from pathlib import Path

from streamlit.web import cli

if __name__ == "__main__":
    here = Path(__file__).resolve().parent
    os.chdir(here)
    sys.argv = ["streamlit", "run", str(here / "main.py"), *sys.argv[1:]]
    sys.exit(cli.main())
