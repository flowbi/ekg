"""Flow.BI Graph Loader command. Keep ekg_etl importable for existing users."""
import runpy
from pathlib import Path

if __name__ == "__main__":
    runpy.run_path(str(Path(__file__).with_name("ekg_etl.py")), run_name="__main__")
