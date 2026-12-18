import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
for sub in ("data", "producer", "pipeline"):
    sys.path.insert(0, str(ROOT / sub))

# Les workers PySpark locaux doivent utiliser le meme interpreteur que pytest (absent sous Windows : "python3").
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
