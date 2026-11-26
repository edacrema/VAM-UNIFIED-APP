"""Private benchmarks are read in place, never copied into committed fixtures."""

import os
from pathlib import Path


def benchmark_directory():
    default = Path(__file__).resolve().parents[3].parent / "VAM LLM/MFI Test Databases"
    return Path(os.environ.get("MFI_BENCHMARK_DIR", str(default)))
