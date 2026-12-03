import subprocess
import sys


def test_stats_does_not_import_pyspark():
    """analysis.stats must stay Spark-free so validation runs can use it directly."""
    code = "import sys, analysis.stats; print('pyspark' in sys.modules)"
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert out.stdout.strip() == "False"
