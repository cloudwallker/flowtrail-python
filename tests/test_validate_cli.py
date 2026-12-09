import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]


class ValidateSubmissionTests(unittest.TestCase):
    def test_bundled_submission_and_invalid_dependency(self):
        cmd = [sys.executable, "-m", "flowtrail", "validate"]
        sample = ROOT / "examples/report-workflow.json"
        with tempfile.TemporaryDirectory() as temp:
            result = json.loads(subprocess.check_output([*cmd, str(sample)], cwd=temp))
            self.assertEqual(result["nodes"], 4)
            self.assertEqual(result["inputs"], 1)
            self.assertEqual(list(Path(temp).iterdir()), [])
            invalid = json.loads(sample.read_text(encoding="utf-8"))
            invalid["workflow"]["nodes"][0]["depends_on"] = ["unknown"]
            source = Path(temp) / "invalid.json"
            source.write_text(json.dumps(invalid), encoding="utf-8")
            failed = subprocess.run([*cmd, str(source)], capture_output=True, cwd=temp)
            self.assertEqual(failed.returncode, 1)
            self.assertFalse(failed.stdout)
