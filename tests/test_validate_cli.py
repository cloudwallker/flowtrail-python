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

    def test_timeout_path_selects_heaviest_dependency_without_double_counting(self):
        data = json.loads((ROOT / "examples/report-workflow.json").read_text(encoding="utf-8"))
        nodes = data["workflow"]["nodes"]
        nodes[1]["config"]["timeout_seconds"] = 13.5
        nodes.reverse()
        with tempfile.TemporaryDirectory() as temp:
            source = Path(temp) / "workflow.json"
            source.write_text(json.dumps(data), encoding="utf-8")
            cmd = [sys.executable, "-m", "flowtrail", "validate", str(source)]
            self.assertNotIn("timeout_path", json.loads(subprocess.check_output(cmd, cwd=temp)))
            summary = json.loads(subprocess.check_output(cmd + ["--timeout-path"], cwd=temp))
            self.assertEqual(summary["timeout_path"],
                             {"nodes": ["prepare", "summary", "report"], "seconds": 33.5})
            self.assertNotIn("stages", summary)
            both = json.loads(subprocess.check_output(cmd + ["--timeout-path", "--stages"], cwd=temp))
            self.assertEqual(both["timeout_path"], summary["timeout_path"])
            self.assertEqual(len(both["stages"]), 3)

    def test_dependency_stages_are_deterministic_and_exclude_inputs(self):
        data = json.loads((ROOT / "examples/report-workflow.json").read_text(encoding="utf-8"))
        data["workflow"]["nodes"].reverse()
        data["inputs"]["topic"] = "sample-input-do-not-print"
        with tempfile.TemporaryDirectory() as temp:
            source = Path(temp) / "workflow.json"
            source.write_text(json.dumps(data), encoding="utf-8")
            cmd = [sys.executable, "-m", "flowtrail", "validate", str(source)]
            self.assertNotIn("stages", json.loads(subprocess.check_output(cmd, cwd=temp)))
            out = subprocess.check_output([*cmd, "--stages"], cwd=temp)
            self.assertNotIn(b"sample-input-do-not-print", out)
            self.assertEqual(json.loads(out)["stages"],
                             [["prepare"], ["risks", "summary"], ["report"]])
            self.assertEqual(list(Path(temp).iterdir()), [source])
