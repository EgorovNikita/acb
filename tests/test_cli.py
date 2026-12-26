"""Use the documented isolated CLI in temporary directories."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
FLAGS = ["--family", "waiting", "--mode", "subscribe", "--fault", "after"]


class CommandLine(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()

    def call(self, *args, valid=True):
        proc = subprocess.run([sys.executable, "-I", "-B", str(ROOT / "run.py"), *args],
                              cwd=self.root, capture_output=True, timeout=15, check=False)
        self.assertEqual(proc.returncode == 0, valid, proc.stderr)
        self.assertNotIn(b"Traceback", proc.stderr)
        return proc.stdout

    def test_isolated_repeat_then_verify(self):
        self.call("case", *FLAGS, "--output", "a.json")
        self.call("case", *FLAGS, "--output", "b.json")
        self.assertEqual((self.root / "a.json").read_bytes(), (self.root / "b.json").read_bytes())
        metrics = json.loads(self.call("check", *FLAGS, "--input", "a.json"))["metrics"]
        self.assertEqual((metrics["resolved_at"], metrics["resume"], metrics["ack"]), (3, 1, 1))
        explanation = self.call("check", *FLAGS, "--input", "a.json", "--explain")
        self.assertIn(b"committed", explanation)
        self.assertIn("édition", explanation.decode("utf-8"))
        self.assertNotIn(b"\r", explanation)
        self.assertIn(b"crash", explanation)
        self.call("check", *FLAGS, "--input", "a.json", "--seed", "99", valid=False)
        self.call("case", *FLAGS, "--output", "a.json", valid=False)

    def test_trace_framing_and_invalid_stream(self):
        self.call("case", *FLAGS, "--output", "run.json")
        path = self.root / "run.json"
        path.write_bytes(path.read_bytes() + b"\n")
        self.call("check", *FLAGS, "--input", "run.json", valid=False)
        self.call("case", "--mode", "read", "--family", "waiting", "--fault", "changed-id",
                  "--output", "rejected.json", valid=False)
        self.assertFalse((self.root / "rejected.json").exists())

    def test_silence_is_a_valid_measurement(self):
        args = ["--mode", "subscribe", "--family", "waiting", "--variant"]
        self.call("case", *args, "--output", "loss.json")
        m = json.loads(self.call("check", *args, "--input", "loss.json"))["metrics"]
        self.assertEqual((m["omitted"], m["success"]), (1, 0))

    def test_standalone_verifier_imports_no_simulation(self):
        script = ("import sys; sys.path.insert(0,sys.argv[1]); import acb.study; "
                  "sys.exit(int(bool({'acb.engine','acb.experiment','acb.ledger'} & sys.modules.keys())))")
        subprocess.run([sys.executable, "-I", "-B", "-c", script, str(ROOT)],
                       cwd=self.root, timeout=15, check=True)
