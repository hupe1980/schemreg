"""Negative controls use local stubs. No Docker or network required."""
import contextlib
import io
import os
from pathlib import Path
import tempfile
import runpy
import subprocess
import unittest
from unittest.mock import patch

from audit import audit


class Controls(unittest.TestCase):
    def test_glue_drift_reports_offset_without_body(self):
        with tempfile.TemporaryDirectory() as work:
            docker = Path(work) / "docker"
            docker.write_text('#!/bin/sh\ncase "$*" in *--network*) echo private-marker;; esac\n')
            docker.chmod(0o700)
            result = subprocess.run(
                ["bash", "conformance/glue/check.sh"], capture_output=True, timeout=5,
                env={**os.environ, "PATH": work + os.pathsep + os.environ["PATH"]},
            )
        self.assertNotEqual(result.returncode, 0)
        output = result.stdout + result.stderr
        self.assertIn(b"glue.tsv", output)
        self.assertNotIn(b"private-marker", output)

    def test_fuzz_failure_hides_corpus(self):
        with tempfile.TemporaryDirectory() as work:
            rustc = Path(work) / "rustc"
            rustc.write_text("#!/bin/sh\necho x86_64-unknown-linux-gnu\n")
            rustc.chmod(0o700)
            cargo = Path(work) / "cargo"
            cargo.write_text("""#!/bin/sh
case "$*" in
    *--version) echo cargo-fuzz 0.13.2 ;;
    *metadata*) exit 0 ;;
    *"--target x86_64-unknown-linux-gnu"*) echo private-marker >&2; exit 77 ;;
    *) exit 0 ;;
esac
""")
            cargo.chmod(0o700)
            result = subprocess.run(
                ["bash", "fuzz/run.sh", "replay", "fuzz/seeds/id"],
                capture_output=True, timeout=5,
                env={**os.environ, "PATH": work + os.pathsep + os.environ["PATH"]},
            )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"Decoder campaign failed", result.stderr)
        self.assertNotIn(b"private-marker", result.stdout + result.stderr)

    def test_database_failure_stops_before_cached_graphs(self):
        failed = subprocess.CompletedProcess([], 1, b'private-marker RUSTSEC-2026-0649')
        output = io.StringIO()
        with patch("subprocess.run", return_value=failed) as command, contextlib.redirect_stdout(output):
            with self.assertRaises(SystemExit) as failure:
                audit()
        command.assert_called_once()
        self.assertNotIn("--no-fetch", command.call_args.args[0])
        self.assertIn("RUSTSEC-2026-0649", output.getvalue())
        self.assertNotIn("private-marker", output.getvalue() + str(failure.exception))

    def test_timeout_holds_candidate_without_printing_manifest(self):
        timeout = subprocess.TimeoutExpired(["cargo"], 1200, stderr=b"private-marker")
        output = io.StringIO()
        with patch("subprocess.check_output", return_value="cargo-semver-checks 0.51.0"), \
             patch("subprocess.run", side_effect=timeout) as command, contextlib.redirect_stdout(output):
            with self.assertRaises(SystemExit) as failure:
                runpy.run_path("conformance/downstream/check.py")
        self.assertTrue(all(call.kwargs["timeout"] == 1200 and call.kwargs["capture_output"]
                            for call in command.call_args_list))
        self.assertIn("standalone registry", str(failure.exception))
        self.assertIn("Kafka adapter", str(failure.exception))
        self.assertNotIn("private-marker", output.getvalue() + str(failure.exception))


if __name__ == "__main__":
    unittest.main()
