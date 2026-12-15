"""Audit each graph with one database refresh and bounded, safe diagnostics."""
import json
import re
import subprocess


def audit():
    for index, path in enumerate(("Cargo.lock", "examples/krafka/Cargo.lock", "fuzz/Cargo.lock")):
        print(f"Auditing {path}", flush=True)
        args = ["cargo", "audit", "--deny", "warnings", "--json", "--file", path]
        if index:
            args.append("--no-fetch")
        result = subprocess.run(args, capture_output=True, timeout=280)
        if result.returncode:
            # Advisory descriptions and subprocess errors can contain arbitrary text.
            ids = sorted(set(re.findall(rb'RUSTSEC-\d{4}-\d{4}', result.stdout)))
            for advisory in ids:
                print(advisory.decode("ascii"))
            raise SystemExit(f"Audit failed for {path}. Inspect locally with cargo audit --deny warnings --file {path}")
        try:
            report = json.loads(result.stdout)
            if report["vulnerabilities"]["count"] or any(report["warnings"].values()):
                raise SystemExit(f"Unresolved findings in {path}")
        except (ValueError, KeyError, TypeError, AttributeError):
            raise SystemExit(f"Invalid audit report for {path}") from None


if __name__ == "__main__":
    audit()
