"""Offline regression checks for the dependency policy and the CI audit."""
from pathlib import Path
import tomllib

manifest = tomllib.loads(Path("Cargo.toml").read_text())
for section in ("dependencies", "dev-dependencies"):
    spec = manifest[section]["serde_json"]
    version = spec["version"] if isinstance(spec, dict) else spec
    if tuple(map(int, version.split("."))) < (1, 0, 157):
        raise SystemExit(f"{section}: serde_json minimum must be >= 1.0.157")

workflow = Path(".github/workflows/ci.yml").read_text()
audit = workflow.split("\n  supply-chain:\n", 1)[1].split("\n\n", 1)[0]
if "  contents: read" not in workflow:
    raise SystemExit("Missing read-only CI permissions")
for required in ("timeout-minutes: 15", "cargo-audit@0.23.0", "run: just audit"):
    if required not in audit:
        raise SystemExit(f"Missing audit setting: {required}")
