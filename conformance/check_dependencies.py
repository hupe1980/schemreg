"""Offline regression checks for the dependency policy and weekly audit."""
from pathlib import Path
import tomllib

manifest = tomllib.loads(Path("Cargo.toml").read_text())
for section in ("dependencies", "dev-dependencies"):
    spec = manifest[section]["serde_json"]
    version = spec["version"] if isinstance(spec, dict) else spec
    if tuple(map(int, version.split("."))) < (1, 0, 157):
        raise SystemExit(f"{section}: serde_json minimum must be >= 1.0.157")

workflow = Path(".github/workflows/ci.yml").read_text()
audit = workflow.split("\n  audit:\n", 1)[1].split("\n\n", 1)[0]
if "  schedule:\n    - cron:" not in workflow or "  contents: read" not in workflow:
    raise SystemExit("Missing scheduled read-only CI audit")
for required in ("timeout-minutes: 15", "cargo-audit@0.22.1", "run: just audit"):
    if required not in audit:
        raise SystemExit(f"Missing audit setting: {required}")
