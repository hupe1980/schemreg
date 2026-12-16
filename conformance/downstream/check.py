"""Rehearse release migration without publishing."""
import pathlib
import subprocess
import tempfile

BASE = "d7badfd6c3840a59f7a7ca29d7b1f8d5f3ed60a7"


failed = []


def check(label, *args):
    print(f"Checking {label}", flush=True)
    try:
        subprocess.run(args, timeout=1200, check=True, capture_output=True)
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired, OSError):
        failed.append(label)
        print(f"HOLD: {label} failed or timed out. Run {args[0]} {args[1]} locally for details.", flush=True)


if subprocess.check_output(["cargo", "semver-checks", "--version"], text=True).strip() != "cargo-semver-checks 0.52.0":
    raise SystemExit("HOLD: install cargo-semver-checks 0.52.0")
for features in ("", "avro", "json", "protobuf", "confluent", "apicurio", "glue", "all"):
    options = ["--all-features"] if features == "all" else ["--only-explicit-features"]
    if features and features != "all":
        options += ["--features", features]
    check(features or "core", "cargo", "semver-checks", "check-release", "--baseline-rev", BASE, *options)

root = pathlib.Path.cwd()
with tempfile.TemporaryDirectory() as work:
    package = pathlib.Path(work)
    (package / "src").mkdir()
    (package / "src/lib.rs").write_text((root / "examples/support/mod.rs").read_text())
    manifest = package / "Cargo.toml"
    manifest.write_text(f"""[package]
name = "standalone-registry"
version = "0.0.0"
edition = "2024"
[dependencies]
schemreg = {{ path = '{root}', default-features = false }}
""")
    check("standalone registry", "cargo", "check", "--manifest-path", manifest, "--target-dir", "target")
check("Kafka adapter", "cargo", "check", "--locked", "--manifest-path", "examples/krafka/Cargo.toml", "--target-dir", "target")

if failed:
    raise SystemExit("HOLD: " + ", ".join(failed))
