#!/usr/bin/env bash
# Usage: bash ci/audit.sh from a clean checkout. Linux amd64 CI or local Trivy.
set -euo pipefail
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
trap 'exit 130' INT TERM
if [[ -n ${CI:-} || ! -x $(command -v trivy || true) ]]; then
  [[ $(uname -sm) == 'Linux x86_64' ]] || { echo 'Install Trivy 0.77.0 locally.' >&2; exit 2; }
  curl -fsSL --max-time 180 --retry 2 https://github.com/aquasecurity/trivy/releases/download/v0.77.0/trivy_0.77.0_Linux-64bit.tar.gz -o "$scratch/tool.tgz"
  echo "c9504e6ff8184b91e8e7266c84ad8538f76347f1e5488e07cb083855883cd9a6  $scratch/tool.tgz" | sha256sum -c -
  tar -xzf "$scratch/tool.tgz" -C "$scratch" trivy
  export PATH="$scratch:$PATH"
fi
# Resolve libraries through Maven to avoid redundant POM lookups by the scanner.
mvn -B -ntp dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory="$scratch/runtime"
trivy fs --offline-scan --scanners vuln,misconfig --severity HIGH,CRITICAL --exit-code 1 .
trivy rootfs --offline-scan --scanners vuln --severity HIGH,CRITICAL \
  --format json --list-all-pkgs -o "$scratch/jars.json" "$scratch/runtime"
python3 - "$scratch/jars.json" <<'PYTHON'
import hashlib
import json
import sys
from pathlib import Path

results = json.loads(Path(sys.argv[1]).read_text())["Results"]
packages = [pkg for target in results if target["Type"] == "jar" for pkg in target["Packages"]]
for component in ("beam-sdks-java-core", "kafka-clients", "flink-runtime"):
    if not any(component in pkg["Name"] for pkg in packages):
        raise SystemExit("Missing runtime package in Trivy inventory: " + component)
print("Runtime Java packages checked:", len(packages))
# The upstream Beam bundle relocates its own Guava. Updating the direct jar
# cannot change this copy. Require the exact artifact and all runtime guards.
bundle = "beam-vendor-grpc-1_69_0-0.1.jar"
expected = "5ce988f3020b4c0b07e68168205906c932f5871ecc5fce6f520f335f2859dbef"
filters = [line for line in Path("jvm.args").read_text().splitlines()
           if line.startswith("-Djdk.serialFilter=")]
for target in results:
    for finding in target.get("Vulnerabilities", []):
        key = (finding["VulnerabilityID"], finding["PkgName"],
               finding["InstalledVersion"], finding.get("PkgPath"))
        print("Runtime advisory:", *key)
        if key != ("CVE-2026-102554", "com.google.guava:guava", "33.3.1-jre", bundle):
            raise SystemExit("Unreviewed high or critical vulnerability")
        jar = Path(sys.argv[1]).parent / "runtime" / bundle
        if hashlib.sha256(jar.read_bytes()).hexdigest() != expected or len(filters) != 1:
            raise SystemExit("Changed artifact or missing process filter")
        rules = filters[0].split("=", 1)[1].split(";")
        for prefix in ("org.apache.beam.vendor.grpc.v1p69p0", "org.apache.flink.shaded.guava32"):
            for name in ("CompactHashMap", "CompactHashSet", "MapMakerInternalMap"):
                if f"!{prefix}.com.google.common.collect.{name}*" not in rules:
                    raise SystemExit("Missing relocated deserialization filter")
        print("Residual upstream risk. Filter required. Recheck on every Beam upgrade.")
PYTHON
