#!/usr/bin/env bash
# Usage: bash ci/test.sh at the repository root.
set -euo pipefail
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
if [[ -n ${CI:-} ]]; then
  python3 -m venv "$scratch/qa"
  source "$scratch/qa/bin/activate"
  python3 -m pip install --require-hashes -r ci/requirements.txt
  python3 -m compileall -q ci
  black --check ci
  flake8 --max-line-length=105 ci
  mypy --cache-dir=/dev/null --check-untyped-defs ci
fi
curl -fsSL --retry 2 --max-time 100 https://repo.maven.apache.org/maven2/com/google/googlejavaformat/google-java-format/1.29.0/google-java-format-1.29.0-all-deps.jar -o "$scratch/format.jar"
echo "aeb4e1831d56011e7e06f3393c4e17340c7cca0fd7ba9076ab8dc0624759f7f0  $scratch/format.jar" | shasum -a 256 -c -
java -jar "$scratch/format.jar" --dry-run --set-exit-if-changed src/{main,test}/java/reconcile/*.java cloud/*.java cloud/*/*.java
./run demo
cloud/run google check
cloud/run azure check
