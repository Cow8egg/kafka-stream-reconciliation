"""Run focused disposable fault injections after ./run test. No network or retained test logs."""

from pathlib import Path
import shutil
import subprocess
import tempfile
import xml.etree.ElementTree as ET

CASES = (
    (
        "Settlement",
        "e.schema() != 1",
        "e.schema() < 1",
        "SettlementTest",
        "revisionOrderConflictAndDuplicate",
    ),
    (
        "Settlement",
        "disputed.forEach(versions::remove);",
        "",
        "SettlementTest",
        "revisionOrderConflictAndDuplicate",
    ),
    (
        "Settlement",
        "a.revision() > b.revision()",
        "a.revision() < b.revision()",
        "SettlementTest",
        "revisionOrderConflictAndDuplicate",
    ),
    (
        "Settlement",
        "old != null && !old.payload().equals(e.payload())",
        "old != null",
        "SettlementTest",
        "revisionOrderConflictAndDuplicate",
    ),
    (
        "Repair",
        "Objects.equals(current.get(k), reference.get(k))",
        "current.containsKey(k)",
        "SettlementTest",
        "equalMoneyDifferentHistory",
    ),
    (
        "Repair",
        "else result.put(key, Settlement.resolve(slice));",
        "else result.remove(key);",
        "SettlementTest",
        "equalMoneyDifferentHistory",
    ),
    (
        "Journal",
        "return false;",
        "return true;",
        "SettlementTest",
        "journalAckBeforeCheckpoint",
    ),
    (
        "Compare",
        "!source.equals(observed)",
        "false",
        "CompareTest",
        "incompleteAlteredAndWrongCutoff",
    ),
    (
        "Windows",
        "Duration.standardMinutes(grace)",
        "Duration.standardMinutes(180)",
        "WindowsTest",
        "sqlAgainstFlink",
    ),
)


def run() -> None:
    """Require the selected test case to fail, never accept compiler or environment errors."""
    for module, before, after, suite, method in CASES:
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            for path in ("src", "examples"):
                shutil.copytree(path, root / path)
            for path in ("pom.xml", "jvm.args"):
                shutil.copy(path, root)
            source = root / "src/main/java/reconcile" / (module + ".java")
            code = source.read_text()
            if code.count(before) != 1:
                raise RuntimeError(f"Stale mutation in {module}")
            source.write_text(code.replace(before, after))
            result = subprocess.run(
                ["mvn", "-o", "-B", "-ntp", "test", f"-Dtest={suite}#{method}"],
                cwd=work,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                timeout=150,
                check=False,
            )
            xml = root / f"target/surefire-reports/TEST-reconcile.{suite}.xml"
            if not result.returncode or not xml.exists():
                raise RuntimeError(f"No test failure for {module} {method}")
            cases = ET.parse(xml).findall("testcase")
            case = next(
                (c for c in cases if c.get("name", "").split("(")[0] == method), None
            )
            if case is None or case.find("failure") is None:
                raise RuntimeError(f"Expected assertion failure from {method}")
            print(f"Detected {module}: {before}", flush=True)


if __name__ == "__main__":
    run()
