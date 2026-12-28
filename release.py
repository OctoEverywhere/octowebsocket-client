"""Build the committed fork or publish the exact pair of checked distributions."""

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import zipfile

from octowebsocket import __version__


ROOT = Path(__file__).resolve().parent
DIST = ROOT / "dist"
RECORD = ROOT / ".build" / "release.json"
PREFIX = f"octowebsocket_client-{__version__}"
FILES = [PREFIX + "-py3-none-any.whl", PREFIX + ".tar.gz"]
UPLOAD_URLS = {
    "testpypi": "https://test.pypi.org/legacy/",
    "pypi": "https://upload.pypi.org/legacy/",
}


def run(*args):
    subprocess.run(args, cwd=ROOT, check=True)


def check_files(directory):
    paths = [directory / name for name in FILES]
    if not all(path.is_file() for path in paths):
        raise SystemExit(f"Expected {FILES} in {directory}. Check setup.py and __version__.")
    run(sys.executable, "-m", "twine", "check", "--strict", *paths)
    return {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in paths}


def build(commit):
    # Export tracked files only. A previous build, egg-info or an untracked
    # file in examples/ must never leak into the source distribution.
    with tempfile.TemporaryDirectory() as tmp:
        source = Path(tmp) / "source"
        archive = Path(tmp) / "source.zip"
        run("git", "archive", "--format=zip", "-o", archive, commit)
        with zipfile.ZipFile(archive) as files:
            files.extractall(source)
        run(sys.executable, "-m", "build", source)
        hashes = check_files(source / "dist")
        DIST.mkdir(exist_ok=True)
        for name in FILES:
            shutil.copyfile(source / "dist" / name, DIST / name)
    RECORD.parent.mkdir(exist_ok=True)
    RECORD.write_text(json.dumps({"commit": commit, "sha256": hashes}, indent=2), encoding="utf-8")
    print(f"Checked {PREFIX} from {commit} in {DIST}. No files uploaded.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", nargs="?", choices=["build", *UPLOAD_URLS], default="build")
    target = parser.parse_args().target
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    if subprocess.call(["git", "diff", "--quiet", "HEAD", "--"], cwd=ROOT):
        raise SystemExit("Tracked files differ from HEAD. Commit release changes before building.")
    if target == "build":
        build(commit)
        return

    if not RECORD.is_file():
        raise SystemExit("Build the release first.")
    record = json.loads(RECORD.read_text(encoding="utf-8"))
    if record["commit"] != commit or record["sha256"] != check_files(DIST):
        raise SystemExit("The commit or distributions changed. Rebuild and verify before uploading.")
    run(sys.executable, "-m", "twine", "upload", "--repository-url", UPLOAD_URLS[target],
        "--username", "__token__", *(DIST / name for name in FILES))


if __name__ == "__main__":
    main()
