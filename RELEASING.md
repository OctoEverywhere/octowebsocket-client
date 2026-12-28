# Releasing octowebsocket-client

## Prepare the fork

- For an upstream upgrade, start a new branch from the upstream tag, for example
  `git switch -c octo-1.10.0 v1.10.0`. Keep earlier release branches intact.
- Replay the fork commits in order. The 1.10.0 branch started with the changes in
  `v1.9.0..octo`. When upgrading from 1.10.0, review `v1.10.0..octo-1.10.0`.
  Keep the temporary 1.10.1 backport last. Drop it once the new base includes
  upstream 8f73b70 or equivalent fixes. Review the compatibility notes in that commit.
- Confirm the version is available on [PyPI](https://pypi.org/project/octowebsocket-client/#history).
  Match `setup.py`, `octowebsocket/__init__.py` and `docs/source/conf.py`.
  Update the release notes and branch links in `README.md` and `ChangeLog`.
- Run the [local tests](README.md#local-reliability-tests) and commit the changes.
  Check `git remote -v`. In these examples `octows` points to
  `https://github.com/OctoEverywhere/octowebsocket-client.git`.

## Build and verify

These PowerShell examples use the Windows Python launcher. With an activated
virtual environment use `python` in place of `py -3`. On Linux and macOS use
`python3`. The wrappers `.\upload.ps1` and `sh upload.sh` accept the same targets
as `release.py`. Running without a target only builds and checks the package.

```powershell
py -3 -m pip install build twine
py -3 release.py
```

The script exports the current Git commit, builds the source distribution and
wheel in a temporary directory, and runs `twine check --strict`. It saves the two
files under `dist/` and the commit and SHA-256 hashes in `.build/release.json`.
The upload commands check these again. If the commit or files change, rebuild
and repeat verification.

Install the wheel in a fresh environment. The isolated interpreter flag keeps
the checkout off the import path.

```powershell
$verify = Join-Path $env:TEMP ("octows-" + [guid]::NewGuid())
py -3 -m venv $verify
& "$verify\Scripts\python.exe" -m pip install --no-deps .\dist\octowebsocket_client-1.10.0-py3-none-any.whl
& "$verify\Scripts\python.exe" -I -c "import octowebsocket as ws; print(ws.__file__, ws.__version__); assert ws.__version__ == '1.10.0'"
```

## Publish 1.10.0

Use the fork tag `octo-v1.10.0`. The tag `v1.10.0` belongs to upstream. If the
fork tag already exists, verify it points at HEAD and skip the tag creation command.

```powershell
git tag -a octo-v1.10.0 -m "octowebsocket-client 1.10.0"
git push --atomic octows octo-1.10.0 refs/tags/octo-v1.10.0
```

Review the pushed commit and any configured checks. Optionally run
`py -3 release.py testpypi` with a separate [TestPyPI](https://test.pypi.org/)
account and token. This uploads only to TestPyPI.

For production, use a [PyPI API token](https://pypi.org/manage/account/#api-tokens)
scoped to `octowebsocket-client`. Paste the complete token, including `pypi-`,
into the hidden Twine prompt. Keep it out of commands, logs and Git.

```powershell
py -3 release.py pypi
```

Verify that [PyPI](https://pypi.org/project/octowebsocket-client/1.10.0/#files)
lists both files and that the hashes match `.build/release.json`. Test a fresh
installation from the index before updating the Homeway and OctoEverywhere pins.

```powershell
$verify = Join-Path $env:TEMP ("octows-" + [guid]::NewGuid())
py -3 -m venv $verify
& "$verify\Scripts\python.exe" -m pip install --no-cache-dir --no-deps --index-url https://pypi.org/simple octowebsocket-client==1.10.0
& "$verify\Scripts\python.exe" -I -c "import octowebsocket as ws; print(ws.__file__, ws.__version__); assert ws.__version__ == '1.10.0'"
```
