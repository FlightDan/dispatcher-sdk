#!/usr/bin/env python3
"""Reuse complete CI acceptance and its original distribution files for release."""
from __future__ import annotations

import argparse
import ast
import email
import io
import json
from pathlib import Path, PurePosixPath
import re
import subprocess
import sys
import tarfile
import zipfile


WORKFLOW_PATH = ".github/workflows/ci.yml"
EXPECTED_JOBS = (
    frozenset(
        f"{runner} / Python {version} / {architecture} (shard {shard}/2)"
        for runner, architecture in (
            ("ubuntu-latest", "x64"),
            ("ubuntu-24.04-arm", "arm64"),
        )
        for version in ("3.10", "3.11", "3.12", "3.13")
        for shard in (1, 2)
    )
    | frozenset(
        f"{runner} / Python {version} / {architecture} (shard {shard}/4)"
        for runner, version, architecture in (
            *(("windows-latest", version, "x64") for version in ("3.10", "3.11", "3.12", "3.13")),
            ("windows-11-arm", "3.10", "x64"),
            *(("windows-11-arm", version, "arm64") for version in ("3.11", "3.12", "3.13")),
        )
        for shard in (1, 2, 3, 4)
    )
    | {"secrets", "package"}
)


class CandidateError(Exception):
    """Release provenance or package input is missing or malformed."""


def require_mapping(value, context):
    if not isinstance(value, dict):
        raise CandidateError(f"{context}: expected an object")
    return value


def positive_id(value, context):
    if type(value) is not int or value <= 0:
        raise CandidateError(f"{context}: expected a positive integer")
    return value


def text_field(record, key, context):
    value = record.get(key)
    if not isinstance(value, str) or not value:
        raise CandidateError(f"{context}: missing {key}")
    return value


class GitHub:
    def __init__(self, repository):
        if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repository):
            raise CandidateError("repository must be OWNER/REPO")
        self.repository = repository

    def request(self, endpoint, *, paginated=False):
        command = ["gh", "api", f"repos/{self.repository}/{endpoint}"]
        if paginated:
            command.append("--paginate")
        # Leave stderr untouched so authentication, permission and API failures
        # retain the original gh diagnostic instead of becoming 'no candidate'.
        completed = subprocess.run(command, stdout=subprocess.PIPE, check=True)
        try:
            if not paginated:
                return json.loads(completed.stdout)
            # Older gh versions support --paginate without --slurp. Decode
            # each complete page object, retaining malformed/truncated input
            # as a visible error rather than treating it as an empty result.
            source = completed.stdout.decode("utf-8")
            decoder = json.JSONDecoder()
            pages, offset = [], 0
            while source[offset:].strip():
                offset += len(source[offset:]) - len(source[offset:].lstrip())
                page, offset = decoder.raw_decode(source, offset)
                pages.append(page)
            return pages
        except (ValueError, UnicodeError) as exc:
            raise CandidateError(f"{endpoint}: invalid API JSON: {exc}") from exc

    def items(self, endpoint, key):
        pages = self.request(endpoint, paginated=True)
        if not isinstance(pages, list) or not pages:
            raise CandidateError(f"{endpoint}: missing paginated response")
        records = []
        totals = []
        for page in pages:
            page = require_mapping(page, endpoint)
            if "total_count" in page:
                total = page["total_count"]
                if type(total) is not int or total < 0:
                    raise CandidateError(f"{endpoint}: invalid total_count")
                totals.append(total)
            values = page.get(key)
            if not isinstance(values, list):
                raise CandidateError(f"{endpoint}: missing {key} array")
            records.extend(require_mapping(value, f"{endpoint}/{key}") for value in values)
        if totals and (len(set(totals)) != 1 or totals[0] != len(records)):
            raise CandidateError(f"{endpoint}: incomplete or changing paginated response")
        return records

    def archive(self, artifact_id):
        return subprocess.run(
            ["gh", "api", f"repos/{self.repository}/actions/artifacts/{artifact_id}/zip"],
            stdout=subprocess.PIPE, check=True,
        ).stdout


def find_candidate(api, commit, *, exclude_run=None, required=False):
    if not re.fullmatch(r"[0-9a-fA-F]{40}", commit):
        raise CandidateError("commit must be a complete Git commit ID")
    workflow = require_mapping(api.request("actions/workflows/ci.yml"), "CI workflow")
    workflow_id = positive_id(workflow.get("id"), "CI workflow id")
    if workflow.get("path") != WORKFLOW_PATH:
        raise CandidateError("CI workflow path does not match ci.yml")
    runs = api.items(f"actions/workflows/{workflow_id}/runs?head_sha={commit}&per_page=100", "workflow_runs")
    for run in runs:
        positive_id(run.get("id"), "CI run id")
    reasons = []
    for run in sorted(runs, key=lambda value: value["id"], reverse=True):
        run_id = run["id"]
        if run_id == exclude_run:
            continue
        repository = require_mapping(run.get("repository"), f"run {run_id} repository")
        head_repository = require_mapping(run.get("head_repository"), f"run {run_id} head repository")
        if text_field(repository, "full_name", f"run {run_id} repository").lower() != api.repository.lower():
            raise CandidateError(f"run {run_id}: repository mismatch")
        if run.get("workflow_id") != workflow_id or run.get("path") != WORKFLOW_PATH:
            raise CandidateError(f"run {run_id}: workflow identity mismatch")
        if text_field(run, "head_sha", f"run {run_id}").lower() != commit.lower():
            raise CandidateError(f"run {run_id}: commit mismatch in filtered API response")
        event = text_field(run, "event", f"run {run_id}")
        status = text_field(run, "status", f"run {run_id}")
        if "conclusion" not in run:
            raise CandidateError(f"run {run_id}: missing conclusion")
        attempt = positive_id(run.get("run_attempt"), f"run {run_id} attempt")
        if text_field(head_repository, "full_name", f"run {run_id} head repository").lower() != api.repository.lower():
            reasons.append(f"run {run_id}: external head repository")
            continue
        if event not in {"push", "workflow_dispatch"}:
            reasons.append(f"run {run_id}: untrusted event {run.get('event')!r}")
            continue
        if status != "completed" or run.get("conclusion") != "success":
            reasons.append(f"run {run_id}: {run.get('status')}/{run.get('conclusion')}")
            continue
        jobs = api.items(f"actions/runs/{run_id}/attempts/{attempt}/jobs?per_page=100", "jobs")
        for job in jobs:
            text_field(job, "name", f"run {run_id} job")
            text_field(job, "status", f"run {run_id} job")
            if "conclusion" not in job:
                raise CandidateError(f"run {run_id}: job missing conclusion")
        expected = [job for job in jobs if job.get("name") in EXPECTED_JOBS]
        names = [job["name"] for job in expected]
        if len(names) != len(EXPECTED_JOBS) or set(names) != EXPECTED_JOBS:
            reasons.append(f"run {run_id} attempt {attempt}: incomplete or duplicate acceptance jobs")
            continue
        if any(job.get("status") != "completed" or job.get("conclusion") != "success" for job in expected):
            reasons.append(f"run {run_id} attempt {attempt}: acceptance jobs did not all succeed")
            continue
        artifact_name = f"release-packages-{run_id}-{attempt}"
        artifacts = api.items(f"actions/runs/{run_id}/artifacts?per_page=100", "artifacts")
        for artifact in artifacts:
            text_field(artifact, "name", f"run {run_id} artifact")
        matches = [artifact for artifact in artifacts if artifact.get("name") == artifact_name]
        if len(matches) != 1:
            reasons.append(f"run {run_id} attempt {attempt}: expected one {artifact_name} artifact")
            continue
        artifact = matches[0]
        artifact_id = positive_id(artifact.get("id"), f"run {run_id} artifact id")
        if type(artifact.get("expired")) is not bool:
            raise CandidateError(f"artifact {artifact_id}: missing expired flag")
        if artifact["expired"]:
            reasons.append(f"artifact {artifact_id}: expired")
            continue
        provenance = require_mapping(artifact.get("workflow_run"), f"artifact {artifact_id} workflow run")
        if provenance.get("id") != run_id or text_field(provenance, "head_sha", f"artifact {artifact_id}").lower() != commit.lower():
            raise CandidateError(f"artifact {artifact_id}: workflow run provenance mismatch")
        latest = require_mapping(api.request(f"actions/runs/{run_id}"), f"run {run_id} refresh")
        positive_id(latest.get("run_attempt"), f"run {run_id} refreshed attempt")
        text_field(latest, "status", f"run {run_id} refresh")
        if "conclusion" not in latest:
            raise CandidateError(f"run {run_id}: refresh missing conclusion")
        if latest.get("id") != run_id or latest.get("head_sha") != run["head_sha"]:
            raise CandidateError(f"run {run_id}: identity changed during eligibility check")
        if (latest.get("run_attempt") != attempt or latest.get("status") != "completed"
                or latest.get("conclusion") != "success"):
            reasons.append(f"run {run_id}: rerun started during eligibility check")
            continue
        return {"run_id": run_id, "run_attempt": attempt,
                "artifact_id": artifact_id, "artifact_name": artifact_name}
    if required:
        raise CandidateError("No complete CI acceptance with retained packages for " + commit +
                             (": " + "; ".join(reasons) if reasons else ": no eligible runs"))
    return {}


def safe_member(name):
    path = PurePosixPath(name)
    if not name or "\\" in name or path.is_absolute() or ".." in path.parts:
        raise CandidateError(f"Unsafe archive member: {name!r}")


def check_metadata(data, version, context):
    metadata = email.message_from_bytes(data)
    if metadata.get_all("Name") != ["dispatcher-sdk"] or metadata.get_all("Version") != [version]:
        raise CandidateError(f"{context}: distribution name/version mismatch")


def check_source_version(data, version, context):
    try:
        tree = ast.parse(data.decode("utf-8"))
        assignments = [node.value.value for node in tree.body
                       if isinstance(node, ast.Assign)
                       and any(isinstance(target, ast.Name) and target.id == "SOURCE_VERSION" for target in node.targets)
                       and isinstance(node.value, ast.Constant)]
    except (UnicodeError, SyntaxError) as exc:
        raise CandidateError(f"{context}: invalid runtime version source") from exc
    if assignments != [version]:
        raise CandidateError(f"{context}: runtime version mismatch")


def check_wheel(data, version):
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        names = archive.namelist()
        if len(names) != len(set(names)):
            raise CandidateError("wheel: duplicate archive members")
        for name in names:
            safe_member(name)
        metadata_path = f"dispatcher_sdk-{version}.dist-info/METADATA"
        if [name for name in names if name.endswith(".dist-info/METADATA")] != [metadata_path]:
            raise CandidateError("wheel: missing or extra distribution metadata")
        check_metadata(archive.read(metadata_path), version, "wheel")
        check_source_version(archive.read("dispatcher_sdk/_version.py"), version, "wheel")
        for document in ("LICENSE", "NOTICE"):
            matches = [name for name in names if ".dist-info/" in name and name.endswith("/" + document)]
            if len(matches) != 1 or not archive.read(matches[0]).strip():
                raise CandidateError(f"wheel: missing or empty {document}")


def read_pyproject_version(text, context):
    project = re.search(r"(?ms)^\[project\]\s*\n(.*?)(?=^\[|\Z)", text)
    versions = re.findall(r'^version\s*=\s*[\"\']([^\"\']+)[\"\']\s*$', project[1], re.MULTILINE) if project else []
    if len(versions) != 1 or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._+-]*", versions[0]):
        raise CandidateError(f"{context}: invalid or missing pyproject version")
    return versions[0]


def check_sdist(data, version):
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
        members = archive.getmembers()
        names = [member.name for member in members]
        if len(names) != len(set(names)):
            raise CandidateError("sdist: duplicate archive members")
        prefix = f"dispatcher_sdk-{version}/"
        for member in members:
            safe_member(member.name)
            if not (member.name == prefix[:-1] or member.name.startswith(prefix)) or not (member.isfile() or member.isdir()):
                raise CandidateError(f"sdist: unexpected member {member.name!r}")
        def read(relative):
            member = archive.getmember(prefix + relative)
            if not member.isfile():
                raise CandidateError(f"sdist: {relative} is not a file")
            stream = archive.extractfile(member)
            if stream is None:
                raise CandidateError(f"sdist: cannot read {relative}")
            return stream.read()
        check_metadata(read("PKG-INFO"), version, "sdist")
        check_source_version(read("src/dispatcher_sdk/_version.py"), version, "sdist")
        text = read("pyproject.toml").decode("utf-8")
        if read_pyproject_version(text, "sdist") != version:
            raise CandidateError("sdist: pyproject version mismatch")
        for document in ("LICENSE", "NOTICE"):
            if not read(document).strip():
                raise CandidateError(f"sdist: empty {document}")


def download_packages(api, artifact_id, destination, version):
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
        raise CandidateError("version must be a formal X.Y.Z release")
    positive_id(artifact_id, "artifact id")
    destination = Path(destination)
    if destination.exists() and (not destination.is_dir() or any(destination.iterdir())):
        raise CandidateError("package destination must be absent or empty")
    expected = {f"dispatcher_sdk-{version}-py3-none-any.whl", f"dispatcher_sdk-{version}.tar.gz"}
    try:
        with zipfile.ZipFile(io.BytesIO(api.archive(artifact_id))) as archive:
            names = archive.namelist()
            for name in names:
                safe_member(name)
            if len(names) != 2 or set(names) != expected:
                raise CandidateError("release artifact must contain exactly the expected wheel and sdist")
            packages = {name: archive.read(name) for name in names}
        check_wheel(packages[f"dispatcher_sdk-{version}-py3-none-any.whl"], version)
        check_sdist(packages[f"dispatcher_sdk-{version}.tar.gz"], version)
    except (zipfile.BadZipFile, tarfile.TarError, KeyError, UnicodeError, ValueError, EOFError) as exc:
        raise CandidateError(f"Invalid release package archive: {exc}") from exc
    destination.mkdir(parents=True, exist_ok=True)
    for name, data in packages.items():
        (destination / name).write_bytes(data)
    return {"packages": [str(destination / name) for name in sorted(packages)]}


def retain_packages(api, *, run_id, run_attempt, commit, destination, version, staging_dir=None):
    positive_id(run_id, "run id")
    positive_id(run_attempt, "run attempt")
    if not re.fullmatch(r"[0-9a-fA-F]{40}", commit):
        raise CandidateError("commit must be a complete Git commit ID")
    if not isinstance(version, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._+-]*", version):
        raise CandidateError("invalid package version")
    destination = Path(destination)
    if destination.exists() and (not destination.is_dir() or any(destination.iterdir())):
        raise CandidateError("package destination must be absent or empty")
    wheel_name = f"dispatcher_sdk-{version}-py3-none-any.whl"
    sdist_name = f"dispatcher_sdk-{version}.tar.gz"
    expected = {wheel_name, sdist_name}
    pattern = re.compile(rf"^candidate-packages-{run_id}-attempt-([1-9][0-9]*)$")

    packages = None
    chosen_attempt = None
    source = None
    if staging_dir is not None:
        staging_root = Path(staging_dir)
        if staging_root.is_dir():
            staged = {}
            for entry in staging_root.iterdir():
                match = pattern.fullmatch(entry.name)
                if match is None:
                    continue
                if entry.is_symlink() or not entry.is_dir():
                    raise CandidateError(f"Unsafe staged candidate directory: {entry.name!r}")
                attempt_num = int(match.group(1))
                if attempt_num > run_attempt:
                    raise CandidateError(
                        f"Staged candidate attempt {attempt_num} exceeds run attempt {run_attempt}"
                    )
                if attempt_num in staged:
                    raise CandidateError(f"Duplicate staged candidate for attempt {attempt_num}")
                staged[attempt_num] = entry
            if staged:
                chosen_attempt = max(staged)
                chosen_dir = staged[chosen_attempt]
                children = list(chosen_dir.iterdir())
                for child in children:
                    if child.is_symlink() or not child.is_file():
                        raise CandidateError(f"Unsafe staged package file: {child.name!r}")
                names = [child.name for child in children]
                if len(names) != 2 or set(names) != expected:
                    raise CandidateError(
                        "candidate package directory must contain exactly the expected wheel and sdist"
                    )
                packages = {child.name: child.read_bytes() for child in children}
                source = "staging"

    if packages is None:
        artifacts = api.items(f"actions/runs/{run_id}/artifacts?per_page=100", "artifacts")
        by_attempt = {}
        reasons = []
        for artifact in artifacts:
            name = text_field(artifact, "name", f"run {run_id} artifact")
            match = pattern.fullmatch(name)
            if match is None:
                continue
            attempt_num = int(match.group(1))
            if attempt_num > run_attempt:
                raise CandidateError(
                    f"Candidate artifact {name!r} exceeds run attempt {run_attempt}"
                )
            artifact_id = positive_id(artifact.get("id"), f"run {run_id} artifact id")
            if type(artifact.get("expired")) is not bool:
                raise CandidateError(f"artifact {artifact_id}: missing expired flag")
            if artifact["expired"]:
                reasons.append(f"{name}: expired")
                continue
            provenance = require_mapping(artifact.get("workflow_run"), f"artifact {artifact_id} workflow run")
            if (provenance.get("id") != run_id
                    or text_field(provenance, "head_sha", f"artifact {artifact_id}").lower() != commit.lower()):
                raise CandidateError(f"artifact {artifact_id}: workflow run provenance mismatch")
            by_attempt.setdefault(attempt_num, []).append(artifact_id)
        if not by_attempt:
            raise CandidateError(
                f"No eligible candidate-packages artifact for run {run_id}"
                + (": " + "; ".join(reasons) if reasons else "")
            )
        chosen_attempt = max(by_attempt)
        if len(by_attempt[chosen_attempt]) != 1:
            raise CandidateError(
                f"Duplicate candidate-packages artifacts for run {run_id} attempt {chosen_attempt}"
            )
        artifact_id = by_attempt[chosen_attempt][0]
        try:
            with zipfile.ZipFile(io.BytesIO(api.archive(artifact_id))) as archive:
                names = archive.namelist()
                for name in names:
                    safe_member(name)
                if len(names) != 2 or set(names) != expected:
                    raise CandidateError(
                        "candidate artifact must contain exactly the expected wheel and sdist"
                    )
                packages = {name: archive.read(name) for name in names}
        except (zipfile.BadZipFile, tarfile.TarError, KeyError, UnicodeError, ValueError, EOFError) as exc:
            raise CandidateError(f"Invalid candidate package archive: {exc}") from exc
        source = "api"

    try:
        check_wheel(packages[wheel_name], version)
        check_sdist(packages[sdist_name], version)
    except (zipfile.BadZipFile, tarfile.TarError, KeyError, UnicodeError, ValueError, EOFError) as exc:
        raise CandidateError(f"Invalid candidate package archive: {exc}") from exc

    destination.mkdir(parents=True, exist_ok=True)
    for name, data in packages.items():
        (destination / name).write_bytes(data)
    return {
        "attempt_source": chosen_attempt,
        "packages": [str(destination / name) for name in sorted(packages)],
        "source": source,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    find = commands.add_parser("find")
    find.add_argument("--repository", required=True)
    find.add_argument("--commit", required=True)
    find.add_argument("--exclude-run", type=int)
    find.add_argument("--require", action="store_true")
    download = commands.add_parser("download")
    download.add_argument("--repository", required=True)
    download.add_argument("--artifact-id", required=True, type=int)
    download.add_argument("--destination", required=True)
    download.add_argument("--version", required=True)
    retain = commands.add_parser("retain")
    retain.add_argument("--repository", required=True)
    retain.add_argument("--run-id", required=True, type=int)
    retain.add_argument("--run-attempt", required=True, type=int)
    retain.add_argument("--commit", required=True)
    retain.add_argument("--destination", required=True)
    retain.add_argument("--pyproject", default="pyproject.toml")
    retain.add_argument("--staging-dir")
    args = parser.parse_args(argv)
    try:
        api = GitHub(args.repository)
        if args.command == "find":
            result = find_candidate(api, args.commit, exclude_run=args.exclude_run, required=args.require)
        elif args.command == "download":
            result = download_packages(api, args.artifact_id, args.destination, args.version)
        else:
            pyproject = Path(args.pyproject)
            try:
                pyproject_text = pyproject.read_text(encoding="utf-8")
            except OSError as exc:
                raise CandidateError(f"cannot read {pyproject}: {exc}") from exc
            version = read_pyproject_version(pyproject_text, str(pyproject))
            result = retain_packages(
                api,
                run_id=args.run_id,
                run_attempt=args.run_attempt,
                commit=args.commit,
                destination=args.destination,
                version=version,
                staging_dir=args.staging_dir,
            )
    except CandidateError as exc:
        print(str(exc), file=sys.stderr)
        return 1
    except subprocess.CalledProcessError as exc:
        return exc.returncode or 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
