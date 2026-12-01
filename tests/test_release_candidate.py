from __future__ import annotations

import copy
import importlib.util
import io
import json
from pathlib import Path
import subprocess
import tarfile
import tempfile
import unittest
from unittest.mock import patch
import zipfile


SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "release_candidate.py"
SPEC = importlib.util.spec_from_file_location("release_candidate", SCRIPT)
release = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(release)
COMMIT = "a" * 40
VERSION = "0.7.2"


def run_record(run_id=100, attempt=1):
    return {"id": run_id, "workflow_id": 10, "path": release.WORKFLOW_PATH,
            "repository": {"full_name": "owner/repo"},
            "head_repository": {"full_name": "owner/repo"}, "head_sha": COMMIT,
            "event": "push", "status": "completed", "conclusion": "success",
            "run_attempt": attempt}


class FakeGitHub:
    repository = "owner/repo"

    def __init__(self):
        self.runs = [run_record()]
        self.jobs = [{"name": name, "status": "completed", "conclusion": "success"}
                     for name in sorted(release.EXPECTED_JOBS)]
        self.artifacts = [{"id": 500, "name": "release-packages-100-1", "expired": False,
                           "workflow_run": {"id": 100, "head_sha": COMMIT}}]
        self.calls = []
        self.download = b""
        self.refreshed = None

    def request(self, endpoint):
        self.calls.append(endpoint)
        if endpoint == "actions/workflows/ci.yml":
            return {"id": 10, "path": release.WORKFLOW_PATH}
        if endpoint.startswith("actions/runs/"):
            return copy.deepcopy(self.refreshed or next(run for run in self.runs if str(run["id"]) == endpoint.split("/")[-1]))
        raise AssertionError(endpoint)

    def items(self, endpoint, key):
        self.calls.append(endpoint)
        return copy.deepcopy({"workflow_runs": self.runs, "jobs": self.jobs,
                              "artifacts": self.artifacts}[key])

    def archive(self, artifact_id):
        self.calls.append(artifact_id)
        return self.download


def zip_bytes(entries):
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w") as archive:
        for name, data in entries:
            archive.writestr(name, data)
    return stream.getvalue()


def packages(*, version=VERSION, wheel_version=None, sdist_version=None, source_version=None,
             project_version=None, sdist_link=False):
    wheel_version = version if wheel_version is None else wheel_version
    sdist_version = version if sdist_version is None else sdist_version
    source_version = version if source_version is None else source_version
    project_version = version if project_version is None else project_version
    wheel = zip_bytes([
        (f"dispatcher_sdk-{version}.dist-info/METADATA",
         f"Name: dispatcher-sdk\nVersion: {wheel_version}\n"),
        ("dispatcher_sdk/_version.py", f'SOURCE_VERSION = "{source_version}"\n'),
        (f"dispatcher_sdk-{version}.dist-info/licenses/LICENSE", "license text"),
        (f"dispatcher_sdk-{version}.dist-info/licenses/NOTICE", "notice text"),
    ])
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w:gz") as archive:
        for name, data in [
            ("PKG-INFO", f"Name: dispatcher-sdk\nVersion: {sdist_version}\n"),
            ("src/dispatcher_sdk/_version.py", f'SOURCE_VERSION = "{source_version}"\n'),
            ("pyproject.toml", f'[project]\nname = "dispatcher-sdk"\nversion = "{project_version}"\n\n[tool.setuptools]\n'),
            ("LICENSE", "license text"), ("NOTICE", "notice text"),
        ]:
            data = data.encode()
            member = tarfile.TarInfo(f"dispatcher_sdk-{version}/{name}")
            member.size = len(data)
            archive.addfile(member, io.BytesIO(data))
        if sdist_link:
            member = tarfile.TarInfo(f"dispatcher_sdk-{version}/escape")
            member.type = tarfile.SYMTYPE
            member.linkname = "/tmp/outside"
            archive.addfile(member)
    return [(f"dispatcher_sdk-{version}-py3-none-any.whl", wheel),
            (f"dispatcher_sdk-{version}.tar.gz", stream.getvalue())]


class ReleaseCandidateTests(unittest.TestCase):
    def test_reuses_full_same_commit_acceptance_and_original_artifact(self):
        api = FakeGitHub()
        self.assertEqual(release.find_candidate(api, COMMIT, required=True), {
            "run_id": 100, "run_attempt": 1, "artifact_id": 500,
            "artifact_name": "release-packages-100-1"})
        self.assertIn("actions/runs/100/attempts/1/jobs?per_page=100", api.calls)
        self.assertEqual(len(release.EXPECTED_JOBS), 50)

    def test_unsplit_or_missing_shard_and_package_jobs_cannot_qualify(self):
        cases = (
            ("windows-11-arm / Python 3.10 / x64 (shard 4/4)", "windows-11-arm / Python 3.10 / x64"),
            ("ubuntu-latest / Python 3.12 / x64 (shard 2/2)", "ubuntu-latest / Python 3.12 / x64"),
            ("package", None),
        )
        for target_name, replacement in cases:
            with self.subTest(target=target_name):
                api = FakeGitHub()
                job = next(job for job in api.jobs if job["name"] == target_name)
                if replacement is None:
                    api.jobs.remove(job)
                else:
                    job["name"] = replacement
                self.assertEqual(release.find_candidate(api, COMMIT), {})

    def test_reused_run_with_skipped_matrix_cannot_prove_acceptance(self):
        api = FakeGitHub()
        for job in api.jobs:
            job["conclusion"] = "skipped"
        self.assertEqual(release.find_candidate(api, COMMIT), {})
        with self.assertRaisesRegex(release.CandidateError, "did not all succeed"):
            release.find_candidate(api, COMMIT, required=True)

    def test_missing_duplicate_and_failed_matrix_jobs_do_not_qualify(self):
        for alteration in ("missing", "duplicate", "failed"):
            with self.subTest(alteration=alteration):
                api = FakeGitHub()
                if alteration == "missing":
                    api.jobs.pop()
                elif alteration == "duplicate":
                    api.jobs.append(copy.deepcopy(api.jobs[0]))
                else:
                    api.jobs[0]["conclusion"] = "failure"
                self.assertEqual(release.find_candidate(api, COMMIT), {})

    def test_partial_rerun_cannot_reuse_previous_attempt_artifact(self):
        api = FakeGitHub()
        api.runs[0]["run_attempt"] = 2
        self.assertEqual(release.find_candidate(api, COMMIT), {})
        self.assertIn("actions/runs/100/attempts/2/jobs?per_page=100", api.calls)
        api.artifacts[0]["name"] = "release-packages-100-2"
        api.jobs = api.jobs[:1]
        self.assertEqual(release.find_candidate(api, COMMIT), {})

    def test_expired_missing_and_duplicate_artifacts_do_not_qualify(self):
        for alteration in ("expired", "missing", "duplicate"):
            with self.subTest(alteration=alteration):
                api = FakeGitHub()
                if alteration == "expired":
                    api.artifacts[0]["expired"] = True
                elif alteration == "missing":
                    api.artifacts.clear()
                else:
                    api.artifacts.append(copy.deepcopy(api.artifacts[0]))
                self.assertEqual(release.find_candidate(api, COMMIT), {})

    def test_current_run_and_untrusted_events_are_excluded(self):
        api = FakeGitHub()
        self.assertEqual(release.find_candidate(api, COMMIT, exclude_run=100), {})
        for event in ("pull_request", "workflow_call"):
            api.runs[0]["event"] = event
            self.assertEqual(release.find_candidate(api, COMMIT), {})
        api.runs[0]["event"] = "workflow_dispatch"
        self.assertEqual(release.find_candidate(api, COMMIT)["run_id"], 100)

    def test_run_and_artifact_identity_mismatch_is_an_error(self):
        mutations = (
            lambda api: api.runs[0].update(head_sha="b" * 40),
            lambda api: api.runs[0].update(workflow_id=11),
            lambda api: api.runs[0].update(repository={"full_name": "other/repo"}),
            lambda api: api.artifacts[0]["workflow_run"].update(id=99),
            lambda api: api.artifacts[0]["workflow_run"].update(head_sha="b" * 40),
        )
        for mutate in mutations:
            api = FakeGitHub()
            mutate(api)
            with self.assertRaises(release.CandidateError):
                release.find_candidate(api, COMMIT)

    def test_malformed_api_records_fail_instead_of_requesting_another_matrix(self):
        mutations = (
            lambda api: api.runs[0].pop("run_attempt"),
            lambda api: api.runs[0].pop("conclusion"),
            lambda api: api.runs[0].pop("event"),
            lambda api: api.jobs[0].pop("name"),
            lambda api: api.jobs[0].pop("conclusion"),
            lambda api: api.artifacts[0].pop("expired"),
        )
        for mutate in mutations:
            api = FakeGitHub()
            mutate(api)
            with self.assertRaises(release.CandidateError):
                release.find_candidate(api, COMMIT)

    def test_new_rerun_during_lookup_prevents_reuse(self):
        api = FakeGitHub()
        api.refreshed = run_record(attempt=2)
        api.refreshed.update(status="in_progress", conclusion=None)
        self.assertEqual(release.find_candidate(api, COMMIT), {})

    def test_newer_skipped_run_does_not_hide_original_full_run(self):
        api = FakeGitHub()
        api.runs.append(run_record(101))
        api.runs[-1].update(status="completed", conclusion="cancelled")
        self.assertEqual(release.find_candidate(api, COMMIT)["run_id"], 100)

    def test_api_pagination_collects_every_page(self):
        api = release.GitHub("owner/repo")
        response = [{"jobs": [{"name": "first"}]}, {"jobs": [{"name": "last"}]}]
        completed = subprocess.CompletedProcess([], 0,
            stdout=("\n".join(json.dumps(page) for page in response) + "\n").encode())
        with patch.object(release.subprocess, "run", return_value=completed) as call:
            self.assertEqual(api.items("actions/runs/100/jobs?per_page=100", "jobs"),
                             [{"name": "first"}, {"name": "last"}])
        self.assertIn("--paginate", call.call_args.args[0])
        self.assertNotIn("--slurp", call.call_args.args[0])

    def test_api_failure_and_malformed_json_remain_errors(self):
        api = release.GitHub("owner/repo")
        failure = subprocess.CalledProcessError(4, ["gh", "api"])
        with patch.object(release.subprocess, "run", side_effect=failure):
            with self.assertRaises(subprocess.CalledProcessError) as raised:
                api.request("actions/workflows/ci.yml")
            self.assertIs(raised.exception, failure)
        malformed = subprocess.CompletedProcess([], 0, stdout=b"not JSON")
        with patch.object(release.subprocess, "run", return_value=malformed):
            with self.assertRaisesRegex(release.CandidateError, "invalid API JSON"):
                api.request("actions/workflows/ci.yml")
        for malformed_pages in ([], {}, [{"not_jobs": []}], [{"jobs": ["invalid"]}]):
            with patch.object(api, "request", return_value=malformed_pages):
                with self.assertRaises(release.CandidateError):
                    api.items("jobs", "jobs")
        with patch.object(api, "request", return_value=[{"total_count": 2, "jobs": [{"name": "only"}]}]):
            with self.assertRaisesRegex(release.CandidateError, "incomplete"):
                api.items("jobs", "jobs")
        incomplete = subprocess.CompletedProcess([], 0,
            stdout=b'{"total_count":2,"jobs":[]}\n{"jobs":')
        with patch.object(release.subprocess, "run", return_value=incomplete):
            with self.assertRaisesRegex(release.CandidateError, "invalid API JSON"):
                api.items("jobs", "jobs")

    def test_download_preserves_original_wheel_and_sdist_bytes(self):
        api = FakeGitHub()
        originals = packages()
        api.download = zip_bytes(originals)
        with tempfile.TemporaryDirectory() as temporary:
            destination = Path(temporary) / "dist"
            result = release.download_packages(api, 500, destination, VERSION)
            self.assertEqual(len(result["packages"]), 2)
            self.assertEqual(api.calls, [500])
            for name, data in originals:
                self.assertEqual((destination / name).read_bytes(), data)

    def test_download_rejects_extra_unsafe_duplicate_and_missing_members(self):
        for alteration in ("extra", "unsafe", "missing", "duplicate", "invalid"):
            with self.subTest(alteration=alteration), tempfile.TemporaryDirectory() as temporary:
                api = FakeGitHub()
                entries = packages()
                if alteration == "extra":
                    entries.append(("unexpected.txt", b"extra"))
                elif alteration == "unsafe":
                    entries[0] = ("../outside.whl", entries[0][1])
                elif alteration == "missing":
                    entries.pop()
                elif alteration == "duplicate":
                    entries = [entries[0], entries[0]]
                with patch("warnings.warn"):
                    api.download = b"invalid zip" if alteration == "invalid" else zip_bytes(entries)
                destination = Path(temporary) / "dist"
                with self.assertRaises(release.CandidateError):
                    release.download_packages(api, 500, destination, VERSION)
                self.assertFalse(destination.exists())

    def test_download_rejects_wrong_package_versions_and_unsafe_sdist(self):
        for options in ({"wheel_version": "0.7.0"}, {"sdist_version": "0.7.0"},
                        {"source_version": "0.7.0"}, {"project_version": "0.7.0"},
                        {"sdist_link": True}):
            with self.subTest(options=options), tempfile.TemporaryDirectory() as temporary:
                api = FakeGitHub()
                api.download = zip_bytes(packages(**options))
                destination = Path(temporary) / "dist"
                with self.assertRaises(release.CandidateError):
                    release.download_packages(api, 500, destination, VERSION)
                self.assertFalse(destination.exists())

    def test_download_never_overwrites_existing_files(self):
        api = FakeGitHub()
        with tempfile.TemporaryDirectory() as temporary:
            destination = Path(temporary)
            existing = destination / "keep.txt"
            existing.write_text("keep", encoding="utf-8")
            with self.assertRaisesRegex(release.CandidateError, "absent or empty"):
                release.download_packages(api, 500, destination, VERSION)
            self.assertEqual(existing.read_text(encoding="utf-8"), "keep")
            self.assertEqual(api.calls, [])

    def test_retain_uses_staged_candidate_for_formal_and_dev_versions(self):
        for version in (VERSION, "0.8.3.dev1"):
            with self.subTest(version=version), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                staging = root / "staging"
                staged_dir = staging / "candidate-packages-100-attempt-1"
                staged_dir.mkdir(parents=True)
                originals = packages(version=version)
                for name, data in originals:
                    (staged_dir / name).write_bytes(data)
                api = FakeGitHub()
                destination = root / "out"
                result = release.retain_packages(
                    api, run_id=100, run_attempt=1, commit=COMMIT,
                    destination=destination, version=version, staging_dir=staging,
                )
                self.assertEqual(result["attempt_source"], 1)
                self.assertEqual(result["source"], "staging")
                self.assertEqual(api.calls, [])
                for name, data in originals:
                    self.assertEqual((destination / name).read_bytes(), data)

    def test_retain_falls_back_to_api_across_partial_failed_job_rerun(self):
        originals = packages(version=VERSION)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            empty_staging = root / "staging"
            empty_staging.mkdir()
            api = FakeGitHub()
            api.artifacts = [{
                "id": 601, "name": "candidate-packages-100-attempt-1", "expired": False,
                "workflow_run": {"id": 100, "head_sha": COMMIT},
            }]
            api.download = zip_bytes(originals)
            destination = root / "out"
            result = release.retain_packages(
                api, run_id=100, run_attempt=2, commit=COMMIT,
                destination=destination, version=VERSION, staging_dir=empty_staging,
            )
            self.assertEqual(result["attempt_source"], 1)
            self.assertEqual(result["source"], "api")
            self.assertEqual(api.calls, ["actions/runs/100/artifacts?per_page=100", 601])
            for name, data in originals:
                self.assertEqual((destination / name).read_bytes(), data)

    def test_retain_picks_highest_non_expired_attempt_at_or_below_current(self):
        originals = packages(version=VERSION)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            api = FakeGitHub()
            api.artifacts = [
                {"id": 601, "name": "candidate-packages-100-attempt-1", "expired": False,
                 "workflow_run": {"id": 100, "head_sha": COMMIT}},
                {"id": 602, "name": "candidate-packages-100-attempt-2", "expired": True,
                 "workflow_run": {"id": 100, "head_sha": COMMIT}},
            ]
            api.download = zip_bytes(originals)
            result = release.retain_packages(
                api, run_id=100, run_attempt=3, commit=COMMIT,
                destination=root / "out-api", version=VERSION,
            )
            self.assertEqual(result["attempt_source"], 1)
            self.assertEqual(api.calls[-1], 601)

            api.artifacts[1]["expired"] = False
            result2 = release.retain_packages(
                api, run_id=100, run_attempt=3, commit=COMMIT,
                destination=root / "out-api-2", version=VERSION,
            )
            self.assertEqual(result2["attempt_source"], 2)
            self.assertEqual(api.calls[-1], 602)

    def test_retain_rejects_future_expired_duplicate_mismatched_and_unsafe_inputs(self):
        originals = packages(version=VERSION)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)

            # Future attempt in staging
            staging_future = root / "staging-future"
            d = staging_future / "candidate-packages-100-attempt-3"
            d.mkdir(parents=True)
            for name, data in originals:
                (d / name).write_bytes(data)
            with self.assertRaisesRegex(release.CandidateError, "exceeds run attempt"):
                release.retain_packages(
                    FakeGitHub(), run_id=100, run_attempt=2, commit=COMMIT,
                    destination=root / "out1", version=VERSION, staging_dir=staging_future,
                )

            # Symlink inside staged candidate dir
            staging_sym = root / "staging-sym"
            d_sym = staging_sym / "candidate-packages-100-attempt-1"
            d_sym.mkdir(parents=True)
            real_file = root / "real.whl"
            real_file.write_bytes(originals[0][1])
            (d_sym / originals[1][0]).write_bytes(originals[1][1])
            try:
                (d_sym / originals[0][0]).symlink_to(real_file)
            except OSError:
                pass
            else:
                with self.assertRaisesRegex(release.CandidateError, "Unsafe staged"):
                    release.retain_packages(
                        FakeGitHub(), run_id=100, run_attempt=1, commit=COMMIT,
                        destination=root / "out2", version=VERSION, staging_dir=staging_sym,
                    )

            # Non-empty destination
            non_empty = root / "non-empty"
            non_empty.mkdir()
            (non_empty / "keep.txt").write_text("keep", encoding="utf-8")
            with self.assertRaisesRegex(release.CandidateError, "absent or empty"):
                release.retain_packages(
                    FakeGitHub(), run_id=100, run_attempt=1, commit=COMMIT,
                    destination=non_empty, version=VERSION,
                )

            # API error cases: future attempt, expired, duplicate, wrong run_id, wrong head_sha, version mismatch
            bad_cases = (
                ("future", [{"id": 701, "name": "candidate-packages-100-attempt-3", "expired": False,
                             "workflow_run": {"id": 100, "head_sha": COMMIT}}], originals),
                ("expired", [{"id": 701, "name": "candidate-packages-100-attempt-1", "expired": True,
                              "workflow_run": {"id": 100, "head_sha": COMMIT}}], originals),
                ("duplicate", [
                    {"id": 701, "name": "candidate-packages-100-attempt-1", "expired": False,
                     "workflow_run": {"id": 100, "head_sha": COMMIT}},
                    {"id": 702, "name": "candidate-packages-100-attempt-1", "expired": False,
                     "workflow_run": {"id": 100, "head_sha": COMMIT}},
                ], originals),
                ("wrong_run", [{"id": 701, "name": "candidate-packages-100-attempt-1", "expired": False,
                                "workflow_run": {"id": 999, "head_sha": COMMIT}}], originals),
                ("wrong_sha", [{"id": 701, "name": "candidate-packages-100-attempt-1", "expired": False,
                                "workflow_run": {"id": 100, "head_sha": "b" * 40}}], originals),
                ("bad_version", [{"id": 701, "name": "candidate-packages-100-attempt-1", "expired": False,
                                  "workflow_run": {"id": 100, "head_sha": COMMIT}}],
                 packages(version=VERSION, wheel_version="0.7.0")),
            )
            for label, artifacts, payload in bad_cases:
                with self.subTest(case=label):
                    api = FakeGitHub()
                    api.artifacts = artifacts
                    api.download = zip_bytes(payload)
                    dest = root / f"out-{label}"
                    with self.assertRaises(release.CandidateError):
                        release.retain_packages(
                            api, run_id=100, run_attempt=2, commit=COMMIT,
                            destination=dest, version=VERSION,
                        )
                    self.assertFalse(dest.exists())

    def test_cli_retain_reads_pyproject_and_stages_packages(self):
        originals = packages(version=VERSION)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            pyproject = root / "pyproject.toml"
            pyproject.write_text(f'[project]\nname = "dispatcher-sdk"\nversion = "{VERSION}"\n', encoding="utf-8")
            staging = root / "staging"
            staged_dir = staging / "candidate-packages-100-attempt-1"
            staged_dir.mkdir(parents=True)
            for name, data in originals:
                (staged_dir / name).write_bytes(data)
            dest = root / "retained"
            with patch("sys.stdout", new=io.StringIO()) as stdout:
                rc = release.main([
                    "retain",
                    "--repository", "owner/repo",
                    "--run-id", "100",
                    "--run-attempt", "1",
                    "--commit", COMMIT,
                    "--staging-dir", str(staging),
                    "--destination", str(dest),
                    "--pyproject", str(pyproject),
                ])
            self.assertEqual(rc, 0)
            payload = json.loads(stdout.getvalue())
            self.assertEqual(payload["attempt_source"], 1)
            self.assertEqual(payload["source"], "staging")
            self.assertEqual(len(payload["packages"]), 2)

            bad_pyproject = root / "bad.toml"
            bad_pyproject.write_text('[project]\nname = "dispatcher-sdk"\nversion = "9.9.9"\n', encoding="utf-8")
            with patch("sys.stderr", new=io.StringIO()):
                rc_bad = release.main([
                    "retain",
                    "--repository", "owner/repo",
                    "--run-id", "100",
                    "--run-attempt", "1",
                    "--commit", COMMIT,
                    "--staging-dir", str(staging),
                    "--destination", str(root / "retained-bad"),
                    "--pyproject", str(bad_pyproject),
                ])
            self.assertEqual(rc_bad, 1)


if __name__ == "__main__":
    unittest.main()
