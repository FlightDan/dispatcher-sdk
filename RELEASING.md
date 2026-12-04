# Releasing

Publish formal versions on GitHub Releases. PyPI publishing is not configured.
The workflow uses the repository's temporary GitHub token.

1. Update `pyproject.toml`, `src/dispatcher_sdk/_version.py`, version-related
   tests, documentation and `CHANGELOG.md` together. A formal version such as
   `0.7.2` must agree with its wheel metadata and source distribution.
2. Fix known defects, complete independent review and necessary local validation,
   then push the final candidate. Keep all sixteen platform/Python environments.
   Across its duration-balanced shards (two shards per Linux environment and
   four shards per Windows environment), each CI environment executes the
   functional/contract installed suite (`SDK_CI_SKIP_PERF_TESTS=1`), plus
   packaging, public/native acceptance, typing, docs, examples and six
   independent restart consumers. Repeatable functional correctness and
   arbitration/recovery contract tests remain in the CI release gate; only
   benchmark, scale-pressure, and opt-in real binary proxy E2E modules
   (`LOCAL_PERF_AND_CONTENTION_MODULES` in `tests/_suite_shards.py`) are
   excluded under `SDK_CI_SKIP_PERF_TESTS=1`. Those dedicated modules remain
   enabled in default local `unittest` runs and can be executed directly on
   dedicated local hardware with structured evidence output via
   `python -m tests._suite_shards --run-perf --json-report perf-report.json`.
3. Review the entire matrix's original logs, applicable skips and retained
   evidence. The Ubuntu x64 Python 3.12 primary shard exports its actual sdist
   and rebuilt, installed wheel as `candidate-packages-RUN_ID-attempt-RUN_ATTEMPT`
   only after its assertions succeed, and the `package` job retains those exact
   files as `release-packages-RUN_ID-RUN_ATTEMPT` once every matrix shard and
   the history scan succeed (including across partial failed-job reruns); do not
   rebuild them for publication. The source archive follows `MANIFEST.in` and
   contains public SDK source, docs, tests, examples and historical provenance
   metadata.
4. Integrate the validated commit into `main`, preferably by a fast
   forward. Preserve existing branches/tags and use no force push. CI admission
   reuses a previous same-commit run only when its latest attempt has all sharded
   matrix jobs, the history scan and package retention successful, and its
   original package artifact is available. Skipped or partial attempts cannot
   qualify. An API error fails visibly. Internal PRs use their existing push CI;
   forks validate their merge.
5. Push the version tag (for example, `v0.7.2`) at that validated commit. The
   release workflow requires the
   matching formal version, the complete original CI and its immutable artifact
   ID. It downloads and checks package version metadata, then publishes the
   original wheel and sdist as a formal Latest Release. It does not run another
   matrix, rebuild packages, generate checksums or publish to PyPI.
6. Re-read the Release, its assets and the default branch. Set `main`
   as GitHub's default only under the applicable release authorization. Record
   final raw evidence in the acceptance index. Pushes that change only the
   evidence-ledger files ignored by the CI path filter receive no automatic CI
   or documentation validation; do not report them as validated. A different
   Git commit also cannot qualify for a new release tag using the prior
   commit's package artifact.

Artifact names include their run attempt, preserving earlier attempts. Missing,
expired or partial acceptance blocks publication. Do not replace a published
version's assets; changed release content needs corresponding validation and a
new release version. Manual publication must use the same original tested
packages and preserve the original CI/evidence links.

Give each development candidate distributed to a downstream consumer a new
PEP 440 development version. Record the exact Git commit and build artifact ID
with its installed version in the acceptance evidence and downstream startup
diagnostics. For a local working-tree build, retain the source distribution and
identify the base commit and dirty working tree in the build record.
