# GitHub Workflows

GitHub Actions only loads `*.yml` / `*.yaml` files in this directory as
workflows. This README is ignored by the runner.

## Pipeline overview

A single umbrella workflow (`ci.yml`) orchestrates everything that runs on
pull requests and in the merge queue. The umbrella runs cheap **preflight**
checks first, computes which heavy jobs are relevant to the change, and only
then fans out to the long-running test/build workflows. Each long workflow
is a `workflow_call` reusable invoked from the umbrella.

Merging goes through GitHub's merge queue, configured by the `Merge Queue`
ruleset in `.asf.yaml`. That splits CI into three tiers:

- **PR tier** (`pr`): fast feedback while a change is being iterated on.
  The Linux build, with the Comet test suites run against the default Spark
  profile (4.1) only, plus one Spark version and one Iceberg version: Spark
  SQL on Spark 4.1 (catalyst and sql_core) and Iceberg 1.11, the default
  profile's. For a pull request from a fork this
  tier runs on the contributor's fork instead of here; see
  [Fork runs](#fork-runs).
- **Queue tier** (`queue`): the authoritative gate. The PR tier plus the
  macOS build, the benchmark compile check, the Delta contrib build gate, the
  PyArrow UDF suite and the Spark 4.1 `sql_hive` shards, evaluated against
  the merge result rather than against the PR head. It runs the same Spark and
  Iceberg versions as the PR tier and no others.
- **Nightly tier** (`nightly`): the regression sweep of everything else, once
  a day against `main` as it stands. The Comet test suites against the other
  three Spark profiles, Spark SQL on Spark 3.5, 4.0 and 4.2, Iceberg
  1.9/1.10, and the Delta contrib suites on Spark 3.5, 4.0 and 4.1. See
  [Nightly tier](#nightly-tier) below for how a failure surfaces.

Every queue-only and nightly job has a `run-*` label that opts a pull request
into it early, listed in the diagram below. The Lint Java matrix compiles
every Spark profile on every pull request, so a shim that fails to build is
caught there; only the runtime suites wait for the queue or the nightly.

Heavy jobs have no `push` tier. The queue already tested the exact tree that
lands, so re-running them on push to main would double the cost of every
merge. Three jobs are still on `push`: `docs`, because it deploys to
`asf-site` and has to run after the commit is on main, and `pr_build_linux` and
`pr_build_macos`, because of `actions/cache` scoping. A pull request can only restore caches saved on its
own branch or on `main`, and the queue runs on a throwaway
`gh-readonly-queue/*` branch whose caches are deleted with it. Without a push
run, a `Cargo.lock` or `pom.xml` change would leave the cargo-ci, Maven and
TPC-H/TPC-DS caches on `main` stale until the next unrelated change.

Warming those caches is the only thing the push run is for, so on `push` the
Linux build runs in **cache-refresh-only** mode: `build-native` and the two
TPC-H/TPC-DS jobs, each stopping once its cache entry is written, and nothing
else. The lints, the Rust tests, the `linux-test` matrix and the TPC query runs
are skipped, which takes the push tier from 587 runner-minutes to about 20.
`linux-test-rust` writes no cache: a debug `native/target` is 4-5 GB, more than
the rest of main's entries could leave room for (issue #6387). Three POLICY outputs express this: `build_linux`
says whether the workflow runs at all, `build_linux_full` whether it runs the
lints and tests too, and `build_linux_all_profiles` whether the `linux-test`
matrix covers every Spark profile or only the default one. `ci.yml` folds the
second into the workflow's `cache-refresh-only` input and the third into its
`profiles` input. `dev/ci/check-ci-config.py` fails if a job is added to
`pr_build_linux.yml` without either the guard or an entry in
`CACHE_REFRESH_JOBS` naming the cache it writes. See issue #5929.

`pr_build_macos` has the same split, through `build_macos` and
`build_macos_full`, for the one entry it owns: main's macOS cargo cache. On
push only its `build-native` job runs, and it looks the entry up first and
stops there when the dependency set already has one, so most pushes cost it
about a minute of a macOS runner. Before that push run existed nothing ever
wrote the entry, since the macOS build ran only in the queue and on labelled
pull requests, and every queue run compiled the macOS native library from
scratch (issue #6390). `check-ci-config.py` holds `pr_build_macos.yml` to the
same guard rule as `pr_build_linux.yml`.

The profile rows of the `linux-test` matrix live in
`dev/ci/linux-test-profiles.py` rather than in the workflow, because a
job-level `if:` cannot see `matrix`: the `lint` job runs the script with the
`profiles` input and publishes the rows as a job output that the matrix reads
with `fromJSON`. Each row carries a tier, `pr` for the default build profile
and `nightly` for the other four, and `check-ci-config.py` asserts that the two
tiers partition the list and that the `pr` tier is exactly the default profile.

```
          pull_request | merge_group | push to main | schedule | workflow_dispatch
                                            |
                                            v
                                +-----------------------+
                                |       preflight       |  ubuntu-slim
                                |  (RAT, prettier,      |
                                |   missing-suites,     |
                                |   actionlint)         |
                                +-----------+-----------+
                                            |  on success
                                            v
                                +-----------------------+
                                |        changes        |  ubuntu-slim
                                | (compute-changes.py:  |
                                |  one boolean per      |
                                |  heavy job)           |
                                +-----------+-----------+
                                            |
        +-----------------------------------+-----------------------------------+
        |                                   |                                   |
        v                                   v                                   v
  PR + queue tier                     push to main only         queue tier, or PR with label
  ---------------                     -----------------         ---------------------------
  pr_build_linux (+ push, cache only) docs                      pr_build_macos      run-macos-tests
    (Spark 4.1 profile only)                                      (+ push, cache only)
  spark_4_1 (catalyst, sql_core)                                pr_benchmark_check  run-benchmark-check
  iceberg_1_11                                                  delta_build_gate    run-delta-build-gate
                                                                pyarrow_udf_test    run-pyarrow-udf-tests
                                                                spark_4_1 sql_hive  run-spark-4.1-hive-tests
                                      nightly tier, or PR with label
                                      ------------------------------
                                      pr_build_linux      run-all-spark-profiles
                                        (other profiles)
                                      spark_3_5           run-spark-3.5-tests
                                      spark_4_0           run-spark-4.0-tests
                                      spark_4_2           run-spark-4.2-tests
                                      iceberg_1_9         run-iceberg-tests
                                      iceberg_1_10        run-iceberg-tests
                                      delta_3_5           run-delta-tests
                                      delta_4_0           run-delta-tests
                                      delta_4_1           run-delta-tests

        |                                   |                                   |
        +-----------------------------------+-----------------------------------+
                                            v
                                +-----------------------+
                                |    required_checks    |  ubuntu-slim
                                |  one flat name that   |
                                |  is safe to require   |
                                +-----------+-----------+
                                            |  schedule only, when red
                                            v
                                +-----------------------+
                                |    nightly_report     |  ubuntu-slim
                                |  opens or comments on |
                                |  a ci-nightly-failure |
                                |  issue                |
                                +-----------------------+

  reusable workflows invoked via `uses:`:
    pr_build_linux.yml         spark_sql_test_reusable.yml
    pr_build_macos.yml         iceberg_spark_test_reusable.yml
    pr_benchmark_check.yml     delta_build_gate.yml
    docs.yaml                  pyarrow_udf_test.yml
```

## What runs when

| Job in `ci.yml`      | Triggered by                                                                                                                                                                                                                                           | Routing rule                        |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ----------------------------------- |
| `preflight`          | every PR / merge group / push / schedule / dispatch / label                                                                                                                                                                                            | none (always runs)                  |
| `changes`            | every PR / merge group / push / schedule / dispatch / label                                                                                                                                                                                            | runs `dev/ci/compute-changes.py`    |
| `pr_build_linux`     | PR, merge group or push to main, paths matched; on push only the cache-writing jobs, via `build_linux_full`; the test matrix's non-default Spark profiles only in the nightly run **or** with `run-all-spark-profiles`, via `build_linux_all_profiles` | `dev/ci/compute-changes.py`         |
| `pr_build_macos`     | merge group, **or** PR with `run-macos-tests`; on push to main only `build-native`, to keep main's macOS cargo cache warm, via `build_macos_full`                                                                                                      | `dev/ci/compute-changes.py`         |
| `pr_benchmark_check` | merge group, **or** PR with `run-benchmark-check`                                                                                                                                                                                                      | benchmark sources only              |
| `delta_build_gate`   | merge group, **or** PR with `run-delta-build-gate`                                                                                                                                                                                                     | main sources, poms, `contrib/delta` |
| `pyarrow_udf_test`   | merge group, **or** PR with `run-pyarrow-udf-tests`                                                                                                                                                                                                    | map-in-batch and Python runner code |
| `delta_3_5`          | nightly, **or** PR with `run-delta-tests`                                                                                                                                                                                                              | Delta contrib and native sources    |
| `delta_4_0`          | nightly, **or** PR with `run-delta-tests`                                                                                                                                                                                                              | Delta contrib and native sources    |
| `delta_4_1`          | nightly, **or** PR with `run-delta-tests`                                                                                                                                                                                                              | Delta contrib and native sources    |
| `docs`               | push to main, paths matched, **or** dispatch on `main`                                                                                                                                                                                                 | `.asf.yaml`, `docs/**`, `docs.yaml` |
| `spark_3_5`          | nightly, **or** PR with `run-spark-3.5-tests`                                                                                                                                                                                                          | Spark 3.5 sources                   |
| `spark_4_1`          | PR or merge group for catalyst and `sql_core`; the `sql_hive` shards in the merge group, **or** PR with `run-spark-4.1-hive-tests`                                                                                                                     | Spark 4.1 sources                   |
| `spark_4_0`          | nightly, **or** PR with `run-spark-4.0-tests`                                                                                                                                                                                                          | Spark 4.0 sources                   |
| `spark_4_2`          | nightly, **or** PR with `run-spark-4.2-tests`                                                                                                                                                                                                          | Spark 4.2 sources                   |
| `iceberg_1_11`       | PR or merge group, paths matched                                                                                                                                                                                                                       | Iceberg sources                     |
| `iceberg_1_9`        | nightly, **or** PR with `run-iceberg-tests`                                                                                                                                                                                                            | Iceberg sources                     |
| `iceberg_1_10`       | nightly, **or** PR with `run-iceberg-tests`                                                                                                                                                                                                            | Iceberg sources                     |
| `required_checks`    | always, after every job above except `docs`                                                                                                                                                                                                            | none (always runs)                  |
| `nightly_report`     | schedule only, after `required_checks`, when it is not green                                                                                                                                                                                           | none                                |

A heavy job appears in the PR's checks list as a `skipped` entry whenever
its path filter or event criteria don't match. Skipped checks count as
passing for branch protection, so a name that can report `skipped` is not
safe to make a required check.

A pull request whose base is a release branch (`branch-N.M`) is the one
exception to the table: it runs every job the table puts in the PR, merge
group or nightly tier, because a release branch has no merge queue and no
nightly to run the last two later. `docs` stays push-only, and a `labeled`
run there adds nothing.
`changes` hands the base branch to `compute-changes.py` as `PR_BASE_REF`.
`check-ci-config.py` pins that wiring, because a dropped variable reads as an
empty string and would route the pull request as if it targeted `main`.

## Fork runs

Nearly every pull request comes from a fork, and the PR tier is the
largest share of the runner-hours CI spends (about 60% in the week to
2026-10-28, label runs included). A fork pull request therefore does not run
the PR tier on ASF's runners. The contributor's fork runs it, and the merge
queue, which stays on ASF, runs the queue tier on the merge result before
anything lands. That is the PR tier plus the Spark 4.1 `sql_hive` shards, macOS and
the other queue-tier jobs, with path filters still applied; the nightly-only and
label-only suites are not part of it. The design follows `apache/datafusion` (#25591) and `apache/arrow-rs`
(#11788). Three files carry it:

| File                 | Role                                                                                                                                                       |
| -------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ci_fork.yml`        | Fires on a push to any branch of a fork except `asf-site` and calls `ci.yml`, after cancelling the branch's older runs. Its jobs are skipped upstream.     |
| `compute-changes.py` | `is_fork_push` gives a fork the `pr` tier. `is_fork_pull_request` takes the `pr` tier away upstream, and leaves every `run-*` label and the `labeled` run. |
| `fork_ci_status.yml` | Mirrors the fork's run onto the pull request as the `CI (fork)` check, on `workflow_run` and every 15 minutes.                                             |

Things that follow from that, and are easy to break:

- **The fork result is advisory.** `Required Checks` does not depend on
  `CI (fork)`, because a contributor controls the workflow that produced it. A
  green fork run that never ran the tests costs one queue slot, not a bad merge.
- **Every branch of a fork runs through `ci_fork.yml`, `main` included.**
  `ci.yml` also triggers on push to `main`, in a fork as upstream, so its
  `Preflight` skips any fork push that did not come through `ci_fork.yml`, which
  it tells apart by the caller's `github.workflow`, and `required_checks` skips
  itself when `Preflight` does. That starts no runner for a fork's schedule or
  for a second copy of a push, and leaves the bridge one workflow to look up. A
  push to the fork's `main` that adds nothing to upstream, such as a sync, runs
  the Linux build in cache-refresh-only mode (`compute` in `compute-changes.py`).
  That writes the fork's `Linux-java-maven-*` and `cargo-ci` entries on `main`,
  which has to be the fork's default branch for its other branches to restore
  them. In a warm run of the same mode on upstream `main`
  ([45050546538](https://github.com/apache/datafusion-comet/actions/runs/45050546538)),
  its four Linux jobs (`Lint`, `build-native` and the two TPC jobs) took 16.5
  minutes of job time, and about 20 with `Preflight` and `Detect changes`. A
  cold first refresh takes longer. A fork `main` that carries its own commits
  runs the PR tier instead, which saves those entries only when it builds, so
  one whose own commits are docs-only stays cold. So does a `main` that is never
  synced: each branch run downloads its Maven dependencies from Central and
  rebuilds the native library, 59 minutes of wall time and 240 runner-minutes
  cold against 50 and 213 warm, measured 2026-10-28 on one fork. The refresh
  warms only the default profile's Maven dependencies. The Celeborn jobs build
  with `-Pspark-3.5,scala-2.12,celeborn-reflection-compatibility`, so after
  restoring that entry they still download the Spark 3.5 / Scala 2.12
  dependency set. The other `lint-java` profiles, scalafix, and sbt, coursier
  and Gradle still download too.
- **Branch names compare without regard to case in Actions,** in `==`, `!=` and
  concurrency group names alike, and a fork can hold both `feature` and
  `Feature`. So a fork push has no concurrency group shared with another push: it
  is keyed on its run, which also stops a backup branch created at the commit a
  pull request is building from cancelling that build. `ci_fork.yml`'s `supersede`
  job cancels the older runs of exactly the same branch instead, which it can
  compare with case. `check-ci-config.py` evaluates
  conditions with the same case-insensitive comparison, and checks that the push
  trigger admits `main`.
- **A pull request opened inside a fork skips the PR tier,** because the branch
  push already ran it, and `is_fork_pull_request` covers both that and a fork
  pull request into `main` here. A `run-*` label still runs its suite.
- **A fork push is diffed against upstream main, as its pull request will be.**
  There is no pull request to diff against on a push, and the fork's own default
  branch is the wrong base: a fork that has not synced is behind upstream, so a
  branch cut from newer upstream code that reverts one of its files matches the
  fork's old copy and a diff against it omits the file.
  `dev/ci/fork-push-changed-files.sh` fetches upstream `main` and diffs against
  that. It lists every file when it has nothing to go on (the fetch fails or
  there is no merge base), because selecting no suites then would report a green
  run for a change nobody could see. An empty diff with a merge base is a branch
  that adds nothing to upstream, which selects nothing but the cache refresh
  above, and that only on the fork's `main`.
  `dev/ci/test-fork-push-changed-files.py` runs it against real repositories,
  including the stale-baseline revert and a branch whose commits only the fork's
  `main` has.
- **Scheduled workflows stay upstream.** A fork that enables scheduled
  workflows would run them on its owner's minutes, and with no earlier scheduled
  run to diff against, a fork's nightly runs the whole nightly tier. `ci.yml`'s
  `Preflight`, `miri.yml`, `stale.yml`, `codeql.yml` and the bridge skip a
  scheduled run outside this repository. Skipping `Preflight` skips the whole
  nightly, since every other job needs `changes`, which needs it, and
  `nightly_report` treats a skipped aggregator as nothing to report.
  `check-ci-config.py` does not match text for this. It evaluates each root job's
  `if:` for a scheduled run in a fork, and for the pushes and events above, and
  fails when a job would run that should not or the other way round.
- **`ci.yml` must not trigger on every push.** A skipped job still publishes a
  check run under its own name, so a push to a branch of this repository that
  lands on a pull request's commit would put a skipped `Required Checks` next to
  the real one. `ci_fork.yml` is a separate workflow so the only name that can
  be skipped is its own, and `check-ci-config.py` pins its trigger and the
  `github.repository != 'apache/datafusion-comet'` guard.
- **Exceptions stay upstream:** a pull request from a branch of this
  repository (a committer's, dependabot's), one that targets a release branch,
  and the opt-in `run-*` suites. A fork cannot see the labels on its pull
  request, and a release branch has no queue to catch what a fork run misses.
- **The bridge never checks out or runs anything from the pull request.** It
  runs with `checks: write` from the default branch and reads the fork's public
  run list. Its logic is tested by `dev/ci/test-fork-ci-status.cjs`, which
  Preflight runs, against mocked GitHub APIs. `workflow_run` and `schedule`
  events use the copy on the default branch, so a change to the bridge cannot be
  exercised by the pull request that makes it.

### Label events

`ci_label.yml` fires on `pull_request.types: [labeled]` and calls `ci.yml`
through `workflow_call`, so applying `run-spark-3.5-tests`,
`run-spark-4.0-tests` or `run-iceberg-tests` starts the job that label gates
without needing a new push. GitHub cannot filter a `pull_request` trigger by
label name, so **every** label added to a PR starts a run, including labels
that gate nothing. A called workflow sees its caller's event context, so
`POLICY` still reads the `labeled` action and the label name.

These rules keep those runs from corrupting the PR's status:

- Label runs come from their own workflow, not from a `labeled` type on
  `ci.yml`'s trigger. When one workflow runs twice at the same commit, GitHub
  evaluates the PR's required checks against only one of the two runs. A PR
  opened with a label already applied fires `opened` and `labeled` together,
  and when GitHub picked the label run, `Required Checks` showed as "Expected"
  forever and the merge queue never accepted the PR, see
  [#6159](https://github.com/apache/datafusion-comet/issues/6159). A run of
  `ci_label.yml` has its own check suite, and every check it publishes is
  nested under its `Label run` job, so it cannot hide or replace a commit
  run's check.

- `preflight` and `changes` carry no event guard and run every time. A job held
  back by `if:` still publishes a check run under its own name with conclusion
  `skipped`, and the newest check run for a name is what the merge box,
  `gh pr checks` and required-status-check evaluation read. Guarding
  `preflight` on the label name used to let any unrelated label overwrite the
  commit run's real `Preflight` verdict with `skipped`, see
  [#5007](https://github.com/apache/datafusion-comet/issues/5007).
- On a `labeled` event, `POLICY` reports false for every job the new label does
  not gate. Without that, applying a single label re-ran the entire heavy
  pipeline at a commit that had already been tested.
- On a `labeled` event, `required_checks` publishes its verdict as
  `Required Checks (label run)`, not `Required Checks`. Because the PR tier is
  skipped on that event, the label run's aggregate says nothing about the
  commit's applicable suites, and GitHub keeps only the most recent check run
  per name per commit. Under the real name, a `dependencies` label landing a
  minute after a push would mark the commit green while the commit run was
  still going. Skipping the job would not help either, since a skipped check
  run still carries the name and still counts as passing.

Two POLICY outputs feed the single `spark_4_1` call. `spark_4_1` is in the PR
tier and covers catalyst and the `sql_core` shards; `spark_4_1_hive` is in the
queue tier and covers the `sql_hive` shards. `run-spark-4.1-hive-tests` sets
the second on a pull request; on a `labeled` run that is the only output set,
so the call runs only the hive rows.

The opt-in labels have to exist in repository settings before they can be
applied; `contains()` on a label nobody can add is simply always false, which
makes the escape hatch look like it silently does nothing.

### Nightly tier

`ci.yml` also fires on a `schedule` (06:00 UTC daily). On that event `changes`
diffs `main` against the commit the last successful scheduled run tested
(`dev/ci/nightly-base.py` looks it up through the Actions API), so the nightly
is routed by the same `FILTERS` as every other event and `POLICY` selects the
`nightly` tier alone: the queue already ran every `queue` job against the tree
that is now `main`. Every commit is covered exactly once, and a red nightly
keeps its commits in scope until a green one supersedes it. A quiet day diffs
to nothing and runs nothing; a docs-only day runs nothing either.

When there is no such run, the API is unreachable, or the base is no longer on
`main`, there is no base to diff against and the run treats every tracked file
as changed, so the whole nightly tier runs. Guessing a narrower base — a fixed
time window, say — would be worse than useless: a window that starts after a
commit no nightly has covered yet skips the suites that commit needs, lets the
run go green, and then hands that green head to `nightly-base.py` as tomorrow's
base, so the coverage is dropped for good.

With `profiles: nightly`, `pr_build_linux.yml` runs only `lint`, `build-native`
and the `linux-test` matrix; the lints, Rust tests, Spark build and TPC runs
carry `if: ${{ inputs.profiles != 'nightly' }}` because the queue and the push
run already produced those verdicts at the same commit. `check-ci-config.py`
pins that the same way it pins the cache-refresh guard.

A red nightly has no pull request to appear on, and GitHub only emails a
scheduled run's failure to whoever last touched the workflow file, so
`nightly_report` runs after `required_checks` on the scheduled event and, when
the aggregate is not green, opens an issue labelled `ci-nightly-failure` listing
the jobs that failed. If one is already open it comments there instead, so
consecutive red nights accumulate in one issue. Closing the issue is how the
failure is acknowledged; the next red night opens a new one. The label has to
exist in repository settings, like the `run-*` labels above.

## Standalone workflows (not under the umbrella)

These workflows have their own triggers because they fire on events the
umbrella doesn't watch, or operate independently of the rest of CI:

| File                    | Why standalone                                                                                          |
| ----------------------- | ------------------------------------------------------------------------------------------------------- |
| `pr_title_check.yml`    | Fires on `pull_request.types: [edited]` so it re-runs when a PR title is edited without a code push.    |
| `codeql.yml`            | Security scanner; weekly schedule + on every push/PR.                                                   |
| `miri.yml`              | Nightly Miri safety checks.                                                                             |
| `publish_snapshot.yml`  | Nightly SNAPSHOT jars to repository.apache.org; skips when main has not changed. `dry_run` dispatch.    |
| `stale.yml`             | Daily stale-PR closer.                                                                                  |
| `take.yml`              | Issue-comment trigger for `take` / `untake`.                                                            |
| `label_new_issues.yml`  | Issue trigger to apply `requires-triage`.                                                               |
| `label_prs_trigger.yml` | Fires on `pull_request` with a read-only token and does nothing; its completion starts `label_prs.yml`. |
| `label_prs.yml`         | Runs on `workflow_run` from the default branch so it can label pull requests opened from forks.         |
| `ci_fork.yml`           | Runs `ci.yml` on a push to a fork's branch; skipped upstream. See [Fork runs](#fork-runs).              |
| `fork_ci_status.yml`    | Mirrors a fork's run onto its pull request as `CI (fork)`. See [Fork runs](#fork-runs).                 |

## Reusable workflows (called by `ci.yml`)

| File                          | Called from `ci.yml` job(s)           |
| ----------------------------- | ------------------------------------- |
| `pr_build_linux.yml`          | `pr_build_linux`                      |
| `pr_build_macos.yml`          | `pr_build_macos`                      |
| `pr_benchmark_check.yml`      | `pr_benchmark_check`                  |
| `delta_build_gate.yml`        | `delta_build_gate`                    |
| `delta_contrib_test.yml`      | `delta_3_5`, `delta_4_0`, `delta_4_1` |
| `pyarrow_udf_test.yml`        | `pyarrow_udf_test`                    |
| `docs.yaml`                   | `docs`                                |
| `spark_sql_test_reusable.yml` | `iceberg_spark_test_reusable.yml`     |

## Changing what runs when

Every heavy job in `ci.yml` is gated on exactly one thing:

```yaml
if: needs.changes.outputs.spark_3_5 == 'true'
```

That single boolean folds together two separate decisions, both of which live
in `dev/ci/compute-changes.py`:

- **`FILTERS`** — which files the job covers. Pattern semantics match
  dorny/picomatch (`**` spans path segments, `*` stays within one, a leading
  `!` excludes).
- **`POLICY`** — which events may run it. `"pr"` for every pull request,
  `"queue"` for the merge queue, `"nightly"` for the scheduled run, `"push"`
  for push to main, `"label:<name>"` for opt-in on a labelled pull request.
  `"pr"` and `"label:"` are mutually exclusive. `workflow_dispatch` always
  runs everything.

Moving a suite between the PR, queue and nightly tiers is a one-word edit to
`POLICY`, plus the matching entry in `PR_TIER`, `QUEUE_TIER` or `NIGHTLY_TIER`
in `dev/ci/check-ci-config.py`, which is written out longhand on purpose so
that a tier change has to be stated twice.

An output does not have to map one-to-one onto a job. Two outputs can feed a
single call when part of a workflow belongs in a different tier from the rest:
`spark_4_1` / `spark_4_1_hive` select which module shards the one Spark 4.1
build runs, and `build_linux` / `build_linux_full` / `build_linux_all_profiles`
select whether the Linux build runs everything, only the jobs that populate
`main`'s caches, or the test matrix against every Spark profile rather than
the default one. Each group shares its `FILTERS` list by assignment so the
entries cannot drift.

So adding a suite, moving sources, or changing when something runs is an edit
to one of those two tables, not to ten `${{ }}` expressions. Keeping the policy
in Python is also what makes it testable: GitHub expressions cannot be
exercised outside a real workflow run, whereas `POLICY_CASES` in
`dev/ci/check-ci-config.py` pins the expected job set for each event shape.

A file that a job reads but that no filter lists is silent: the job skips,
and the edit merges with only `preflight` having looked at it. The shared
build inputs (`mvnw`, `.mvn/**`, the local composite actions) are pinned by
a routing table in `dev/ci/check-ci-config.py`, which `preflight` runs.

## Artifact names must be unique per producer

Artifact names are scoped to the workflow **run**, not to the calling
workflow. `ci.yml` calls `spark_sql_test_reusable.yml` once per Spark
version and `iceberg_spark_test_reusable.yml` once per Iceberg version, all
inside the same run, so an unqualified name like `native-lib-linux` would be
claimed by several producers at once. That breaks two things:

- `download-artifact` resolves a name to the highest matching artifact ID.
  Nothing ties it to the producer the consumer declared in `needs`.
- `upload-artifact` with `overwrite: true` deletes the newest record with
  that name before uploading, which can be a sibling's finished artifact.
  The retry wrapper below forces `overwrite` on attempts 2 and 3.

So every artifact published by a reusable workflow that `ci.yml` calls more
than once carries its version inputs, e.g.
`native-lib-spark-4.1.3-jdk17`. `dev/ci/check-ci-config.py` enforces this,
and also that every `download-artifact` name is produced by an upload in the
same workflow.

## Large caches are written on main only

An `actions/cache` entry is scoped to the ref that wrote it. A run can restore
entries from its own ref and from the default branch, and nothing else. So a
cache written from `refs/pull/*/merge` is visible only to another run of that
same pull request, and one written from the merge queue's
`gh-readonly-queue/*` branch is visible to nobody at all, because the queue
deletes that branch when it is done with it.

Both still count against the repository's shared cache budget, which is
evicted least-recently-used. Writing them therefore has no upside and one
large downside: it pushes main's entries out, and main's entries are the only
ones a future pull request can use.

That is what happened. On 2026-09-15 the repository held 12.27 GiB across 14
entries: 9.22 GiB on a single `gh-readonly-queue/*` branch, 3.01 GiB on
`refs/pull/*/merge` refs, and nothing whatsoever on main. Every one of the
seven near-identical `Linux-java-maven-*` Maven repositories was a
write-only copy. With main's `cargo-ci` entry evicted, all eight native
builds in a merge-queue run missed their cache and paid a cold ~26 minute
compile; the same build with a hit takes 2m21s.

The rule, then: any cache holding a Maven repository (`~/.m2/repository`) or a
cargo tree (`~/.cargo/registry`, `~/.cargo/git`, `native/target`) is
**restored everywhere and saved only on push to main**:

```yaml
- name: Restore Maven dependencies
  id: maven-cache
  uses: actions/cache/restore@v6
  with:
    path: |
      ~/.m2/repository
      /root/.m2/repository
    key: ${{ runner.os }}-java-maven-${{ hashFiles('**/pom.xml') }}-lint
    restore-keys: |
      ${{ runner.os }}-java-maven-

# ... the steps that populate it ...

- name: Save Maven dependencies
  if: ${{ github.ref == 'refs/heads/main' && steps.maven-cache.outputs.cache-hit != 'true' }}
  uses: actions/cache/save@v6
  with:
    path: |
      ~/.m2/repository
      /root/.m2/repository
    key: ${{ runner.os }}-java-maven-${{ hashFiles('**/pom.xml') }}-lint
```

The bare `actions/cache@vN` form cannot express this: it saves in an implicit
post step that no `if:` can reach. `dev/ci/check-ci-config.py` rejects it for
any of the paths above, and rejects a `save` that is missing the `github.ref`
guard. `publish_snapshot.yml` is exempt in `CACHE_SAVE_SCOPE_EXEMPT`, because
it runs from main on a schedule already.

The TPC-H and TPC-DS dataset caches keep the read-write form and are out of
scope entirely: `./tpch` and `./tpcds-sf-1` are a few hundred MB, they are not
dependency trees, and they are keyed on this workflow file, so a pull request
that edits it would regenerate the data on every run rather than once.

A job that only ever runs on a pull request or in the queue keeps the guard
anyway, and so never writes. That is deliberate — it restores from main's
entry through `restore-keys` and downloads whatever else it needs, which is
what a cold pull request already did. See the push-tier discussion above for
which jobs do run on main and therefore do write.

## Reusing Linux native builds

The Linux, Spark SQL, Iceberg and manual writer workflows call
`.github/actions/build-native-ci` after checkout and `setup-builder`. PR, queue,
scheduled and manual runs skip Cargo on an exact match for the libraries in
`native/target/ci`. The entry holds both `libcomet.so` and `libcomet_test_udfs.so`
so the Linux job can upload the pair that `CometNativeUdfSuite` loads. Only pushes
to `main` save caches. Main skips Cargo
when both the library and dependency-scoped incremental cache match, and builds
when either lacks a match to replenish it. The action restores the exact pair
after the incremental entry, which can contain older copies. If the library
entry is evicted between lookup and download, the action builds both again.
An incremental cache hit alone never replaces compilation. Builds use
`cargo build --locked --profile ci`; manifest changes requiring a lockfile update
must include that update to `native/Cargo.lock`. Artifact paths remain unchanged.
After compilation, the action checks Cargo's dependency lists for both libraries
before publishing either cache. Local build inputs must be covered by the tracked-file
fingerprint, with explicit exceptions for generated protobuf modules and JDK
files. Adding a new file input requires extending that contract.

`dev/ci/native-cache-key.py` snapshots native sources, protobufs, dependencies,
Cargo configuration and shared build/setup actions before source generation.
It uses index modes/object IDs after rejecting modified, missing, unmerged,
symlinked, skip-worktree or assume-unchanged native inputs. It includes Rust
versions, architecture, the installed compiler/protobuf toolchain dependency
closure, JNI header and `libjvm.so` contents, and Cargo/Rust, C/C++ compiler/flag
and HDFS environment overrides. JDK release labels and the JDK component of PATH
do not distinguish otherwise identical native inputs.
Caller workflows are excluded because their selected tools and environment are
observed directly. Spark edits, documentation, generated files and disabled
contrib sources preserve the key; contrib manifests remain inputs for `--locked`.
Benchmarks do not enter the library key. The input lists and glob matcher are shared
with routing in `compute-changes.py` and fingerprinted independently of its
unrelated routing policy. Native manifests select validation on pull requests and
the merge queue as well as main's cache warmer. Code generation uses `x86-64-v3`.

The helper supports the official Rust container and `setup-builder`. Introducing
external tools or files requires updating that contract: an override's path does
not identify arbitrary contents stored there. Both binary and incremental keys
retain compiler/linker package versions and their recursive installed Depends/
Pre-Depends closure, including providers and indirect libraries such as GCC's
`libisl`, `libmpfr` and `libgmp`. JNI headers and the actual `libjvm.so` link input
are hashed instead of a JDK release label. Changes to unrelated applications or
JDK installation paths preserve reuse; changes to the selected package versions
or JNI/JVM contents invalidate both caches. Build tools outside the official package/tool contract
require extending it before reuse.

Every consumer must match main's native producer environment to reuse its library
or incremental cache. Different toolchain packages or JNI/JVM contents need a
compatible publisher; otherwise consumers repeatedly build cold. Preflight checks the shared Linux
runner, Rust container, toolchain/JDK selection and declared producer environment,
including changes before the native action. New environment overrides must be
reviewed against the fingerprint before they are admitted by this check.

The CI incremental cache holds only `native/target`, including compiled
dependencies. Cargo fetches registry and Git dependency sources as needed; those
downloads are not duplicated in the repository's limited cache storage. Its key
contains only dependencies and the build environment: source-only main pushes
reuse the existing entry without uploading another full target. Their source
fingerprint changes only the compact library key.
Rust checks and tests remain uncached, preserving main's cache budget. Preflight checks
fingerprint invalidation, main's routing, and the action's cache-hit/miss behavior.

## Retrying flaky network operations

**Maven.** `.mvn/maven.config` tunes the Maven Resolver HTTP transport: six
retries instead of three, `408/429/500/502/503/504` retryable instead of only
`429/503`, a 30s connect timeout and a 10 minute socket read timeout. The
wrapper pins `maven.multiModuleProjectDirectory` to the directory holding
`.mvn`, so one file covers every `mvnw` invocation in CI (including
`cd spark && ../mvnw ...`) with no per-workflow wiring.

The Wagon transport (`-Dmaven.resolver.transport=wagon`, `maven.wagon.http.*`)
was evaluated and rejected: it is deprecated in Resolver 1.9 and removed in
Maven 4, its retry knobs mirror the native transport's, and its
service-unavailable retry strategy defaults to `none`, so adopting it would
first have to buy back the `429/503` retry we already get. The one thing it
can still do that the native transport cannot is shrink HttpClient's
non-retryable exception list (`retryHandler.class=default` plus
`retryHandler.nonRetryableClasses=...`), the only way to retry a connect or
read timeout. We size those timeouts not to fire instead.

**Artifact upload.** `actions/upload-artifact` fails the job when
`FinalizeArtifact` returns `(403) Forbidden: Error from intermediary`, even
though the content already uploaded. Its client only retries
`429/500/502/503/504`, exposes no input to widen that, and Actions has no
built-in step retry. Use `./.github/actions/upload-artifact-retry` instead for
any artifact a later job consumes: same inputs and outputs, three attempts,
15s then 45s backoff. Attempts 2 and 3 force `overwrite: true`, so the name
must belong to exactly one producer in the run (see above). The uploads inside
`./.github/actions/java-test` stay on the plain action. Its two failure-only
uploads run on jobs that are already red. Its test-report upload also runs on
green jobs and is `continue-on-error: true`: nothing downstream consumes the
reports, and a `FinalizeArtifact` 403 must not turn a passing test run into a
red check.

**Artifact download.** `actions/download-artifact` has the same narrow retry
list, so a `ListArtifacts` answered `(403) Forbidden: Error from intermediary`
fails the job before a byte is fetched, most often the first step of a test
shard that then never runs. `./.github/actions/download-artifact-retry` wraps
it the same way: three attempts, 15s then 45s backoff, same inputs and
`download-path` output. A retry has nothing to undo, since a failed attempt
leaves at most a partial extraction that the next one overwrites. The
`merge-fallback-logs` job stays on the plain action because it skips checkout,
which a local action needs; `dev/ci/check-ci-config.py` enforces that pairing
for every `uses: ./.github/actions/...` in a workflow, and treats both
spellings as a download when pairing consumers with producers.

**Tool downloads.** `Lint Scala (syntactic)` splits the coursier download from
the lint: a `Fetch scalafix` step retries a no-op `cs launch ... -- --version`
three times, and the check itself then runs `cs launch --mode offline` against
the populated cache, so a nonzero exit there can only be a lint violation.
`preflight` retries the actionlint download the same way, and fetches the
installer to a file rather than piping it into `bash` so a truncated download
cannot run a partial script.

Every one of these steps runs after the test verdict is already known, or
before any test has started. Once `Required Checks` is a required context
(see below), a red job from any of them evicts the PR from the merge queue,
which is why plain network flakes are worth retrying rather than re-running
the whole pipeline by hand.

**Source license check.** `preflight` creates an unsigned source tarball from
the checked-out commit and runs the same RAT script and exclusion list used to
create a release candidate. `dev/release/create-source-tarball.sh` is shared by
CI and `create-tarball.sh`, so CI checks the files that will actually ship
rather than maintaining a separate Maven RAT configuration. `make rat` runs
the same check locally against `HEAD`.

**Maven wrapper bootstrap.** `./mvnw` downloads the Maven distribution itself on
a cold runner, and a blip from `repo.maven.apache.org` fails the job before
anything is compiled. `./.github/actions/maven-bootstrap` caches that
distribution under the wrapper's `.m2/wrapper/dists` (keyed on
`.mvn/wrapper/maven-wrapper.properties`, not `pom.xml`) and retries
`./mvnw --version` four times with exponential backoff. It retries only the
bootstrap, never compilation or test execution.

`./.github/actions/setup-builder` and `./.github/actions/setup-macos-builder`
run it as their last step, once the JDK is on PATH, so every job that goes
through either of them is covered without a step of its own; that includes
the `java-test`, `rust-test` and `setup-spark-builder` callers. A new job that
runs `./mvnw` without going through a setup action needs the step before its
first Maven use.

## Job timeouts

Every job that runs on a runner sets `timeout-minutes`. Without it GitHub's
default is six hours, so a test suite that hangs holds a runner, and the
pipeline it belongs to, for six hours before anyone sees a failure. Each limit
is about two to three times the slowest successful run of that job in November
2026, rounded up: 180 minutes for the macOS test matrix, 120 for the Spark SQL,
Iceberg and Delta suites, 90 for native builds and the Linux test matrix, and
10 to 60 for lint and housekeeping jobs. A job that is legitimately getting
slower should have its limit raised in the same pull request that makes it
slower, not removed. A job that hits its limit fails with "The job has exceeded
the maximum execution time", which is a hang until shown otherwise, not a
flaky runner.

A reusable workflow's caller cannot set `timeout-minutes`, so the limits live
on the jobs inside `pr_build_linux.yml`, `spark_sql_test_reusable.yml` and the
other reusable workflows. The merge queue's
`check_response_timeout_minutes: 300` (see below) is well above every job
limit, so a timed-out job fails the entry rather than leaving it waiting.

## Merge queue

`.asf.yaml` declares a `Merge Queue` ruleset for the default branch, so `main`
is only writable through the queue. `.asf.yaml` rulesets accept a raw GitHub
Rulesets API payload, which is how a `merge_queue` rule gets set without an
INFRA ticket.

When a PR is queued, GitHub builds a temporary `gh-readonly-queue/main/...`
branch containing the PR's commits on top of the current `main` and of every
entry ahead of it in the queue, then fires a `merge_group` event. `ci.yml` runs
against that branch and the entry merges when `Required Checks` is green. That
is what makes the queue tier meaningful: it tests the merge result, not the PR
head, so a semantic conflict between two PRs that each pass in isolation is
caught before either lands.

The `merge_queue` rule parameters in `.asf.yaml` are the tuning dials, and
`max_entries_to_build: 4` is the one that matters. Every entry gets its own
`merge_group` build — [merge limits do not combine
builds](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue) —
so this caps how many pipelines are in flight, and with them how fast the queue
drains. With the ~90 minute pipeline of September 2026, a queue that never runs
dry merges roughly 58 PRs a day at 4, against roughly 30 at 2. Each entry's
build is based on the queue commit of the entry ahead (`merge_group.base_sha`),
so it runs only the suites its own changes select; `ALLGREEN` is what makes
that sufficient.
`max_entries_to_merge: 5` only says how many already-green entries land in one
merge operation, and saves no CI at all. The saving in this design comes from
the PR tier being small, not from batching inside the queue.
`check_response_timeout_minutes: 300` has to stay comfortably above the slowest
observed pipeline plus ASF runner scheduling delay, or healthy entries get
evicted.

A flaky test in the queue tier blocks everyone's merges, not just one PR. That
raises the bar on flakiness relative to when these suites only ran post-merge.

## Branch protection

`main` is protected by two things that GitHub evaluates together, applying the
most restrictive result:

- classic branch protection, from `github.protected_branches.main` in
  `.asf.yaml`: one approving review, and `Required Checks` as the sole
  required status check;
- the `Merge Queue` ruleset, from `github.rulesets` in the same file.

Release branches (`branch-N.M`) keep plain branch protection with no queue.
Merge queue rules do not accept wildcard ref patterns, so the ruleset targets
`~DEFAULT_BRANCH` only.

`apache/root` (ASF Infra, team id `118420`) is a bypass actor on the ruleset,
so a wedged queue can always be recovered without a Jira ticket.

`Required Checks` is the one context `main` requires, because a caller of a
reusable workflow publishes a _different check name_ depending on whether it
ran:

| Caller state     | Check runs published                                     |
| ---------------- | -------------------------------------------------------- |
| skipped by `if:` | one run named exactly `PR Build (Linux)`, `skipped`      |
| ran              | only `PR Build (Linux) / Spark 4.1, JDK 17 [exec]`, etc. |

No name is reported in both cases, so neither can be required directly.
`required_checks` is flat, reports on every event, runs `if: always()` and
treats `skipped` as a pass, so it only goes red on `failure` or `cancelled`.

Editing `required_status_checks` deserves care. A context that never reports
blocks every merge to `main`, including the merge that would revert the
mistake, and only INFRA can remove a required check by hand at that point.
`dev/ci/check-ci-config.py` enforces that every `ci.yml` job except `docs`
appears in `required_checks.needs`, that the job's `name:` is the expression
that routes `labeled` runs to a separate name (see "Label events" above), that
the commit-run name matches the context `.asf.yaml` requires for `main`, and
that the label-run name is never the one required. All of that is silent when
broken. What it cannot catch is a job that is configured never to run.
