# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Guards ten CI invariants that are silent when broken:
#
#   1. Change-filter routing. dev/ci/compute-changes.py decides which heavy
#      jobs run. A file that a job depends on but that no filter lists makes
#      that job skip, so the edit merges with only preflight having looked at
#      it. The table below pins the routing for the shared build inputs.
#
#   2. Event policy. The same script decides which events may run each job.
#      That used to be a `${{ }}` expression on every job in ci.yml, where it
#      could not be tested; POLICY_CASES below is the test it never had. The
#      expected sets are transcribed from the `if:` expressions ci.yml carried
#      before the policy moved, so a regression here is a behaviour change.
#      The event reaches the script as environment variables set by the
#      `Compute outputs` step of ci.yml's `Detect changes` job, and a variable
#      dropped there reads as an empty string, which is a valid value (no
#      label, no base branch), so that wiring is pinned as well. So is the
#      `refs/heads/main` guard on the `docs` job: a dispatch routes every job,
#      docs included, and that guard is all that keeps a dispatch on a release
#      branch from publishing that branch's docs over the site.
#
#   3. Required-check coverage. `Required Checks` in ci.yml is the job that
#      `.asf.yaml` can name in `required_status_checks` for main. A heavy job
#      missing from its `needs:` can fail without blocking the merge, and a
#      rename on either side of the ci.yml/.asf.yaml pair turns the required
#      context into one that never reports, which blocks *every* merge to main
#      until INFRA removes it by hand. The job's name must also route `labeled`
#      runs, which skip the PR tier by design, to a name nothing requires, so
#      a label run cannot stand in for the real verdict. And `labeled` runs
#      must come from a separate workflow (ci_label.yml) rather than ci.yml's
#      own trigger: with two ci.yml runs at one commit, GitHub evaluates the
#      required checks against only one of them, and when that is the label
#      run the required context never reports (issue #6159).
#
#   4. Artifact-name uniqueness. Artifact names are scoped to the *run*, not
#      to the calling workflow, and ci.yml calls the Spark SQL and Iceberg
#      reusable workflows several times in one run. Two producers sharing a
#      name make `download-artifact` pick by highest artifact ID rather than
#      by `needs`, and make the forced `overwrite` on an upload retry delete
#      a sibling's finished artifact.
#
#   5. Local actions resolve from the workspace, so a `uses: ./.github/...`
#      in a job that skipped the checkout cannot be loaded at all. Jobs that
#      run only under an input or a label can carry that for a long time
#      before anyone runs them.
#
#   6. Push-tier scope. On push to main, ci.yml calls pr_build_linux.yml with
#      `cache-refresh-only`, which reduces it to the jobs that write an
#      actions/cache entry; the merge queue already tested that tree. A job
#      added to that workflow without the guard starts running on every push
#      again and nothing fails, so nothing tells you.
#
#   7. Cache save scope. actions/cache entries are scoped to the ref that
#      wrote them, so one written from a pull request or from the queue's
#      throwaway branch can never be restored again -- but it still counts
#      against the repository's shared budget and evicts main's entries,
#      which is how every native build in the queue came to miss its cargo
#      cache and pay a cold ~26 minute compile.
#
#   8. Fork runs. A pull request from a fork runs no PR tier upstream; the
#      contributor's fork does (ci_fork.yml), and fork_ci_status.yml mirrors it
#      as an informational check. The caller, the bridge and ci.yml's own push
#      trigger have to agree, or the PR tier runs twice, or nowhere.
#
#   9. Scheduled workflows. A fork that enables scheduled workflows runs them on
#      its owner's minutes, so each one needs a guard on the repository.
#
#  10. Concurrency groups. `github.head_ref` is the source branch name without
#      the fork repository or pull request number, so two open pull requests
#      from different forks sharing a branch name land in one group and cancel
#      each other's runs. Pull request workflows must key on the pull request
#      number instead, while keeping label runs and non-PR events distinct.
#
# Run from the repository root: python3 dev/ci/check-ci-config.py

import ast
import importlib.util
import re
import subprocess
import sys
from pathlib import Path

WORKFLOWS = Path(".github/workflows")
ASF_YAML = Path(".asf.yaml")
LOCAL_CI = Path("dev/local-ci.sh")

# The ci.yml job that aggregates every other job's result.
AGGREGATOR_JOB = "required_checks"

# The aggregator's `name:` has to be this expression shape: label runs publish
# the first literal, every other event the second. See the comment on the job.
AGGREGATOR_NAME_EXPR = re.compile(
    r"^\$\{\{\s*github\.event\.action\s*==\s*'labeled'\s*&&\s*"
    r"'([^']+)'\s*\|\|\s*'([^']+)'\s*\}\}$"
)

# Jobs that legitimately stay out of the aggregator's `needs:`. `docs` deploys
# to asf-site on push to main; it gates nothing and is never part of a merge
# decision, so folding it in would only turn a failed site deploy into a red
# `Required Checks` on main. `nightly_report` runs *after* the aggregator, on
# the scheduled event only, to open an issue when the nightly tier fails.
AGGREGATOR_EXEMPT = {AGGREGATOR_JOB, "docs", "nightly_report"}

# Changed-file list -> the set of outputs compute-changes.py must report true.
# Every other output must be false. Keep one case per shared build input so a
# filter deletion cannot pass unnoticed.
BUILD_JOBS = {
    "build_linux",
    "build_linux_full",
    "build_linux_all_profiles",
    "build_macos",
    "build_macos_full",
    "spark_3_5",
    "spark_4_0",
    "spark_4_1",
    "spark_4_1_hive",
    "spark_4_2",
    "iceberg_1_9",
    "iceberg_1_10",
    "iceberg_1_11",
}

# The two contrib/UDF gates also run ./mvnw, but consume no shared artifact.
MVN_JOBS = BUILD_JOBS | {"delta_gate", "pyarrow_udf"}

ROUTING_CASES = [
    # The Maven wrapper and its config feed every job that runs ./mvnw: the
    # Linux/macOS builds, setup-spark-builder, the Iceberg `mvnw install`, the
    # Delta gate's effective-pom check and the PyArrow suite's `mvnw install`.
    ([".mvn/maven.config"], MVN_JOBS),
    ([".mvn/wrapper/maven-wrapper.properties"], MVN_JOBS),
    (["mvnw"], MVN_JOBS),
    # The artifact wrappers are used by every producer and consumer of a
    # shared artifact. Without these, an edit confined to one of them routes
    # to nothing at all and merges having been exercised by no consumer.
    ([".github/actions/upload-artifact-retry/action.yaml"], BUILD_JOBS),
    ([".github/actions/download-artifact-retry/action.yaml"], BUILD_JOBS),
    # Maven bootstrap runs inside setup-builder and setup-macos-builder, so it
    # reaches every job that runs ./mvnw, the Delta gate and PyArrow suite
    # included.
    ([".github/actions/maven-bootstrap/action.yaml"], MVN_JOBS),
    # Spot checks that the additions above did not widen unrelated routes.
    (["docs/source/user-guide/overview.md"], {"docs"}),
    (["native/core/benches/parquet_read.rs"], {"benchmark"}),
    (["native/operators/benches/explode.rs"], {"benchmark"}),
    # The mermaid guard is run by preflight, which is unconditional, and again
    # by the docs deploy, which is not, so the deploy has to be routed. The
    # build jobs come along because `dev/ci/**` already feeds them.
    (
        ["dev/ci/check-mermaid.py"],
        {
            "docs",
            "build_linux",
            "build_linux_full",
            "build_linux_all_profiles",
            "build_macos",
            "build_macos_full",
        },
    ),
    # The Delta gate script is read by nothing else; the contrib crate feeds
    # only the gate. The PyArrow pytest lives under spark/, so the Linux and
    # macOS builds see it too, but no Spark SQL or Iceberg suite does, and
    # neither does the Delta gate, which only inspects build output.
    (["dev/verify-contrib-delta-gate.sh"], {"delta_gate"}),
    (["contrib/delta/native/src/lib.rs"], {"delta_gate"}),
    # The Delta contrib feeds its own suites and the Linux build, whose strict
    # warnings job compiles it on every pull request. A README edit feeds
    # neither.
    (
        ["contrib/delta-spark/src/main/scala/org/apache/comet/contrib/delta/X.scala"],
        {
            "build_linux",
            "build_linux_full",
            "build_linux_all_profiles",
            "delta_3_5",
            "delta_4_0",
            "delta_4_1",
        },
    ),
    (["contrib/delta-spark/README.md"], set()),
    (
        ["spark/src/test/resources/pyspark/test_pyarrow_udf.py"],
        {
            "build_linux",
            "build_linux_full",
            "build_linux_all_profiles",
            "build_macos",
            "build_macos_full",
            "pyarrow_udf",
        },
    ),
]

# Event policy. Each case is (event, expected set of jobs allowed to run),
# where "allowed" ignores path filters. Written out longhand rather than
# derived from POLICY, so that a change to the routing has to be stated twice
# and cannot be made by accident.
# The PR tier is the Linux build plus one Spark version (4.1, the default
# profile, catalyst and sql_core only) and one Iceberg version (1.11, the only
# Spark 4.1 coverage). Every other Spark SQL and Iceberg suite waits for the
# nightly run, or for its label.
PR_TIER = {"build_linux", "build_linux_full", "spark_4_1", "iceberg_1_11"}
# The queue runs the same Spark and Iceberg versions as the PR tier, adds the
# Spark 4.1 sql_hive shards, and adds the build-level gates.
QUEUE_TIER = PR_TIER | {
    "spark_4_1_hive",
    "build_macos",
    "build_macos_full",
    "benchmark",
    "delta_gate",
    "pyarrow_udf",
}
# Every other Spark and Iceberg version, every Delta version, and the
# linux-test matrix's other Spark profiles (`build_linux_all_profiles`, part of
# the Linux build's call rather than a job of its own), run once a night
# against main instead.
NIGHTLY_TIER = {
    "spark_3_5",
    "spark_4_0",
    "spark_4_2",
    "iceberg_1_9",
    "iceberg_1_10",
    "delta_3_5",
    "delta_4_0",
    "delta_4_1",
    "build_linux_all_profiles",
}
# One label opts a pull request into every nightly Iceberg version. Iceberg
# 1.11 is in the PR tier, so it needs no label.
ICEBERG_OPT_IN = {"iceberg_1_9", "iceberg_1_10"}
# Likewise one label for every Delta profile.
DELTA_OPT_IN = {"delta_3_5", "delta_4_0", "delta_4_1"}
ALL_JOBS = QUEUE_TIER | NIGHTLY_TIER | {"docs"}
assert not QUEUE_TIER & NIGHTLY_TIER, "a job is queue or nightly, never both"

# The repository whose queue gates main; check_event_policy asserts this matches
# UPSTREAM in compute-changes.py.
UPSTREAM = "apache/datafusion-comet"
FORK = "contributor/datafusion-comet"


def fork_pr(action="synchronize", label=None, labels=(), base="main", repository=UPSTREAM, head=FORK):
    """A pull_request event for POLICY_CASES, from a fork of UPSTREAM by default."""
    event = {
        "name": "pull_request",
        "action": action,
        "labels": list(labels),
        "base": base,
        "repository": repository,
        "head_repository": head,
    }
    if label:
        event["label"] = label
    return event


POLICY_CASES = [
    # A manual run may exercise anything.
    ({"name": "workflow_dispatch"}, ALL_JOBS),
    # The merge queue is the authoritative gate: everything except the site
    # deploy, which can only run once the commit is actually on main, and the
    # nightly tier.
    ({"name": "merge_group"}, QUEUE_TIER),
    # The scheduled run is the nightly tier and nothing else. The queue already
    # ran everything in QUEUE_TIER against the tree that is now main, so a
    # queue job showing up here is a suite being paid for twice a day.
    ({"name": "schedule"}, NIGHTLY_TIER),
    # Push to main is the site deploy plus the Linux and macOS builds, which
    # are there to refresh main's actions/cache entries (see POLICY).
    # `build_linux_full` and `build_macos_full` must stay out: they are what
    # turn the lints and the test matrices back on, and the queue has already
    # run those against the tree that landed. Any other test job showing up
    # here means every merge is paying for it twice.
    ({"name": "push"}, {"docs", "build_linux", "build_macos"}),
    # A plain pull request: the PR tier only. docs must never run here, and the
    # opt-in suites stay off without their label.
    ({"name": "pull_request", "action": "opened", "labels": []}, PR_TIER),
    ({"name": "pull_request", "action": "synchronize", "labels": []}, PR_TIER),
    # Spark 3.5 runs nightly; its label is the escape hatch.
    (
        {"name": "pull_request", "action": "synchronize", "labels": ["run-spark-3.5-tests"]},
        PR_TIER | {"spark_3_5"},
    ),
    # The Delta label adds every Delta profile.
    (
        {"name": "pull_request", "action": "synchronize", "labels": ["run-delta-tests"]},
        PR_TIER | DELTA_OPT_IN,
    ),
    (
        {
            "name": "pull_request",
            "action": "labeled",
            "label": "run-delta-tests",
            "labels": ["run-delta-tests"],
        },
        DELTA_OPT_IN,
    ),
    # The macOS build and the benchmark compile check are queue-only, each
    # with its own label. Neither label pulls in the other.
    (
        {"name": "pull_request", "action": "synchronize", "labels": ["run-macos-tests"]},
        PR_TIER | {"build_macos", "build_macos_full"},
    ),
    (
        {"name": "pull_request", "action": "synchronize", "labels": ["run-benchmark-check"]},
        PR_TIER | {"benchmark"},
    ),
    # The Delta build gate and the PyArrow UDF suite were standalone workflows
    # that ran on every pull request and again on push to main. Folded in as
    # queue-only jobs, each with its own label, they follow the same rules.
    (
        {"name": "pull_request", "action": "synchronize", "labels": ["run-delta-build-gate"]},
        PR_TIER | {"delta_gate"},
    ),
    (
        {"name": "pull_request", "action": "synchronize", "labels": ["run-pyarrow-udf-tests"]},
        PR_TIER | {"pyarrow_udf"},
    ),
    (
        {
            "name": "pull_request",
            "action": "labeled",
            "label": "run-pyarrow-udf-tests",
            "labels": ["run-pyarrow-udf-tests"],
        },
        {"pyarrow_udf"},
    ),
    (
        {
            "name": "pull_request",
            "action": "labeled",
            "label": "run-macos-tests",
            "labels": ["run-macos-tests"],
        },
        {"build_macos", "build_macos_full"},
    ),
    # The linux-test matrix's non-default Spark profiles run nightly, with
    # their own label. On a pushed commit the label adds them to the PR tier's
    # Linux build call (`profiles: all`); on the `labeled` event alone it is
    # the only output set, and ci.yml turns that into `profiles: nightly`
    # so the default profile, which already ran at this commit, is not repeated.
    (
        {"name": "pull_request", "action": "synchronize", "labels": ["run-all-spark-profiles"]},
        PR_TIER | {"build_linux_all_profiles"},
    ),
    (
        {
            "name": "pull_request",
            "action": "labeled",
            "label": "run-all-spark-profiles",
            "labels": ["run-all-spark-profiles"],
        },
        {"build_linux_all_profiles"},
    ),
    # Spark 4.1's catalyst and sql_core shards are in the PR tier. Its sql_hive
    # shards are queue-only, and their label brings them forward without
    # pulling in any other Spark version.
    (
        {"name": "pull_request", "action": "synchronize", "labels": ["run-spark-4.1-hive-tests"]},
        PR_TIER | {"spark_4_1_hive"},
    ),
    (
        {
            "name": "pull_request",
            "action": "labeled",
            "label": "run-spark-4.1-hive-tests",
            "labels": ["run-spark-4.1-hive-tests"],
        },
        {"spark_4_1_hive"},
    ),
    # The retired suite label gates nothing now, so it must not start a second
    # pipeline or add anything to a pushed commit's run.
    (
        {
            "name": "pull_request",
            "action": "labeled",
            "label": "run-spark-4.1-tests",
            "labels": ["run-spark-4.1-tests"],
        },
        set(),
    ),
    (
        {"name": "pull_request", "action": "synchronize", "labels": ["run-spark-4.1-tests"]},
        PR_TIER,
    ),
    # Spark 4.2 runs nightly, and its label brings that run forward onto a pull
    # request, the same shape as 3.5 and 4.0. It pulls in no other Spark version.
    (
        {"name": "pull_request", "action": "synchronize", "labels": ["run-spark-4.2-tests"]},
        PR_TIER | {"spark_4_2"},
    ),
    (
        {
            "name": "pull_request",
            "action": "labeled",
            "label": "run-spark-4.2-tests",
            "labels": ["run-spark-4.2-tests"],
        },
        {"spark_4_2"},
    ),
    (
        {"name": "pull_request", "action": "synchronize", "labels": ["run-iceberg-tests"]},
        PR_TIER | ICEBERG_OPT_IN,
    ),
    # Applying a gating label runs only what that label gates. The PR tier
    # already ran at this commit on opened/synchronize.
    (
        {
            "name": "pull_request",
            "action": "labeled",
            "label": "run-spark-4.0-tests",
            "labels": ["run-spark-4.0-tests"],
        },
        {"spark_4_0"},
    ),
    (
        {
            "name": "pull_request",
            "action": "labeled",
            "label": "run-iceberg-tests",
            "labels": ["run-iceberg-tests"],
        },
        ICEBERG_OPT_IN,
    ),
    # A label that gates nothing (dependabot's `dependencies`, a type label)
    # must not start a second pipeline. This is issue #5007.
    (
        {"name": "pull_request", "action": "labeled", "label": "dependencies", "labels": ["dependencies"]},
        set(),
    ),
    # ... not even when a gating label is already on the PR from earlier.
    (
        {
            "name": "pull_request",
            "action": "labeled",
            "label": "dependencies",
            "labels": ["dependencies", "run-spark-3.5-tests"],
        },
        set(),
    ),
    # A pull request against a release branch runs the queue and nightly tiers
    # as well, because a release branch has no queue and no nightly to run them
    # later. The site deploy still never runs from a pull request.
    (
        {"name": "pull_request", "action": "opened", "labels": [], "base": "branch-1.1"},
        QUEUE_TIER | NIGHTLY_TIER,
    ),
    (
        {"name": "pull_request", "action": "synchronize", "labels": [], "base": "branch-2.0"},
        QUEUE_TIER | NIGHTLY_TIER,
    ),
    (
        {
            "name": "pull_request",
            "action": "labeled",
            "label": "run-iceberg-tests",
            "labels": ["run-iceberg-tests"],
            "base": "branch-1.1",
        },
        set(),
    ),
    # Only `branch-N.M` is a release branch. A pull request against main, or
    # one stacked on another branch in the repository, keeps the PR tier.
    ({"name": "pull_request", "action": "synchronize", "labels": [], "base": "main"}, PR_TIER),
    ({"name": "pull_request", "action": "synchronize", "labels": [], "base": "pr-5654"}, PR_TIER),
    (
        {
            "name": "pull_request",
            "action": "synchronize",
            "labels": [],
            "base": "branch-1.1-backports",
        },
        PR_TIER,
    ),
    # A pull request from a fork into main runs no PR tier upstream: the
    # contributor's fork runs it (ci_fork.yml) and fork_ci_status.yml mirrors it
    # as the informational `CI (fork)` check. Every opt-in label still works,
    # because a fork cannot see the labels on the pull request.
    (fork_pr(), set()),
    (
        fork_pr(labels=["run-spark-4.1-hive-tests", "run-delta-tests"]),
        {"spark_4_1_hive"} | DELTA_OPT_IN,
    ),
    # The label brings the non-default Spark profiles forward here, while the
    # fork's run covers the default profile and the lints, so between them every
    # profile runs. Only the profiles are on, which ci.yml turns into
    # `profiles: nightly`; the PR tier's default-profile row is the fork's.
    (fork_pr(labels=["run-all-spark-profiles"]), {"build_linux_all_profiles"}),
    (
        fork_pr(action="labeled", label="run-all-spark-profiles", labels=["run-all-spark-profiles"]),
        {"build_linux_all_profiles"},
    ),
    # The exceptions keep the PR tier upstream: a pull request from a branch of
    # this repository (a committer's, or dependabot's), and one that targets a
    # release branch, which has no queue or nightly to catch what a fork run
    # misses.
    (fork_pr(head=UPSTREAM), PR_TIER),
    (fork_pr(base="branch-1.1"), QUEUE_TIER | NIGHTLY_TIER),
    # A push to a fork's branch is the contributor's pull request tier and
    # nothing more: not the site deploy (`docs` publishes to asf-site), and not
    # the queue's or the nightly's suites. That holds for the fork's default
    # branch too, except that a sync of it, which adds no file to upstream, runs
    # the Linux build's cache refresh (see COMPUTE_CASES below).
    ({"name": "push", "repository": FORK}, PR_TIER),
    # A pull request opened inside a fork leaves the PR tier to the branch push
    # that already ran it, so the same commit is not tested twice, but a label
    # still runs its suite there.
    (fork_pr(repository=FORK, head=FORK), set()),
    (fork_pr(repository=FORK, head=FORK, labels=["run-iceberg-tests"]), ICEBERG_OPT_IN),
    # Upstream, push stays the cache refresh and the site deploy.
    ({"name": "push", "repository": UPSTREAM}, {"docs", "build_linux", "build_macos"}),
]

# compute() cases: (event, changed files, the outputs that must be true). These
# cover what POLICY_CASES cannot, a push whose file list is empty.
FORK_MAIN_PUSH = {"name": "push", "repository": FORK, "ref": "refs/heads/main"}
FORK_BRANCH_PUSH = {"name": "push", "repository": FORK, "ref": "refs/heads/feature"}
UPSTREAM_MAIN_PUSH = {"name": "push", "repository": UPSTREAM, "ref": "refs/heads/main"}
NATIVE_SOURCE = ["native/core/src/lib.rs"]
COMPUTE_CASES = [
    # A sync of a fork's main adds nothing to upstream, and runs the Linux build
    # in cache-refresh-only mode (`build_linux` without `build_linux_full`) so
    # the fork's branches can restore its Maven and cargo caches.
    (FORK_MAIN_PUSH, [], {"build_linux"}),
    # A fork's main that does add something runs the PR tier, as a branch does.
    (FORK_MAIN_PUSH, NATIVE_SOURCE, PR_TIER),
    (FORK_BRANCH_PUSH, NATIVE_SOURCE, PR_TIER),
    (FORK_BRANCH_PUSH, [], set()),
    (UPSTREAM_MAIN_PUSH, NATIVE_SOURCE, {"build_linux", "build_macos"}),
    (UPSTREAM_MAIN_PUSH, [], set()),
    # Only a push refreshes, and only to main itself.
    ({"name": "schedule", "repository": FORK, "ref": "refs/heads/main"}, [], set()),
    ({"name": "push", "repository": FORK, "ref": "refs/heads/fix/main"}, [], set()),
    # A push with a missing or empty ref never refreshes. event_from_env gives
    # an empty one when REF is unset.
    ({"name": "push", "repository": FORK}, [], set()),
    ({"name": "push", "repository": FORK, "ref": ""}, [], set()),
]


# `uses:` values that publish an artifact, and the one that consumes it.
UPLOAD_USES = re.compile(r"uses:\s*(\./\.github/actions/upload-artifact-retry|actions/upload-artifact@)")
DOWNLOAD_USES = re.compile(r"uses:\s*(\./\.github/actions/download-artifact-retry|actions/download-artifact@)")
# The artifact name is the first `name:` key of the step's `with:` block. A
# following step starts with `- `, which distinguishes it from a `with:` key.
WITH_NAME = re.compile(r"^\s+name:\s*(\S.*?)\s*$")
NEW_STEP = re.compile(r"^\s*-\s")

# A job id in a workflow file, and the two `uses:` shapes the checkout guard
# below cares about. `./.github/workflows/` is deliberately not matched: that
# is a reusable-workflow call, which resolves from the repository rather than
# from the runner's workspace and so needs no checkout.
JOB_KEY = re.compile(r"^  ([A-Za-z0-9_-]+):\s*$")
LOCAL_ACTION_USES = re.compile(r"uses:\s*(\./\.github/actions/\S+)")
CHECKOUT_USES = re.compile(r"uses:\s*actions/checkout@")

# pr_build_linux.yml runs in two modes; see its header. These are the jobs that
# must survive `cache-refresh-only`, because each one writes an actions/cache
# entry that main needs warm for the next pull request. Anything else in that
# file has to carry the guard.
CACHE_REFRESH_WORKFLOW = WORKFLOWS / "pr_build_linux.yml"
CACHE_REFRESH_JOBS = {
    "lint": "gates build-native, and costs 40 seconds",
    "build-native": "writes the cargo-ci cache (native/target, CI profile)",
    "verify-benchmark-results-tpch": "writes the TPC-H SF=1 dataset and java-maven caches",
    "verify-benchmark-results-tpcds": "writes the TPC-DS SF=1 dataset and java-maven caches",
}
# Job-level `if:` only: step-level guards inside the two verify jobs are
# indented further, and those are expected rather than a reason to exempt the
# whole job.
CACHE_REFRESH_GUARD = re.compile(r"^    if:.*!\s*inputs\.cache-refresh-only")
# pr_build_macos.yml has the same two modes. Its push run exists only to keep
# main's macOS cargo cache warm, so the test matrix carries the guard.
MACOS_CACHE_REFRESH_WORKFLOW = WORKFLOWS / "pr_build_macos.yml"
MACOS_CACHE_REFRESH_JOBS = {
    "lint": "gates build-native, and costs 40 seconds on Linux",
    "build-native": "writes the macOS cargo-ci-v2 cache (native/target, CI profile)",
}
CACHE_REFRESH_SCOPES = (
    (CACHE_REFRESH_WORKFLOW, CACHE_REFRESH_JOBS),
    (MACOS_CACHE_REFRESH_WORKFLOW, MACOS_CACHE_REFRESH_JOBS),
)
# The same file's third mode: with `profiles: nightly` only the jobs the
# linux-test matrix needs run. See check_nightly_scope.
NIGHTLY_JOBS = {
    "lint": "publishes the profile matrix that linux-test reads",
    "build-native": "builds the native library the matrix loads",
    "linux-test": "the matrix itself",
}
NIGHTLY_GUARD = re.compile(r"^    if:.*inputs\.profiles\s*!=\s*'nightly'")
# The `schedule` case in ci.yml's `Detect changes` script, and what has to be
# in it. See check_nightly_base_fallback.
CI_WORKFLOW = WORKFLOWS / "ci.yml"
SCHEDULE_BRANCH = re.compile(r'^(\s+)elif \[\[ "\$EVENT_NAME" == "schedule" \]\]; then\s*$')
# Any base derived from a clock rather than from the previous run.
DATE_BASED_BASE = re.compile(r"--(before|since|after|until)\b")


def guarded_jobs(path, guard):
    """Return (job ids in `path`, the subset whose job-level `if:` matches `guard`)."""
    jobs, guarded, job, in_jobs = [], set(), None, False
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith("jobs:"):
            in_jobs = True
            continue
        if not in_jobs or line.lstrip().startswith("#"):
            continue
        match = JOB_KEY.match(line)
        if match:
            job = match.group(1)
            jobs.append(job)
            continue
        if job and guard.match(line):
            guarded.add(job)
    return jobs, guarded
CACHE_REFRESH_INPUT = re.compile(r"^\s+cache-refresh-only:\s*\$\{\{")
# `profiles:` is passed as a folded scalar (`>-`) whose expression sits on the
# next line, so match the key alone.
PROFILES_INPUT = re.compile(r"^\s+profiles:\s*(>-|\$\{\{)")

# Cache paths big enough that writing one from a throwaway ref costs main its
# own entries. The repository's actions/cache budget is shared and evicted
# least-recently-used, and a Maven repository or a cargo tree runs to gigabytes
# apiece.
# Matched as substrings of the step's `path:`, so they have to survive the
# prefix being an expression: publish_snapshot.yml writes
# `${{ env.CARGO_HOME }}/registry`, which no `~/.cargo/...` literal would
# catch.
LARGE_CACHE_PATHS = (
    ".m2/repository",
    ".cargo/registry",
    ".cargo/git",
    "CARGO_HOME",
    "native/target",
)
# `actions/cache@vN` saves in an implicit post step that no `if:` can reach, so
# a large cache has to be split into `restore` plus a guarded `save`.
CACHE_RW_USES = re.compile(r"^\s*(?:-\s*)?uses:\s*actions/cache@v\d+\s*$")
CACHE_SAVE_USES = re.compile(r"^\s*(?:-\s*)?uses:\s*actions/cache/save@v\d+\s*$")
CACHE_MAIN_GUARD = re.compile(r"github\.ref\s*==\s*'refs/heads/main'")
# publish_snapshot.yml runs from main on a schedule, so its entries already
# land in the only scope that helps. (The TPC-H/TPC-DS dataset caches need no
# entry here: `./tpch` and `./tpcds-sf-1` are not dependency trees and are not
# in LARGE_CACHE_PATHS, so this check never looks at them.)
CACHE_SAVE_SCOPE_EXEMPT = {
    ("publish_snapshot.yml", "snapshot-cargo-"),
    ("publish_snapshot.yml", "snapshot-maven-"),
}


def load_filters():
    spec = importlib.util.spec_from_file_location("compute_changes", "dev/ci/compute-changes.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def load_ci_module(name, filename):
    """Import one of the hyphenated dev/ci scripts as a module."""
    spec = importlib.util.spec_from_file_location(name, f"dev/ci/{filename}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def check_local_ci_config():
    """dev/local-ci.sh reads ci.yml and dev/ci; make that drift fail here.

    The values live in dev/ci/local-ci-config.py, the single parser, which
    validates each one against a version shape. Importing it here is what turns
    a requoted `spark-full`, a reindented `with:` block or a renamed job into a
    preflight failure rather than a surprise the next time somebody needs the
    script. `bash -n` covers the shell, since actionlint runs with
    --shellcheck=off and looks only at workflow files.
    """
    if not LOCAL_CI.exists():
        return True
    failures = []

    syntax = subprocess.run(
        ["bash", "-n", str(LOCAL_CI)], capture_output=True, text=True, check=False
    )
    if syntax.returncode != 0:
        failures.append(f"{LOCAL_CI} is not valid bash: {syntax.stderr.strip()}")

    try:
        config = load_ci_module("local_ci_config", "local-ci-config.py").config()
        # Each default must name a job ci.yml actually defines, or the script
        # defaults to a version it then cannot look up.
        for suite in ("spark", "iceberg"):
            if not config[suite]:
                failures.append(f"local-ci-config.py found no {suite}_* jobs in ci.yml")
            elif config[f"{suite}_default"] not in config[suite]:
                failures.append(
                    f"local-ci-config.py defaults {suite} to "
                    f"{config[f'{suite}_default']}, which ci.yml has no job for"
                )
        if config["dedicated_gate_version"] not in config["spark"]:
            failures.append(
                "the DEDICATED_JVM_SBT_TESTS gate names Spark "
                f"{config['dedicated_gate_version']}, which ci.yml has no job for"
            )
        if not config["rows"]:
            failures.append("local-ci-config.py found no Spark SQL matrix rows")
    except Exception as err:  # noqa: BLE001 - any parse failure is the finding
        failures.append(f"dev/ci/local-ci-config.py could not read the CI config: {err}")

    for failure in failures:
        print(f"local-ci: {failure}")
    return not failures


def check_spark_sql_modules():
    """`--modules core` and `--modules hive` must partition `--modules all`.

    ci.yml maps its two Spark 4.1 POLICY outputs onto these three values, so a
    row that lands in no group, or in both, would either never run or run
    twice in the queue, and nothing else would notice.
    """
    spec = importlib.util.spec_from_file_location("spark_sql_modules", "dev/ci/spark-sql-modules.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    failures = []
    names = lambda rows: [row["name"] for row in rows]
    everything = names(module.select("all"))
    core, hive = names(module.select("core")), names(module.select("hive"))
    if not core or not hive:
        failures.append("a module group is empty (see MODULES in dev/ci/spark-sql-modules.py)")
    if sorted(core + hive) != sorted(everything):
        failures.append(
            f"core {core} + hive {hive} does not partition all {everything} "
            f"(see MODULES in dev/ci/spark-sql-modules.py)"
        )
    if len(set(everything)) != len(everything):
        failures.append(f"duplicate module names in {everything}")
    for failure in failures:
        print(f"spark sql modules: {failure}")
    return not failures


def check_linux_test_profiles():
    """`--profiles pr` and `--profiles nightly` must partition `--profiles all`.

    ci.yml maps `build_linux_full` and `build_linux_all_profiles` onto these
    three values. A profile in neither tier would never run anywhere; one in
    both would run twice on a labelled pull request. The `pr` tier also has
    to be the default build profile and nothing else, which is the reason the
    split exists. And the caller has to pass the input at all: its default is
    `all`, so a dropped `with:` line quietly puts every profile back on the
    pull request tier.
    """
    spec = importlib.util.spec_from_file_location("linux_test_profiles", "dev/ci/linux-test-profiles.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    failures = []
    names = lambda rows: [row["name"] for row in rows]
    everything = names(module.select("all"))
    pr, nightly = names(module.select("pr")), names(module.select("nightly"))
    if pr != ["Spark 4.1, JDK 17"]:
        failures.append(f"the pr tier must be the default build profile alone, got {pr}")
    if not nightly:
        failures.append("the nightly tier is empty (see PROFILES in dev/ci/linux-test-profiles.py)")
    if sorted(pr + nightly) != sorted(everything):
        failures.append(
            f"pr {pr} + nightly {nightly} does not partition all {everything} "
            f"(see PROFILES in dev/ci/linux-test-profiles.py)"
        )
    if len(set(everything)) != len(everything):
        failures.append(f"duplicate profile names in {everything}")
    for row in module.select("all"):
        if sorted(row) != ["java_version", "maven_opts", "name"]:
            failures.append(f"profile {row['name']!r} must carry exactly name, java_version and maven_opts")
    ci = (WORKFLOWS / "ci.yml").read_text(encoding="utf-8").splitlines()
    if not any(PROFILES_INPUT.match(line) for line in ci):
        failures.append(
            "ci.yml never passes `profiles:` to pr_build_linux.yml. The input "
            "defaults to all, so without it every pull request runs every profile again"
        )
    for failure in failures:
        print(f"linux test profiles: {failure}")
    return not failures


def check_change_filters():
    module = load_filters()
    failures = []
    for files, expected_true in ROUTING_CASES:
        for name, patterns in module.FILTERS.items():
            actual = module.matches(patterns, files)
            expected = name in expected_true
            if actual != expected:
                failures.append(
                    f"{files}: expected {name}={str(expected).lower()}, "
                    f"got {str(actual).lower()} (see FILTERS in dev/ci/compute-changes.py)"
                )
    for failure in failures:
        print(f"change filter: {failure}")
    return not failures


def check_event_policy():
    module = load_filters()
    failures = []
    if module.UPSTREAM != UPSTREAM:
        failures.append(
            f"UPSTREAM is {module.UPSTREAM!r} in compute-changes.py but {UPSTREAM!r} here; "
            f"the fork cases below would test the wrong repository"
        )
    for event, expected in POLICY_CASES:
        actual = {job for job in module.POLICY if module.event_allows(job, event)}
        if actual != expected:
            label = event.get("name")
            if event.get("action"):
                label += f"/{event['action']}"
            if event.get("label"):
                label += f" +{event['label']}"
            if event.get("base"):
                label += f" base={event['base']}"
            if event.get("repository"):
                label += f" in {event['repository']}"
            if event.get("head_repository"):
                label += f" from {event['head_repository']}"
            failures.append(
                f"{label} labels={event.get('labels', [])}: "
                f"unexpectedly allowed {sorted(actual - expected) or 'nothing'}, "
                f"unexpectedly blocked {sorted(expected - actual) or 'nothing'} "
                f"(see POLICY in dev/ci/compute-changes.py)"
            )
    missing = sorted(set(module.FILTERS) - set(module.POLICY))
    if missing:
        failures.append(
            f"jobs in FILTERS with no POLICY entry: {', '.join(missing)}; "
            f"they would never run on any event"
        )
    # "pr" next to a "label:" tier reads as "runs on every PR, and also when
    # labelled", but the label check wins and the "pr" is dead. Reject the
    # combination so it cannot be written by accident.
    for job, tiers in module.POLICY.items():
        if "pr" in tiers and module.gating_labels(job):
            failures.append(
                f"{job}: POLICY lists both 'pr' and a 'label:' tier. Those are "
                f"mutually exclusive; drop 'pr' if the job is opt-in, or drop "
                f"the label if it should run on every pull request"
            )
        # The nightly exists so the queue does not pay for these suites; a job
        # in both tiers would run twice a day for one verdict.
        if "queue" in tiers and "nightly" in tiers:
            failures.append(
                f"{job}: POLICY lists both 'queue' and 'nightly'. The queue "
                f"already tested the tree the nightly runs against, so pick one"
            )
    for failure in failures:
        print(f"event policy: {failure}")
    return not failures


def check_compute():
    module = load_filters()
    failures = []
    for event, files, expected in COMPUTE_CASES:
        actual = {job for job, flag in module.compute(files, event).items() if flag}
        if actual != expected:
            failures.append(
                f"{event['name']} to {event.get('ref')} in {event['repository']} with files {files}: "
                f"unexpectedly selected {sorted(actual - expected) or 'nothing'}, "
                f"unexpectedly skipped {sorted(expected - actual) or 'nothing'} "
                f"(see compute in dev/ci/compute-changes.py)"
            )
    for failure in failures:
        print(f"compute: {failure}")
    return not failures


# The environment variables `event_from_env` in compute-changes.py reads, and
# the `github` context expression ci.yml's `Compute outputs` step must set each
# one from. A typo in an expression is as silent as a missing variable: both
# arrive as an empty string.
EVENT_ENV_SOURCES = {
    "EVENT_NAME": "github.event_name",
    "EVENT_ACTION": "github.event.action",
    "LABEL_NAME": "github.event.label.name",
    "PR_LABELS": "toJSON(github.event.pull_request.labels.*.name)",
    "PR_BASE_REF": "github.event.pull_request.base.ref",
    "PR_HEAD_REPO": "github.event.pull_request.head.repo.full_name",
    "REPOSITORY": "github.repository",
    "REF": "github.ref",
}
ENV_READ = re.compile(r'os\.environ\.get\("([A-Z_]+)"')
ENV_SET = re.compile(r"^\s+([A-Z_]+):\s+\$\{\{\s*(.+?)\s*\}\}\s*$")


def compute_step_env():
    """{variable: expression} from the `env:` of ci.yml's `Compute outputs` step."""
    env, in_step, in_env = {}, False, False
    for line in CI_WORKFLOW.read_text(encoding="utf-8").splitlines():
        if re.match(r"^\s+- name: Compute outputs\s*$", line):
            in_step = True
        elif in_step and not in_env:
            if re.match(r"^\s+- ", line):
                break  # the next step; this one has no `env:`
            in_env = bool(re.match(r"^\s+env:\s*$", line))
        elif in_env:
            match = ENV_SET.match(line)
            if not match:
                break
            env[match.group(1)] = match.group(2)
    return env


def check_event_env():
    """Every variable POLICY reads is set by `Detect changes`, from the right context.

    Without PR_BASE_REF, for instance, every pull request against a release
    branch would quietly fall back to the PR tier and every check would pass.
    """
    failures = []
    source = Path("dev/ci/compute-changes.py").read_text(encoding="utf-8")
    body = source.split("\ndef event_from_env", 1)[1].split("\ndef ", 1)[0]
    read = set(ENV_READ.findall(body))
    env = compute_step_env()
    for name in sorted(read - set(EVENT_ENV_SOURCES)):
        failures.append(
            f"event_from_env reads {name}, which EVENT_ENV_SOURCES does not "
            f"list; add the `github` context expression it comes from"
        )
    for name in sorted(set(EVENT_ENV_SOURCES) - read):
        failures.append(f"EVENT_ENV_SOURCES lists {name}, which event_from_env no longer reads")
    for name in sorted(read & set(EVENT_ENV_SOURCES)):
        expected = EVENT_ENV_SOURCES[name]
        if name not in env:
            failures.append(
                f"{CI_WORKFLOW}: the `Compute outputs` step does not set {name}, "
                f"so compute-changes.py reads it as empty"
            )
        elif env[name] != expected:
            failures.append(
                f"{CI_WORKFLOW}: the `Compute outputs` step sets {name} from "
                f"`{env[name]}`, not `{expected}`"
            )
    for failure in failures:
        print(f"event env: {failure}")
    return not failures


# The site deploy's job-level `if:` in ci.yml. It has to be on the job rather
# than in POLICY, because a dispatch routes every job (see POLICY_CASES).
DOCS_JOB = "docs"
DOCS_MAIN_GUARD = re.compile(r"^    if:.*github\.ref\s*==\s*'refs/heads/main'")


def check_docs_deploy_guard():
    """The site deploy runs from main only, whatever the event.

    docs.yaml rsyncs the built site over asf-site with --delete and falls back
    to `git push --force`, and the release process dispatches ci.yml on the
    release branch before every release candidate.
    """
    _, guarded = guarded_jobs(CI_WORKFLOW, DOCS_MAIN_GUARD)
    if DOCS_JOB in guarded:
        return True
    print(
        f"docs deploy: the `{DOCS_JOB}` job in {CI_WORKFLOW} must require "
        f"github.ref == 'refs/heads/main' in its `if:`, or a dispatch on a "
        f"release branch publishes that branch's docs over the site"
    )
    return False


def artifact_names(path):
    """Return ([upload names], [download names]) for one workflow file."""
    uploads, downloads = [], []
    lines = path.read_text(encoding="utf-8").splitlines()
    for index, line in enumerate(lines):
        if UPLOAD_USES.search(line):
            bucket = uploads
        elif DOWNLOAD_USES.search(line):
            bucket = downloads
        else:
            continue
        for following in lines[index + 1:]:
            if NEW_STEP.match(following):
                break  # step ended without a `name:`; download-all, or the default
            match = WITH_NAME.match(following)
            if match:
                bucket.append(match.group(1))
                break
    return uploads, downloads


def check_artifact_names():
    ci = (WORKFLOWS / "ci.yml").read_text(encoding="utf-8")
    call_counts = {}
    for called in re.findall(r"uses:\s*\./\.github/workflows/(\S+)", ci):
        call_counts[called] = call_counts.get(called, 0) + 1

    failures = []
    for path in sorted(WORKFLOWS.glob("*.y*ml")):
        uploads, downloads = artifact_names(path)
        if call_counts.get(path.name, 0) > 1:
            for name in uploads:
                if "inputs." not in name:
                    failures.append(
                        f"{path}: artifact '{name}' is uploaded by a workflow ci.yml calls "
                        f"{call_counts[path.name]} times; qualify the name with an input "
                        f"(e.g. ${{{{ inputs.spark-full }}}}) so the parallel producers stay distinct"
                    )
        for name in downloads:
            if name not in uploads:
                failures.append(
                    f"{path}: artifact '{name}' is downloaded but never uploaded in the same "
                    f"workflow; a producer rename probably missed its consumer"
                )
    for failure in failures:
        print(f"artifact name: {failure}")
    return not failures


def check_local_actions_have_checkout():
    """Every `uses: ./.github/actions/...` needs a checkout earlier in its job.

    A local action is loaded from the runner's workspace, not from the
    repository, so a job that has not checked out simply cannot find it. The
    failure is at step level and only on the jobs that skipped the checkout,
    which is easy to miss when those jobs are conditional.
    """
    failures = []
    for path in sorted(WORKFLOWS.glob("*.y*ml")):
        job = None
        checked_out = False
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.lstrip().startswith("#"):
                continue
            match = JOB_KEY.match(line)
            if match:
                job = match.group(1)
                checked_out = False
                continue
            if CHECKOUT_USES.search(line):
                checked_out = True
                continue
            match = LOCAL_ACTION_USES.search(line)
            if match and not checked_out:
                failures.append(
                    f"{path}: job `{job}` uses the local action {match.group(1)} "
                    f"with no preceding actions/checkout. Add the checkout, or "
                    f"call the underlying published action directly"
                )
    for failure in failures:
        print(f"local action: {failure}")
    return not failures


def ci_jobs_and_aggregator():
    """Return (all job ids in ci.yml, aggregator `needs:` ids, aggregator display name).

    Parsed line by line rather than with PyYAML, which is not installed on the
    preflight runner.
    """
    lines = (WORKFLOWS / "ci.yml").read_text(encoding="utf-8").splitlines()
    # GitHub job ids may contain letters, digits, `-` and `_`. Matching only
    # snake_case would let a `spark-4-2:` job escape the coverage check with no
    # error at all, which is the silent failure this checker exists to catch.
    job_key = re.compile(r"^  ([A-Za-z0-9_-]+):\s*$")
    needs_item = re.compile(r"^      - ([A-Za-z0-9_-]+)\s*$")
    name_key = re.compile(r"^    name:\s*(\S.*?)\s*$")

    jobs, needs, display_name = [], [], None
    in_jobs = False
    current = None
    in_needs_list = False
    for line in lines:
        if line.startswith("jobs:"):
            in_jobs = True
            continue
        if not in_jobs:
            continue
        match = job_key.match(line)
        if match:
            current = match.group(1)
            jobs.append(current)
            in_needs_list = False
            continue
        if current != AGGREGATOR_JOB:
            continue
        if line.strip() == "needs:":
            in_needs_list = True
            continue
        match = name_key.match(line)
        if match:
            display_name = match.group(1)
        match = needs_item.match(line)
        if in_needs_list and match:
            needs.append(match.group(1))
        elif in_needs_list and line.strip() and not line.startswith("      "):
            in_needs_list = False
    return jobs, needs, display_name


def asf_required_contexts():
    """Return the required_status_checks contexts .asf.yaml declares for main.

    Scoped to the `main:` entry under `protected_branches:`. Release branches
    (`branch-0.x`) have their own entries, and a context one of those requires
    says nothing about what `main` requires.
    """
    lines = ASF_YAML.read_text(encoding="utf-8").splitlines()
    branch_key = re.compile(r"^    ([^\s:#][^:]*):\s*$")
    context_item = re.compile(r'^\s+- "?(.+?)"?\s*$')
    contexts = []
    in_protected = False
    in_main = False
    collecting = False
    for line in lines:
        stripped = line.strip()
        if stripped.startswith("#"):
            continue
        if stripped == "protected_branches:":
            in_protected = True
            continue
        if not in_protected:
            continue
        # A new top-level or `github:`-level key ends the protected_branches map.
        if stripped and not line.startswith("    "):
            break
        match = branch_key.match(line)
        if match:
            in_main = match.group(1) == "main"
            collecting = False
            continue
        if not in_main:
            continue
        if stripped == "contexts:":
            collecting = True
            continue
        if not collecting:
            continue
        match = context_item.match(line)
        if match:
            contexts.append(match.group(1))
        else:
            collecting = False
    return contexts


def aggregator_check_names(raw_name):
    """Split the aggregator's `name:` into (required name, label-run name).

    Returns (None, None) when the value is not the expected expression, which
    includes a plain literal: a literal name is published on `labeled` runs too,
    and that is the failure mode the expression exists to prevent.
    """
    match = AGGREGATOR_NAME_EXPR.match(raw_name)
    if not match:
        return None, None
    return match.group(2), match.group(1)


def check_required_checks():
    jobs, needs, display_name = ci_jobs_and_aggregator()
    failures = []

    if AGGREGATOR_JOB not in jobs:
        failures.append(
            f"ci.yml has no `{AGGREGATOR_JOB}` job; it is the only context "
            f"`.asf.yaml` requires for main"
        )
    else:
        missing = [j for j in jobs if j not in AGGREGATOR_EXEMPT and j not in needs]
        if missing:
            failures.append(
                f"ci.yml jobs missing from `{AGGREGATOR_JOB}.needs`: "
                f"{', '.join(missing)}. A job outside the aggregator can fail "
                f"without blocking the merge queue; add it, or add it to "
                f"AGGREGATOR_EXEMPT here with a reason"
            )
        stale = [n for n in needs if n not in jobs]
        if stale:
            failures.append(
                f"`{AGGREGATOR_JOB}.needs` names jobs that no longer exist in "
                f"ci.yml: {', '.join(stale)}"
            )
        if display_name is None:
            failures.append(f"the `{AGGREGATOR_JOB}` job in ci.yml has no `name:`")
        else:
            required_name, label_run_name = aggregator_check_names(display_name)
            if required_name is None:
                failures.append(
                    f"`{AGGREGATOR_JOB}.name` is {display_name!r}; it must be the "
                    f"expression `${{{{ github.event.action == 'labeled' && "
                    f"'<label-run name>' || '<required name>' }}}}`. A label run "
                    f"skips the PR tier by design, and GitHub keeps only the most "
                    f"recent check run per name, so publishing the required name "
                    f"from a label run would overwrite the commit run's verdict"
                )
            elif label_run_name == required_name:
                failures.append(
                    f"`{AGGREGATOR_JOB}.name` publishes '{required_name}' on "
                    f"label runs too; the `labeled` branch of the expression must "
                    f"be a different name"
                )
            else:
                # An empty list means main does not require any status check
                # yet, which is a valid state: there is nothing to keep in sync.
                # Once a context is declared, it has to be the one this job
                # reports on commit runs, and never the label-run name.
                contexts = asf_required_contexts()
                if contexts and required_name not in contexts:
                    failures.append(
                        f"`{AGGREGATOR_JOB}` publishes the check name "
                        f"'{required_name}', but .asf.yaml requires {contexts} "
                        f"for main. A required context that never reports blocks every "
                        f"merge, including the one that would fix .asf.yaml"
                    )
                if label_run_name in contexts:
                    failures.append(
                        f".asf.yaml requires '{label_run_name}', which is the name "
                        f"`{AGGREGATOR_JOB}` publishes only on label runs. Those runs "
                        f"skip the PR tier, so requiring it would let a label mark an "
                        f"untested commit green"
                    )

    for failure in failures:
        print(f"required checks: {failure}")
    return not failures


def workflow_triggers(path):
    """Return {event: its `types:` list, or None} from a workflow's top-level `on:`."""
    lines = path.read_text(encoding="utf-8").splitlines()
    event_key = re.compile(r"^  ([a-z_]+):\s*(?:#.*)?$")
    types_key = re.compile(r"^    types:\s*\[(.*)\]\s*$")
    triggers = {}
    in_on = False
    current = None
    for line in lines:
        if line.startswith("on:"):
            rest = line[3:].strip()
            if rest and not rest.startswith("#"):
                if rest.startswith("[") and rest.endswith("]"):
                    for item in rest[1:-1].split(","):
                        name = _unquote_yaml_scalar(item)
                        if name:
                            triggers[name] = None
                else:
                    triggers[_unquote_yaml_scalar(rest)] = None
                break
            in_on = True
            continue
        if not in_on:
            continue
        if line and not line.startswith((" ", "#")):
            break
        match = event_key.match(line)
        if match:
            current = match.group(1)
            triggers[current] = None
            continue
        match = types_key.match(line)
        if match and current:
            triggers[current] = [t.strip() for t in match.group(1).split(",")]
    return triggers


def ci_triggers():
    """Return {event: its `types:` list, or None} from ci.yml's top-level `on:`."""
    return workflow_triggers(CI_WORKFLOW)


# A job that calls ci.yml as a reusable workflow.
CALLS_CI = re.compile(r"^\s+uses:\s*\./\.github/workflows/ci\.yml\s*$", re.M)


def permission_ceiling_failures(caller):
    """Failures for each ci.yml permission that `caller` does not grant.

    A workflow that calls ci.yml passes it a `permissions:` ceiling, and GitHub
    refuses to start the run if any job in ci.yml asks for more, even a job the
    event would skip.
    """
    granted = permission_blocks(caller.read_text(encoding="utf-8").splitlines())
    ceiling = {}
    for block in granted:
        for scope, level in block.items():
            ceiling[scope] = max(ceiling.get(scope, 0), PERMISSION_RANK[level])
    failures = []
    ci = (WORKFLOWS / "ci.yml").read_text(encoding="utf-8").splitlines()
    for block in permission_blocks(ci):
        for scope, level in block.items():
            if PERMISSION_RANK[level] > ceiling.get(scope, 0):
                failures.append(
                    f"ci.yml requests `{scope}: {level}`, but {caller.name} grants "
                    f"the call at most `{scope}: "
                    f"{PERMISSION_NAME[ceiling.get(scope, 0)]}`, so every run it "
                    f"starts fails at startup. Raise the grant in {caller.name}"
                )
    return failures


def check_label_runs_separate():
    """`labeled` runs come from ci_label.yml, never from ci.yml's own trigger.

    When one workflow runs twice at the same commit, GitHub evaluates the pull
    request's required checks against only one of the two runs. A pull request
    opened with a label already applied fires `opened` and `labeled` together;
    if ci.yml took both, the label run could be the one GitHub picked, and it
    publishes `Required Checks (label run)`, so `Required Checks` showed as
    "Expected" forever and the merge queue never took the pull request (issue
    #6159). A separate calling workflow gets its own check suite.
    """
    failures = []
    triggers = ci_triggers()
    pull_request_types = triggers.get("pull_request") or []
    if "labeled" in pull_request_types:
        failures.append(
            "ci.yml triggers on `pull_request: labeled`. Two ci.yml runs at one "
            "commit let the label run hide `Required Checks` from the merge box; "
            "leave `labeled` to ci_label.yml"
        )
    if "workflow_call" not in triggers:
        failures.append(
            "ci.yml has no `workflow_call` trigger, so ci_label.yml cannot call it "
            "and applying a `run-*` label no longer runs anything"
        )

    label_workflow = WORKFLOWS / "ci_label.yml"
    if not label_workflow.exists():
        failures.append(f"{label_workflow} is missing; nothing runs on `labeled`")
    else:
        body = label_workflow.read_text(encoding="utf-8")
        if not CALLS_CI.search(body):
            failures.append(f"{label_workflow} does not call ./.github/workflows/ci.yml")
        if not re.search(r"^\s+types:\s*\[\s*labeled\s*\]\s*$", body, re.M):
            failures.append(
                f"{label_workflow} must trigger on `pull_request: types: [labeled]` "
                f"and nothing else; any other type would run ci.yml twice per push"
            )

    # ci_label.yml calls ci.yml with an explicit `permissions:` ceiling, and
    # GitHub refuses to start the run at all if any job in ci.yml asks for more,
    # even a job the `labeled` event would skip. That is how the `docs` job's
    # `contents: write` stopped every label run on 2026-09-29.
    if label_workflow.exists():
        failures.extend(permission_ceiling_failures(label_workflow))

    for failure in failures:
        print(f"label runs: {failure}")
    return not failures


PERMISSION_RANK = {"none": 0, "read": 1, "write": 2}
PERMISSION_NAME = {rank: name for name, rank in PERMISSION_RANK.items()}
PERMISSIONS_KEY = re.compile(r"^(\s*)permissions:\s*(\{\s*\})?\s*$")
PERMISSION_ENTRY = re.compile(r"^(\s*)([a-z-]+):\s*(read|write|none)\s*$")


def permission_blocks(lines):
    """Every `permissions:` mapping in a workflow, as a list of {scope: level}."""
    blocks = []
    for index, line in enumerate(lines):
        match = PERMISSIONS_KEY.match(line)
        if not match:
            continue
        indent, block = len(match.group(1)), {}
        for entry in lines[index + 1:]:
            if not entry.strip() or entry.lstrip().startswith("#"):
                continue
            found = PERMISSION_ENTRY.match(entry)
            if not found or len(found.group(1)) <= indent:
                break
            block[found.group(2)] = found.group(3)
        blocks.append(block)
    return blocks


def caller_passes_cache_refresh(ci_lines, workflow_name):
    """Does the ci.yml job that `uses:` this workflow set `cache-refresh-only:`?"""
    job_start = None
    for index, line in enumerate(ci_lines):
        if JOB_KEY.match(line):
            job_start = index
        if job_start is not None and f"uses: ./.github/workflows/{workflow_name}" in line:
            end = index + 1
            while end < len(ci_lines) and not JOB_KEY.match(ci_lines[end]):
                end += 1
            return any(CACHE_REFRESH_INPUT.match(entry) for entry in ci_lines[job_start:end])
    return False


def check_cache_refresh_scope():
    """Every job in pr_build_linux.yml is either a cache writer or guarded.

    On push to main the merge queue has already tested the exact tree that
    landed, so the only thing left for that run to do is leave main's
    actions/cache entries warm -- a pull request can restore caches saved on
    its own branch or on main and nowhere else, and the queue's throwaway
    branch takes its own with it. ci.yml therefore calls the workflow with
    `cache-refresh-only` on push, and every job that is not a cache writer
    has to opt out with `if: ${{ !inputs.cache-refresh-only }}`.

    A job added without the guard runs on every push again. Nothing fails when
    that happens; the runner bill just quietly goes back up by up to ~500
    minutes a push, which is what this check exists to notice.
    """
    failures = []
    ci = (WORKFLOWS / "ci.yml").read_text(encoding="utf-8").splitlines()
    for workflow, writers in CACHE_REFRESH_SCOPES:
        jobs, guarded = guarded_jobs(workflow, CACHE_REFRESH_GUARD)

        for stale in sorted(set(writers) - set(jobs)):
            failures.append(
                f"the cache writers listed for {workflow} name `{stale}`, which "
                f"no longer exists there; drop it, or restore the job"
            )
        for name in jobs:
            if name in writers and name in guarded:
                failures.append(
                    f"{workflow}: job `{name}` is listed as a cache writer "
                    f"({writers[name]}) but carries the cache-refresh-only "
                    f"guard, so it is skipped on push and the cache it owns "
                    f"goes stale on main"
                )
            if name not in writers and name not in guarded:
                failures.append(
                    f"{workflow}: job `{name}` has no "
                    f"`if: ${{{{ !inputs.cache-refresh-only }}}}`, so it runs on "
                    f"every push to main where the merge queue has already "
                    f"tested the same tree. Add the guard, or list the job as a "
                    f"cache writer with the cache entry it writes"
                )

        # The guards above do nothing unless the caller actually sets the
        # input; its default is false, so a dropped `with:` block silently
        # restores the full pipeline on push.
        if not caller_passes_cache_refresh(ci, workflow.name):
            failures.append(
                f"ci.yml never passes `cache-refresh-only:` to {workflow.name}. "
                f"The input defaults to false, so without it every push to main "
                f"runs the full pipeline again"
            )

    for failure in failures:
        print(f"cache refresh scope: {failure}")
    return not failures


def check_nightly_scope():
    """With `profiles: nightly`, pr_build_linux.yml runs the test matrix alone.

    That input value means the default-profile pipeline already ran at this
    commit: in the queue and the push run for the nightly, in the PR tier for
    a `run-all-spark-profiles` label run. The lints, the Rust tests, the
    Spark build and the TPC-H/TPC-DS runs would repeat a verdict, so every
    job other than the three the matrix needs carries
    `if: ${{ inputs.profiles != 'nightly' }}`. Silent when broken, like the
    cache-refresh guard: the nightly just costs 100-odd runner-minutes more.
    """
    failures = []
    jobs, guarded = guarded_jobs(CACHE_REFRESH_WORKFLOW, NIGHTLY_GUARD)
    for stale in sorted(set(NIGHTLY_JOBS) - set(jobs)):
        failures.append(
            f"NIGHTLY_JOBS names `{stale}`, which no longer exists in "
            f"{CACHE_REFRESH_WORKFLOW}; drop it here, or restore the job"
        )
    for name in jobs:
        if name in NIGHTLY_JOBS and name in guarded:
            failures.append(
                f"{CACHE_REFRESH_WORKFLOW}: job `{name}` is listed in "
                f"NIGHTLY_JOBS ({NIGHTLY_JOBS[name]}) but carries the "
                f"`profiles != 'nightly'` guard, so the nightly test matrix "
                f"cannot run"
            )
        if name not in NIGHTLY_JOBS and name not in guarded:
            failures.append(
                f"{CACHE_REFRESH_WORKFLOW}: job `{name}` has no "
                f"`if: ${{{{ inputs.profiles != 'nightly' }}}}`, so it repeats "
                f"on every nightly a verdict the queue already produced. Add "
                f"the guard, or add the job to NIGHTLY_JOBS with the reason "
                f"the test matrix needs it"
            )
    for failure in failures:
        print(f"nightly scope: {failure}")
    return not failures


def schedule_branch():
    """The body of the `schedule` case in ci.yml's `Detect changes` script.

    Ends at the next branch keyword indented the same as the `elif` itself, so
    the `if`/`else` nested inside the case stays part of the body.
    """
    body, indent = [], None
    for line in CI_WORKFLOW.read_text(encoding="utf-8").splitlines():
        if indent is None:
            match = SCHEDULE_BRANCH.match(line)
            if match:
                indent = match.group(1)
            continue
        if re.match(rf"^{indent}(elif|else|fi)\b", line):
            break
        body.append(line)
    return body


def check_nightly_base_fallback():
    """The nightly must run everything when it has no base to diff against.

    `dev/ci/nightly-base.py` returns the commit the last successful scheduled
    run tested, and the nightly diffs `main` against it. When it returns
    nothing -- the first nightly, an Actions API error, or a base that has
    left `main` -- the only safe base is no base at all: list the whole tree
    and let POLICY narrow it to the nightly tier.

    Guessing a narrower base is silently destructive, which is why it is
    pinned here. Say the last green nightly was three nights ago, a source
    change landed two nights ago and no nightly has covered it, and only docs
    have landed since. A one-day window starts after that source change, so
    its suites are skipped, the run goes green, and `nightly-base.py` then
    hands that green head out as tomorrow's base. The coverage is gone, the
    run that dropped it was green, and nothing says so.
    """
    failures = []
    body = schedule_branch()
    if not body:
        failures.append(
            f"{CI_WORKFLOW}: no `schedule` case in the `Detect changes` script "
            f"(SCHEDULE_BRANCH no longer matches); the nightly is unrouted"
        )
    code = [line for line in body if not line.lstrip().startswith("#")]
    text = "\n".join(code)
    if "dev/ci/nightly-base.py" not in text:
        failures.append(
            f"{CI_WORKFLOW}: the `schedule` case does not call "
            f"dev/ci/nightly-base.py, so the nightly is not based on the last "
            f"successful scheduled run and commits can be covered twice or not "
            f"at all"
        )
    if "git ls-tree -r --name-only HEAD" not in text:
        failures.append(
            f"{CI_WORKFLOW}: the `schedule` case has no "
            f"`git ls-tree -r --name-only HEAD` fallback, so a nightly with no "
            f"base does not run the whole tier"
        )
    for line in code:
        if DATE_BASED_BASE.search(line):
            failures.append(
                f"{CI_WORKFLOW}: the `schedule` case derives a base from the "
                f"clock (`{line.strip()}`). A window that starts after a commit "
                f"no nightly has covered yet skips that commit's suites, goes "
                f"green, and becomes tomorrow's base. Fall back to the whole "
                f"tree instead"
            )
    for failure in failures:
        print(f"nightly base: {failure}")
    return not failures


def _cache_steps(lines):
    """Yield (line_no, uses_line, step_lines) for every actions/cache* step.

    A step runs from the `- ` that opens it to the next line indented no
    further, which is enough structure to read its `if:`, `key:` and `path:`
    without a YAML parser (no other check here takes that dependency either).
    """
    for index, line in enumerate(lines):
        if not (CACHE_RW_USES.match(line) or CACHE_SAVE_USES.match(line)):
            continue
        start = index
        while start > 0 and not lines[start].lstrip().startswith("- "):
            start -= 1
        indent = len(lines[start]) - len(lines[start].lstrip())
        end = index + 1
        while end < len(lines):
            stripped = lines[end].strip()
            if stripped and not stripped.startswith("#"):
                if len(lines[end]) - len(lines[end].lstrip()) <= indent:
                    break
            end += 1
        yield start + 1, line, lines[start:end]


def check_cache_save_scope():
    """A multi-gigabyte cache is written only on push to main.

    Caches are scoped to the ref that wrote them: a pull request reads its own
    ref and main, and a `gh-readonly-queue/*` branch takes its entries to the
    grave when the queue deletes it. An entry written from a queue or
    pull-request ref can therefore never be restored by a later run, while
    still counting against the repository's shared budget and pushing main's
    entries out of it under least-recently-used eviction.

    That is not hypothetical. On 2026-09-15 the repository held 12.27 GiB
    across 14 entries, of which 9.22 GiB sat on one `gh-readonly-queue/*`
    branch and 3.01 GiB on `refs/pull/*/merge`. Nothing at all was on main, so
    every `cargo build --profile ci` in the merge queue missed its cache and
    paid a cold ~26 minute compile where a hit costs 2m21s -- eight times over
    in a single run, because each Spark and Iceberg caller builds its own copy.

    The cargo caches already carry `if: github.ref == 'refs/heads/main'` on
    their save. This holds every other large cache to the same rule, and
    rejects the bare `actions/cache@vN` form for them outright, since its save
    runs in an implicit post step that no `if:` can reach.
    """
    failures = []
    sources = sorted(WORKFLOWS.glob("*.yml")) + sorted(WORKFLOWS.glob("*.yaml"))
    sources += sorted(Path(".github/actions").glob("*/action.yaml"))
    sources += sorted(Path(".github/actions").glob("*/action.yml"))

    for source in sources:
        lines = source.read_text(encoding="utf-8").splitlines()
        for line_no, uses, step in _cache_steps(lines):
            body = "\n".join(step)
            if not any(path in body for path in LARGE_CACHE_PATHS):
                continue
            key = ""
            for entry in step:
                if entry.strip().startswith("key:"):
                    key = entry.split("key:", 1)[1].strip()
                    break
            if any(
                source.name == name and key.startswith(prefix)
                for name, prefix in CACHE_SAVE_SCOPE_EXEMPT
            ):
                continue
            where = f"{source}:{line_no}"
            if CACHE_RW_USES.match(uses):
                failures.append(
                    f"{where}: `{key}` caches a large path with "
                    f"`actions/cache@vN`, whose save runs in an implicit post "
                    f"step that no `if:` can reach. Split it into "
                    f"`actions/cache/restore` plus an `actions/cache/save` "
                    f"carrying `if: github.ref == 'refs/heads/main'`, or exempt "
                    f"the key in CACHE_SAVE_SCOPE_EXEMPT with the reason"
                )
            elif not CACHE_MAIN_GUARD.search(body):
                failures.append(
                    f"{where}: `{key}` saves a large path without "
                    f"`if: github.ref == 'refs/heads/main'`, so a pull request "
                    f"or merge-queue run writes an entry no later run can "
                    f"restore, evicting main's from the shared budget"
                )

    for failure in failures:
        print(f"cache save scope: {failure}")
    return not failures


# Fork runs. A push to a contributor's fork runs the PR tier there (ci_fork.yml),
# upstream skips that tier for a fork pull request (compute-changes.py), and
# fork_ci_status.yml mirrors the fork's run onto the pull request. The pieces
# are in three files and break silently apart: a caller that also fires upstream
# runs the PR tier twice, a caller that fires on main runs it twice in a fork, a
# caller that cannot start leaves a fork pull request with no PR tier anywhere,
# and a bridge that reads the wrong workflow name reports "no fork CI" on every
# pull request.
FORK_WORKFLOW = WORKFLOWS / "ci_fork.yml"
BRIDGE_WORKFLOW = WORKFLOWS / "fork_ci_status.yml"
FORK_TEST = Path("dev/ci/test-fork-ci-status.cjs")
FORK_PUSH_SCRIPT = Path("dev/ci/fork-push-changed-files.sh")
FORK_PUSH_TEST = Path("dev/ci/test-fork-push-changed-files.py")


def _unquote_yaml_scalar(value):
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
        return value[1:-1]
    return value


def workflow_name(path):
    match = re.search(r"^name:\s*(.+?)\s*$", path.read_text(encoding="utf-8"), re.M)
    return _unquote_yaml_scalar(match.group(1)) if match else None


def check_fork_runs():
    failures = []
    ci = (WORKFLOWS / "ci.yml").read_text(encoding="utf-8")

    # ci.yml itself must stay a push-to-main trigger: it is what runs on a
    # fork's main, and a wider one would run the PR tier twice on every push to
    # a fork's branch and publish skipped `Required Checks` upstream.
    if not re.search(r"^  push:\n    branches:\n      - main\n", ci, re.M):
        failures.append(
            "ci.yml must trigger on `push` to `branches: [main]` only; "
            "fork branches go through ci_fork.yml"
        )
    # Preflight is where a fork run that is not a pull request's tier is dropped,
    # and with it the whole run, since every other job needs Preflight through
    # `changes`. ci.yml triggers on push to main, so it fires in a fork for its
    # `main` as well as ci_fork.yml does; only a push that came through
    # ci_fork.yml, whose `github.workflow` is its own name, is tested, once.
    ci_name = workflow_name(WORKFLOWS / "ci.yml")
    fork_name = workflow_name(FORK_WORKFLOW)
    failures.extend(
        condition_failures(
            WORKFLOWS / "ci.yml",
            "preflight",
            [
                (actions_context("schedule", UPSTREAM, ci_name), True, "the upstream nightly"),
                (actions_context("schedule", FORK, ci_name), False, "a scheduled run in a fork"),
                (actions_context("push", UPSTREAM, ci_name), True, "a push to upstream main"),
                (actions_context("push", FORK, ci_name), False, "ci.yml's own push trigger in a fork"),
                (actions_context("push", FORK, fork_name), True, "a push through ci_fork.yml"),
                (actions_context("pull_request", UPSTREAM, ci_name), True, "a pull request"),
                (actions_context("pull_request", FORK, ci_name), True, "a pull request inside a fork"),
                (actions_context("merge_group", UPSTREAM, ci_name), True, "the merge queue"),
                (actions_context("workflow_dispatch", FORK, ci_name), True, "a dispatch in a fork"),
            ],
        )
    )
    # `needs.preflight.result` is how the aggregator follows Preflight.
    aggregator = job_condition(job_blocks(WORKFLOWS / "ci.yml").get(AGGREGATOR_JOB, ""))
    if not aggregator or "needs.preflight.result" not in aggregator:
        failures.append(
            f"ci.yml's {AGGREGATOR_JOB} must skip itself when Preflight does "
            f"(`needs.preflight.result != 'skipped'`), or a fork's skipped run still starts a runner"
        )
    for needed in (FORK_TEST.name, FORK_PUSH_SCRIPT.name, FORK_PUSH_TEST.name):
        if needed not in ci:
            failures.append(f"ci.yml does not use or run {needed}, so a fork push goes untested")

    if not FORK_WORKFLOW.exists():
        failures.append(f"{FORK_WORKFLOW} is missing; a fork pull request would run no PR tier anywhere")
    else:
        body = FORK_WORKFLOW.read_text(encoding="utf-8")
        if not CALLS_CI.search(body):
            failures.append(f"{FORK_WORKFLOW} does not call ./.github/workflows/ci.yml")
        # The trigger comes first: a branch it ignores never reaches a job's `if:`,
        # so a condition table alone cannot see an exclusion that is too wide.
        ignored = re.search(r"^    branches-ignore:\n((?:      .*\n)+)", body, re.M)
        patterns = re.findall(r"^\s+- (\S+)\s*$", ignored.group(1), re.M) if ignored else []
        patterns = [p.strip("'\"") for p in patterns]
        compute = load_filters()
        for branch, admitted in (
            ("feature", True), ("main", True), ("Main", True), ("release/1.1", True), ("asf-site", False),
        ):
            actual = not any(re.match(compute.glob_to_regex(p), branch) for p in patterns)
            if actual != admitted:
                failures.append(
                    f"{FORK_WORKFLOW}'s `push: branches-ignore` {patterns} "
                    f"{'admits' if actual else 'ignores'} a push to `{branch}`, and it should "
                    f"{'ignore' if actual else 'admit'} it; a fork's `main` is an ordinary branch"
                )
        cases = [
            (actions_context("push", UPSTREAM, fork_name, "feature"), False, "an upstream branch push"),
            (actions_context("push", UPSTREAM, fork_name, "main"), False, "an upstream push to main"),
            (actions_context("push", FORK, fork_name, "feature"), True, "a fork branch"),
            (actions_context("push", FORK, fork_name, "main"), True, "a push to a fork's main"),
        ]
        for job in ("supersede", "ci"):
            failures.extend(condition_failures(FORK_WORKFLOW, job, cases))
        if re.search(r"^concurrency:", body, re.M):
            failures.append(
                f"{FORK_WORKFLOW} declares `concurrency`; ci.yml has its own group, and a "
                f"second group on the caller deadlocks the pair"
            )
        if re.search(r"^  (pull_request|pull_request_target|workflow_dispatch|schedule):", body, re.M):
            failures.append(f"{FORK_WORKFLOW} must trigger on `push` and nothing else")
        failures.extend(permission_ceiling_failures(FORK_WORKFLOW))

    if not BRIDGE_WORKFLOW.exists():
        failures.append(f"{BRIDGE_WORKFLOW} is missing; fork pull requests would show no fork result")
    else:
        body = BRIDGE_WORKFLOW.read_text(encoding="utf-8")
        listed = re.search(r"^    workflows:\s*\[(.*?)\]\s*$", body, re.M)
        ci_name = workflow_name(WORKFLOWS / "ci.yml")
        if not listed or [w.strip() for w in listed.group(1).split(",")] != [ci_name]:
            failures.append(
                f"{BRIDGE_WORKFLOW} must trigger on `workflow_run` of exactly ci.yml's name, "
                f"{ci_name!r}; a rename there silences the bridge"
            )
        if "github.repository == 'apache/datafusion-comet'" not in body:
            failures.append(f"{BRIDGE_WORKFLOW} has no repository guard, so it would run in every fork")
        if f"const WORKFLOW = '{FORK_WORKFLOW.name}';" not in body:
            failures.append(
                f"{BRIDGE_WORKFLOW} must read runs of {FORK_WORKFLOW.name}; any other name "
                f"reports \"no fork CI\" on every pull request"
            )
        if re.search(r"uses:\s*actions/checkout@", body):
            failures.append(
                f"{BRIDGE_WORKFLOW} checks out code. It runs with `checks: write` on data from a "
                f"fork and must never check out or run anything from the pull request"
            )
        # It writes check runs from a trigger a fork can reach, so it starts with no
        # scopes and the one job asks for exactly what it uses. `checks: write`
        # creates the check; `pull-requests: read` lists the open pull requests.
        # Everything it reads from the fork is public.
        if not re.search(r"^permissions:\s*\{\}\s*$", body, re.M):
            failures.append(f"{BRIDGE_WORKFLOW} must set `permissions: {{}}` at the top level")
        scopes = permission_blocks(job_blocks(BRIDGE_WORKFLOW).get("bridge", "").splitlines())
        if scopes != [{"checks": "write", "pull-requests": "read"}]:
            failures.append(
                f"{BRIDGE_WORKFLOW}'s bridge job must ask for exactly `checks: write` and "
                f"`pull-requests: read`, not {scopes}"
            )

    for failure in failures:
        print(f"fork runs: {failure}")
    return not failures


# Job-level `if:` conditions, evaluated for concrete events. A text match on a
# condition cannot tell the clause that guards an event from one that merely
# mentions the same repository, so the checks below run the expression instead.
SCHEDULE_TRIGGER = re.compile(r"^  schedule:\s*$", re.M)
# A job-level `if:` at four spaces of indent, with its continuation lines when it
# is a folded block (`if: >-`).
JOB_CONDITION = re.compile(r"^    if:[^\n]*\n(?:      [^\n]*\n)*", re.M)
JOB_START = re.compile(r"^  ([A-Za-z0-9_-]+):\s*$", re.M)
CONTEXT_PROPERTY = re.compile(r"\b(?:github|inputs|needs)(?:\.[A-Za-z_][A-Za-z0-9_-]*)+")
EXPRESSION_NODES = (
    ast.Expression, ast.BoolOp, ast.And, ast.Or, ast.Compare, ast.Eq, ast.NotEq,
    ast.Constant, ast.Call, ast.Name, ast.Load,
)


def job_blocks(path):
    """{job: the text of its block} for the `jobs:` section of a workflow."""
    section = path.read_text(encoding="utf-8").split("\njobs:\n", 1)[1]
    parts = JOB_START.split(section)
    return dict(zip(parts[1::2], parts[2::2]))


def job_condition(block):
    """The text of a job's `if:` with the YAML scalar markers dropped, or None."""
    match = JOB_CONDITION.search(block)
    if not match:
        return None
    text = match.group(0).split("if:", 1)[1]
    return re.sub(r"^\s*[>|][-+]?\s*", "", text)


class _Comparisons(ast.NodeTransformer):
    """Rewrite `a == b` and `a != b` into calls that ignore case, as Actions does."""

    def visit_Compare(self, node):
        self.generic_visit(node)
        name = "_eq" if isinstance(node.ops[0], ast.Eq) else "_ne"
        call = ast.Call(func=ast.Name(id=name, ctx=ast.Load()),
                        args=[node.left, node.comparators[0]], keywords=[])
        return ast.copy_location(call, node)


def evaluate_expression(text, context):
    """Evaluate a GitHub Actions expression made of ==, !=, &&, ||, parentheses,
    literals and context properties. A property absent from `context` is the
    empty string, and strings compare without regard to case, as in Actions:
    `Main` equals `main`. Anything else, a function call say, is an error:
    better to say an expression cannot be checked than to pass it."""
    expression = " ".join(text.split())
    expression = re.sub(r"^\$\{\{\s*|\s*\}\}$", "", expression)
    expression = CONTEXT_PROPERTY.sub(lambda m: f"_v('{m.group(0)}')", expression)
    expression = expression.replace("&&", " and ").replace("||", " or ")
    tree = ast.parse(expression, mode="eval")
    for node in ast.walk(tree):
        if not isinstance(node, EXPRESSION_NODES):
            raise ValueError(f"unsupported syntax {type(node).__name__} in `{text.strip()}`")
        if isinstance(node, ast.Call) and not (
            isinstance(node.func, ast.Name) and node.func.id == "_v"
        ):
            raise ValueError(f"unsupported call in `{text.strip()}`")
        if isinstance(node, ast.Compare) and (
            len(node.ops) != 1 or not isinstance(node.ops[0], (ast.Eq, ast.NotEq))
        ):
            raise ValueError(f"unsupported comparison in `{text.strip()}`")
    tree = ast.fix_missing_locations(_Comparisons().visit(tree))
    values = {
        "_v": lambda name: context.get(name, ""),
        "_eq": lambda a, b: str(a).lower() == str(b).lower(),
        "_ne": lambda a, b: str(a).lower() != str(b).lower(),
    }
    return eval(compile(tree, "<expr>", "eval"), {"__builtins__": {}}, values)  # noqa: S307


def evaluate_condition(text, context):
    return bool(evaluate_expression(text, context))


def evaluate_template(template, context):
    """Expand `${{ ... }}` expressions inside a workflow string."""
    def render(match):
        value = evaluate_expression(match.group(1), context)
        if value is None:
            return ""
        if isinstance(value, bool):
            return "true" if value else "false"
        return str(value)

    return re.sub(r"\$\{\{(.*?)\}\}", render, template)


def actions_context(event_name, repository, workflow="", ref_name="feature"):
    return {
        "github.event_name": event_name,
        "github.repository": repository,
        "github.workflow": workflow,
        "github.ref_name": ref_name,
    }


def condition_failures(path, job, cases):
    """Failures for each (context, expected, description) a job's `if:` gets wrong.

    A job with no `if:` always runs.
    """
    block = job_blocks(path).get(job)
    if block is None:
        return [f"{path} has no job `{job}`"]
    condition = job_condition(block)
    failures = []
    for context, expected, description in cases:
        try:
            actual = True if condition is None else evaluate_condition(condition, context)
        except (ValueError, SyntaxError) as error:
            return [f"{path} job `{job}`: cannot check its `if:`: {error}"]
        if actual != expected:
            failures.append(
                f"{path} job `{job}` {'runs' if actual else 'is skipped'} for {description}, "
                f"and it should be {'run' if expected else 'skipped'}"
            )
    return failures


# Scheduled workflows. GitHub runs `schedule` in any fork that has scheduled
# workflows enabled, on the fork owner's minutes. With no earlier scheduled run
# of its own to diff against, a fork's nightly runs the whole nightly tier, and
# a fork's Miri run costs twenty minutes a day. So every job of a workflow with
# a `schedule` trigger that does not wait on another must be skipped there.
def check_scheduled_workflows_stay_upstream():
    failures = []
    for path in sorted(WORKFLOWS.glob("*.y*ml")):
        if not SCHEDULE_TRIGGER.search(path.read_text(encoding="utf-8")):
            continue
        fork_schedule = actions_context("schedule", FORK, workflow=workflow_name(path))
        for job, block in job_blocks(path).items():
            if re.search(r"^    needs:", block, re.M):
                continue
            failures.extend(
                condition_failures(path, job, [(fork_schedule, False, "a scheduled run in a fork")])
            )
    for failure in failures:
        print(f"scheduled workflows: {failure}")
    return not failures


CONCURRENCY_KEY = re.compile(r"^(\s*)concurrency:\s*(.*)$")
CONCURRENCY_FIELD = re.compile(r"^(\s*)(group|cancel-in-progress):\s*(.*)$")
LABEL_WORKFLOW = WORKFLOWS / "ci_label.yml"


def concurrency_blocks(path):
    """Every `concurrency:` block in a workflow, as [(scope, group, cancel)].

    `scope` is `"workflow"` for a top-level block and the job id for a job-level
    block. Supports both the mapping form and the scalar shorthand.
    """
    lines = path.read_text(encoding="utf-8").splitlines()
    blocks = []
    in_jobs = False
    current_job = None
    index = 0
    while index < len(lines):
        line = lines[index]
        if line.startswith("jobs:"):
            in_jobs = True
            current_job = None
            index += 1
            continue
        if in_jobs:
            if line and not line.startswith((" ", "#")):
                in_jobs = False
                current_job = None
            else:
                job_match = JOB_START.match(line)
                if job_match:
                    current_job = job_match.group(1)
                    index += 1
                    continue
        match = CONCURRENCY_KEY.match(line)
        if not match:
            index += 1
            continue
        indent = len(match.group(1))
        if indent == 0:
            scope = "workflow"
        elif in_jobs and indent == 4 and current_job:
            scope = current_job
        else:
            index += 1
            continue
        inline = match.group(2).strip()
        if inline and not inline.startswith("#"):
            blocks.append((scope, _unquote_yaml_scalar(inline), None))
            index += 1
            continue
        group = None
        cancel = None
        index += 1
        while index < len(lines):
            entry = lines[index]
            if not entry.strip() or entry.lstrip().startswith("#"):
                index += 1
                continue
            entry_indent = len(entry) - len(entry.lstrip(" "))
            if entry_indent <= indent:
                break
            field = CONCURRENCY_FIELD.match(entry)
            if field and len(field.group(1)) > indent:
                key, raw_value = field.group(2), field.group(3).strip()
                if raw_value in (">", ">-", ">+", "|", "|-", "|+"):
                    parts = []
                    field_indent = len(field.group(1))
                    index += 1
                    while index < len(lines):
                        cont = lines[index]
                        if not cont.strip():
                            index += 1
                            continue
                        if len(cont) - len(cont.lstrip(" ")) <= field_indent:
                            break
                        parts.append(cont.strip())
                        index += 1
                    value = " ".join(parts)
                else:
                    if key == "cancel-in-progress":
                        raw_value = re.sub(r"\s+#.*$", "", raw_value)
                    value = _unquote_yaml_scalar(raw_value)
                    index += 1
                if key == "group":
                    group = value
                else:
                    cancel = value
                continue
            index += 1
        blocks.append((scope, group, cancel))
    return blocks


def _cancel_in_progress(cancel, context):
    if cancel is None:
        return False
    lowered = cancel.lower()
    if lowered == "true":
        return True
    if lowered == "false":
        return False
    if cancel.startswith("${{") and cancel.endswith("}}"):
        return evaluate_condition(cancel, context)
    raise ValueError(f"unsupported cancel-in-progress value `{cancel}`")


def pr_context(
    number,
    *,
    workflow,
    head_ref="patch-1",
    head_repo=FORK,
    sha="a" * 40,
    action="synchronize",
    label="",
    repository=UPSTREAM,
    run_id=1,
):
    return {
        "github.repository": repository,
        "github.event_name": "pull_request",
        "github.workflow": workflow,
        "github.head_ref": head_ref,
        "github.ref": f"refs/pull/{number}/merge",
        "github.ref_name": f"{number}/merge",
        "github.sha": sha,
        "github.run_id": run_id,
        "github.event.action": action,
        "github.event.label.name": label,
        "github.event.pull_request.number": number,
        "github.event.pull_request.head.ref": head_ref,
        "github.event.pull_request.head.repo.full_name": head_repo,
    }


def check_concurrency_groups():
    """Concurrency groups must never collide across same-named fork branches."""
    failures = []
    for path in sorted(WORKFLOWS.glob("*.y*ml")):
        blocks = concurrency_blocks(path)
        if not blocks:
            continue
        triggers = workflow_triggers(path)
        wf_name = workflow_name(path) or path.name
        for scope, group, cancel in blocks:
            if not group:
                failures.append(f"{path} ({scope}) declares `concurrency` with no `group`")
                continue
            if re.search(r"\bgithub\.head_ref\b", group):
                failures.append(
                    f"{path} ({scope}) keys its concurrency group on `github.head_ref`, "
                    f"which is the bare branch name without the fork or pull request number; "
                    f"key on `github.event.pull_request.number` instead"
                )
            try:
                if "pull_request" in triggers or "pull_request_target" in triggers:
                    pr_types = triggers.get("pull_request") or triggers.get("pull_request_target") or []
                    pr_action = "synchronize" if not pr_types or "synchronize" in pr_types else pr_types[0]
                    pr_label = "run-iceberg-tests" if pr_action == "labeled" else ""
                    pr_a = pr_context(
                        7, workflow=wf_name, head_ref="patch-1",
                        head_repo="alice/datafusion-comet", action=pr_action, label=pr_label,
                    )
                    pr_b = pr_context(
                        8, workflow=wf_name, head_ref="patch-1",
                        head_repo="bob/datafusion-comet", action=pr_action, label=pr_label,
                    )
                    group_a = evaluate_template(group, pr_a)
                    group_b = evaluate_template(group, pr_b)
                    if group_a.lower() == group_b.lower():
                        failures.append(
                            f"{path} ({scope}) gives two pull requests from different forks with "
                            f"the same branch name the same concurrency group ({group_a!r})"
                        )
                    pr_lower = pr_context(
                        7, workflow=wf_name, head_ref="feature",
                        head_repo="alice/datafusion-comet", action=pr_action, label=pr_label,
                    )
                    pr_upper = pr_context(
                        8, workflow=wf_name, head_ref="Feature",
                        head_repo="alice/datafusion-comet", action=pr_action, label=pr_label,
                    )
                    group_lower = evaluate_template(group, pr_lower)
                    group_upper = evaluate_template(group, pr_upper)
                    if group_lower.lower() == group_upper.lower():
                        failures.append(
                            f"{path} ({scope}) gives two pull requests whose branch names differ "
                            f"only by case the same concurrency group ({group_lower!r})"
                        )
                    if _cancel_in_progress(cancel, pr_a):
                        pr_next = pr_context(
                            7, workflow=wf_name, head_ref="patch-1",
                            head_repo="alice/datafusion-comet", sha="b" * 40,
                            action=pr_action, label=pr_label, run_id=2,
                        )
                        group_next = evaluate_template(group, pr_next)
                        if group_a.lower() != group_next.lower():
                            failures.append(
                                f"{path} ({scope}) puts a new commit on the same pull request in a "
                                f"different concurrency group ({group_a!r} vs {group_next!r})"
                            )

                if "workflow_run" in triggers:
                    run_a = {
                        "github.repository": UPSTREAM,
                        "github.event_name": "workflow_run",
                        "github.workflow": wf_name,
                        "github.sha": "a" * 40,
                        "github.run_id": 1,
                        "github.event.workflow_run.head_repository.full_name": "alice/datafusion-comet",
                        "github.event.workflow_run.head_branch": "patch-1",
                    }
                    run_b = {
                        **run_a,
                        "github.run_id": 2,
                        "github.event.workflow_run.head_repository.full_name": "bob/datafusion-comet",
                    }
                    if _cancel_in_progress(cancel, run_a):
                        group_a = evaluate_template(group, run_a)
                        group_b = evaluate_template(group, run_b)
                        if group_a.lower() == group_b.lower():
                            failures.append(
                                f"{path} ({scope}) gives two workflow_run events from different "
                                f"forks with the same branch name the same concurrency group ({group_a!r})"
                            )

                for event_name in ("push", "merge_group", "schedule", "workflow_dispatch"):
                    if event_name not in triggers:
                        continue
                    ctx_a = {
                        **actions_context(event_name, UPSTREAM, wf_name, "main"),
                        "github.sha": "a" * 40,
                        "github.run_id": 1,
                    }
                    ctx_b = {
                        **ctx_a,
                        "github.sha": "b" * 40,
                        "github.run_id": 2,
                    }
                    if _cancel_in_progress(cancel, ctx_a):
                        group_a = evaluate_template(group, ctx_a)
                        group_b = evaluate_template(group, ctx_b)
                        if group_a.lower() == group_b.lower():
                            failures.append(
                                f"{path} ({scope}) collapses different commits on `{event_name}` "
                                f"into the same concurrency group ({group_a!r})"
                            )
            except (ValueError, SyntaxError) as error:
                failures.append(f"{path} ({scope}): cannot check concurrency group: {error}")

    # ci_label.yml calls ci.yml on `labeled`; ci.yml owns the concurrency group
    # and shares the caller's pull_request context.
    if LABEL_WORKFLOW.exists():
        if concurrency_blocks(LABEL_WORKFLOW):
            failures.append(
                f"{LABEL_WORKFLOW} declares `concurrency`; ci.yml has its own group, and a "
                f"second group on the caller deadlocks the pair"
            )
        ci_blocks = [group for scope, group, _ in concurrency_blocks(CI_WORKFLOW) if scope == "workflow" and group]
        if not ci_blocks:
            failures.append(f"{CI_WORKFLOW} has no top-level concurrency group")
        else:
            ci_group = ci_blocks[0]
            ci_wf = workflow_name(CI_WORKFLOW) or CI_WORKFLOW.name
            label_wf = workflow_name(LABEL_WORKFLOW) or LABEL_WORKFLOW.name
            try:
                labeled_a = pr_context(
                    7, workflow=label_wf, head_ref="patch-1",
                    head_repo="alice/datafusion-comet", action="labeled", label="run-iceberg-tests",
                )
                labeled_b = pr_context(
                    8, workflow=label_wf, head_ref="patch-1",
                    head_repo="bob/datafusion-comet", action="labeled", label="run-iceberg-tests",
                )
                labeled_other = pr_context(
                    7, workflow=label_wf, head_ref="patch-1",
                    head_repo="alice/datafusion-comet", action="labeled", label="run-delta-tests",
                )
                labeled_next = pr_context(
                    7, workflow=label_wf, head_ref="patch-1",
                    head_repo="alice/datafusion-comet", sha="b" * 40,
                    action="labeled", label="run-iceberg-tests", run_id=2,
                )
                commit_a = pr_context(
                    7, workflow=ci_wf, head_ref="patch-1",
                    head_repo="alice/datafusion-comet", action="synchronize",
                )
                g_a = evaluate_template(ci_group, labeled_a).lower()
                g_b = evaluate_template(ci_group, labeled_b).lower()
                g_other = evaluate_template(ci_group, labeled_other).lower()
                g_next = evaluate_template(ci_group, labeled_next).lower()
                g_commit = evaluate_template(ci_group, commit_a).lower()
                if g_a == g_b:
                    failures.append(
                        f"{CI_WORKFLOW} gives two labeled pull requests with the same branch name "
                        f"the same concurrency group ({g_a!r})"
                    )
                if g_a == g_commit:
                    failures.append(
                        f"{CI_WORKFLOW} puts a ci_label.yml run in the same concurrency group as "
                        f"the commit run ({g_a!r})"
                    )
                if g_a == g_other:
                    failures.append(
                        f"{CI_WORKFLOW} puts two different labels on the same pull request in the "
                        f"same concurrency group ({g_a!r})"
                    )
                if g_a != g_next:
                    failures.append(
                        f"{CI_WORKFLOW} does not keep a stable concurrency group for repeated "
                        f"label runs on the same pull request ({g_a!r} vs {g_next!r})"
                    )
            except (ValueError, SyntaxError) as error:
                failures.append(f"{CI_WORKFLOW}: cannot check label concurrency group: {error}")

    for failure in failures:
        print(f"concurrency: {failure}")
    return not failures


def check_docs_permission_boundary():
    """Keep dependency builds away from the site publishing token."""
    path = WORKFLOWS / "docs.yaml"
    jobs = job_blocks(path)
    build = jobs.get("build-docs", "")
    deploy = jobs.get("deploy-docs", "")
    caller = job_blocks(CI_WORKFLOW).get("docs", "")
    failures = []
    for label, block, permission in (
        ("caller", caller, "write"),
        ("build-docs", build, "read"),
        ("deploy-docs", deploy, "write"),
    ):
        if not re.search(rf"^    permissions:\n      contents: {permission}\n(?=    \S|\Z)", block, re.M):
            failures.append(f"{label} must grant only contents: {permission}")
    checkout_steps = re.findall(
        r"      - name: [^\n]+\n        uses: actions/checkout@[^\n]+(?:\n          [^\n]+|\n        with:)*",
        build,
    )
    checkout_count = len(re.findall(r"uses: actions/checkout@", build))
    if (not checkout_count or len(checkout_steps) != checkout_count
            or any("persist-credentials: false" not in step for step in checkout_steps)):
        failures.append("every build checkout must disable persisted credentials")
    build_steps = re.split(r"^      - ", build, flags=re.M)[1:]
    uploads = [step for step in build_steps
               if re.search(r"^        uses: \./\.github/actions/upload-artifact-retry$", step, re.M)]
    if (len(uploads) != 1 or
            re.findall(r"^          include-hidden-files: (.+)$", uploads[0], re.M) != ["true"]):
        failures.append("the site upload must include hidden files such as .buildinfo")
    if not re.search(r"^    needs: build-docs$", deploy, re.M):
        failures.append("deploy-docs must depend on the build")
    steps = re.split(r"^      - ", deploy, flags=re.M)[1:]
    uses = [re.findall(r"^(?:uses:|        uses:) (\S+)", step, re.M) for step in steps]
    runs = [re.findall(r"^(?:run:|        run:)", step, re.M) for step in steps]
    if (len(steps) != 4 or len(uses[0]) != 1 or not uses[0][0].startswith("actions/checkout@")
            or len(uses[1]) != 1 or not uses[1][0].startswith("actions/checkout@")
            or uses[2] != ["./trusted/.github/actions/download-artifact-retry"]
            or uses[3] or runs[0] or runs[1] or runs[2] or len(runs[3]) != 1
            or not re.search(r"^          ref: asf-site$", steps[0], re.M)
            or not re.search(r"^          path: asf-site$", steps[0], re.M)
            or not re.search(r"^          ref: \$\{\{ github.sha \}\}$", steps[1], re.M)
            or not re.search(r"^          path: trusted$", steps[1], re.M)
            or not re.search(r"^          sparse-checkout: \|\n            /\.asf.yaml\n            /\.github/actions/download-artifact-retry/$", steps[1], re.M)
            or not re.search(r"^          sparse-checkout-cone-mode: false$", steps[1], re.M)
            or re.findall(r"^          name: (.+)$", steps[2], re.M) != ["comet-docs-site"]
            or re.findall(r"^          path: (.+)$", steps[2], re.M) != ["site-output"]
            or not re.search(r"^          persist-credentials: false$", steps[1], re.M)):
        failures.append("the writer must check out the site and trusted metadata before downloading the artifact")
    if len(steps) == 4:
        artifact_refs = [line.strip() for line in steps[3].splitlines() if "site-output" in line]
        if artifact_refs != ["../site-output/ \\"]:
            failures.append("the writer may use site-output only as the rsync source")
        for required in ("--exclude '/.git'", "--exclude '/.asf.yaml'", "--exclude '/.nojekyll'",
                         "rm -f .asf.yaml .nojekyll", "cp ../trusted/.asf.yaml .", "touch .nojekyll"):
            if required not in steps[3]:
                failures.append(f"the writer must protect metadata: {required}")
        commands = [line.strip() for line in steps[3].splitlines()]
        try:
            after_copy = commands[commands.index("./") + 1:]
        except ValueError:
            after_copy = []
        if after_copy != [
            "rm -f .asf.yaml .nojekyll", "cp ../trusted/.asf.yaml .", "touch .nojekyll",
            "git status --porcelain", 'if [ "$(git status --porcelain)" != "" ]; then',
            'git config user.name "github-actions[bot]"',
            'git config user.email "github-actions[bot]@users.noreply.github.com"',
            "git add --all", "git commit -m 'Publish built docs triggered by ${{ github.sha }}'",
            "git push || git push --force", "fi",
        ]:
            failures.append("the writer must run only the expected commands after copying the site")
    for failure in failures:
        print(f"docs permissions: {failure}")
    return not failures


if __name__ == "__main__":
    ok = check_change_filters()
    ok = check_event_policy() and ok
    ok = check_compute() and ok
    ok = check_event_env() and ok
    ok = check_docs_deploy_guard() and ok
    ok = check_docs_permission_boundary() and ok
    ok = check_spark_sql_modules() and ok
    ok = check_linux_test_profiles() and ok
    ok = check_artifact_names() and ok
    ok = check_local_actions_have_checkout() and ok
    ok = check_required_checks() and ok
    ok = check_label_runs_separate() and ok
    ok = check_fork_runs() and ok
    ok = check_scheduled_workflows_stay_upstream() and ok
    ok = check_concurrency_groups() and ok
    ok = check_cache_refresh_scope() and ok
    ok = check_nightly_scope() and ok
    ok = check_nightly_base_fallback() and ok
    ok = check_cache_save_scope() and ok
    ok = check_local_ci_config() and ok
    if not ok:
        sys.exit(1)
    print("CI config checks passed")
