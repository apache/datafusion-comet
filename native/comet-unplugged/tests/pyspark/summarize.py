# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Summarizes the JUnit results of parity.sh: summarize.py <output-dir> [<number of causes>]

Tests that fail to import a JVM-only part of PySpark are counted apart, as not runnable.
"""

import collections
import glob
import os
import re
import sys
import xml.etree.ElementTree as ET


def first_line(element):
    message = (element.get("message") or "").strip()
    if message:
        return message.splitlines()[0]
    return (element.text or "").strip().splitlines()[-1]


def main(out_dir, num_causes):
    total = collections.Counter()
    per_suite = {}
    causes = collections.Counter()
    examples = {}
    for path in sorted(glob.glob(f"{out_dir}/*.xml")):
        suite = os.path.basename(path)[: -len(".xml")]
        counts = collections.Counter()
        for case in ET.parse(path).getroot().iter("testcase"):
            failure = case.find("failure")
            if failure is None:
                failure = case.find("error")
            if case.find("skipped") is not None:
                counts["skipped"] += 1
            elif failure is None:
                counts["passed"] += 1
            else:
                message = first_line(failure)
                if message.startswith("ImportError"):
                    counts["jvm"] += 1
                    continue
                counts["failed"] += 1
                # Group messages that differ only in names and numbers.
                cause = re.sub(r"`[^`]*`|'[^']*'|\"[^\"]*\"|\d+", "_", message)[:140]
                causes[cause] += 1
                examples.setdefault(cause, f"{suite}::{case.get('name')}: {message[:300]}")
        per_suite[suite] = counts
        total.update(counts)

    run = total["passed"] + total["failed"]
    print(
        f"passed {total['passed']}, failed {total['failed']}, skipped {total['skipped']}, "
        f"not runnable without a JVM {total['jvm']}: {total['passed'] / max(run, 1):.1%} pass"
    )
    for suite, c in per_suite.items():
        print(
            f"  {suite:24s} {c['passed']:4d} pass {c['failed']:4d} fail "
            f"{c['skipped']:4d} skip {c['jvm']:4d} jvm"
        )
    print("\nTop failure causes:")
    for cause, n in causes.most_common(num_causes):
        print(f"{n:4d}  {cause}\n        e.g. {examples[cause]}")


if __name__ == "__main__":
    main(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 40)
