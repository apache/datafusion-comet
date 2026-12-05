#!/usr/bin/env python3
#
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

"""Generate the LICENSE shipped in Comet's main and sources JARs.

Maven supplies a staging directory. A JAR containing libcomet gets the union of
the default Linux amd64 and arm64 dependency graphs, resolved with Cargo.lock.
JVM-only builds get the project and shaded JVM licenses.
"""

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
LICENSES = ROOT / "dev/licenses"
RULE = "\n" + "-" * 80 + "\n\n"
TARGETS = ("x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu")
CARGO_ABOUT_VERSION = "0.9.3"
NATIVE_LIBRARY_NAMES = {"libcomet.so", "libcomet.dylib", "comet.dll"}

# Cargo-about can extract just one opinion from a file with several license texts.
WHOLE_FILES = {
    "aws-lc-rs": ("LICENSE",),
    "aws-lc-sys": ("LICENSE",),
    "brotli-decompressor": ("LICENSE",),
    "chrono-tz": ("LICENSE",),
    "libm": ("LICENSE.txt",),
    "ring": ("LICENSE", "LICENSE-BoringSSL", "LICENSE-other-bits"),
    "zstd-sys": ("LICENSE",),
}

# Cargo-about reads the crate license, which can differ from the code or data it vendors.
VENDORED_FILES = {
    "arrow-array": ("LICENSE-MIT",),
    "chrono-tz": ("tz/LICENSE",),
    "liblzma-sys": ("xz/COPYING.0BSD",),
    "tikv-jemalloc-sys": ("jemalloc/COPYING",),
    "zstd-sys": ("zstd/LICENSE",),
}

# These versions were published without the license file from their source repository.
REPOSITORY_FILES = {
    ("alloc-stdlib", "2.0.4"): "alloc-stdlib-LICENSE.txt",
    ("base64-simd", "0.8.0"): "simd-LICENSE.txt",
    ("vsimd", "0.8.0"): "simd-LICENSE.txt",
}


def run(*command):
    try:
        return subprocess.run(command, cwd=ROOT / "native", check=True, capture_output=True,
                              text=True).stdout
    except FileNotFoundError:
        sys.exit(f"{command[0]} is required to generate the native binary LICENSE.")
    except subprocess.CalledProcessError as error:
        sys.exit(f"{command[0]} {command[1]} failed:\n{error.stderr}")


def cargo_about(offline):
    executable = "cargo-about.exe" if os.name == "nt" else "cargo-about"
    install_dir = ROOT / "native/target" / f"cargo-about-{CARGO_ABOUT_VERSION}"
    installed = install_dir / "bin" / executable
    for candidate in (shutil.which(executable), str(installed) if installed.is_file() else None):
        if candidate and run(candidate, "--version").strip() == f"cargo-about {CARGO_ABOUT_VERSION}":
            return candidate
    if offline:
        sys.exit(f"Install cargo-about {CARGO_ABOUT_VERSION} before an offline native JAR build. "
                 f"Run cargo install cargo-about --locked --version {CARGO_ABOUT_VERSION} --features cli.")
    print(f"Installing cargo-about {CARGO_ABOUT_VERSION} in {install_dir}", flush=True)
    run("cargo", "install", "cargo-about", "--locked", "--version", CARGO_ABOUT_VERSION,
        "--features", "cli", "--root", str(install_dir))
    return str(installed)


def dependency_licenses(offline):
    about_tool = cargo_about(offline)
    targets = [arg for target in TARGETS for arg in ("--target", target)]
    if not offline:
        run("cargo", "fetch", "--locked")
    about = json.loads(run(
        about_tool, "about", "generate", "--frozen", "--fail", "--format", "json",
        "--manifest-path", str(ROOT / "native/core/Cargo.toml"),
        "--config", str(LICENSES / "about.toml"), *targets))
    linked = set()
    for target in TARGETS:
        tree = run("cargo", "tree", "--frozen", "-p", "datafusion-comet", "-e", "normal",
                     "--target", target, "--prefix", "none", "--format", "{p}")
        linked.update(tuple(line.split()[:2]) for line in tree.splitlines() if line)
    packages = (crate["package"] for crate in about["crates"])
    scanned = {(p["name"], "v" + p["version"]) for p in packages}
    if linked != scanned:
        for message, packages in [("Missing from cargo-about", linked - scanned),
                                  ("Unexpected in cargo-about", scanned - linked)]:
            for name, version in sorted(packages):
                print(f"{message}: {name} {version}", file=sys.stderr)
        sys.exit("Cargo and cargo-about disagree on the libcomet dependency graph.")
    return about


def package_label(package):
    return f"{package['name']} {package['version']}"


def directory(package):
    return Path(package["manifest_path"]).parent


def read_text(path):
    return normalize(path.read_text(encoding="utf-8"))


def normalize(text):
    return "\n".join(line.rstrip() for line in text.splitlines()).rstrip("\n") + "\n"


def crate_list(names):
    return "".join(f"  - {name}\n" for name in sorted(set(names)))


def bundled_zstd_headers(package):
    # The xxHash BSD terms are in zstd/LICENSE. The dictionary builder has its own MIT terms.
    for path in ("zstd/lib/common/xxhash.h", "zstd/lib/dictBuilder/divsufsort.c"):
        text = read_text(directory(package) / path)
        header, separator, _ = text.partition("*/")
        if not separator or not header.startswith("/*") or "Copyright" not in header:
            sys.exit(f"Review the copyright header for {package_label(package)}: {path}")
        yield f"{package_label(package)} — {path}:\n\n{header}{separator}\n"


def native_sections(about):
    apache_terms = read_text(ROOT / "LICENSE.txt").partition("-" * 80)[0].split()
    apache = []
    others = {}
    for entry in about["licenses"]:
        packages = [used["crate"] for used in entry["used_by"]
                    if used["crate"]["name"] not in WHOLE_FILES and
                    (used["crate"]["name"], used["crate"]["version"]) not in REPOSITORY_FILES]
        if not packages:
            continue
        names = [package_label(package) for package in packages]
        text = normalize(entry["text"])
        if entry["id"] == "Apache-2.0" and (entry["source_path"] is None or
                                          text.split() == apache_terms):
            apache.extend(names)
            continue
        note = ""
        if entry["source_path"] is None and entry["id"] != "Apache-2.0":
            note = "".join(
                f"{package_label(package)} authors: {', '.join(package['authors'])}.\n"
                for package in sorted(packages, key=package_label) if package["authors"])
        key = (entry["id"], entry["name"], note, text)
        others.setdefault(key, []).extend(names)

    yield ("Native dependencies of libcomet for the Linux release targets\n"
           "Generated by dev/generate-binary-license.py from native/Cargo.lock.\n\n"
           "Packages under the Apache License 2.0 above:\n\n" + crate_list(apache))

    for (license_id, name, note, text), names in sorted(
            others.items(), key=lambda item: (item[0][0], sorted(set(item[1])), item[0])):
        yield (f"{name} ({license_id}):\n\n{crate_list(names)}\n"
               + (note + "\n" if note else "") + text)

    for package in sorted((entry["package"] for entry in about["crates"]), key=package_label):
        name = package["name"]
        label = package_label(package)
        for path in WHOLE_FILES.get(name, ()) + VENDORED_FILES.get(name, ()):
            yield f"{label} — {path}:\n\n" + read_text(directory(package) / path)
        if name == "zstd-sys":
            yield from bundled_zstd_headers(package)
        if path := REPOSITORY_FILES.get((name, package["version"])):
            yield f"{label} — upstream license:\n\n" + read_text(LICENSES / "crates" / path)


def ships_native_library(classes_dir):
    return any(path.name in NATIVE_LIBRARY_NAMES and path.is_file()
               for path in classes_dir.glob("org/apache/comet/*/*/*"))


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--classes-dir", type=Path,
                        help="directory of staged Maven classes and native libraries")
    parser.add_argument("--offline", choices=("true", "false"), default="false")
    args = parser.parse_args()
    license_parts = [read_text(ROOT / "LICENSE.txt"), read_text(LICENSES / "LICENSE-binary-jvm.txt")]
    if args.classes_dir is None or ships_native_library(args.classes_dir):
        license_parts.extend(native_sections(dependency_licenses(args.offline == "true")))
    args.output_dir.mkdir(parents=True, exist_ok=True)
    (args.output_dir / "LICENSE-binary.txt").write_bytes(RULE.join(license_parts).encode("utf-8"))


if __name__ == "__main__":
    main()
