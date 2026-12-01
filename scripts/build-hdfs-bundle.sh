#!/usr/bin/env bash
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Build an HDFS-capable variant of the bundle.
#
# HDFS is a compile-time feature of lance-jni and no published lance-core enables it, so a stock
# bundle answers "No object store provider found for scheme: 'hdfs'". This script rebuilds the
# native library from the matching Lance source release, swaps it into the bundle, and writes
#   <bundle>-<version>-hdfs.jar      (drop-in replacement, one .so inside)
#   lance-core-<lance.version>-hdfs.jar  (for users of the lean jar)
#
# Usage:
#   scripts/build-hdfs-bundle.sh --lance-src <checkout of lance v12.0.0> --bundle <bundle.jar> \
#       --out <dir> [--platform linux-x86-64]
#
# The library itself is produced by:
#   git clone --depth 1 --branch v12.0.0 https://github.com/lance-format/lance
#   git -C lance apply ci/patches/lance-12.0.0-hdfs-feature.patch
#   cd lance/java/lance-jni && cargo build --release --features hdfs
# See docs/design/hdfs-vector-index.md for why it is built this way and what to verify.
set -euo pipefail

platform="linux-x86-64"
lance_src=""
bundle=""
out=""

while [ $# -gt 0 ]; do
  case "$1" in
    --lance-src) lance_src="$2"; shift 2 ;;
    --bundle) bundle="$2"; shift 2 ;;
    --out) out="$2"; shift 2 ;;
    --platform) platform="$2"; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

if [ -z "$lance_src" ] || [ -z "$bundle" ] || [ -z "$out" ]; then
  echo "usage: $0 --lance-src <lance checkout> --bundle <bundle.jar> --out <dir> [--platform <p>]" >&2
  exit 2
fi

case "$platform" in
  linux-x86-64|linux-aarch64) suffix=".so" ;;
  darwin-aarch64|darwin-x86-64) suffix=".dylib" ;;
  *) echo "unsupported platform: $platform" >&2; exit 2 ;;
esac

lib="$lance_src/java/lance-jni/target/release/liblance_jni$suffix"
if [ ! -f "$lib" ]; then
  echo "native library not found: $lib" >&2
  echo "build it first: cd $lance_src/java/lance-jni && cargo build --release --features hdfs" >&2
  exit 1
fi

# The connector's scheme check looks for these; a library without them is a stock build and the
# bundle would keep failing on hdfs:// while looking like an hdfs artifact.
for marker in hdfs_native HdfsNativeCore; do
  if ! grep -qa "$marker" "$lib"; then
    echo "refusing to package: $lib has no '$marker', so it was not built with --features hdfs" >&2
    exit 1
  fi
done

mkdir -p "$out"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

bundle_name="$(basename "$bundle" .jar)"
hdfs_bundle="$out/$bundle_name-hdfs.jar"

# The bundle is the unit we replace: it carries the classes and the .so, so swapping only the .so
# keeps the two halves of one release together (mixing generations breaks on JNI symbols).
cp "$bundle" "$hdfs_bundle"
zip -q -d "$hdfs_bundle" 'nativelib/*' >/dev/null
mkdir -p "$work/nativelib/$platform"
cp "$lib" "$work/nativelib/$platform/liblance_jni$suffix"
( cd "$work" && zip -q "$hdfs_bundle" "nativelib/$platform/liblance_jni$suffix" )

# The same library, packaged the way lance-core ships it, for lean-jar users who manage
# dependencies themselves.
lance_version="$(cd "$lance_src" && grep -m1 '^version' rust/lance/Cargo.toml | cut -d'"' -f2)"
core_jar="$out/lance-core-$lance_version-hdfs.jar"
base_core="${LANCE_CORE_JAR:-}"
if [ -z "$base_core" ]; then
  base_core="$work/lance-core-$lance_version.jar"
  curl -fsSL -o "$base_core" \
    "https://repo1.maven.org/maven2/org/lance/lance-core/$lance_version/lance-core-$lance_version.jar"
fi
cp "$base_core" "$core_jar"
zip -q -d "$core_jar" 'nativelib/*' >/dev/null
( cd "$work" && zip -q "$core_jar" "nativelib/$platform/liblance_jni$suffix" )

echo "wrote:"
ls -la "$hdfs_bundle" "$core_jar"
echo
echo "verify before shipping:"
echo "  unzip -l \"$hdfs_bundle\" | grep nativelib          # exactly one .so"
echo "  objdump -T \"$lib\" | grep -o 'GLIBC_[0-9.]*' | sort -Vu | tail -1   # must not exceed the target glibc"
echo "  java -cp \"$core_jar:...\" Probe                     # Valid schemes must list hdfs"
