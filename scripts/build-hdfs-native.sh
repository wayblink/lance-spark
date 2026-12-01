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
# Build the HDFS-capable lance-jni native library, with the profile split that
# keeps release artifacts upstream-identical while making iteration cheap.
#
# Why three modes. The Lance repo ships `.cargo/config.toml` with
#
#   [profile.release]
#   lto = "fat"
#   codegen-units = 1
#
# and cargo (1.94 here) does apply profiles from config.toml. Upstream CI builds
# the native library with a plain `cargo build --release --locked`
# (.github/workflows/java-publish.yml), so **that** is the release-parity
# profile: fat LTO, one codegen unit. Measured consequence on the shai pod
# (9 cores, 33 GB, Ceph RBD storage): every `lance-io` edit forces
# `lance` + `lance-jni` to recompile and then relinks the cdylib through LTO,
# which is by far the dominant cost. fat + cgu=1 is worse still, because a
# single codegen unit removes the parallelism thin LTO gets from cgu=16.
#
# So: build the delivery artifact in `release` mode once, and iterate in
# `fast`/`dev` mode. All three link the same rlibs; only codegen/LTO differs, and
# none of that changes correctness — only throughput. Benchmarks and anything
# compared against upstream numbers must use `release`.
#
# Each mode gets its own CARGO_TARGET_DIR. A profile change invalidates every
# crate fingerprint, so a shared directory would rebuild the world on each switch
# (and profiles are not interchangeable after the fact).
#
# Usage:
#   scripts/build-hdfs-native.sh --src /data/wanganyang/src3 --mode release \
#       [--out /data/wanganyang/corehdfs] [--jobs 9] [--sccache] [--dry-run]
#
#   --mode release   upstream parity: lto=fat, codegen-units=1      (release/)
#   --mode fast      release opt-level, no LTO: lto=false, cgu=16    (fast/)
#   --mode dev       cargo dev profile: no LTO, opt-level 0          (dev/)
#
#   --sccache        wrap rustc in sccache (SCCACHE_DIR must be persistent)
#   --dry-run        print the environment and command, build nothing
#
# Produces <out>/liblance_jni-<mode>.so (plus a `lance-core`-style jar is NOT
# produced here; scripts/build-hdfs-bundle.sh packs the jar).
#
# Peak memory is sampled from cgroup v1/v2 while the build runs, because
# "did it OOM" is the question that decides whether fat LTO can run on a host.
set -euo pipefail

mode="release"
src=""
out=""
jobs=""
use_sccache=0
dry_run=0
features="hdfs"

while [ $# -gt 0 ]; do
  case "$1" in
    --mode) mode="$2"; shift 2 ;;
    --src) src="$2"; shift 2 ;;
    --out) out="$2"; shift 2 ;;
    --jobs) jobs="$2"; shift 2 ;;
    --features) features="$2"; shift 2 ;;
    --sccache) use_sccache=1; shift ;;
    --dry-run) dry_run=1; shift ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

case "$mode" in
  release|fast|dev) ;;
  *) echo "--mode must be release, fast or dev" >&2; exit 2 ;;
esac

if [ -z "$src" ]; then
  echo "usage: $0 --src <lance checkout> [--mode release|fast|dev] [--out DIR]" >&2
  exit 2
fi

jni="$src/java/lance-jni"
if [ ! -f "$jni/Cargo.toml" ]; then
  echo "not a Lance checkout (no java/lance-jni/Cargo.toml): $src" >&2
  exit 2
fi

# The tree must already carry the HDFS wiring; catching it here beats a
# ten-minute build that silently produces a provider-less .so.
providers="$src/rust/lance-io/src/object_store/providers.rs"
if [ ! -f "$src/rust/lance-io/src/object_store/providers/hdfs.rs" ] \
   || ! grep -q 'mod hdfs' "$providers" 2>/dev/null \
   || ! grep -q 'insert("hdfs"' "$providers" 2>/dev/null; then
  echo "refusing to build: $src has no hdfs provider registration" >&2
  echo "apply ci/patches/lance-12.0.0-hdfs-feature.patch first" >&2
  exit 2
fi

jobs="${jobs:-$(nproc)}"
target_root="${CARGO_TARGET_DIR_ROOT:-/data/wanganyang}"
target_dir="$target_root/target-$mode"
out="${out:-$target_root/corehdfs}"
sccache_bin="${SCCACHE_BIN:-$HOME/.local/bin/sccache}"

export PATH="$HOME/.cargo/bin:$PATH"
export CARGO_TARGET_DIR="$target_dir"
export CARGO_BUILD_JOBS="$jobs"
# Never inherit a profile override from the caller's shell: that is exactly how
# the artifact quietly stops matching the release profile.
unset CARGO_PROFILE_RELEASE_LTO CARGO_PROFILE_RELEASE_CODEGEN_UNITS CARGO_PROFILE_RELEASE_DEBUG 2>/dev/null || true

case "$mode" in
  release)
    # No overrides: the repo's .cargo/config.toml is the spec (fat / 1).
    cargo_args=(build --release)
    ;;
  fast)
    export CARGO_PROFILE_RELEASE_LTO=false
    export CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
    cargo_args=(build --release)
    ;;
  dev)
    cargo_args=(build)
    ;;
esac
# No --locked: the HDFS patch changes lance's dependency set, so a stale
# Cargo.lock must be allowed to update on the first build.
cargo_args+=(--offline --features "$features")
if [ -n "${CARGO_OFFLINE:-1}" ] && [ "${CARGO_OFFLINE:-1}" = "0" ]; then
  cargo_args=("${cargo_args[@]/--offline/}")
fi

if [ "$use_sccache" = "1" ]; then
  if [ ! -x "$sccache_bin" ]; then
    echo "--sccache requested but $sccache_bin is not executable" >&2
    exit 2
  fi
  export RUSTC_WRAPPER="$sccache_bin"
  export SCCACHE_DIR="${SCCACHE_DIR:-$target_root/sccache}"
  export SCCACHE_CACHE_SIZE="${SCCACHE_CACHE_SIZE:-40G}"
  mkdir -p "$SCCACHE_DIR"
fi

echo "mode=$mode src=$src"
echo "target_dir=$target_dir jobs=$jobs sccache=$use_sccache"
echo "cargo ${cargo_args[*]}"
echo "profile overrides: LTO=${CARGO_PROFILE_RELEASE_LTO:-<from .cargo/config.toml>} CGU=${CARGO_PROFILE_RELEASE_CODEGEN_UNITS:-<from .cargo/config.toml>}"

if [ "$dry_run" = "1" ]; then
  exit 0
fi

mkdir -p "$out" "$target_dir"

# cgroup v2 uses memory.current; v1 exposes memory.usage_in_bytes per controller.
mem_file=""
for candidate in /sys/fs/cgroup/memory.current \
                 /sys/fs/cgroup/memory/memory.usage_in_bytes; do
  if [ -r "$candidate" ]; then mem_file="$candidate"; break; fi
done

peak=0
if [ -n "$mem_file" ]; then
  sampler_log="$(mktemp)"
  ( while true; do cat "$mem_file" >> "$sampler_log" 2>/dev/null || true; sleep 2; done ) &
  sampler=$!
  trap 'kill $sampler 2>/dev/null || true; rm -f "$sampler_log"' EXIT
fi

log="$(mktemp)"
start=$(date +%s)
set +e
( cd "$jni" && cargo "${cargo_args[@]}" ) > "$log" 2>&1
rc=$?
set -e
elapsed=$(( $(date +%s) - start ))

if [ -n "${sampler:-}" ]; then
  kill "$sampler" 2>/dev/null || true
  # shellcheck disable=SC2016
  peak=$(sort -n "$sampler_log" 2>/dev/null | tail -1)
  peak=$(( ${peak:-0} / 1024 / 1024 ))
  trap - EXIT
fi

if [ "$rc" -ne 0 ]; then
  echo "=== build FAILED (${elapsed}s, peak ${peak} MiB) ===" >&2
  grep -E "^error|signal: 9|Killed" "$log" | head -20 >&2 || tail -20 "$log" >&2
  echo "log: $log" >&2
  exit "$rc"
fi

so="$target_dir/release/liblance_jni.so"
[ "$mode" = "dev" ] && so="$target_dir/debug/liblance_jni.so"
if [ ! -f "$so" ]; then
  echo "build succeeded but $so is missing" >&2
  exit 1
fi

artifact="$out/liblance_jni-$mode.so"
cp "$so" "$artifact"
chmod 755 "$artifact"

echo "=== ok ${elapsed}s, peak ${peak} MiB ==="
echo "artifact: $artifact ($(stat -c %s "$artifact") bytes)"

# The provider check is the one thing a wrong feature set silently loses.
markers=0
for marker in hdfs_native HdfsNativeCore; do
  if grep -qa "$marker" "$artifact"; then markers=$((markers + 1)); fi
done
echo "hdfs-native markers: $markers/2"
if [ "$markers" -lt 2 ]; then
  echo "WARNING: this .so does not look like it embeds the hdfs-native client" >&2
fi

if command -v objdump >/dev/null 2>&1; then
  glibc=$(objdump -T "$artifact" 2>/dev/null | grep -o 'GLIBC_[0-9.]*' | sort -Vu | tail -1)
  echo "glibc baseline: ${glibc:-unknown} (official artifacts are GLIBC_2.27)"
fi
if command -v ldd >/dev/null 2>&1; then
  ldd "$artifact" 2>/dev/null | grep -q libjvm && echo "links libjvm: yes" || echo "links libjvm: no"
fi
