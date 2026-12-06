#!/usr/bin/env bash
# Builds the SDKs' codec from this crate (results/sdk-codec.md): codec.wasm beside the
# TypeScript SDK, and the shared library for the platform beside the Python SDK's icecore.py.
# Neither is committed: CI builds them before the SDKs' tests, `npm pack` runs this
# (`prepack`), and a Python wheel carries the library (clients/python/setup.py builds it).
#   clients/codec/build.sh (here and in each brand's core repository, which publishes clients/)
set -euo pipefail
# the SDKs' folder, clients/; typescript/ and python/ beside
cd "$(dirname "$0")/.."
root=$(git rev-parse --show-toplevel 2> /dev/null || pwd)
export CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_PROFILE_RELEASE_STRIP=true CARGO_PROFILE_RELEASE_LTO=true \
  CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_PROFILE_RELEASE_PANIC=abort CARGO_PROFILE_RELEASE_OPT_LEVEL=3
export RUSTFLAGS="--remap-path-prefix=$root=/icecore --remap-path-prefix=${CARGO_HOME:-$HOME/.cargo}=/cargo"
target=$root/target/sdk-codec
rustup target add wasm32-unknown-unknown > /dev/null 2>&1 || true
# zstd-sys compiles libzstd's C for wasm32 with clang (gcc has no wasm32 target; Apple's clang
# neither: LLVM's from Homebrew has). On CI (GitHub's CI=true) this installs it with apt.
if ! command -v clang > /dev/null && [ "${CI:-}" = true ]; then
  o="-o Acquire::ForceIPv4=true -o Acquire::Retries=5 -o Acquire::http::Timeout=30"
  for i in 1 2 3 4 5; do
    sudo apt-get $o update -qq && sudo apt-get $o install -y -qq --no-install-recommends clang && break
    sleep $((i * 15))
  done
fi
command -v clang > /dev/null || { echo "build.sh: the wasm codec needs clang (apt install clang; brew install llvm)" >&2; exit 1; }
cargo rustc -q --release --manifest-path codec/Cargo.toml --features abi --crate-type cdylib --target wasm32-unknown-unknown --target-dir "$target"
cp "$target/wasm32-unknown-unknown/release/icecore_codec.wasm" typescript/codec.wasm
cargo rustc -q --release --manifest-path codec/Cargo.toml --features abi --crate-type cdylib --target-dir "$target"
case "$(uname -s)" in
  Darwin) lib=libicecore_codec.dylib ;;
  *) lib=libicecore_codec.so ;;
esac
cp "$target/release/$lib" python/
