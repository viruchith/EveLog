#!/usr/bin/env bash
set -euo pipefail
rustup target add armv7-unknown-linux-gnueabihf
cargo zigbuild --release --target armv7-unknown-linux-gnueabihf
echo "Binary ready at target/armv7-unknown-linux-gnueabihf/release/evelog"
