# CargoAgent development tasks.

set shell := ["bash", "-euo", "pipefail", "-c"]

agent_release := env("CARGOWATCH_AGENT_RELEASE", "false")

# Show available tasks.
default:
    @just --list

# Run formatting, linting and tests.
check: agent-fmt-check agent-clippy agent-test

# Build the Rust agent.
agent-build:
    cargo build {{ if agent_release == "true" { "--release" } else { "" } }}

# Run Rust agent tests. Args: [package] [test-target] [test-binary-args...]
agent-test package="" target="" *args:
    cargo test {{ if package != "" { "--package " + quote(package) } else { "" } }} {{ if target != "" { "--test " + quote(target) } else { "" } }} {{ if args != "" { "-- " + args } else { "" } }}

# Run strict Clippy on every agent target and feature.
agent-clippy:
    cargo clippy --all-targets --all-features -- -D warnings -D clippy::pedantic

# Format Rust agent sources.
agent-fmt:
    cargo fmt --all

# Check Rust agent formatting without changing files.
agent-fmt-check:
    cargo fmt --all --check

# Remove Rust build artifacts.
clean:
    cargo clean
