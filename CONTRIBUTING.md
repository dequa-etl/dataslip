# Contributing to `dataslip`

Thank you for your interest in contributing to **dataslip**!

## Development Setup
- Rust stable toolchain (`rustfmt`, `clippy`)
- Python 3.9+ and `maturin` (for `dataslip-python`)
- Docker (optional, for `postgres_live_e2e`)

## Before Opening a Pull Request
1. Follow repository guidelines in [AGENTS.md](AGENTS.md).
2. Run formatting, linting, and tests:
   ```bash
   cargo fmt --all -- --check
   cargo clippy --workspace --all-targets -- -D warnings
   cargo test --release -p dataslip-core -p dataslip-compare -p dataslip-connectors -p dataslip-cli -j 1
   python crates/dataslip-python/tests/test_dataslip.py
   python crates/dataslip-python/tests/test_scenarios.py
   ```
3. Use Conventional Commits (`feat(p1): ...`, `fix(p0): ...`, `docs: ...`, `ci: ...`).
4. Never commit secrets, raw credentials, or large generated data files.
5. Do **not** claim live cloud/staging verification unless actually executed against real infrastructure.

## License
By contributing, you agree that your contributions will be licensed under the [Apache-2.0 License](LICENSE).
