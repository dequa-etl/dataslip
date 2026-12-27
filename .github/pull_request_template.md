## Description

Brief description of changes.

## Type of change

- [ ] Bug fix (non-breaking change which fixes an issue)
- [ ] New feature (non-breaking change which adds functionality)
- [ ] Breaking change (fix or feature that would cause existing functionality to change)
- [ ] Documentation update

## P0/P1 label

- [ ] P0 (production-blocking defect)
- [ ] P1 (new connector/feature)
- [ ] None

## Testing

- [ ] `cargo test --workspace` passes
- [ ] `cargo clippy --workspace --all-targets -- -D warnings` passes
- [ ] `cargo fmt --all -- --check` passes
- [ ] Python SDK tests pass (test_dataslip.py, test_scenarios.py)
- [ ] New unit tests added for new code
- [ ] New e2e tests added for new connectors

## Checklist

- [ ] Code follows the project's style and conventions
- [ ] Self-review completed
- [ ] Error taxonomy updated (if new `DataslipError` variant added)
- [ ] Python SDK updated (if new connector or URI scheme)
- [ ] CLI updated (if applicable)
- [ ] Documentation updated (AGENTS.md, CLAUDE.md, GEMINI.md if applicable)