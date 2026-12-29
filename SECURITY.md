# Security Policy

## Supported Versions

| Version | Supported |
| --- | --- |
| `0.1.x` | Yes |

## Reporting a Vulnerability

Please **do not** open public GitHub issues for security vulnerabilities.

Instead, report vulnerabilities privately through [GitHub Security Advisories](https://github.com/dequa-etl/dataslip/security/advisories/new).

Include:
- Affected version or commit SHA
- Connector(s) / interface involved (CLI, Python SDK, Docker, Rust crate)
- Steps to reproduce (with any real credentials redacted)
- Impact assessment

## Security Design Notes
- Credentials should always be supplied via environment variables (`uri_env`) or secret providers — never hardcoded in YAML or Python source.
- `SecretValue` redacts `Debug`/`Display` output to avoid leaking passwords in logs or error messages.
- Docker containers run as non-root (`uid=10001`).
