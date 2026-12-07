# Security policy

## Supported versions

| Version | Supported |
|---|---|
| `0.1.0-1.20` | yes |

## Reporting a vulnerability

Please report suspected vulnerabilities privately, by email to the maintainer listed in `pom.xml`
or through GitHub's private vulnerability reporting on this repository. Do not open a public issue.

Include the affected version, a description of the issue and a reproduction if you have one. You can
expect an acknowledgement within a few days and an assessment of severity and a fix plan after that.

## Scope

The connector handles MQTT credentials and TLS material. In particular:

- Passwords are never included in `toString()` or log output.
- TLS paths are read from the local filesystem on every TaskManager; the connector does not ship or
  cache certificates.
- Secrets should come from your environment or a secret manager, not from committed configuration.
