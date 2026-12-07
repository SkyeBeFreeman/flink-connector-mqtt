# Contributing

Thanks for taking the time to contribute. This project follows the
[Contributor Covenant](CODE_OF_CONDUCT.md).

## Before you start

For anything beyond a small fix, open an issue first so the approach can be agreed on before code is
written. That is especially true for changes to `MqttSinkWriter`, where the retry/ordering state
machine is subtle.

## Development setup

- JDK 11
- Maven 3.8.6 or newer

```bash
mvn spotless:apply
mvn verify
```

`mvn verify` runs the formatter check, unit tests and the integration tests. Integration tests use
an embedded Moquette broker and need no Docker; the MQTT 5 test starts EMQX in a container and is
skipped when Docker is not available. The license header check runs separately in CI (see
[`.licenserc.yaml`](.licenserc.yaml)).

## Making a change

1. Fork the repository and create a branch from `main`.
2. Add or update tests. Bug fixes should come with a test that fails before the fix.
3. Run `mvn spotless:apply` and `mvn verify`.
4. Commit with a [Conventional Commit](https://www.conventionalcommits.org/) message in English,
   for example `fix: keep retried keyed records at the head of their lane`.
5. Sign off the commit (`git commit -s`). This project uses the
   [Developer Certificate of Origin](https://developercertificate.org/); contributions without a
   `Signed-off-by` line cannot be merged.
6. Open a pull request describing the problem, the change and how it was verified.

## Code conventions

- Apache-2.0 license header on every new file (checked in CI by
  `apache/skywalking-eyes`, configured in `.licenserc.yaml`).
- Formatting is enforced by Spotless (google-java-format). Do not hand-format.
- Code, Javadoc, log messages and exception messages are in English.
- Keep the public API small. Implementation details belong in the `.internal` package and must not
  leak into public signatures.
- Comments explain *why*, not *what*.

## Reporting a security issue

Do not open a public issue. See [SECURITY.md](SECURITY.md).
