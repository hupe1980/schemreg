# Security policy

## Report a vulnerability

Report it privately through a
[GitHub security advisory](https://github.com/hupe1980/schemreg/security/advisories/new).
Please do not open a public issue for it. Include the affected version, the
features enabled and, if you can, the bytes or registry response that triggers
the problem.

## Supported versions

Until 1.0, only the latest release receives security fixes.

## What counts

schemreg reads two kinds of untrusted input: Kafka records and registry
responses. These are vulnerabilities:

- a record or a registry response that causes a panic, a stack overflow, or
  memory use beyond the documented bounds;
- a record decoded under a different schema than its framing names;
- credentials or schema text exposed in a log, an error message or a redirect;
- a request sent to a host that the caller did not configure;
- data-contract rules skipped without `RulePolicy::Ignore`.

The [security guide](https://hupe1980.github.io/schemreg/docs/security/) lists
the bounds and the TLS and credential rules. Vulnerabilities in dependencies
are checked with `cargo audit` and `cargo deny` on every change.
