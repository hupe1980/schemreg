+++
title = "Migrating to 0.9"
description = "Upgrade path from schemreg 0.8 to 0.9: stricter UseLatestVersion, exact JSON reference matching and redacted validation errors."
in_search_index = false
weight = 18
[extra]
legacy = true
+++

For the complete list see the
[CHANGELOG](https://github.com/hupe1980/schemreg/blob/main/CHANGELOG.md).

## 1. `UseLatestVersion` checks the selected writer

`UseLatestVersion` rejects a latest version of a different schema type.
Validated JSON must satisfy both the local schema and the selected writer
schema. Protobuf requires identical source text and no references. For
imported or reformatted definitions, use `SchemaResolution::LookupOnly`.

## 2. JSON references match exactly

A `$ref` must match a declared URI or relative path. A matching filename from
another directory no longer selects a schema. When a schema sets an explicit
base, supply the resolved URI in `dependencies`.

## 3. JSON validation errors are redacted

Validation errors no longer include schema paths or input values. Branch on
the error predicates instead of parsing messages: a value that fails
validation is `is_wire_format_error()`.
