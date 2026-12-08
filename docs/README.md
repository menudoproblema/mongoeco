# Mongoeco documentation

Start with application tests, then choose local persistence or search as needed.
The [6.1 release notes and upgrade from 6.0](release-6.1.0.md) cover lost
commit replies, logical backups and existing SQLite indexes.
The [6.0.0 release notes](release-6.0.0.md) cover the storage and query changes.
See the [6.0 migration guide](migrating-to-6.0.md) for local `$where` filters and SQLite concurrency.
The [5.2.0 release notes](release-5.2.0.md) describe UUID compatibility and
validation with PyMongo 4.20.2. See the [5.2 migration guide](migrating-to-5.2.md)
if your code uses UUID representation values directly.
Mongoeco 5.0.0 was published on November 3, 2026. See the
[release record](release-5.0.0.md) and [migration guide](migrating-to-5.0.md).
The [changelog](../CHANGELOG.md) tracks releases and upcoming changes.
The [4.11.0 release notes](release-4.11.0.md) describe optional wire diagnostics,
protocol fixes and engine simplification, with migration and delivery evidence.
The [4.10.1 release notes](release-4.10.1.md) cover error and BSON fixes; the
[4.10.0 release notes](release-4.10.0.md) cover the pytest kit and supported
Python/PyMongo versions.

## Test a Python application

- [Application testing](use-cases/test-runtime.md): inject a database into existing
  application code and run the same tests against Memory and SQLite.
- [Coming from mongomock](migrating-from-mongomock.md): change the preparation,
  retain application assertions, and identify compatibility checks to keep.
- [Pytest fixtures](pytest.md): native sync/async PyMongo clients, a local URI,
  runner setup, backend selection and cleanup.
- [Wire diagnostics](wire-diagnostics.md): bounded metadata, failure reports
  after teardown, controlled timeouts and lost write or commit replies.
- [Comparisons](comparisons.md): choose between a local runtime and MongoDB tests.

## Check compatibility

- [Compatibility guide](../COMPATIBILITY.md) and [dialects](../DIALECTS.md):
  supported operations, API profiles and explicit limits.
- [Native write corpus](write-parity-validation.md): results, BSON, error codes,
  counters and partial effects compared with real MongoDB captures.
- [Wire validation](wire-hardening-validation.md): MongoDB 7/8/9 envelopes,
  reply suppression, physical connection reuse and diagnostic phases.
- [findAndModify errors](find-modify-errors.md): complete command errors and
  recovery after a unique-key collision.
- [Shared error documents](shared-error-documents.md) and
  [mirrored error paths](shared-error-mirrors.md): error envelopes, BSON metadata
  and existing SQLite files.
- [Error preparation and transport](error-contract-refactor.md) and
  [expression/BSON regressions](error-composition-regressions.md): native
  MongoDB 7/8/9 corpus and bounded guarantees.
- [Write identity](write-identity-validation.md),
  [error payloads](write-error-operations.md),
  [API options](pymongo-api-conveniences.md) and
  [BSON ID conversion](id-bson-conversion.md): bounded regression evidence.
- [Pytest acceptance](pytest-review.md): installed-wheel matrix, parallel tests
  and anonymous consumer canary.
- [Python support policy](python-support.md) and [PyMongo profiles](../COMPATIBILITY.md#4-perfiles-pymongo-disponibles).
- [PyMongo 4.20 integration and acceptance](plan-pymongo420.md#aceptación-e-integración):
  SDK profile, BSON corrections and validation in `main`.

## Store and search locally

- [Embedded applications](use-cases/embedded-app.md).
- [Local search and retrieval](use-cases/local-search-and-retrieval.md).
- [Executable examples](../examples/README.md).
- [Runtime reference](runtime-reference.md): public API boundaries, collation,
  JSON backends, local change streams and driver diagnostics.

## Advanced tooling and development

- [Replay and aggregation validation](replay-aggregation-validation.md):
  differential diagnostics, capture reuse and prepared resource loading.
- [Index and Search validation](index-search-validation.md): shared conflict
  comparison, Memory `near` optimization and the compound probe.
- [Historical 5.0 performance plan](performance-5.0.0-plan.md): verified attribution,
  bounded optimizations, semantic guarantees and a finite evaluation budget.

- [Semantic parity correction and refactoring plan](plan-semantic-parity-refactor.md):
  prioritized blocks, finding coverage, dependencies and real MongoDB acceptance.
- [Query, validation and prefilter analysis and plan](predicate-authorities-analysis-and-plan.md):
  root causes, native counterexamples and the H37–H47 implementation increment.
- [BSON consolidation review and plan](bson-semantics-consolidation-plan.md):
  native characterization and historical H48–H56 obligations; bounded corrections
  F00–F11 completed with their [implementation evidence](bson-consolidation-implementation.md).
  Capability/design increments X01–X06 remain separate; no new release is declared.
- [Architecture index](architecture/index.md) and
  [testing policy](architecture/testing-and-compatibility.md).
- [CXP exchange](cxp-exchange.md): inspect the declared compatibility subset.
- [Engine SPI v2](architecture/engine-spi-v2.md) and
  [engine conformance](engine-conformance.md).
- [Engine SPI evolution](architecture/engine-spi-v3-proposal.md): keep v2,
  shelve v3, and assess further maintenance candidates without a migration plan.
- [Engine preparation proposal](architecture/engine-preparation-proposal.md):
  internal simplification preserving SPI v2, review evidence and acceptance.
- [Engine preparation implementation](engine-preparation-validation.md):
  T1–T6, native references, installed-artifact checks and SQLite compatibility.
- [SPI v2 boundary validation](engine-boundary-validation.md): identity/selector
  conformance, typed adapter calls and installed-artifact regression evidence.
- [SPI v2 read simplification](engine-read-validation.md): typed cursor opening,
  production SQLite reader coverage and malformed-query regex diagnostics.
- [Development](development.md) and [benchmarks](../benchmarks/README.md).
- [Changelog](../CHANGELOG.md), [deprecations](deprecations.md),
  [release checklist](release-checklist.md), [backlog](../TODO.md) and
  [missing features](../MISSING_FEATURES.md).
