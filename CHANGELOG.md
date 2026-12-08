# Changelog

Todos los cambios relevantes de este proyecto se documentan en este
archivo.

El formato sigue las recomendaciones de Keep a Changelog y el proyecto
usa Semantic Versioning.

## [Unreleased]

### Changed

- Release tags promote the wheel and sdist tested by a successful CI push to
  `main` at the same commit. Package versions and SHA-256 hashes are verified
  before the PyPI approval.

## [6.1.0] - 2026-12-08

[Release notes and upgrade from 6.0](docs/release-6.1.0.md)

### Added

- Local `failCommand` accepts `mongoecoPhase: "afterWrite"` to drop a wire
  response or return a write concern error after an acknowledged CRUD command.
- Local wire `failCommand` accepts `mongoecoPhase: "afterCommit"` to close the
  connection after a successful transaction commit. PyMongo can retry the same
  commit and observe one persisted change.
- Sync and async databases expose native cursors for collectionless
  `$documents` pipelines, with initial batch size and explicit close.
- `mongoeco.errors.unsupported_capability(error)` exposes operation, option,
  engine and dialect for explicitly diagnosed local capability limits,
  including through PyMongo on the wire.
- Native Memory and SQLite databases support transactional logical export and
  restore through `mongoeco.backup`, including BSON types, collection options
  and index definitions.
- Local sync and async `find` and `aggregate` accept an explicit `read_at`
  instant for the lifetime of the cursor.

### Changed

- SQLite prefilters large scalar `$in` queries that exceed the SQL expansion
  budget, including reads with a sort or a second equality predicate. The
  remaining filter and BSON order are resolved before applying skip and limit.
- SQLite loads its USearch backend on demand. USearch ships with the base,
  wire and pytest installations, preserving vector queries on existing SQLite
  files when upgrading from 6.0.0. The explicit `vector` extra is also accepted.

### Fixed

- Local indexes preserve `wildcardProjection` and apply it to indexed paths,
  including after reopening SQLite files. If an earlier version discarded the
  projection, recreate that index from its original definition.
  Catalog readback retains BSON numeric
  and boolean types. Hinted reads check the leading compound key and projected paths.
- Cursor-local `read_at` leaves TTL expiration on the client clock. Logical archives
  preserve BSON int64 catalog values across SDK-free restores. SQLite reports
  vector capabilities only when its backend is available.

## [6.0.0] - 2026-12-07

### Changed

- **Breaking change.** Search retires automatic `searchHighlights`, the three
  explain previews, `executionStats.matchedCount` and executed traces without
  bound context and snapshot evidence. Project highlight passages with `$meta`,
  read counts and facets from `$searchMeta`, and use `queryMatchedCount`.
  Explain and conformance retain `search-v1` and the existing collector shapes.
  Adopt the matching CXP catalog, snapshot and profiles for `org.mongoeco:mongodb@3.0.0`.
  [Migration from 5.2](docs/migrating-to-6.0.md#search-en-60)
- **Breaking change.** Local `$where` predicates now run in a bounded interpreter. The evaluator rejects Python callables and
  expressions using list membership. For a numeric scalar field, replace
  `{"$where": "this.age in [12, 15]"}` with `{"age": {"$in": [12, 15]}}`. See the [6.0 migration guide](docs/migrating-to-6.0.md).
- File-backed SQLite transactions use separate WAL connections. Readers can
  retain their snapshot while a writer commits. Ordinary writes on the same
  engine wait for the active writer, including writes to a different record.
  See [SQLite write concurrency](docs/architecture/storage-engines.md#concurrencia-de-escritura-en-un-fichero-sqlite).
- Collection, command and wire inserts share batch admission. SQLite migrates
  auxiliary index entries once when opening an older database. Text multikey
  lookups, window functions, distinct reads and vector index builds do less
  repeated work. [Measurements and workloads](docs/architecture/refactor-validation.md)

### Fixed

- A transactional insert batch reports the failing document. An execution
  error raised while consuming an aggregation cursor can abort the transaction,
  with code 251 on the next operation. Code 263 reports operations prohibited
  in a transaction. Applications using unacknowledged writes must check
  `acknowledged` before reading server counters.
- SQLite and Memory exclude expired Search candidates before ranking, counting
  or grouping buckets. Reading a file-backed SQLite collection can retain its
  snapshot while another connection writes.
- SQLite preserves multiline regex semantics for array predicates and honors
  the connection parameter budget when loading Search hits.
- Search traces distinguish a limited hit window from the full query count
  and mark early-stopped SQLite counts as lower bounds. SQLite reads counts
  and facet buckets from the same snapshot. The Search conformance kit checks
  for retired explain fields and verifies the operation and snapshot evidence.
- A failed transaction statement rolls back prior writes, indexes and pending
  events. The next operation reports 251. Command admission and uncertain
  commit outcomes retain their separate retry rules.
- Honor unacknowledged write concern for update, replace, delete, bulk and
  find-and-modify. Synchronous find cursors support `next(cursor)`.
- Release the synchronous client's event loop when opening a connection fails.
  The same client can retry after the underlying error is corrected.
- Preserve regex escapes during SQLite array selection and respect effective
  SQLite query limits. Reuse type information across compatible cursor
  snapshots and avoid repeated BSON validation during batch inserts.
- File-backed TTL readers can finish while another WAL writer is active.
  Memory clients coordinate across threads, including overlapping TTL reads.
- Preserve missing values in grouping and signed 64-bit date milliseconds in
  aggregation. The default BSON decoder requires Python-representable dates. Validate window arguments even on empty input.

- Authenticate wire requests before admitting session or transaction state.
  Enforce the BSON size limit on the stored document and roll back staged
  writes after a duplicate key aborts a transaction.
- Preserve BSON identity in indexed reads and writes. Keep partial and
  multikey index membership consistent after updates and collection renames.
  Distinct reads honor custom dialect equality.
- Correct missing group keys, nested aggregation field updates, numeric and
  date interpolation, and Decimal128 conversions. Planar geometry queries
  accept stored coordinates with altitude.

## [5.2.0] - 2026-12-06

The UUID API change in this release is a deliberate exception to the project's
Semantic Versioning policy.

### Changed

- **Breaking change.** `UuidRepresentation` is now an `IntEnum` whose
  `.value` is the PyMongo integer code. `UNSPECIFIED` remains the default
  and is now false in a boolean context. `CodecOptions` accepts PyMongo's
  constants and the existing configuration strings. Applications that rely
  on textual values or truthiness should follow the
  [UUID migration guide](docs/migrating-to-5.2.md#representaciones-uuid).
- Validate the PyMongo 4.20 profile with PyMongo 4.20.2 in CI. The compatibility
  probes also passed with 4.20.1.

## [5.1.0]

### Added

- Add the explicit PyMongo 4.20 profile and exact detection of installed 4.20.x.
- Support local `$graphLookup` in Memory and SQLite, including nested pipelines.
  The CXP catalog 2.1.0 advertises the stage. Requirements pinned to catalog
  2.0.0 must explicitly adopt the new catalog version and SHA-256 before
  evaluating the 2.1.0 snapshot. See the
  [CXP exchange guide](docs/cxp-exchange.md#catalog-210-adoption).

### Fixed

- Reject malformed UUID payloads when response decoding requests conversion.
  Preserve Binary values when the selected representation leaves them unconverted.
- Match PyMongo 4.20's `TypeError` for rejected `return_document` values.
- Enforce ObjectId text and BSON length validation with or without PyMongo.

### Performance

- Reuse a bounded BSON equality index for eligible `$graphLookup` frontiers.
- Reuse the computed distance for matching and ranking in Memory `near` queries.
  The engine benchmark's high-match workload used 49% less median CPU per query.
  See the [measurement and controls](docs/index-search-validation.md#b2--reuse-the-distance-in-memory-near-ranking).

## [5.0.0] - 2026-11-03

### Added

- Add an explicit optional PCRE2 backend for query, aggregation and schema regex
  execution; keep Python regex as the default and preserve contextual validation.
- Support the thirteen preferred-number series for `$bucketAuto.granularity`,
  preserving BSON boundary types, decimal context and shared work checkpoints.

### Fixed

- Preserve Decimal128 intermediates and remainders with Python's pure Decimal
  backend, without changing the process-wide integer conversion limit.
- Complete exhaustive SQLite vector candidate budgets through the existing exact
  fallback when ANN omits candidates; keep smaller budgets approximate.
- Avoid redundant SQLite metadata reads when empty collection options remain valid;
  preserve session, namespace and storage identity and refresh options after writes.
- Reuse prepared aggregation context and close every owned cursor source after
  cleanup failures, preserving the original error and secondary cleanup diagnostics.

- Align bounded cursor windows, nullable window operators, aggregation paths,
  query grammar and inherited collation with the retained MongoDB dialects.
- Preserve native index/write invariants, root identity and BSON numeric widths;
  finalize empty root timestamps before validation, storage and event publication.
- Separate document sort keys from sortArray traversal; preserve natural scans,
  group initializers, tied bucket boundaries and stable standard deviation.
- Match numeric argument domains, early range resource errors, calendar bins,
  DST boundaries and exact BSON text conversions in the retained expression subset.
- Preserve database client ownership, positional command values, rename dropTarget
  and public index metadata. Explicitly reject views, capped collections,
  record metadata and recognized unimplemented out/graphLookup stages.

- Align retained raw command shapes with MongoDB 7/8/9 diagnostics,
  precedence and namespace behavior across direct and wire entrypoints.
  Share command field validation without changing Python method contracts.
- Reuse prepared SQLite vector residuals through ANN and exact fallback,
  preserving late eligible candidates. Sort uniform native integer keys
  directly while retaining canonical comparisons for mixed/contextual sorts.

- Preserve field-name projection sets through BSON admission, text-score sort
  metadata through bounded reads, and registered aggregation extension grammar
  during preparation. Omit `unique: false` from `index_information()` entries.
- Check decoder-transformed command replies before consuming their values, and
  preserve standard UUID identity in Search facets after BSON admission.

- Match PyMongo's UNSPECIFIED UUID default: reject native Python UUID input
  unless STANDARD or a legacy representation is selected explicitly through
  CodecOptions. Preserve stored binary subtypes across reads and SQLite reopen.
- Omit absent fields from distinct values instead of synthesizing null; retain
  explicit null and array values through the shared API/command consumer.

- Match exact-type, single-pass codec dispatch across completed find, find_one
  and aggregation responses, including nested containers and cursor metadata.
  Preserve decoder effects, distinguish decoded None from cursor exhaustion,
  and retain the SDK's iteration/to_list differences and resumable empty batches.
  Apply query limits to decoded batch counts while retaining raw source offsets.
  Decode legacy UUID byte order without changing stored subtype 4, and recognize
  equivalent primary-index hints and simple collations before residual filtering.

- Form cursor responses with native byte and count boundaries before invoking
  user decoders; preserve pending output, raw BSON and opening/getMore errors.
  Share computed String capacity checks, retain numeric result conversion without
  the SDK and keep prepared aggregation slices reusable. Preserve the original
  failure and resource ownership when cursor cleanup must be retried; encode
  killCursors metadata as int64 and treat zero getMore size as unbounded count.

- Keep vector validity consistent across materialization and reference scoring;
  reject nonfinite query coordinates and use dense USearch slots after invalid
  documents are skipped. Preserve eligibility through binary/collated cache use,
  internal/downstream filter intersections and index dimension changes.

- Prepare query `$mod` operands as signed int64 with truncation toward zero;
  reject invalid operands before rows and use exact signed integer remainders.
  Support Decimal128 candidates, decline nonfinite/out-of-range values and
  guard the SQLite scalar fast path against tagged numerics. Keep aggregation
  `$mod` separate and preserve `$pull` field traversal versus atomic elemMatch.

- Preserve exact numeric Search filter keys and use the common MQL residual
  before ranking, windows, collectors and writeback. Candidate plans decline
  unrepresented arrays/paths and unsafe complements instead of dropping matches.
  Preserve Search-v1 integer ranges/facets and field-presence semantics in SQLite.
  Unify query traversal for numeric positions, missing branches, elemMatch,
  all/size/bits and post-lookup filters; distinguish null partial-index bounds
  from unspecified bounds.

- Share JSON Schema equality, numeric bounds and collection validation decisions;
  enforce enum/uniqueItems, exclusivity, multipleOf and additional-property schemas.
  Validate schema definitions before rows and render failures from recorded issues.
  Preserve moderate validation dialect, collection collation, BSON validator options
  and physical undefined across wire. Add atomic collMod validation-option changes
  and retain the MongoDB 7/8 versus 9 unchanged-$merge validation distinction.

- Apply MQL type bracketing in interpreted, generated and SQLite query paths;
  preserve native missing/null inclusive bounds, NaN ranges and Code scopes.
  Keep generated queries as boolean composition of the common matcher, without
  swallowing internal failures or retaining temporary matcher instrumentation.
  Fix partial-index range implication and missing-field null negations across
  dialects, including SQLite membership and persisted-index regression coverage.

- Validate structured get/set/unsetField arguments before reading rows, retain
  MongoDB 7 constant-field rules versus dynamic getField in 8/9, and preserve
  CURRENT and missing results. Reject unary group/bucket array operands while
  retaining window array semantics. Emit only occupied buckets. Render runtime
  find/find_one/count/distinct diagnostics at their command boundary.
- Canonicalize numeric equality-key encoding for spill without ambient decimal
  rounding, so signed zero and decimal cohorts stay in one group. Preserve the
  prepared operation and deferred planning issues on rewind without command let.
- Preserve opaque expression overrides during preparation. Invalidate prepared
  syntax and native average strategy after expression registrations change,
  sharing one registry generation and lock with stage registrations.

- Evaluate command `let` expressions in definition order before documents,
  preserve literal/evaluated bindings and closed CURRENT scopes, and reject
  document dependencies even without rows. Keep per-statement bulk errors and
  preceding effects. Reject unsupported raw count/distinct let; retain the
  captured read/write NOW and distinct diagnostic differences in MongoDB 7/8/9.
  Preserve direct cursor options separately from PyMongo 4.19 clone behavior.

- Separate aggregation expressions from field-bound query extensions. Support
  boolean `$not`, scalar `$and`/`$or`, `$last` and integral numeric array indexes;
  share argument counts between preparation, runtime and catalog for the migrated
  families. Reject invalid `$in` inputs and scalar first/last operands. Preserve
  native parse/optimization/execution diagnostics, including empty inputs,
  inactive branches, nested pipelines and MongoDB 9 namespace diagnostics.

- Promote overflowing int64 aggregation arithmetic to double while preserving
  strict `$inc`/`$mul` write errors, per-document atomicity and partial bulk
  effects. Retain native diagnostic prefixes by operation/version and share
  BSON diagnostic rendering. Keep assignment/replacement BSON identity separate
  from arithmetic no-op rules, including numeric width, decimal cohorts,
  signed zero and NaN writes. Preserve nondecimal division/transcendental result
  types and fifteen significant digits in arithmetic double-to-decimal
  conversion. Correct double remainder for signed zero, extreme quotients and
  infinite divisors, with the captured MongoDB 7 integral-divisor delta.
- Compare differential results independently of production identity helpers;
  retain BSON widths, decimal cohorts and signed zero. Keep canonical write
  observations separate from the Extended JSON capture envelope during replay.

- Share fixed-size compensated numeric state for sum/average, retain separate
  decimal totals, ignore group array operands and preserve aggregation sum
  promotion past int64. Keep bounded-window removal/type rules explicit and
  recognize public Decimal128 values after pipeline writes. Native captures
  preserve average-finalization differences between SBE and classic groups
  through prepared metadata, including the MongoDB 8/9 prefix delta. Keep that
  metadata through physical slicing, provenance execution and real group spill.

- Preserve Decimal128 values and native rounding through abs, roots,
  exponentials, logarithms, powers and quantization using portable BID-style
  intermediate steps. Keep the captured MongoDB 7/8 versus 9 logarithm delta,
  Int64 widths and integer-power result types. Compare NaN observations without
  erasing their BSON type. Include the Intel BSD notice for adapted algorithms.
- Isolate Decimal128 arithmetic from the application's decimal precision,
  rounding, traps and flags. Preserve decimal averages through group/window
  finalization and materialize computed values as BSON Decimal128. Respect
  zero truthiness and boolean conversion, and distinguish arithmetic double
  promotion from accumulator promotion. Native witnesses cover exponent limits,
  signed zero, NaN, infinity and pipeline-write effects; broader numeric work
  remains tracked in the implementation record.
- Compare double/decimal values exactly and use the same representation for
  semantic equality keys. Preserve Int64's numeric BSON rank against other types
  and avoid ambient decimal-context rounding when generating equality keys.
- Stop using rounded SQLite auxiliary numeric keys as exact predicates or sort
  order. Compare original values and delegate tagged numeric operands and array
  elements to the shared evaluator. Preserve legacy index storage and isolate
  auxiliary-key normalization from the ambient decimal context.
- Share BSON document ordering across dialect and collation paths: compare
  value type before field name, preserve key order and recursive dialect
  overrides, and treat internal ownership markers as transparent containers.
  Native witnesses cover comparisons, find/aggregation sort, filters and partial
  indexes on MongoDB 7/8/9.
- Use the shared group evaluator in top-level and nested aggregation pipelines;
  remove divergent group code generation and its literal cache.
- Preserve missing expression values through comparisons, lexical references,
  ROOT/CURRENT, composition, reduce and terminal ifNull replacements. Omit absent
  object fields and materialize absent array positions as null; remove existing
  pipeline-update targets when their expression produces missing. Native
  MongoDB 7/8/9 witnesses cover both engines and direct/wire sync/async APIs.
  See [bounded implementation evidence](docs/semantic-parity-implementation.md).

### Changed

- Adopt Mongoeco CXP catalog 2.0.0 with corrected expression support and a typed
  bucketAuto granularity-series property. Preserve closed capability versus open
  operation domains; consumers must adopt the new catalog identity and hash.
  Keep CXP 5.0.0 and document formats unchanged.

- Partition MongoDB differential cases by declared topology requirements and
  run replica-set cases through owned, bounded fixtures using the existing
  pinned image matrix, capturer and replay. Preserve installed-wheel checks
  and clean up fixture containers, volumes and payload process groups.

- Remove `$exists`, `$elemMatch`, `$all` and `$nin` from aggregation expressions.
  Use query predicates outside `$expr` or valid aggregation expressions instead.
  Field-bound `$and`/`$or` shortcuts now follow the server's expression grammar;
  literal objects retain their native truthiness. Existing query operators are
  preserved. See the bounded validation in the semantic implementation record.

## [4.11.0] - 2026-10-17

### Added

- Optional `--mongoeco-wire-diagnostics` captures bounded wire metadata and reports
  failed pytest tests after teardown, including xdist and both async adapters.
  Record reply expectations, outcomes, error codes, timing and resource counts
  without retaining BSON, credentials or URIs. The proxy also exposes detached
  diagnostic snapshots. See [wire diagnostics](docs/wire-diagnostics.md).
- Native MongoDB 7/8/9 regression corpus for ordinary and mirrored reads, reply
  suppression and physical connection reuse, plus a tested `failCommand` recipe
  for deterministic timeout recovery with real sync/async PyMongo clients.

### Fixed

- Validate wire message sizes before waiting for bodies, accept optional OP_MSG
  flags and verify CRC32C checksums in the shared proxy/driver codec. Preserve
  reply suppression after decode failures and native MongoDB 7/8/9 parse codes
  and connection-close behavior.
- Reuse the executed request context for diagnostics, classify write concern
  errors, retain the first failure and report encoding/send phases accurately.
  Reject native observation receipts if their source inputs change during capture.
- Reject malformed query regex with native code 51091 during preparation,
  including empty/no-match reads and nested membership filters. Retain complete
  error documents, defensive plan evaluation and rejected-write state.
- Correct the independent SPI v2 canary to intersect identity and selector for
  update/delete. Extend the existing atomicity check to reject ignored
  conditions, incorrect images/counters and effects on unrelated documents,
  including competing writers. Preserve conformance IDs and report schema.
- Reject wire `find` filters of the wrong BSON type, including explicit null,
  with native error code 14 (`TypeMismatch`).
- Preserve the dialect of unbound find/update operations when converting them to
  engine semantics. Respect explicitly empty update bindings in selector
  preparation. Keep the public API and Engine SPI v2 unchanged.

### Changed

- Type cursor read preparation and consolidate source opening while preserving
  collection providers, fallback, context, windows and deadline lifetimes.
  Remove the unused private SQLite scan wrapper and raw count overload; migrate
  their resource and interruption tests to the production reader. Preserve API,
  Engine SPI v2 and existing SQLite files. See
  [read validation](docs/engine-read-validation.md).
- Record the decision to retain Engine SPI v2 and shelve v3 after T1–T6 and
  S1/S2. Update architecture, roadmap and migration guidance; assess further
  compatible maintenance candidates without committing a successor or 5.0.
- Give the eight existing CRUD/read adapter boundaries explicit signatures and
  retain their type through the collection coordinator. Check both ends with
  positive/negative typing fixtures while preserving runtime guards, snapshot
  cleanup, batch fallbacks and change delivery. Keep the public API, SPI v2 and
  SQLite file format unchanged.
- Consolidate internal context binding, paired identity selection and
  planning/explain dispatch. Reuse SQLite mutation semantics within the same
  attempt, avoiding a second selector compilation while retaining atomic
  revalidation, deadline phases and the existing file format. Add regression
  coverage and MongoDB 7/8/9 references for both engines and sync/async clients.
  See [implementation and validation](docs/engine-preparation-validation.md).

See the [release notes](docs/release-4.11.0.md) for migration, finite corpus
coverage and delivery evidence.

## [4.10.1] - 2026-10-16

### Fixed

- Complete `findAndModify` failure documents with `errmsg`, `ok`, `code` and
  `codeName`, including unique-key collisions. Preserve exception families,
  rejected BSON keys, index patterns, schema diagnostics and classic/bulk error
  envelopes across direct and wire clients.
- Consolidate shared validation and error transport. Prepare projections before
  mutations, reject malformed expressions and BSON commands in the native phase,
  and retain the first command error, counters and allowed partial writes.
  Validate empty/no-match programs, flags, command-level bindings and pipeline
  array filters according to the selected MongoDB dialect.
- Correct exercised arithmetic, null/missing and numeric-extreme semantics,
  regex errors, projection/unset/replaceRoot diagnostics, logical array filters,
  scalar-array push sorting and standalone `CLUSTER_TIME` errors. Close
  synchronous cursors when preparation or consumption fails.
- Preserve BSON Binary subtypes, JavaScript scopes and duplicate-key collation
  diagnostics. Keep NaN through subsequent SQLite classic writes and reopening,
  without changing the storage format or requiring a migration.
- Expand the finite MongoDB 7/8/9 differential corpus and observer to cover error
  codes and documents, counters, partial effects and connection reuse in
  sync/async and Memory/SQLite. Preserve public API signatures and Engine SPI v2.
  See [release scope, migration and evidence](docs/release-4.10.1.md).

### Changed

- Include the ICU license notice for the bundled collation diagnostic resource
  and declare the combined `Apache-2.0 AND ICU` distribution license.

## [4.10.0] - 2026-10-16

### Added

- Official opt-in pytest kit with an isolated wire URI and real PyMongo sync/async
  clients, Memory/SQLite parametrization, explicit pytest-asyncio/AnyIO adapters,
  dynamic ports and automatic cleanup after failures and cancellation. Report
  versions, selected backends, dialect, profile and async adapter once per run,
  including xdist, without opening resources. See the [pytest guide](docs/pytest.md).
- Explicit PyMongo 4.19 profile, exact installed-driver detection and public
  `srv_host_validator` support on both clients. Preserve fail-closed DNS validation
  and reject percent-encoded hostnames with `InvalidURI`. Extend isolated SDK
  probes through 4.19.0. See [support and limits](docs/pymongo419.md).
- Official CPython 3.15 support alongside 3.13/3.14. Keep Python >=3.13 and support
  Python 3.13 through October 2028. Share USearch >=2.26.4 and Shapely >=2.2 across
  all three interpreters, with CI pins 2.26.4/2.2.0.
- Field-name projections for collection reads/findAndModify, `comment` on
  sync/async `insert_one` and `insert_many`, and `Iterable[Document]` inputs for
  `insert_many`, including tuples and generators. Preserve comments in profiling,
  active operations and sessions. See [API parity](docs/pymongo-api-conveniences.md).
- Finite native write corpus, ordered/unordered histories, raw/wire replay,
  error-operation payload observations and anonymous installed-wheel consumer
  canaries. Compare MongoDB 7/8/9, sync/async and Memory/SQLite without claiming
  universal compatibility. See [release scope](docs/release-4.10.0.md).

### Fixed

- Match `insert_many(ordered=...)` and bulk partial successes, original error
  indices/counts and `writeErrors[].op`, including BSON, generated IDs and model
  options. Reject invalid bulk models before executing a valid prefix. Publish
  committed successes once with global outbox ordinals; retain atomic engine
  preparation and single-write engine support.
- Match classic insert/update/delete command replies, upsert counts and native
  error families. Validate all required queries and malformed hint/collation/sort
  entry shapes before any batch effect; retain per-item missing-index failures
  and ordered/unordered partial effects. Reject update sort on MongoDB 7 with
  40415 and preserve `$inc` operand code 14.
- Validate write concern before effects and compute effective acknowledgement:
  `w:0` omits write errors/upsert IDs and returns zero counters unless journal or
  fsync synchronization requests an acknowledged reply. Preserve MongoDB 9's
  valid `writeConcern:null` default and MongoDB 7/8's code 14 rejection. Honor
  OP_MSG `moreToCome` without sending stray responses or losing connection reuse.
- Preserve null-ID upserts, including `upserted: null`, bulk counters and change
  publication; add `UpdateResult.did_upsert`. Enforce numeric BSON `_id` equality
  across inserts, selection and upserts, including embedded IDs, without changing
  SQLite's key format or schema. Retain native duplicate code 11000.
- Allow equivalent numeric BSON `_id` type changes in replacements and pipelines,
  including `$convert`, while retaining classic update error 66. Count type-only
  changes and move physical keys/index references atomically. Preserve existing
  SQLite files, snapshot order, rollback and publication.
- Match replacement counts when `_id` is omitted, replacement-upsert field
  selection, root regex/array ID rejection and codes 53/54/66. Preserve valid
  nested regex IDs, partial effects and findAndModify code names; accept
  `bypassDocumentValidation` on findAndModify helpers.
- Close proxy connections and await handlers before engine disconnect; roll back
  failed initialization/bind and retain listener ownership across cancelled
  startup. Preserve borrowed clients and finish cleanup after concurrent
  start/stop cancellation. Reject incompatible async test loop scopes before
  allocating fixture resources.

### Changed

- Prioritize application testing in the README and documentation, with PyPI-first
  installation, early examples, a mongomock migration guide, precise compatibility
  limits and separate persistence/search entry points. Add project URLs and
  absolute README links for PyPI rendering.
- Require immutable artifact testing on Python 3.13/3.14/3.15, the pytest/PyMongo
  matrix and MongoDB 7/8/9 differential gates before tagged publication.

## [4.9.1] - 2026-10-15

### Fixed

- Reject positional array updates against missing or non-array fields with
  MongoDB error code 2, including nested paths, `$setOnInsert`, upserts and bulk
  writes, without committing changes to the failing document. Resolve numeric
  object keys by their actual container type and preserve empty/nonmatching
  arrays as valid no-ops.
- Keep all positional writes on SQLite's Python execution path, including
  `$[]` and legacy `$` leaves. Reject traversal through existing null array
  elements with code 28 and detach mutable upsert seed containers from immutable
  command BSON. Verify positional regression scenarios against real MongoDB, including
  bulk error codes and stored documents; see
  [the validation evidence](docs/positional-update-validation.md).
- Reject overlapping concrete positional targets with code 40 before committing
  the document, across update operators and with inactive `$setOnInsert` leaves.
  Preserve disjoint filters and evaluate array-filter matches against the original
  document. Create objects, rather than inferred arrays, for new intermediate
  numeric path components.

## [4.9.0] - 2026-10-08

### Added

- Add the explicit MongoDB 9.0 dialect and PyMongo 4.18 profile while keeping
  defaults 7.0/4.9. Support the documented array, scalar conversion, date-window,
  densify, validation, index metadata and `$merge` ordering deltas, verified
  against MongoDB 7.0/8.0/9.0. Keep deferred conversions and the unsupported
  wildcard projection subset explicitly rejected in the new dialect.
- Correlate driver retries with one operation ID per execution and a distinct
  request ID per attempt; preserve pool cleanup on cancellation. Resolve SRV
  with PyMongo's public API under profile 4.18, including suffix and TXT
  validation. Keep existing wire, engine SPI, Search and persistence contracts.
- Add the `mongodb9` extra, isolated five-version PyMongo probes and pinned
  real-server CI lanes for 7.0/8.0/9.0.

### Fixed

- Correct `$densify` in 7.0/8.0 as well as 9.0: preserve originals and
  duplicates, synthesize empty explicit ranges, and respect their upper bound.
  Keep native differences for equal bounds and empty partitioned input;
  use global bounds for `full` across partitions. Preserve missing/null originals,
  distinguish missing/null partitions and support composite partition keys.
  Validate literal range types and units even on empty input.
  Preserve the native 7 versus 8/9 outcome when a full-range floating-point
  step cannot advance; raise 5897900 for the latter without an unbounded loop.
- Compare date-window bounds beyond Python's datetime range without changing
  stored dates; preserve native invalid-offset and dateAdd error codes.
  Classify empty and malformed variable names and malformed field paths with
  native error codes and precedence instead of treating them as undefined.
- Reuse equivalent aggregate preparation with its complete namespace/bindings
  and retain direct evaluator guards. Recreate ordinary simple-collation indexes
  in both explicit/implicit directions without canonicalizing storage definitions.
- Recreate the builtin `_id_` through the API with default options and metadata
  roundtrips while preserving its immutable, unique Engine SPI definition.
- Classify conflicting same-name index specifications as 86/IndexKeySpecsConflict
  in both engines; preserve the preexisting catalog after invalid batches.
- Preserve explicit bindings when the direct aggregation evaluator prepares a
  pipeline, including lexical scopes and registry invalidation.
- Preserve legacy preparation callbacks of the public driver execution pipeline
  while correlating retry command events; inspect the callback before acquiring
  resources and never retry an implementation TypeError as a signature fallback.
- Reject reserved aggregation options with `ConfigurationError` under profile
  4.18 before cursor creation or I/O, consistently across both Python facades.
- Fail differential gates on empty suites, configuration rejection,
  unavailable servers, unexpected skips, or an incorrect server version/FCV.
- Compare the numeric BSON type enumeration in native `$densify.range.step`
  type errors independently of order, preserving types, multiplicity, received
  type, message format and every other error field. Keep native fixtures intact.
- Require isolated PyMongo profiles before publishing. Select the latest
  published artifact from PyPI metadata rather than an unpublished Git tag.

Release scope, migration and verification: [release-4.9.0](docs/release-4.9.0.md).

## [4.8.1] - 2026-10-01

### Fixed

- Preserve builtin resource discovery when aggregation extensions override `$lookup`, `$unionWith` or information stages, without executing extension handlers or imposing builtin parsers during preparation.
- Apply `$facet` restrictions through all descendant pipelines, including nested facets and information or `$documents` stages reached through joins. Keep valid joins inside facets supported.
- Reprepare pipelines when their collection, logical scope, address or extension registry changes; preserve original addresses when planners only slice or copy physical fragments. Share pure information-stage parsers between validation and execution.
- Prepare aggregation pipelines recursively before execution so invalid join specifications, variable names and initial-only stages fail consistently on empty, batched and Search inputs. Retain logical stage positions through physical pipeline slicing.
- Bind foreign documents and introspection snapshots by collection across nested `$lookup`, `$unionWith` and `$facet` execution; keep the local current-collection union extension scoped to its enclosing pipeline.
- Write dotted `$lookup.as` paths as nested fields and support collection-independent `$lookup`/`$unionWith` pipelines beginning with `$documents`, including MongoDB 8 namespace validation.
- Apply collation recursively to aggregation comparisons and membership, compiled group extrema, ordered accumulators and window rank ties, and use BSON numeric equivalence and collation keys for groups, window partitions and spill. Keep Decimal128 identity exact at full precision and canonicalize signed zero across spill partitions. Preserve binary subtypes while treating bytes and subtype-zero Binary as equivalent.
- Return the MongoDB-compatible scalar `count` from `$collStats` instead of a nested count document. Pipelines previously using `$count.count` must use `$count`.
- Add regression matrices and real MongoDB 7/8 differential coverage for aggregation context, joins, validation, collation and foreign introspection.
- Load referenced collections and pass their resolver when streaming the
  pipeline after an incremental `$group`. Both async and sync aggregation
  cursors now support subsequent `$lookup` stages with `localField`/`foreignField`
  or `let`/`pipeline`, including multiple lookups across output batches and
  spilled groups. Regression coverage also preserves `$unionWith` after
  `$group` on Memory and SQLite.

## [4.8.0] - 2026-09-27

### Changed

- **Documented minor-version exception:** replace the public legacy CXP
  catalogs, descriptors, handshake and compatibility calculations with
  `mongoeco.cxp.exchange` owner documents and the single CXP evaluator. This
  breaks imports and reporting views from Mongoeco 4.7; the replacement and
  removed surfaces are listed in `docs/cxp-c4-migration.md`.
- Require `cxp[exchange]>=5.0.0,<6`. Mongoeco 4.8.0 uses the
  published CXP 5.0.0 exchange contract.
- Validate the three wire `hello` command aliases before recording connection
  state, and inventory their bounded request and response fields, including
  absent compression and topology claims.
- Report the actual connection peer in the wire `whatsmyuri` response and
  inventory five local wire inspection command field contracts.
- Enumerate all 46 implemented wire commands in wire `listCommands`, including
  nine wire-only handlers; keep the embedded database inventory at 37.
- Preserve the historical legacy compatibility snapshots when exporting the
  current exchange view. Reject unknown telemetry buffer overflow policies
  instead of silently treating them as `drop_oldest`.
- Adopt owner catalog `org.mongoeco:mongodb@1.2.0` with `cxp.catalog`
  spec_version 2, per-element source references and explicit string domains.
  Snapshot and requirements keep spec_version 1 and pin the new catalog hash;
  invalid closed-domain values are rejected before evaluation.
- Correct the owner option catalog: `listCollections.authorizedCollections` and
  `validate.scandata`/`full`/`background` are accepted without changing the
  local operation. `listCommands` now lists them in `acceptedNoopOptions` while
  retaining them in `supportedOptions` as accepted inputs.
- Record `create_index.background` and `create_index.wildcard_projection` as
  accepted no-op API options. The existing type checks and engine-boundary
  tests remain the operational evidence for their limited meaning.
- Describe accepted `createIndexes.indexes[]` fields separately from command
  options in `listCommands`, including aliases and the `background` and
  wildcard-projection fields that are accepted without an engine effect.
- Inventory all 22 accepted `createIndexes.indexes[]` fields with their
  conditions, alias relationships, no-op status and positive/negative parser
  cases; keep this operational surface distinct from CXP deployment claims.
- Inventory the 71 advertised top-level options of 22 database commands.
  Verify the four accepted no-op options with bounded positive and wrong-type
  cases and fifty effective options with scoped positive and negative cases.
  For 17 additional `comment` options, verify the explicit session metadata
  and `system.profile` behavior through API and wire with profiling enabled
  and disabled. All 67 effective options now have scoped oracles.
  Clarify that top-level `aggregate.batchSize` limits wire `firstBatch` but is
  ignored by direct `database.command()`, where `cursor.batchSize` controls
  local prefetch.
- Propagate top-level `explain.comment` and `explain.maxTimeMS` into supported
  explained commands, with explicit inner values taking precedence; reject an
  invalid outer `maxTimeMS` even when an inner value is valid.
- Verify all eight remaining `find` command options on Memory and SQLite
  through direct API and wire execution, including result shaping, hint
  planning, variable binding, deadline routing and invalid-input rejection.
- Verify `count` and `distinct` query, hint and deadline behavior, plus count
  skip and limit. SQLite count now passes hints to its SQL planner, interrupts
  expired SQL, and applies skip and limit in its Python fallback.
- Verify admin command scaling, privilege visibility, selected dbHash inputs,
  explain verbosity, profile threshold and live operation cancellation on
  Memory and SQLite through direct API and wire execution.
- Verify `aggregate.allowDiskUse`, `hint`, `let` and `maxTimeMS` through direct
  API and wire execution. Aggregate explain now checks the supplied deadline
  before and after planning instead of merely surfacing it in the report.
- Verify the remaining write command options through direct API and wire
  execution: batch ordering, expression bindings, array filters, document
  validation bypass, index deadline and find-and-modify selection controls.
  Memory and SQLite now enforce find-and-modify update deadlines before
  mutation and before commit, rolling back a late timeout. SQLite includes
  worker queue wait in that deadline.
- Preserve command-level `comment` in explicit session metadata after nested
  operations, including admin reads and writes. Keep `system.profile`
  observation conditional on profiling being enabled.
- Do not advertise wire compression in `hello` or its aliases: the proxy does
  not support `OP_COMPRESSED`. A PyMongo client configured for zlib can now
  continue uncompressed after the handshake. `WireSurface.compression` remains
  accepted without transport effect.

## [4.7.0] - 2026-09-13

### Removed

- **Ruptura deliberada:** MongoEco elimina por completo el engine SPI v1 en
  una version minor. Desaparecen la deteccion por shape, el adapter legacy, sus
  primitivas CRUD/Search, flags, callbacks, fallbacks, exports y entradas del
  catalogo de deprecaciones. Los engines deben declarar y cumplir SPI v2; no
  existe shim de compatibilidad.
- SPI v2 es el unico engine SPI publico estable. Esta release no publica otro
  contrato de engine.

### Changed

- Los informes de benchmark ahora fallan si `--subject-root` no es el paquete
  Mongoeco realmente importado, registran el origen de ese modulo y omiten el
  diagnostico de spill en adapters que no acreditan esa capacidad propia. Las
  opciones de tuning se adaptan a la firma real del engine historico sin
  atribuirle capacidades que no puede controlar.
- Los indices TTL Memory mantienen vencimientos en una agenda persistente
  ordenada y ligada al mismo root MVCC que sus buckets. Una purga sin fechas
  vencidas no visita documentos; arrays, aplazamientos, eliminacion del campo,
  filtros parciales variables y rollback conservan revalidacion y aislamiento.
- SQLite mantiene una agenda TTL persistente y versionada que selecciona solo
  vencimientos debidos. Escrituras y DDL la actualizan atomicamente; bases
  anteriores se reconstruyen al conectar y una version futura se rechaza sin
  mutar el fichero. Los filtros parciales se revalidan bajo el scope de
  escritura, por lo que su dependencia temporal no queda congelada en la
  agenda.
- Memory representa documentos, orden de insercion y buckets secundarios con
  raices persistentes compartidas. Abrir una transaccion deja de copiar las
  filas y pertenencias de indice; cada mutacion reemplaza solo los caminos y
  buckets afectados. El commit prepara y publica exclusivamente las bases y
  namespaces de su write-set; `rename` conserva ambos nombres como una sola
  publicacion y un fallo de preparacion no sustituye ningun root vivo. SPI v2
  no cambia.
- Los snapshots de lectura Memory capturan versiones estables y materializan
  resultados por demanda fuera del lock. La proyeccion precede a la copia
  publica, los decoders personalizados conservan una salida propia y cerrar,
  agotar o cancelar libera las referencias retenidas; el sort bloqueante sigue
  reuniendo sus candidatos antes de la primera fila.
- Los diagnosticos MVCC Memory contabilizan transacciones y lecturas activas,
  referencias, versiones sustituidas y una estimacion deduplicada del suelo de
  bytes Python retenidos. La metrica declara que excluye HAMT, buffers nativos
  y payloads opacos, y vuelve a cero tras liberar la ultima vista.
- La materializacion publica comun construye contenedores una sola vez cuando
  usa dict sin decoders personalizados. Conserva la conversion BSON completa
  antes de los efectos de codec, la propiedad de resultados y el fallback de
  dos fases para clases/registros personalizados y BSON opcional ausente.
- Los cursores conservan la operacion de lectura ligada y evitan preparar su
  semantica dos veces en el scan normal. Cada stream reutiliza la proyeccion
  y sus rutas compiladas, manteniendo errores diferidos, contexto y propiedad
  independiente de los resultados, sin cambiar SPI v2.
- Los snapshots de los engines propios reconocen que sus fuentes ya entregan
  arboles independientes y evitan repetir una copia profunda al cruzar la
  frontera del snapshot. `ReadSnapshot` conserva la copia defensiva por
  defecto para engines y adapters externos; el fast path es privado y no
  cambia SPI v2 ni permite publicar buffers prestados.
- SQLite reutiliza catalogos internos de solo lectura por conexion y conserva
  copias publicas mutables. Detecta cambios de indices desde otros clientes o
  procesos; planificacion y lectura comparten una vista SQLite para no usar
  indices eliminados entre ambas fases. Las transacciones de usuario conservan
  su ownership y los valores BSON no compartibles mantienen copia defensiva.
- Memory selecciona candidatos de indices secundarios antes de enumerar la
  coleccion en scan, count, update y delete. Conserva el orden de insercion
  mediante raices ordenadas persistentes ligadas a cada bucket y a la vista de
  almacenamiento, incluidos rollback, transacciones, TTL y rename. Una
  igualdad con limite obtiene solo el prefijo natural necesario sin ordenar
  todos los candidatos; los filtros residuales siguen aplicandose.
- El cliente conserva un unico adapter SPI validado y lo propaga a sus bases,
  colecciones y clones internos. Evita validar el mismo engine y registrar el
  mismo consumidor de cambios por cada wrapper; dos clientes siguen teniendo
  lifecycles independientes y SPI v2 no cambia.
- Las mutaciones documentales Memory reemplazan el snapshot completo de
  rollback por un journal de entradas y pertenencias de indice modificadas. Los
  fallos restauran storage, buckets, ordinales y alta de coleccion sin repetir
  el helper fallido; DDL y el inicio MVCC conservan su estrategia anterior.
- Memory reutiliza normas de coseno y selecciona top-k vectorial antes de
  materializar resultados, conservando el desempate publico y la busqueda
  exacta. La cache compartida de consultas tiene admision por bytes estimados;
  un hit del indice evita volver a decodificar la coleccion completa. Los
  commits transaccionales invalidan solo las bases y colecciones de su
  write-set, conservando calientes los indices materializados ajenos. Otra LRU
  acota por bytes estimados los indices vectoriales completos; si no admite o
  expulsa uno, la consulta lo reconstruye sin cambiar su resultado. Los top-k
  grandes puntuan la matriz por bloques y conservan solo los ganadores, con
  fallback compatible para scores NaN.
- SQLite prepara los bulk por bloques de documentos y bytes estimados, con un
  solo trabajo de preparacion en vuelo por operacion. Elimina las tareas por
  documento, conserva contexto y precedencia de validacion, y permite progreso
  de otras operaciones entre bloques sin introducir commits parciales nuevos.
  Una admision FIFO compartida por executor acota los trabajos fisicos al
  numero de workers y mantiene el permiso tras cancelar hasta que termina la
  llamada ya enviada.
- La estimacion de bytes de lotes SQLite visita una sola vez los contenedores
  compartidos o ciclicos, pero no mantiene identidades para escalares
  inmutables. Conserva una estimacion conservadora y reduce el coste por fila
  sin convertir el objetivo de lote en un limite publico. Los scans SQL sin
  proyeccion que usan el codec propio derivan esa reserva del payload ya leido
  y evitan un segundo recorrido completo; fallbacks y codecs personalizados
  conservan el calculo estructural.
- Las agregaciones bloqueantes sin spill comprueban el limite documental
  existente leyendo como maximo `limite + 1` filas. Un rechazo cierra el cursor
  fuente y ocurre antes de cargar colecciones referenciadas; el error y la
  semantica publica de `allowDiskUse` no cambian.
- Cuando `$group` es el primer stage bloqueante tras el pushdown, aggregation
  consume la fuente por lotes finitos y actualiza directamente su estado de
  acumuladores. El prefijo streamable conserva ventanas globales, el caso sin
  spill sigue leyendo como maximo `limite + 1` y el cursor se cierra al agotar,
  fallar o alcanzar un limite; ya no se retiene la lista completa de entrada.
  Con spill configurado, el estado pasa a un hash externo recursivo solo cuando
  los grupos vivos superan el umbral; entradas grandes de baja cardinalidad no
  pagan I/O. Cada particion limita sus claves distintas y una salida ordenada
  por primera aparicion se entrega por demanda. Preserva acumuladores sensibles
  al orden y limpia todos los temporales tras exito, error, cancelacion o
  consumo parcial. Los acumuladores cuyo propio resultado crece siguen fuera de
  una cota de bytes.
  SQLite incorpora el mismo opt-in `aggregation_spill_threshold` de Memory y
  los adapters de benchmark lo propagan realmente; el valor por defecto sigue
  siendo `None`.
- `$lookup` simple usa un indice hash efimero y acotado por la politica de
  materializacion para evitar el producto local por foreign. Conserva igualdad
  BSON, orden y duplicados observables; collation, pipelines, dialectos
  personalizados, tipos no cubiertos y saturacion degradan al nested loop
  existente. La construccion y comparacion comprueban el deadline por bloques;
  `explain()` publica la estrategia candidata y su fallback.
- El deadline de aggregation alcanza ahora los bucles internos de los runtimes
  compilado e interpretado, sort/top-k, spill, group/bucket/window,
  transformaciones y stages expansivos. Los checkpoints cooperativos acotan a
  256 pasos el trabajo Python adicional entre comprobaciones, sin presentar las
  primitivas indivisibles ni el budget documental existente como limites duros
  de tiempo o memoria.
- El sort externo limita cada fusion a 32 runs de lectura y usa pasadas
  intermedias cuando hay mas temporales. Evita abrir un fichero por chunk a la
  vez y limpia runs originales e intermedios ante exito o fallo. Su merge
  entrega un iterador y el cursor lo consume directamente despues de `$group`,
  incluidos stages streamables posteriores; cerrar un resultado parcial libera
  todos los runs sin construir otra lista completa de salida. Cuando `$sort` es
  el primer bloqueante elegible, el cursor alimenta ese spool directamente por
  paginas y cada run mantiene como maximo el umbral configurado, incluso sin un
  `batchSize` publico. La expansion dentro de una pagina, los valores crecientes
  de acumuladores y otras fronteras bloqueantes no se presentan como memoria
  total acotada.
- Los informes de benchmark usan un schema v2 con commit/dirty, hashes del
  harness y dataset, configuracion y versiones efectivas del entorno. El
  comparador rechaza escenarios ausentes, metricas invalidas y bases
  incompatibles, y puede fallar ante una regresion wall-time por encima de un
  umbral calibrado. Cada tarea incorpora la huella incremental de su resultado;
  las repeticiones, los adapters sync/async y el baseline deben conservarla.
  Los workloads exactos fijan toda la salida ordenada; ANN declara un oraculo
  mas estrecho de cardinalidad, shape y unicidad sin congelar vecinos
  aproximados validos. El pico RSS se muestrea durante cada operacion en vez de
  inferirse solo de sus extremos, con resolucion declarada en el artefacto. Un
  diagnostico de agregacion separa grupos de baja y alta cardinalidad, consume
  solo la primera fila y registra umbral, expectativa de spill y candidatos de
  plan para medir coste y memoria del camino particionado.

### Fixed

- El cursor de agregacion selecciona un unico stream fisico mediante un
  iterador diferido no-generador. Abandonar una lectura parcial ya no deja dos
  generadores async compitiendo por cerrar el mismo stream durante
  `shutdown_asyncgens()`; el cierre durante la apertura conserva un solo owner
  y libera el delegate exactamente una vez.
- Las claves internas de indices normalizan datetimes a UTC y precision BSON.
  Memory retira la membresia anterior de un indice partial aunque una expresion
  temporal ya no sea verdadera, evitando buckets obsoletos al reemplazar o
  borrar documentos que entraron con otra representacion o reloj.
- El supervisor de snapshots deja de cancelar un cleanup activo cuando supera
  su umbral interno: conserva la obligacion hasta cierre o fallo y registra la
  presion. Los snapshots Memory usan una transicion terminal inmediata sin
  crear una tarea por cierre; las fuentes async externas mantienen timeout,
  supervision y primer error.
- SQLite revalida documentos e indices TTL antes de borrar candidatos y
  restaura documentos e indices cuando falla una purga. `count_documents`
  purga tambien fuera de transacciones y respeta el reloj de la operacion.
- Los scopes de escritura SQLite conservan ownership por conexion, incluidos
  los savepoints de mantenimiento anidado. Un rollback fallido impide confirmar
  estado parcialmente restaurado; los errores de cleanup no sustituyen al
  error original. El cierre no confirma escrituras inconclusas mediante el
  mantenimiento administrativo de la misma conexion.
- SQLite reutiliza consumidores de outbox vigentes sin reescribir su registro
  antes de cada operacion. Evita que un cambio de segundo del reloj invalide
  el snapshot de una transaccion y provoque `SQLITE_BUSY_SNAPSHOT` al escribir.
  La comprobacion sigue leyendo checkpoint, owner, durabilidad y caducidad
  persistidos; las altas o cambios reales y el heartbeat conservan su ruta.
- Memory comprueba las clausulas residuales de un prefiltro vectorial parcial
  antes de seleccionar resultados. `explain()` conserva esa misma comprobacion
  y deja de contar como coincidencias los documentos que no pasan el filtro.
- SQLite entrega scans mediante trabajos de lectura por lote, sin polling de
  10 ms ni workers retenidos mientras el consumidor esta pausado. Cada trabajo
  restaura el binding de conexion y conserva el contexto del scan. La limpieza
  fisica sigue siendo responsabilidad del lector tras cancelar la espera.
  Disconnect no bloquea el event loop esperando el lock de un fetch activo.
  Los fallbacks sin ordenacion ceden capacidad tras examinar como maximo 256
  filas aunque no produzcan resultados, y los planes hibridos ejecutan solo el
  residual Python declarado despues de su prefiltro SQL.
- Las lecturas SQLite sin ordenacion conservan su vista ante writes posteriores
  en una conexion compartida, tanto en `:memory:` como en transacciones. Los
  diagnosticos exponen la retencion de esas capturas y los fallos de cierre;
  la captura inicial no se presenta como memoria total acotada.
- Los cursores sync comparten posicion y buffer entre iteracion, `first()` y
  `to_list(length=...)`, sin saltar documentos ya precargados. El consumo con
  longitud usa lotes y deja de cruzar el runner una vez por documento.
- Memory preserva las escrituras ordinarias reconocidas al confirmar otra
  transacción. Los commits de solo lectura no reinstalan snapshots; CRUD,
  administración de namespaces e índices y purgas TTL participan en la misma
  generación de publicación, independientemente de la emisión de eventos.
- Memory prepara el sucesor del outbox antes de confirmar documentos, índices
  y secuencias. Los fallos de preparación revierten la mutación, y los callbacks
  de entrega se ejecutan fuera de esa frontera. Se rechazan las vistas de
  publicación desancladas o mezcladas y la reentrada transaccional durante una
  publicación parcial.

## [4.6.1] - 2026-09-12

### Changed

- La dependencia de CXP pasa a `cxp>=4.1.0` y la resolución controlada de CI
  prueba 4.1.0. Conservamos la fachada y los contratos heredados sin requerir
  el extra `exchange`. La fixture SQLite histórica de MongoEco 4.5.0 mantiene
  sus dependencias originales para preservar su reproducibilidad.

### Fixed

- La finalización de cursores sync ya no puede autobloquearse si el recolector
  libera un cursor mientras se comprueba el estado del hilo auxiliar. El
  cleanup abandonado se difiere siempre, la reentrada se rechaza de forma
  determinista y el cierre async concurrente comparte una única transición.
- El cierre del cliente despierta change streams y esperas de pool, aborta las
  sesiones que posee, detiene el monitor sin autorreferencias y descarta
  conexiones tras timeout, cancelación o respuesta wire inválida.
- SQLite cancela los productores de scan antes de apagar su executor y deja de
  gastar un segundo worker esperando la cola, evitando el deadlock con un solo
  worker y un cursor todavía vivo.

## [4.6.0] - 2026-08-17

### Added

- `mongoeco.compat` publica un catalogo de deprecaciones versionado, tipado y
  validado por JSON Schema. El recurso se distribuye en wheel/sdist y distingue
  retiradas decididas de elementos todavia `decision-pending`.
- Un manifest semantico reproducible captura exports, firmas, defaults, tipos,
  async, DTO, protocolos, contratos y recursos publicos. Su comparador
  clasifica adiciones, retiradas y cambios de firma, default, tipo, schema o
  revision manual; CI aplica `--check` contra el wheel instalado.
- Una fixture SQLite creada con el wheel oficial 4.5.0 conserva BSON, indices,
  Search, outbox y checkpoints. El generador fija dependencias, normaliza el
  unico timestamp operacional y registra artefacto, runtime y SHA-256 para
  probar compatibilidad persistente por separado de la API Python.
- `python -m mongoeco.conformance package.module:factory` expone el runner
  publico mediante una CLI fina con perfiles, JSON/human, fichero, cleanup,
  timeout, validacion de schema y codigos de salida estables.
- ADR-016 selecciona una transicion cohesiva hacia 5.0. Las propuestas SPI v3,
  `search-v2`, adapters versionados, guia de migracion y roadmap definen una
  minor opt-in antes de retirar contratos; no publican aun esos contratos.
- Las distribuciones son PEP 561: incluyen `py.typed`, declaran
  `Typing :: Typed` y CI ejecuta fixtures consumidoras positivas y negativas
  con mypy estricto contra el wheel instalado.
- Un engine canario independiente implementa SPI v2 importando solo
  `mongoeco.engines`. Su smoke de artefacto y una comprobacion AST bloquean
  dependencias accidentales de Memory, SQLite o modulos privados.
- El informe `mongoeco-conformance-report/v1` dispone de JSON Schema Draft
  2020-12 publico, versionado y distribuido. El schema valida estados globales y
  por check, y mantiene una fixture de compatibilidad v1.
- Hypothesis genera pipelines Search/provenance acotados y compara oraculo
  optimizado/reference, Memory/SQLite y sync/async, incluidos errores,
  writeback y change events. CI usa un corpus rapido y el workflow periodico
  `Contract fuzz` conserva una exploracion profunda.
- Las guardas de coste fijan reglas, ownership, residuals, candidatos, scans y
  dominios de metricas sin depender de tiempos absolutos.
- El diferencial real MongoDB 7/8 incorpora `$project`, `$set`, `$addFields`,
  `$unset`, `$replaceRoot`, `$replaceWith`, `$unwind`, `$group`, `$facet`,
  `$lookup`, `$unionWith` y `$merge`; los casos pendientes de captura golden se
  distinguen explicitamente del corpus ya obtenido de un servidor real.
- Search usa `RuntimeDocumentState` para separar documento BSON, metadata y
  campos virtuales. `$unwind`, `$group`, `$facet`, `$lookup`, `$unionWith`,
  proyecciones y writeback aplican reglas explicitas de provenance; el sidecar
  con NUL queda limitado al adapter SPI v1 deprecado.
- Un planner Search inmutable modela efectos de cardinalidad, orden, metadata y
  writeback, dominio de stage, reglas aplicadas, rechazos y ownership por fase.
  Ejecucion y `explain()` consumen el mismo plan y un modo reference interno
  prueba resultados, collectors, errores, writeback y eventos con semilla
  reproducible en Memory/SQLite y sync/async.
- Las trazas Search declaran estado, fases, metricas con dominio, exactitud,
  origen y disponibilidad, degradaciones con codigo estable y detalles fisicos
  aislados bajo `engineDetails`. Los campos planos siguen como aliases 4.x.
- El kit de conformidad emite el schema JSON estable
  `mongoeco-conformance-report/v1`, distingue `passed`, `failed`, `error` y
  `not-applicable`, prueba batches declarados y publica factories deterministas
  para contextos, snapshots, outcomes, cancelacion, change delivery y Search.
- El planner SQLite expone un contrato tipado `sql-exact`, `sql-prefilter` o
  `python`, con SQL, parametros, residual, collectors y ownership explicito de
  filtros, sort y ventana. Los estados contradictorios se rechazan al construir
  el plan y las metricas runtime se agrupan por modo.

### Fixed

- SQLite cierra de forma transaccional todos los handles en construccion si
  falla cualquier fase de `connect()`, incluidos los `PRAGMA`, la validacion de
  schema futuro y la conexion dedicada de change delivery. El engine vuelve a
  estado desconectado reutilizable sin filtrar recursos ni publicar caches
  parciales.
- La fachada publica `ObjectId` declara la misma firma, propiedad `binary` y
  contrato introspectable con o sin el extra PyMongo. El protocolo estructural
  `ObjectIdLike` conserva la interoperabilidad tipada y runtime con
  `bson.ObjectId` sin hacer depender el manifest del entorno instalado.
- Las proyecciones inclusivas de rutas hermanas dentro de un array de
  subdocumentos se compilan ahora como un unico arbol. Los campos del mismo
  elemento ya no se fragmentan en entradas separadas y los arrays independientes
  no se combinan por posicion.
- Aggregation reproduce el orden BSON de MongoDB en proyecciones inclusivas y
  `$merge`, conserva `[]` al recorrer arrays sin valores y materializa
  `includeArrayIndex` de `$unwind` como BSON `Int64`. Con
  `preserveNullAndEmptyArrays`, un array vacio elimina el campo igual que
  MongoDB, sin confundirlo con `null` ni con una ruta ausente.
- El planner de aggregation conserva el orden semantico entre Search y el
  pipeline: `$searchMeta` no recibe optimizaciones del dominio de hits,
  `$vectorSearch` aplica el `$match` downstream despues de top-k y los filtros
  dependientes de highlight o collectors no se adelantan a su metadata.
  Ejecucion y `explain()` consumen ahora el mismo plan inmutable; `$limit: 0`
  valida Search sin materializar hits.
- La metadata privada de Search no forma parte del documento BSON. El alias
  legacy de highlight es ahora un campo virtual con provenance ligada al valor:
  `$merge` no lo persiste tras una proyeccion, pero conserva sobrescrituras y
  copias explicitas del usuario.
- `executionStats` ejecuta Search una sola vez, rechaza indices pendientes y
  separa matches de query, hits retornados, filtrado downstream, candidatos y
  documentos escaneados sin fabricar evidencia de runtime. El trabajo de
  collectors y la salida final tienen dominios propios; toda metrica canonica
  representa tambien su estado no disponible.
- Las capabilities Search declaran operadores y similitudes vectoriales; el
  adapter y el kit de conformidad verifican toda capacidad anunciada.
- Los outcomes SPI v2, cambios confirmados y buckets de facets toman ownership
  defensivo de documentos y valores mutables. Cada consumer recibe un payload
  aislado, los replays parciales conservan solo el sufijo no confirmado y los
  snapshots entregan documentos propios y descartan recursos rechazados.
- La normalizacion reproducible del sdist exige una unica raiz, `PKG-INFO`,
  nombres NFC sin colisiones case-insensitive y ausencia de links. CI compara
  byte a byte dos builds de wheel/sdist y aplica el 99% de cobertura sin
  redondeo.

### Performance

- Se rechazo deliberadamente el prefiltrado SQLite de igualdad indexada con
  residual `$expr`: el benchmark reproducible fue ligeramente peor que el
  baseline Python (0,8529 s frente a 0,8464 s). El fallback se conserva para no
  asumir coste de mantenimiento sin una mejora material.

## [4.5.0] - 2026-08-15

### Added

- Se formaliza `search-v1` como contrato local estable para `$search`,
  `$searchMeta`, highlight y explain. La decision fija semantica de collectors,
  metadata sin colisiones, niveles de explain y la transicion compatible de
  las previews experimentales durante 4.x.
- Search cruza una frontera inmutable `SearchRequest` /
  `SearchExecutionOutcome`, declarada mediante capabilities tipadas. Memory y
  SQLite devuelven hits, metadata, planes de collectors y trazas estables; los
  engines 4.x antiguos quedan aislados en el adapter legacy.
- `$searchMeta` publica count total/lower-bound y facetas simples o nombradas
  con buckets tipados, deduplicacion por documento, traversal de arrays/rutas,
  orden BSON determinista y salida sin hits publicos.
- Highlight usa spans compartidos sobre el valor original, pasajes centrados,
  offsets Unicode en code points y sidecar interno proyectable mediante
  `$meta: "searchHighlights"`, sin sobrescribir campos del usuario.
- `explain()` de Search acepta `queryPlanner` sin ejecucion y
  `executionStats` con una unica ejecucion, incluyendo contrato, collectors,
  highlight, residuals y backend. El default 4.x sigue siendo
  `executionStats`; las previews anteriores permanecen deprecadas.
- SQLite ejecuta count y facets textuales exactos en SQL cuando puede probar
  candidate set y filtros sin residual. `lowerBound` corta en
  `threshold + 1`; mappings dinamicos, tipos/traversal no representables y
  queries no exactas degradan al acumulador semantico compartido.
- Se publica `mongoeco.conformance`, un kit framework-neutral para SPI v2 con
  perfiles de CRUD, outcomes, `OperationContext`, atomicidad compare-and-set,
  reloj inyectado, snapshots, change delivery y Search. El extra
  `engine-testing` aporta el helper pytest opcional.
- Un workflow diferencial semanal, manual o activado por label ejecuta
  escenarios reproducibles contra MongoDB 7.0 y 8.0, siempre con servicio
  versionado y artefactos JSON, JUnit, log y seed.
- El harness incorpora `search_meta_diagnostics` para comparar pushdown y
  fallback en 100, 1.000 y 10.000 documentos.
- Los adapters del harness declaran capabilities por workload. Las matrices
  mixtas registran `SKIPPED` para operaciones no soportadas, en vez de convertir
  una ausencia conocida como Search en mongomock en un falso error de engine.

### Fixed

- La metadata Search usa un sidecar no persistible en vez de nombres de campo
  legales. Lecturas, proyecciones y `$merge` conservan campos `__mongoeco_*` y
  `searchHighlights` existentes; el highlight generado sigue disponible
  mediante `$meta` cuando colisiona el campo publico legacy.
- Matching textual, ranking, highlight y SQLite FTS5 comparten semantica
  any-term para queries con varios terminos. Highlight informa solo los
  terminos presentes en cada valor, sin exigir que todo el query aparezca en
  un unico escalar.
- `$searchMeta` deja de recibir pushdown de `$limit` o `$match` del dominio de
  hits, y los filtros dependientes de highlight no se adelantan a la generacion
  de metadata. Los filtros Search conservan dialecto, collation, `let` y reloj
  de operacion en Memory y SQLite.
- Las capabilities Search nacen desactivadas y el adapter las aplica; los
  engines incluidos declaran explicitamente collectors, highlight y explain.
  Los DTO publicos rechazan counts, facetas, pasajes, planes y trazas imposibles
  y conservan propiedad defensiva de documentos anidados.
- `executionStats` expone una traza normalizada sin descartar diagnosticos
  nativos del engine. `$searchMeta` informa el plan de collectors realmente
  ejecutado y `queryPlanner` sigue sin ejecutar la consulta.
- El pushdown de facetas SQLite posee ahora un savepoint y conserva el estado
  transaccional circundante, evitando que un collector de lectura rompa la
  siguiente escritura o limpieza.
- La conformidad de engines limpia cada namespace aislado, prueba todas las
  capabilities Search declaradas, refuerza CAS concurrente, snapshots y
  change delivery, e informa por separado los fallos de cleanup.
- Los filtros diferenciales sin casos y los fallos de engine en benchmarks
  devuelven ahora un codigo no cero. La publicacion etiquetada queda bloqueada
  por diferenciales MongoDB 7/8 con evidencia exacta del servidor.
- Los updates pipeline que eliminan `_id` temporalmente lo restauran en su
  posicion BSON original, igualando el comportamiento diferencial de MongoDB
  sin alterar la semantica de `modified_count` del pipeline ejecutado.
- El sdist se normaliza de forma atomica antes de publicar para fijar timestamps,
  propietarios, modos, orden y cabecera gzip. Rechaza paths, links, duplicados y
  tipos de miembro no seguros; wheel y sdist son reproducibles byte a byte con
  un mismo `SOURCE_DATE_EPOCH`.

## [4.4.0] - 2026-08-15

### Fixed

- Los cursores `find` sync poseen desde su creacion el mismo cursor async y
  `OperationContext` canonicos. `$$NOW`, filtros, proyecciones, `let` y sesion
  quedan capturados una vez, y `clone`, `rewind`, `explain` y cierre ya no
  recompilan una operacion divergente al consumirla. Sus finalizadores delegan
  el cleanup sin bloquear el lock del runner, evitando el deadlock entre el
  recolector y el helper sync cuando se abandona un cursor parcialmente
  consumido.
- Los documentos BSON internos son profundamente inmutables. Planes, comandos
  y snapshots no pueden cambiar por aliasing despues de cruzar la frontera del
  codec, pero la materializacion publica sigue devolviendo `dict` y `list`
  ordinarios e independientes. La propiedad alcanza tambien `DBRef.id`,
  `DBRef.extras`, scopes de `bson.Code` y el subtipo de `Binary`.
- SQLite separa lease, heartbeat, checkpoints y compactacion de la conexion de
  datos cuando usa un fichero. Un fallo del heartbeat se propaga y evita
  confirmar el checkpoint; la entrega queda formalizada como at-least-once.
  Los consumidores locales incorporan identidad de proceso, owner y TTL para
  evitar colisiones por reutilizacion de `id()` y recuperar registros
  efimeros tras cierres abruptos. El TTL se renueva mientras vive el engine,
  no elimina registros con un lease activo y la serializacion/reanudacion se
  prueba entre procesos, incluido el replay posterior a un crash.
- El supervisor de cleanup de snapshots mantiene un registro acotado. Un
  snapshot cuyo cierre supera el timeout permanece `CLOSING`, no `CLOSED`,
  hasta que el cleanup termina o falla de forma observable. El mismo plazo se
  aplica al agotamiento natural sin romper el fast path sync no suspendente.
- Filtros, proyecciones, updates, pipelines y bindings `let`, tambien desde
  comandos administrativos, cruzan una unica frontera BSON recursiva. Los
  datetimes aware se convierten a UTC y precision de milisegundos sin mutar la
  entrada; `findAndModify` y los explains conservan ademas collation y `let`.
- `update_many` y `delete_many` derivan un ordinal de evento por documento.
  SQLite conserva la identidad `(operation_id, event_index)` despues de
  compactar la outbox dentro de la ventana `maxEntries`, evitando perder
  eventos hermanos, duplicar replays recientes o mantener un ledger sin
  limite.
- SPI v2 exige `OperationContext`, una estrategia de lectura declarada e
  imagenes atomicas en outcomes aplicados. Los engines pueden conservar el
  fallback `scan_find_semantics` publicado en 4.3.0 o declarar snapshots
  explicitos. Las capabilities son la unica fuente de verdad, solo se aceptan
  versiones SPI conocidas y no se sobrescriben mediante flags heredados de
  SPI v1. Engines sin batch nativo degradan a inserciones individuales con
  identidad de evento estable.
- `$merge` publica su outcome para engines externos con
  `change_delivery='none'`; los estados imposibles de outcomes y secuencias de
  commit se rechazan en la frontera comun.
- `ReadSnapshot` cierra fuentes que fallan al crear o avanzar el iterador,
  preserva la excepcion original, verifica politica e identidad y protege el
  cleanup ante cancelaciones repetidas sin introducir suspensiones
  artificiales en la fachada sync.
- `OperationContext` valida sus tipos, congela bindings anidados y es la unica
  autoridad de dialecto, collation, `let` y reloj. MongoEco rechaza planes con
  un contexto divergente y evita renormalizar BSON ya interno.
- La outbox SQLite verifica tipo y hash del payload en replays idempotentes,
  incluso despues de compactar la fila viva. Los outcomes de una transaccion
  abierta pueden diferir la secuencia hasta el commit efectivo.
- El dispatcher SQLite drena todos los lotes confirmados al iniciar la entrega
  y nunca invoca consumidores externos bajo el lock del engine. La identidad
  idempotente usa un hash del efecto completo, tambien para huecos sin payload,
  y el esquema de outbox se migra de forma versionada, atomica y serializada.
  Los leases persistentes serializan cada consumidor entre instancias, esperan
  contencion sin perder solicitudes y protegen checkpoints con una generacion;
  un gate compartido por ruta rechaza ademas la reentrada entre engines del
  mismo proceso y no se retira mientras queden owners o waiters activos.
- La materializacion publica elimina siempre los marcadores privados del codec,
  incluso en documentos y arrays anidados. Los bindings bloquean tambien
  operadores in-place como `|=` y los snapshots aplican un plazo de cleanup
  finito sin dejar excepciones de tareas sin observar.
- Las operaciones y semanticas ligadas rechazan dialecto, collation o variables
  que contradigan su `OperationContext`; el adapter valida igualmente llamadas
  SPI realizadas mediante keywords, sin depender de indices posicionales. El
  binding reutiliza planes equivalentes y recompila cuando cambia una entrada
  semantica, sin volver a normalizar valores BSON ya internos.
- La evaluacion de aggregation usa frames explicitos para `ROOT`, `CURRENT` y
  bindings lexicos, evitando que etapas recursivas como `$redact` pierdan la
  raiz al descender. Los snapshots exponen lifecycle y errores de cleanup
  supervisado incluso cuando el cierre supera su timeout.
- CI deriva el artefacto publicado y la base del ratchet desde las etiquetas,
  fija acciones por SHA y usa constraints reproducibles solo durante la
  instalacion controlada. Wheel y sdist se construyen una vez; una etiqueta
  `v*` publica exactamente esos artifacts mediante Trusted Publishing despues
  de superar ambas versiones de Python y verificar etiqueta y version.
- La suite completa de CI se ejecuta contra el wheel inmutable descargado, con
  verificacion SHA-256 y de import desde `site-packages`. El ratchet compara
  diagnosticos Ruff completos entre la etiqueta base y HEAD, por lo que detecta
  tambien regresiones estructurales reportadas fuera de la linea editada.
- Las fronteras privadas SQLite con muchos parametros usan argumentos
  keyword-only y la lectura directa recibe un unico `OperationContext`,
  evitando los nuevos `PLR0917`/`RUF036` sin ocultarlos en el baseline.

## [4.3.0] - 2026-08-12

### Added

- `mongoeco.engines` exporta el contrato publico SPI v2: capabilities,
  `OperationContext`, outcomes tipados y snapshots explicitos. Se anade una
  guia de migracion para engines externos y un contrato ejecutable comun para
  Memory y SQLite.
- El commit log de Memory y la outbox SQLite aplican retencion configurable por
  checkpoints. SQLite persiste consumidores durables y expone diagnosticos de
  secuencia, suelo compactado y entradas pendientes.
- CI incorpora cobertura minima del 99% y un ratchet Ruff que rechaza errores
  introducidos en lineas nuevas sin bloquear por deuda historica ajena.

### Deprecated

- El SPI v1 de engines queda deprecado y emite `DeprecationWarning` una vez por
  clase. `LegacyEngineAdapter` se conserva durante 4.x y se retirara en 5.0.0.

### Changed

- Los engines integrados declaran un SPI v2 mediante `EngineCapabilities` y
  retornan outcomes estables (`MutationOutcome`, `DeleteOutcome`,
  `InsertOutcome` y `MergeOutcome`). Los engines v1 quedan aislados en
  `LegacyEngineAdapter` en vez de dispersar flags privados y `hasattr` por la
  API.
- Cada operacion compilada cruza una sola frontera inmutable
  `OperationContext`, que conserva dialecto, collation, `let`/`$$NOW`, codec,
  sesion y politica de change events. Las lecturas por cursor poseen un
  `ReadSnapshot` explicito con politica y lifecycle cerrable.
- `MemoryEngine` asigna una secuencia monotona al commit efectivo y
  `SQLiteEngine` persiste escritura y change event/hueco en un outbox dentro de
  la misma transaccion. El dispatcher entrega por secuencia, tolera replay y
  usa el journal del hub como checkpoint durable tras reinicios.
- `$merge` delega cada documento en una primitiva atomica del engine: la
  comprobacion de identidad, la politica `whenMatched`/`whenNotMatched`, la
  validacion, los indices y el change event pertenecen a una sola escritura.
- La composicion streaming de `$skip` y `$limit` conserva el orden de los
  stages y produce la misma ventana que la ejecucion materializada.
- Las mutaciones seleccionadas resuelven seleccion, revalidacion, escritura e
  imagenes `before`/`after` dentro de una unica frontera atomica del engine.
  Memory usa el lock de coleccion y SQLite una transaccion de escritura.
- Los cursores con batching mantienen una sola fuente estable hasta agotarla;
  `rewind()` retira la fuente anterior y `close()` libera tambien fuentes
  parciales. Los cursores async de agregacion, metadata y change streams son
  awaitables sin perder su uso directo.
- La publicacion de change events ocurre en el mismo orden que las mutaciones
  confirmadas y antes del profiling. Un fallo posterior del journal no
  reclasifica la escritura como fallida: degrada explicitamente el stream y
  queda visible en `change_stream_state()`.

### Fixed

- `find_one` ya no omite el contexto/snapshot cuando degrada del lookup directo
  al scan, y la normalizacion de collation acepta de forma idempotente un
  `CollationSpec` ya normalizado.
- Los abortos SQLite revierten conjuntamente documento y fila de outbox; las
  transacciones Memory no consumen secuencia ni publican eventos hasta su
  commit. Un replay repetido no duplica eventos ya presentes en el journal.
- La secuencia confirmada sobrevive a la compactacion total de la outbox y los
  inserts idempotentes no consumen huecos de autoincremento. Se rechazan tanto
  consumidores por detras del suelo podado como checkpoints por delante del
  ultimo commit, en vez de fabricar continuidad.
- Los indices de Memory usan claves de igualdad BSON, por lo que numeros
  equivalentes de distintos tipos numericos conservan el mismo resultado antes
  y despues de crear un indice. SQLite degrada a evaluacion Python cuando un
  decimal no puede representarse con seguridad en su pushdown numerico.
- Los hints sobre indices parciales con collation solo son elegibles cuando la
  operacion declara exactamente la misma collation; la inferencia de
  implicacion usa ese mismo comparador.
- Los fallos de fuentes async, raw batches y productores SQLite cierran la
  fuente exactamente una vez y conservan la excepcion original, incluso tras
  producir un lote parcial.
- `bulk_write` valida y copia `array_filters` durante la preparacion, pero
  delega su unica normalizacion BSON a la frontera comun de compilacion.
- Los upserts de `find_one_and_update` y `find_one_and_replace` publican un
  evento `insert` tambien con `ReturnDocument.BEFORE`; updates y replacements
  sin cambios ya no generan change events.
- Los raw batches dejan de reabrir desde el principio una fuente agotada y los
  cursores con `limit` exacto cierran su fuente sin dejar productores activos.
- La inferencia de indices parciales usa igualdad y orden BSON en vez de
  igualdad Python, y admite valores no hashables en `$in` sin alterar
  resultados por una seleccion de indice insegura. La pertenencia al indice
  respeta tambien la collation declarada por el propio indice.
- El reloj de ejecucion de TTL, creacion de indices y comandos wire queda
  acotado al comando y se restaura al finalizar, sin filtrar estado temporal a
  operaciones posteriores.
- `count` administrativo cruza la misma frontera `OperationContext` que el
  resto de lecturas, conservando dialecto, sesion, variables y reloj.
- `insert_many` comparte el contexto temporal de toda la operacion;
  `update_many(..., upsert=True)` no reentra por la API publica, y `$merge`
  usa primitivas atomicas para reemplazar, fusionar o insertar el destino.
- `findAndModify` construye valor y metadata desde un unico outcome atomico;
  los cursores raw y de agregacion cierran sus fuentes, y el productor SQLite
  aplica backpressure sin bloquear al cancelar o agotar parcialmente.
- El adaptador de write models PyMongo concentra y valida su layout privado,
  con un error de compatibilidad explicito si una version futura lo cambia.

## [4.2.1] - 2026-08-11

### Fixed

- `array_filters` atraviesa una unica vez la misma frontera BSON que los
  documentos persistidos en `update_one`, `update_many`,
  `find_one_and_update` y `bulk_write`, para superficies sync y async. Los
  `datetime` anidados se convierten a UTC naive con precision de milisegundos
  sin mutar el argumento del caller.
- `find_one_and_update` revalida dentro del lock del engine tanto la identidad
  preseleccionada como el filtro original completo. Un competidor que pierde
  una condicion CAS devuelve no-match, no modifica el documento y no publica
  un change event.
- La misma revalidacion atomica cubre `update_one` con `sort` o `hint`,
  `update_many`, `replace_one`, `find_one_and_replace`, `delete_one`,
  `delete_many` y `find_one_and_delete` en Memory y SQLite, preservando los
  documentos legacy sin `_id`.

## [4.2.0] - 2026-08-11

### Added

- Las expresiones de agregacion `$min`, `$max`, `$sum` y `$avg` funcionan en
  proyecciones y updates por pipeline, incluida la semantica distinta de
  operandos array unicos y listas de expresiones.
- `bulk_write` acepta directamente los seis modelos oficiales de PyMongo:
  `InsertOne`, `UpdateOne`, `UpdateMany`, `ReplaceOne`, `DeleteOne` y
  `DeleteMany`, preservando `collation`, `array_filters`, `hint` y `sort`.
- Los cursores async admiten `sort(key, direction)`, consumo incremental con
  `to_list(length=...)` y cierre explicito; la superficie sync conserva paridad
  para esas firmas.

### Changed

- La frontera publica devuelve tipos BSON oficiales de PyMongo, incluidos
  `bson.ObjectId` en documentos y resultados de escritura.
- Todas las entradas de coleccion normalizan `datetime` a UTC naive y precision
  BSON de milisegundos antes de filtrar, agregar o persistir.
- `aggregate()` captura `$$NOW` al crear el cursor, de modo que consumirlo mas
  tarde no cambia el instante del comando.

### Fixed

- Las selecciones internas de escrituras mantienen tipos BSON internos; esto
  evita perder la identidad de almacenamiento en SQLite despues de exponer un
  `_id` publico como `bson.ObjectId`.
- Los modelos bulk oficiales con `pymongo.collation.Collation` se adaptan a un
  documento interno sin acoplar el core a tipos del driver.
- Los `_id` generados mutan los documentos de entrada con `bson.ObjectId` y los
  upserts parciales de `BulkWriteError.details` tampoco filtran IDs internos.
- Proyecciones, filtros parciales de indices y pipelines de change streams
  atraviesan la misma frontera BSON que el resto de operaciones. SQLite
  persiste la metadata de esos indices con el codec reversible.
- La metadata publica de indices, los eventos de change streams y el scope de
  `bson.Code` materializan recursivamente los tipos BSON oficiales; los flags
  BSON `l` y `u` de `bson.Regex` se conservan en round trips.

## [4.1.1] - 2026-08-11

### Fixed

- `MemoryEngine` ya no descarta coincidencias de igualdad en rutas anidadas
  cuando existe un indice sobre esa ruta. La seleccion de candidatos conserva
  las semanticas de indices parciales, sparse, ocultos, multikey y collation.
- Los indices unicos de Memory y SQLite comparan correctamente entradas
  multikey, rutas anidadas que atraviesan arrays, collations e indices
  compuestos; tambien rechazan arrays paralelos en un indice compuesto.
- SQLite valida la unicidad logica por base y coleccion, evitando que un indice
  fisico compartido imponga una restriccion entre namespaces distintos.

## [4.1.0] - 2026-07-26

### Added

- `AsyncMongoClient` y `MongoClient` aceptan `now_factory`, una fuente de hora
  opcional para tests deterministas. Se propaga a bases, colecciones,
  `with_options()`, comandos, cursores, subpipelines y lotes clásicos.
- Los engines locales Memory y SQLite declaran soporte de reloj inyectable. TTL
  se evalúa con el mismo instante de la operación, por lo que puede probarse
  sin esperar al reloj de pared.

### Changed

- `$$NOW` y `$currentDate` resuelven la hora en el borde de cada comando real
  o lote lógico; la hora no se guarda en planes de update cacheados.

## [4.0.0] - 2026-07-26

### Breaking changes (4.0)

- Una referencia a variable `$$...` que no exista deja de convertirse
  silenciosamente en `None`: ahora falla con `OperationFailure` código `17276`.
  Consulte la [guía de migración de la versión 4.0](docs/release-4.0.0.md)
  antes de actualizar.
- Las fechas generadas por `$currentDate` se truncan a milisegundos, que es la
  precisión BSON observable.
- `$$REMOVE.path` se comporta como un valor ausente al calcular campos en
  `$project`, `$addFields` y `$set`, en lugar de escribir `null`.

### Added

- `$$NOW` es efectivo en los dialectos MongoDB 7.0 y 8.0 mediante un contexto
  de ejecución inmutable, UTC naïve y truncado a milisegundos, compartido por
  cada comando real o lote clásico de `bulk_write`.
- `find` y `count_documents` declaran soporte efectivo para `let`; las
  variables inexistentes informan `OperationFailure` código 17276.

### Changed

- Los planes de consulta y de updates por pipeline ya no almacenan bindings;
  éstos viajan exclusivamente por la ejecución. Los cursores, agregaciones,
  subpipelines, comandos de base de datos, wire y evaluadores directos del
  núcleo preservan el mismo contexto.
- `$currentDate` conserva su evaluación por documento, pero sus fechas usan la
  precisión BSON de milisegundos.
- `bulk_write` usa lotes lógicos clásicos de hasta 100.000 modelos y captura
  un `$$NOW` por lote, sin pretender emular `bulkWrite` ni límites BSON.

### Fixed

- `$$REMOVE.path` conserva *missing* sólo al calcular campos de
  `$project`/`$addFields`/`$set`; en expresiones de valor se normaliza a `null`.
  Además, `$$REMOVE` ya no puede filtrarse a `$ifNull` ni a acumuladores.
- SQLite preserva `let` y el contexto temporal al borrar, y el *pushdown* de
  `$search` ya no descarta `$match` con `$expr` dependientes de variables.

## [3.6.0] - 2026-07-05

### Changed

- Los facades publicos (`mongoeco`, `_types`, `mongoeco.api`,
  `mongoeco.compat`, `mongoeco.cxp`, `core.aggregation`, `driver`, `engines`
  y `wire`) resuelven exports bajo demanda, conservando `__all__` y reduciendo
  coste/ciclos de importacion. `mongoeco.types` conserva su contrato de
  agregador solo-imports.
- Los tests de imports y exports publicos ejecutan los subprocess en paralelo
  con salida determinista por nombre de modulo o paquete.
- Los exports raiz de `mongoeco.__all__` se validan tambien con un interprete
  frio por simbolo, cubriendo el caso canonico `from mongoeco import X`.
- Se añaden benchmarks locales de contencion sync y hot paths sync para
  comparar cliente compartido/por worker y medir `find_one`, `update_one` y la
  compilacion de updates sobre workloads fijos.
- `CompiledQuery` y `compile_update_operation` reutilizan plantillas compiladas
  con LRU acotado y valores parametrizados por instancia, evitando recompilar el
  mismo shape sin mezclar literales entre filtros o updates.
- Los tests de change streams usan ventanas `max_await_time_ms` mas cortas en
  esperas negativas, reduciendo cola sin cambiar el contrato publico.

### Fixed

- El profiler evita planificar y construir payloads pesados cuando el profiling
  esta desactivado o la operacion queda por debajo de `slow_ms`; los comandos de
  insert con `deepcopy()` se construyen ahora solo si pueden registrarse.
- Los change streams locales saltan la materializacion de eventos cuando no hay
  watchers ni journal persistente. Las escrituras omitidas dejan un gap
  explicito, y reanudar con un token anterior al gap falla con el error publico
  de token no disponible en vez de saltarse eventos en silencio.
- Los snapshots de rollback del `MemoryEngine` copian contenedores de estado sin
  duplicar todos los documentos, reutilizando la invariante MVCC de documentos
  tratados como inmutables por reemplazo.
- La validacion de unicidad de `_id` evita scans completos en Memory y SQLite,
  incluido `insert_many`, manteniendo los unique secundarios sin cambios.
- `MemoryEngine` usa point lookup por `_id` en `update_one` y `delete_one`
  cuando el filtro lo permite, resolviendo contra la vista MVCC activa dentro de
  transacciones.
- `AggregationCursor` sync agrupa la iteracion por chunks para reducir cruces
  sync/async por documento.
- `MemoryEngine` cachea por instancia la inspeccion de la firma del codec de
  decode e invalida si cambia el codec o su callable `decode`.
- `count_documents` en Memory cuenta sobre documentos internos filtrados sin
  materializar documentos publicos cuando no es necesario.
- El cliente sync reutiliza un helper persistente y lazy solo cuando una llamada
  sync se hace desde un loop activo, permite completar inline operaciones
  cortas de `MemoryEngine` sin sesiones bajo el mismo lock del runner, y evita
  deadlocks si el cierre se solicita desde el propio helper.

### Known Debt

- SQLite mantiene fallback Python O(N) para algunos unique secundarios
  compuestos; queda fuera de este ciclo porque requiere otra pasada sobre los
  indices auxiliares.
- SQLite `find` sin indice puede caer a full-scan con `json_extract` por fila;
  la correccion real pertenece al planner y queda fuera de esta release.

## [3.5.1] - 2026-06-28

### Added

- Se añade un caso diferencial contra MongoDB real para una matriz de filtros
  booleanos que cubre `$or` con campos hermanos, `$and` anidado, `$nor`,
  `$expr` y dotted paths sobre arrays en `find()` y `aggregate()`, junto con
  replay golden local para Memory y SQLite.

### Changed

- Se centraliza la clasificacion de operadores de query y la validacion de
  listas de clausulas booleanas en `mongoeco.core.query_operators`, compartida
  por `$match`, prefilters de search/vector, `$pull`, `$elemMatch`, upserts y
  traduccion SQL.

### Fixed

- Las operaciones basadas en documentos previamente seleccionados validan ahora
  identidad estable por `_id`/storage key en vez de comparar el documento
  completo, evitando falsos `selected document storage mismatch` en rutas como
  `delete_many()`, `find_one_and_delete()`, `update_many()`,
  `find_one_and_update()` y `find_one_and_replace()`.
- `aggregate()` acepta el alias PyMongo `allowDiskUse` ademas de
  `allow_disk_use`, y el mock async incorpora soporte de `bulk_write()` para
  los casos `UpdateOne`/upsert usados por migraciones idempotentes.
- `$match` y los prefilters locales preservan correctamente combinaciones de
  `$or` con campos hermanos, `$expr`, `$and`/`$nor` anidados y dotted paths
  sobre arrays, evitando falsos negativos en aggregation y filtros downstream
  de `$search`/`$vectorSearch`.
- `$pull` soporta condiciones con operadores top-level como `$or`, `$and`,
  `$nor` y `$expr` sobre documentos embebidos, y las rutas posicionales de
  update/projection manejan selectores de array con `$or` y campos hermanos.
- Los filtros con claves de campo no-string fallan o degradan de forma
  controlada en `compile_filter()`, prefilters y upsert seeding, evitando
  `AttributeError` en rutas indirectas de optimizacion.
- La traduccion SQL de nodos booleanos vacios queda alineada con la semantica
  canonica local: `AndCondition(())` es verdadero y `OrCondition(())` es falso.

## [3.5.0] - 2026-06-27

### Changed

- Se añade soporte oficial para el perfil de compatibilidad PyMongo 4.17,
  incluyendo resolucion explicita, deteccion `auto-installed`, snapshots de
  catalogo y matriz de superficie publica contrastada con PyMongo real.
- La matriz de perfiles PyMongo puede generar directamente el resumen estable
  usado como fixture, evitando edicion manual al incorporar nuevas versiones.
- Se centraliza la validacion de documentos seleccionados contra storage key en
  `mongoeco.core.identity`, reduciendo duplicacion entre API, `$merge`, Memory
  y SQLite.
- Se centraliza la atomicidad de escrituras SQLite en un scope interno comun y
  la restauracion de snapshots Memory en scopes de coleccion/runtime, reduciendo
  duplicacion de begin/commit/rollback y snapshot/restore.

### Fixed

- Se alinea la semantica de `_id` en updates/upserts con MongoDB:
  los operadores clasicos y pipeline updates preservan el `_id` final,
  rechazan cambios reales y evitan corrupcion entre documento y storage key.
- Se rechaza `_id` raiz de tipo array en inserts, bulk inserts y upserts,
  manteniendo validos los documentos `_id` con arrays descendientes.
- Las escrituras y borrados seleccionados sobre documentos legacy con `_id`
  raiz de tipo array fallan con `code=53` antes de mutar o eliminar datos.
- Los `writeErrors` de `bulk_write` y comandos admin conservan indice y codigo
  MongoDB al propagar violaciones de escritura sobre `_id`.
- Los replacement updates (`replace_one` y `find_one_and_replace`) reportan
  `code=66` cuando intentan cambiar el `_id`.
- Las escrituras sobre documentos legacy sin `_id` o con `_id` desalineado
  respecto al storage key ya no producen `KeyError`, no inventan `_id: None`
  en replacements, bloquean retargets corruptos y evitan que los lookups por
  la storage key antigua devuelvan o borren un documento con otro `_id`.
- Los borrados directos del engine y las inserciones nuevas ya no pueden operar
  sobre la storage key antigua ni duplicar un `_id` que ya existe en el payload
  de un documento corrupto.
- Las operaciones seleccionadas (`update_many`, `find_one_and_update`,
  `find_one_and_replace`, `delete_many` y `find_one_and_delete`) vuelven a poder
  operar sobre documentos legacy sin `_id` cuando viven bajo la storage key
  estable, mientras `delete_one` y los deletes internos rechazan documentos cuyo
  `_id` del payload no corresponde a su storage key.
- Los updates no-op sobre documentos cuyo `_id` del payload no corresponde a su
  storage key ya no reportan `matched_count=1`; ahora fallan con `code=66` antes
  de aplicar el operador.
- `$merge` valida que el documento target encontrado por `_id` tenga una storage
  key coherente antes de resolver `whenMatched`, incluyendo `keepExisting`, para
  evitar éxitos silenciosos sobre targets corruptos.
- El purgado TTL oportunista valida `_id` antes de borrar, evitando que
  documentos legacy con `_id` raiz array o storage key desalineada desaparezcan
  durante lecturas o escrituras no relacionadas.
- La creacion de indices TTL prevalida los documentos que quedarian expirados:
  si detecta identidad corrupta falla sin registrar parcialmente el indice.
- Las actualizaciones clasicas aplicadas con `UpdateEngine.apply_update` son
  atomicas ante errores runtime: si una instruccion posterior falla, el
  documento de entrada queda intacto.
- La creacion de indices SQLite hace rollback tambien ante errores runtime no
  `IntegrityError` (por ejemplo deadlines durante el backfill), evitando que
  queden metadatos o indices fisicos parcialmente creados en una transaccion
  abierta.
- Las rutas SQLite de update/upsert/delete hacen rollback ante errores runtime
  durante la reconstruccion o limpieza de indices/search, no solo ante
  `IntegrityError`, evitando que un commit posterior persista documentos ya
  modificados o borrados parcialmente.
- Las escrituras SQLite dentro de una transaccion de sesion usan savepoints por
  operacion, evitando que un fallo intermedio deje cambios parciales que luego
  puedan confirmarse con el commit externo de la sesion.
- Las rutas SQLite invalidan caches y metadatos antes de liberar el savepoint o
  confirmar la escritura, de modo que un fallo en callbacks post-escritura no
  deje cambios parciales confirmables dentro de transacciones de sesion.
- El purgado TTL oportunista que se dispara despues de crear un indice SQLite es
  best-effort: si falla tras haberse confirmado el indice, ya no convierte la
  creacion exitosa del indice en una excepcion con cambios persistidos.
- Los rollbacks SQLite limpian caches runtime sensibles (`collection_id`,
  indices fisicos multikey y backends search/vector), evitando que una cache
  adelantada sobreviva a un savepoint o transaccion abortada.
- Los rollbacks y cambios de backend search SQLite limpian tambien las caches
  auxiliares de ranking compound, evitando reusar buckets antiguos si una
  version search vuelve a `0` tras abortar una transaccion.
- Los change streams locales ya no publican eventos de escrituras dentro de
  transacciones abortadas; los eventos se encolan en la sesion y solo se
  publican despues de que el commit del engine haya tenido exito.
- El fast path SQLite de seleccion del primer documento respeta la sesion de
  lectura, evitando fallos al preleer documentos para eventos dentro de una
  transaccion activa.
- Los fallos del hub local de change streams ya no hacen fallar escrituras o
  commits que el engine ya habia completado, evitando resultados ambiguos con
  datos persistidos y excepciones de publicacion.
- Los fallos de profiling y metadata operacional son best-effort y ya no
  enmascaran operaciones completadas ni errores originales del engine.
- Las sesiones cerradas se validan antes de entrar en los flujos publicos de
  cliente, base de datos, coleccion y comandos, evitando que inserts, bulk
  writes, indices o cambios de namespace se apliquen antes de fallar al
  actualizar metadata causal.
- `create_search_indexes()` deshace ahora los search indexes que haya creado en
  la misma llamada si un modelo posterior falla, igualando el comportamiento
  atomico que ya tenia `create_indexes()`.
- `renameCollection` con `dropTarget: true` valida que el origen exista y que
  origen y destino sean distintos antes de borrar el destino, evitando perder la
  coleccion destino cuando el comando acaba fallando.
- La limpieza de profiler tras `drop_database()` es best-effort en Memory y
  SQLite, evitando que un fallo de observabilidad convierta un drop ya aplicado
  en excepcion publica.
- SQLite invalida caches de `drop_database()` antes del commit, de modo que un
  fallo en esa fase revierte la escritura en vez de dejar la base borrada con
  una excepcion publica.
- `insert_many()` mantiene semantica de insert en Memory cuando existe un `_id`
  duplicado en el lote, conserva el documento previo y no ejecuta documentos
  posteriores al fallo; los inserts previos al error publican sus eventos de
  change stream.
- `insert_many()` en Memory trata tambien los duplicados de indices unicos
  secundarios como fallo ordenado del documento actual, alineandose con SQLite
  y publicando los eventos de los inserts previos al error.
- Memory prevalida los documentos de `insert_many()` contra el validador de
  coleccion antes de escribir, evitando batches parcialmente insertados cuando
  un documento posterior falla validacion.
- `MemoryEngine.create_index()` revierte ahora el indice, sus datos auxiliares
  y el registro de coleccion creado implicitamente si falla un paso posterior
  del flujo, evitando que una excepcion deje metadatos de indice parciales.
- Las mutaciones de search indexes en Memory (`create`, `update` y `drop`)
  ejecutan los pasos que pueden fallar antes de alterar el catalogo, evitando
  que un fallo de invalidacion de cache deje cambios aplicados pese a la
  excepcion publica.
- Las mutaciones de search indexes en Memory (`create` y `update`) restauran
  tambien catalogo y caches runtime si falla la marca de indice pendiente tras
  iniciar la mutacion.
- `MemoryEngine.drop_collection()` invalida caches antes de borrar el namespace,
  de modo que un fallo en esa fase no elimina la coleccion mientras la llamada
  publica acaba fallando.
- Las escrituras Memory de documentos (`insert`, `update`, `upsert` y `delete`)
  invalidan caches antes de tocar storage e indices, evitando mutaciones
  persistidas cuando la llamada termina fallando por esa invalidacion.
- Memory restaura ahora el estado de coleccion si falla la codificacion o la
  actualizacion de indices durante inserts, updates, upserts, deletes o purgado
  TTL, evitando documentos persistidos sin indices coherentes.
- Memory protege tambien `drop_index`, `drop_indexes`, `drop_search_index` y
  `drop_collection` con snapshots de coleccion/runtime, evitando catalogos o
  caches parciales si falla una poda o invalidacion intermedia.
- `MemoryEngine.rename_collection()` restaura origen, destino y caches runtime
  si falla un paso intermedio del rename, evitando namespaces parcialmente
  movidos.
- `MemoryEngine.create_collection()` copia las opciones antes de registrar el
  nombre, evitando namespaces fantasma si falla la normalizacion de opciones.
- SQLite marca como asegurados los indices fisicos multikey y backends FTS solo
  despues de que su commit interno haya terminado, evitando caches adelantadas
  si ese commit falla.
- `MemoryEngine` conserva el snapshot MVCC cuando un commit detecta conflicto
  de escritura, evitando que la sesion siga activa sin aislamiento y que
  escrituras posteriores se filtren al storage global.
- SQLite conserva el owner transaccional si fallan `commit()` o `rollback()`,
  y no pierde el savepoint si falla `ROLLBACK TO SAVEPOINT`, evitando sesiones
  activas con estado engine ya limpiado.
- Las sesiones transaccionales de otro cliente/engine se rechazan en Memory y
  SQLite, en vez de ejecutar lecturas o escrituras fuera de la transaccion que
  luego no serian afectadas por `abort_transaction()`.
- Las sesiones de otro cliente/engine se rechazan tambien fuera de transaccion
  en Memory y SQLite, incluyendo lecturas, escrituras, planning y comandos de
  profiling, evitando mezclar ownership y metadata causal entre clientes.
- Los comandos admin estaticos como `ping` y `hello` tambien validan la
  pertenencia de la sesion al engine antes de responder, cerrando rutas que no
  pasaban por el storage engine.
- Los atajos internos de `system.profile` validan ahora la pertenencia de la
  sesion antes de leer, listar, borrar o limpiar entradas del profiler, evitando
  que una sesion de otro cliente acceda o borre observabilidad local.
- Los fallbacks de lectura SQLite, incluido `count_documents()` con filtros que
  requieren evaluacion Python, validan la pertenencia de la sesion antes de
  cargar documentos locales.
- La ejecucion directa de comandos admin ya parseados valida ahora la
  pertenencia de la sesion antes de resolver comandos estaticos, `currentOp`,
  `killOp` o `configureFailPoint`.
- Los stages informativos de aggregation, como `$currentOp`, validan ahora la
  pertenencia de la sesion antes de tomar snapshots runtime del engine.
- `ClientSession.close()` conserva la sesion activa si falla el abort de una
  transaccion pendiente, permitiendo reintentar el rollback en vez de dejar el
  engine con owner transaccional inaccesible.
- `endSessions` en el wire proxy solo elimina una sesion del store despues de
  cerrarla correctamente, evitando perder la referencia si el abort implicito
  falla.

## [3.4.0] - 2026-04-09

### Added

- Controlador local de failpoints de driver para pruebas de runtime con
  `configureFailPoint`, incluyendo fallos retryable, errores transitorios de
  transaccion, timeouts de write concern, timeouts de seleccion de servidor y
  scoping por namespace.
- Reintentos de `with_transaction()` a nivel de cliente ante errores
  transitorios del callback o del commit, con eventos de monitorizacion
  coherentes para los intentos del driver.
- Proyeccion estricta `mongoeco.compat.export_mock_safe_profile_catalog()` para
  tooling de mocks/tests sobre el capability model canonico CXP.
- Baseline diferencial local con fixture golden y tests de replay para comparar
  Memory y SQLite contra casos derivados de MongoDB real.
- Stages locales de introspeccion de aggregation, incluyendo `$currentOp`,
  `$indexStats`, `$planCacheStats` y `$listSessions`.
- Soporte ampliado de aggregation con `$redact` y operadores/acumuladores de
  ventana avanzados.
- Nuevas capacidades locales de `$search` y `$searchMeta`: count/facet,
  metadatos `includeMeta`, facets tipados para boolean, ObjectId y UUID,
  highlight `maxNumPassages`, regex flags/options, wildcard/autocomplete
  enriquecidos, fuzzy autocomplete y semantica clasica `$text` con frases,
  exclusiones e indices textuales hinted.
- Mejoras de `$vectorSearch` y explain de retrieval: orden determinista,
  fuentes de prefiltrado hibrido, pruning summary, retention ratios y paridad
  estable entre Memory y SQLite.
- Compatibilidad administrativa de indices para `background`,
  `wildcardProjection`, `min`, `max` y `bucketSize` como metadata local
  validada.

### Changed

- Se regeneran snapshots de compatibilidad y catalogos CXP para reflejar la
  surface real de search, vector search, `searchMeta`, indices y runtime local.
- Se endurece la ordenacion determinista de resultados empatados en search y
  vector search para que Memory y SQLite tengan resultados reproducibles.
- Los eventos de monitorizacion del driver incluyen metadata mas rica en
  refresh de topologia, seleccion fallida, failpoints y planes de ejecucion.
- La documentacion de search/vector aclara ratios de retencion, fuentes de
  prefiltrado, semantica de `searchMeta` count/facet y fronteras de negociacion
  CXP.

### Fixed

- Se corrigen ramas de cobertura y paridad en search/vector, incluyendo regex
  analizado, fallback SQLite, facets tipados, orden estable y explain
  determinista.
- Se valida la pertenencia de documentos a indices virtuales durante expiracion
  TTL para evitar que el purgado use metadata incompatible.
- Se estabiliza la exposicion de failpoints y writeConcernTimeout en comandos
  de insert y rutas de driver, preservando monitor events esperados.

### Quality

- Se anade smoke de contrato publicado contra PyPI para `3.3.0` y se deja la
  release `3.4.0` preparada con version bump y validacion de snapshots.
- La suite de tests y coverage de la release se mantiene cerrada en `100%`
  segun la validacion local de `3.4.0`.

## [3.3.0] - 2026-04-08
### Added

- Integracion con `cxp>=3.0.0` como base canonica de contrato para
  `database/mongodb`, manteniendo `mongoeco.cxp` como fachada controlada y
  `mongoeco.compat` como proyeccion.
- Exportes publicos de CXP por operacion y capability con metadata de
  telemetria canonica (`spans`, `metrics`, `events`) consumible por tooling
  sin heuristicas de nombres.
- Proyeccion de telemetria del driver con atributos canonicos de recurso
  (`cxp.resource.name`, `cxp.resource.kind`) para snapshots comparables entre
  providers.
- Cierre de metadata publica `mongodb-platform` para
  `collation`/`persistence`/`topology_discovery` en capas de
  capabilities/operations/profiles con cobertura de tests.

### Changed

- `mongoeco.compat` delega la exportacion de `profiles`,
  `profileSupport` y `operations` a los exports canonicos de `mongoeco.cxp`,
  evitando drift entre superficies.
- Se limpia la surface publica 3.x retirando aliases legacy de root y
  reforzando una forma CXP-first mas explicita.
- Se amplia el subset local de busqueda textual (`$text`) y las validaciones
  de metadata de indices en `memory` y `sqlite`, con explicaciones mas ricas.

### Quality

- Suite de tests y coverage cerradas a `100%` en `src/mongoeco`.

## [3.2.0] - 2026-04-06
### Added

- CXP pasa a actuar como fuente canonica del capability model publico para
  `database/mongodb`, y `compat`, `explain()` y la narrativa publica se
  proyectan ya desde ese modelo en vez de mantener fuentes paralelas.
- `mongoeco` expone ahora su contrato publico en vocabulario canonico de CXP
  para `database/mongodb`, sin asumir responsabilidades de provider ni de
  resolucion de instancias.
- El catalogo local `database/mongodb` canoniza ahora tambien operaciones
  publicas de primer nivel (`find`, `insert_one`, `update_one`,
  `aggregate`, `watch`, `with_transaction`, etc.) para que los snapshots CXP
  puedan declarar bindings interoperables y no solo capabilities gruesas.
- El export publico de compatibilidad incluye ya un bloque top-level `cxp`, y
  `local_runtime_subsets` queda como proyeccion legacy derivada del modelo
  canonico, no como fuente primaria de verdad.
- `find(...).explain()` y `aggregate(...).explain()` exponen ya un bloque
  top-level `cxp` para dejar visible que capability publica de
  `database/mongodb` se esta ejerciendo.
- Los snapshots CXP publican ya bindings de operaciones publicas por
  capability, y `aggregation` expone ademas metadata estructurada del subset
  real soportado (`supportedStages`, expresiones y acumuladores) en vez de
  fingir soporte total del lenguaje de agregacion.
- El subset local de `$search` soporta ahora tambien `equals`, `range`, `in`,
  `regex` y `phrase.slop`, manteniendo `MemoryEngine` como baseline semantico
  y `SQLiteEngine` como pushdown/fallback honesto segun el shape real.
- `$vectorSearch` deja mas visibles sus knobs y metadata publicas de producto:
  `similarity`, `numCandidates`, `minScore`, `vectorSearchScore`, residual
  filter y exact fallback diagnostics.
- La documentacion publica gana ahora ejemplos ejecutables bajo `examples/`,
  guias cortas de casos de uso, comparativas frente a MongoDB real y
  `mongomock`, y una narrativa de release ya ordenada por capabilities
  canonicas.

## [3.1.0] - 2026-04-04

### Added

- El catálogo de compatibilidad exporta ya una matriz separada de
  `database_command_options`, para declarar la surface efectiva de
  `database.command(...)` y del proxy wire dentro del alcance soportado
  de `MongoDB 8.0` y `PyMongo 4.x`.
- El catálogo de compatibilidad exporta ahora también `database_commands`,
  un inventario declarativo de los comandos crudos soportados, su familia
  administrativa y si forman parte de la surface wire local.
- `listCommands` expone ahora también metadatos observables del producto por
  comando (`adminFamily`, `supportsWire`, `supportsExplain`,
  `supportsComment`, `supportedOptions`, `note`) para tooling e
  introspección local.
- La surface administrativa local añade ahora `dbHash` tanto en
  `database.command(...)` como en el proxy wire, y `serverStatus`
  incorpora contadores embebidos y resumen de profiling para observabilidad
  local.
- El runtime embebido añade ahora `currentOp` y `killOp` con semántica local
  y best-effort, visibles tanto desde `database.command(...)` como desde la
  surface wire administrativa.
- La agregación local soporta ya `$densify`, `$fill` y `$merge` en su subset
  documentado, y los pipeline-style updates quedan cerrados end-to-end también
  en las rutas administrativas de `update` y `findAndModify`.
- El runtime embebido soporta ya un subset geoespacial local y explícito:
  `$geoWithin`, `$geoIntersects`, `$near`, `$nearSphere` y `$geoNear`
  sobre datos `Point` GeoJSON o pares legacy `[x, y]`. En `SQLiteEngine`
  esa semántica queda visible como fallback Python honesto, con
  `pushdown_hints` específicos en `explain()`.
- El runtime embebido soporta ya un subset local explícito de `$text`
  clásico con `textScore`, proyección `$meta`, ordenación por score y
  `explain()` consistente entre API directa, engines y proxy wire.
- El runtime local de `$search` amplía ya su subset documentado con
  `autocomplete`, `wildcard` y `compound`, manteniendo `autocomplete`
  empujable a FTS5 en `SQLiteEngine` y dejando `wildcard` y `compound` como
  fallback Python explícito cuando no hay una traducción honesta a backend.
- La surface básica de `find` queda cerrada también para proyección avanzada
  en su subconjunto local útil (`$slice`, `$elemMatch` y proyección
  posicional), incluyendo `database.command(...)`.
- La agregación local soporta ya también `$collStats` como stage inicial de
  introspección.

### Fixed

- El executor wire valida ya de forma temprana que el nombre del comando
  sea un string no vacio, devolviendo un `OperationFailure` estable en
  vez de dejar que requests malformed fallen mas tarde en routing o
  ejecucion.
- El executor wire valida tambien de forma temprana payloads malformed
  de familias passthrough comunes, como nombres de coleccion vacios en
  `find`/`listIndexes`, `explain` sin documento de comando o batches
  vacios/invalidos en `insert`/`update`/`delete`/`createIndexes`,
  evitando errores tardios y dejando mensajes publicos mas estables.
- El runtime wire endurece tambien la validacion temprana de
  `count`, `distinct`, `validate` y `explain(verbosity=...)`, y las
  respuestas de `explain` dejan ya de filtrar objetos internos como
  `EngineIndexRecord` que PyMongo no podia codificar al cruzar el proxy.
- El proxy wire valida ahora tambien de forma temprana varios comandos
  menos transitados de introspeccion y control (`connectionStatus`,
  `collStats`, `dbStats`, `profile`, `listCollections`,
  `listDatabases`) y endurece las familias `auth`/`session`/`cursor`
  (`authenticate`, `saslContinue`, `endSessions`, `getMore`,
  `killCursors`, `commitTransaction`, `abortTransaction`) para que los
  payloads malformed fallen antes y con mensajes publicos mas estables.
- La validacion temprana del proxy wire endurece ahora tambien varios
  shapes de `wire/admin` que antes podian caer tarde dentro de
  `database.command(...)`, incluyendo `find`, `count`, `distinct`,
  `aggregate`, `createIndexes`, `dropIndexes`, `listIndexes`,
  `findAndModify`, `listCollections` y `listDatabases`.
- `explain` cubre ahora tambien `count`, `distinct` y `findAndModify`,
  ademas de `find`, `aggregate`, `update` y `delete`, reutilizando el
  mismo routing administrativo y devolviendo shapes serializables por
  wire.
- `collStats` y `dbStats` incluyen ya `scaleFactor` en las respuestas
  administrativas locales para reflejar mejor la escala efectiva usada
  al materializar los snapshots.
- El comando `profile` devuelve ahora también el nivel actual y el número
  de entradas registradas, y `explain` materializa `command` /
  `explained_command` de forma más uniforme en la surface administrativa.
- `serverStatus.mongoeco` expone ahora también bloques estructurados de
  `collation` y `sdam`, y `validate` devuelve warnings explícitos cuando se
  usan flags aceptados solo por compatibilidad (`scandata`, `full`,
  `background`) que no cambian el comportamiento del runtime embebido.
- `collStats.totalIndexSize` y `dbStats.indexSize` reflejan ya tamaños locales
  reales de metadata de índices, `listIndexes` expone `ns` por documento, y
  `explain` materializa también `collection` y `namespace` de forma uniforme
  en todas las rutas administrativas soportadas.
- `serverStatus.mongoeco` expone ahora tambien resumen local de
  `changeStreams`, y `profile` devuelve ademas `namespaceVisible`,
  `trackedDatabases` y `visibleNamespaces` para reforzar la observabilidad del
  runtime embebido.
- `serverStatus.mongoeco` resume ahora tambien la surface administrativa
  declarada (`adminFamilies`, `explainableCommandCount`), y `validate`
  anade warnings TTL cuando detecta indices `expireAfterSeconds` cuyos
  documentos actuales no contienen ningun valor fecha usable.
- `serverStatus.mongoeco` expone ahora tambien `engineRuntime` con diagnostico
  estructurado de planner/search/caches por engine, los explains de search
  materializan detalles de lifecycle/backend (`backendAvailable`,
  `backendMaterialized`, `physicalName`, `readyAtEpoch`, `fts5Available`) y en
  SQLite `explain` deja visible un bloque `pushdown` comun para distinguir SQL
  puro, plan hibrido y fallback Python.
- `aggregate(...).explain()` expone ahora tambien un bloque top-level
  `pushdown` con recuento de stages empujados/restantes y elegibilidad de
  streaming, y `serverStatus.mongoeco.engineRuntime` en SQLite resume ademas
  search indexes declarados/pendientes y caches fisicas relevantes.
- SQLite empuja ya tambien `$size` simple a SQL cuando la ruta es segura, y
  `find(...).explain()` materializa `planning_issues` del engine para los
  fallbacks hibridos o Python, en vez de dejar solo `fallback_reason`.
- SQLite empuja ahora tambien `$mod` entero sobre campos escalares cuando el
  path no mezcla arrays ni valores `real`, y `find(...).explain()` mantiene el
  fallback a Python con `planning_issues` del engine cuando esa ruta segura no
  aplica.
- SQLite empuja ahora tambien un subconjunto seguro de `$regex` anclado por
  patrones literales sobre campos string escalares (`literal`, `^literal`,
  `literal$`, `^literal$`, `^literal.*`) y conserva fallback explicito a Python
  cuando hay arrays u opciones regex que cambian la semantica.
- Dentro de ese subconjunto, SQLite acepta ya tambien `$options: "i"` cuando
  el patron y los valores del field son ASCII, manteniendo fallback explicito
  en cuanto aparece texto no ASCII o una semantica regex mas amplia.
- SQLite empuja ahora tambien `$all` sobre arrays escalares simples,
  `$elemMatch` muy acotado sobre arrays escalares top-level y comparaciones de
  rango sobre paths que mezclan escalares y arrays cuando el contenido sigue
  siendo homogeneo en un mismo tipo comparable.
- `find(...).explain()` en SQLite expone ya tambien `pushdown_hints` cuando una
  query cae a fallback, para dejar visible que familia de operador esta
  bloqueando el pushdown y cual seria la siguiente extension natural. Esa
  clasificacion cubre ya tambien bloqueos estructurales como `sort`,
  `collation`, `array-comparison` o `array-traversal`, no solo operadores
  explicitos de la query.
- `serverStatus.opcounters` refleja ya actividad local real del runtime
  embebido (`insert`, `query`, `update`, `delete`, `getmore`, `command`) en
  lugar de quedar fijado a ceros.
- `vectorSearch` local acepta ya `filter` y similitudes `cosine`,
  `dotProduct` y `euclidean`, y `SQLiteEngine` materializa indices ANN locales
  con `usearch` manteniendo `MemoryEngine` como baseline exacta. Esa surface
  queda reflejada ya en explain, compatibilidad declarada y tests.
- El subset geoespacial local deja ya de ser `point-only`: soporta geometrías
  GeoJSON amplias con semántica planar honesta en queries y `$geoNear`, sin
  prometer geodesia real.
- Los índices `hidden` quedan ya soportados como metadata administrativa local
  real: se preservan en `create_index`, `createIndexes`, `listIndexes` e
  `index_information()`, y el planner rechaza de forma estable los `hint`
  contra índices ocultos.
- La precarga de snapshots para `$collStats` deja ya de activarse fuera de las
  pipelines que realmente usan ese stage, evitando regresiones colaterales en
  agregaciones con valores BSON no serializables por el helper de stats.

## [3.0.0] - 2026-04-01

### Added

- Se exponen ya capacidades explícitas para las tres superficies más
  dependientes de contrato: `change_stream_backend_info()` en cliente,
  base de datos y colección; `sdam_capabilities_info()` /
  `client.sdam_capabilities()` para el subconjunto SDAM soportado; y
  `collation_capabilities_info()` para el alcance de collation soportado
  con `PyICU` opcional y `pyuca` como fallback.
- Los subpaquetes `mongoeco.api._async` y `mongoeco.api._sync` exportan
  ahora también los cursores públicos de listado, search indexes y raw
  BSON batches, alineando sus `__all__` con la superficie real devuelta
  por clientes y colecciones.

### Fixed

- Se endurece la aritmetica BSON y la validacion de `$mod`: `bson_divide`
  y `bson_mod` rechazan ya divisores cero con `OperationFailure`, y los
  filtros `$mod` dejan de aceptar divisores `NaN` o infinitos.
- Se corrige la semantica base de proyeccion: una proyeccion vacia `{}`
  vuelve a devolver el documento completo.
- `insert_many()` deja de truncar silenciosamente la verificacion de
  resultados cuando un engine bulk devuelve un numero de respuestas
  distinto al de documentos enviados.
- El parser wire acepta ya los flags validos reconocidos de `OP_MSG` y
  `OP_QUERY`, en lugar de rechazar cualquier request con flags de
  protocolo soportados.
- El transporte wire del driver usa ya `saslStart` y `saslContinue`
  para autenticacion SCRAM, y el proxy wire entiende ahora esa
  conversacion multi-step moderna ademas del comando legacy
  `authenticate`.
- El bridge wire, el codec interno y la semantica de `$type` preservan
  ya `MinKey`, `MaxKey` y `Code/CodeWithScope`, evitando perder esos
  valores BSON especiales en round-trips y comparaciones basicas.
- El fast path de ordenacion SQL en SQLite clasifica ya `Binary`,
  `Timestamp` y `Regex` en los mismos brackets BSON que el runtime
  Python, reduciendo desajustes de orden en sorts pushdown.
- Los tipos BSON publicos endurecen ya su semantica observable:
  `Binary` distingue el `subtype`, `Regex` normaliza el orden de flags,
  `Timestamp` recupera orden total por `(time, inc)` y `Decimal128`
  trata `NaN` como igual a `NaN`.
- La validacion de queries y pipelines endurece varios edge cases:
  `$size` rechaza ya valores fuera de `int32`, los field paths de
  filtros no aceptan nombres vacios, segmentos vacios ni `null bytes`,
  los operadores bitwise aceptan wrappers BSON y se limitan a 64 bits,
  `$lookup let` valida nombres de variable al estilo MongoDB,
  `$replaceRoot` falla antes ante `newRoot` claramente invalido y los
  updates sobre arrays con segmentos no numericos dejan ya de fallar en
  silencio.
- Las comparaciones de rango sobre campos array dejan ya de tratar el
  array completo como un escalar BSON frente a objetivos escalares;
  `find()` y los paths de filtrado comunes vuelven a decidir por los
  elementos del array, evitando falsos positivos como `{"a": [2]}`
  matcheando `{"a": {"$gt": 5}}`.
- `$strcasecmp` trata ya operandos `null` o ausentes como cadenas
  vacias, alineando las comparaciones con el comportamiento observado en
  MongoDB real en lugar de devolver `null`.
- `watch(session=...)` deja de ignorar sesiones explicitamente y falla
  ahora con un error claro en cliente, base de datos y coleccion.
- La topologia local de `replica set` deja de inventar un primario antes
  del handshake y usa los seeds como candidatos provisionales hasta que
  llegue discovery real.
- `$addToSet` en agregacion respeta ya `collation` al deduplicar,
  tanto en el camino interpretado como en el compilado.
- El seed de upsert extrae ya igualdades seedables desde `$and`
  top-level y desde condiciones `$in` con un unico valor.
- `$dateFromParts` valida ya de forma explicita los rangos de `hour`,
  `minute`, `second` y `millisecond`, devolviendo errores estables en
  vez de propagar `ValueError` genericos del constructor de `datetime`.
- La compilacion de queries corta ya filtros con anidacion logica
  excesiva en `$and`/`$or`/`$nor`, evitando `RecursionError` tardios.
- El driver exige ya `maxStalenessSeconds >= 90` y deja de considerar
  nodos `STANDALONE` o `MONGOS` como primarios validos dentro de una
  topologia `replica set`.
- La compilacion de pipelines valida ya las especificaciones de
  `$addFields` y `$set` antes de ejecutar documentos, evitando que
  claves invalidas se acepten y fallen tarde en runtime.
- Se validan ya como no soportados los valores `NaN` e infinitos en
  ventanas `range` de `$setWindowFields`, evitando comparaciones
  inconsistentes sobre el campo de ordenacion.
- La creacion de rutas sobre documentos faltantes deja de inferir
  arrays solo porque el siguiente segmento sea numerico, evitando
  estructuras ambiguas al escribir paths como `"a.0.b"` desde un padre
  inexistente.
- `$elemMatch` deja de reutilizar planes compilados cuando el dialecto
  de ejecucion no coincide con el de compilacion, evitando congelar
  semanticas como `null` vs `undefined` entre MongoDB 7 y 8.
- `$group` rechaza ya claves `_id` no BSON no hashables en vez de
  agruparlas por `repr()`, eliminando colisiones silenciosas entre
  objetos Python arbitrarios.
- El catálogo de compatibilidad permite ya declarar inventarios de
  operadores de query y update por dialecto, en lugar de forzar un
  conjunto global estático para todas las versiones de MongoDB.
- `commit_transaction()` y `abort_transaction()` ya no limpian el estado
  local de la sesion si el hook del engine falla, evitando ocultar
  transacciones que han quedado en estado ambiguo.
- `create_collection()` y el comando `create` validan ya las opciones de
  colecciones `capped`: exigen `size > 0` cuando `capped=True` y
  rechazan tambien `max <= 0`.
- El comando `listIndexes` deja de exponer el campo no estandar
  `fields` en su salida wire, alineando mejor la respuesta con MongoDB.
- Los documentos publicos de `list_indexes()` e `IndexDefinition` dejan
  tambien de exponer el campo no estandar `fields`; esa metadata queda
  reservada a los registros internos del engine.
- `drop_database()` aprovecha ya fast paths nativos de engine cuando
  existen, y los engines permiten aliases con el mismo key pattern si
  la definicion es identica; en esos casos `drop_index()` por key
  pattern falla solo cuando hay ambiguedad real y pide usar el nombre.
- El codec valida ya que las claves BSON sean strings, rechaza sets no
  serializables, acepta tuplas como arrays BSON y normaliza `bytearray`
  a `bytes`; ademas, `$abs` detecta overflow de `int64`, `$jsonSchema`
  reutiliza el schema compilado y SQLite indexa ya elementos
  `Decimal128` dentro de arrays multikey.
- La compilacion interna de updates deja ya de aceptar en silencio
  documentos de update invalidos en modo `STRICT`, mientras que
  `RELAXED` los reporta como `planning_issues`; ademas, `$switch`
  tolera ahora claves extra dentro de cada branch siempre que existan
  `case` y `then`.
- La collation prefiere ya un backend Unicode real (`ICU` cuando esta
  disponible y `pyuca` en caso contrario), y el paquete base incorpora
  `pyuca` como dependencia runtime para evitar caer al fallback
  aproximado anterior en entornos sin `PyICU`.
- La collation expone ya metadata de capacidad en runtime para distinguir
  entre backend `ICU`, fallback `pyuca` y ausencia de backend Unicode, y
  documenta de forma explicita que las opciones avanzadas de tailoring
  solo quedan soportadas cuando `PyICU` esta disponible.
- La collation `simple` vuelve a quedar cerrada sobre el comparador BSON
  base: `caseLevel`, `numericOrdering` y el resto de knobs Unicode ya no
  se aceptan bajo `locale="simple"`.
- `$jsonSchema` valida ya operadores lógicos (`allOf`, `anyOf`,
  `oneOf`, `not`), `$bucket` y `$bucketAuto` heredan la `collation`
  del pipeline, y las conversiones de agregación endurecen su
  compatibilidad con MongoDB: `$convert` aplica `onError` ante fallos
  de conversión no envueltos y `$toInt`/`$toLong` truncan `double`
  finitos hacia cero en vez de rechazarlos por fraccionales.
- Los modulos wire y de transporte dejan ya de importar `bson` de forma
  ansiosa en un interprete limpio: el paquete puede exponerse e
  importarse sin extras wire instalados, y solo falla con un error claro
  cuando se ejecuta funcionalidad que realmente necesita `pymongo` o
  `bson`.
- `create_index()` acepta ya key patterns especiales como `"text"`,
  `"hashed"`, `"2d"` y `"2dsphere"` en metadata publica y round-trips de
  indices. Mientras no exista un planner especializado para ellos,
  `mongoeco` evita reutilizarlos como indices ordenados normales para
  `hint` o aceleracion B-tree.
- Los change streams aceptan ya stages adicionales compatibles en
  pipeline (`$addFields`, `$set`, `$unset`, `$replaceRoot`,
  `$replaceWith`) y se cierran automaticamente tras recibir
  `invalidate`.
- Los change streams creados desde `AsyncCollection` o `AsyncDatabase`
  directos comparten ya un `ChangeStreamHub` persistente y el historial
  retenido en memoria queda acotado, con errores explicitos cuando un
  cursor o un resume token apuntan a eventos ya expirados.
- El tamaño de retención del historial local de change streams pasa a
  poder configurarse desde los clientes async/sync y desde constructores
  directos de base de datos o colección.
- Las fachadas async/sync preservan ya correctamente la configuracion
  derivada de colección y base de datos: `rename()` mantiene concerns,
  codec, planning y parametros locales de change streams, y los
  accesores de `database` / propiedades de runtime dejan de perder o
  esconder ajustes de journal e historial tras caer por `__getattr__`.
- Los change streams locales pueden persistir ahora su historial retenido
  a un journal en fichero mediante `change_stream_journal_path`, lo que
  permite reanudar cursores con `resume_after` o `start_after` tras
  recrear clientes o colecciones dentro del mismo entorno local.
- Cuando el journal de change streams está activado, `mongoeco` conserva
  ahora un log incremental y lo compacta periódicamente contra un
  snapshot retenido, evitando reescrituras completas del historial en
  cada evento publicado.
- La persistencia local de change streams añade ahora checksum por
  entrada incremental, ignora una cola truncada si el último append
  quedó a medias y expone knobs públicos de durabilidad y rotación
  (`change_stream_journal_fsync`, `change_stream_journal_max_bytes`).
- Los change streams locales exponen ahora `change_stream_state()` en
  cliente, base de datos y colección para inspeccionar offsets
  retenidos, estado del journal y progreso de compactación.
- `watch()` acepta ya `fullDocument` (`default`, `updateLookup`,
  `whenAvailable`, `required`), los resume tokens dejan de exponerse
  como enteros decimales simples y `drop_database()` insiste hasta
  vaciar las colecciones visibles del database.
- Las sesiones validan ya `writeConcern(w=0)` al abrir transacciones,
  reintentan `commit`/`abort` cuando el error llega etiquetado como
  transitorio o con resultado ambiguo, y exponen estado causal basico
  (`cluster_time` / `operation_time`) que se actualiza en operaciones
  locales y respuestas wire.
- El driver local arranca ya seeds únicos no directos como topología
  provisional `UNKNOWN` en lugar de fijarlos a `single`, usa selección
  provisional mientras no haya handshake y `refresh_topology()` descubre
  miembros adicionales de replica set desde `hello`, marcando además
  incompatibilidades por familias mezcladas o `setName` conflictivos.
- El discovery del driver aprovecha además `primary`, `me`,
  `arbiterOnly` y `topologyVersion`: los arbiters pasan a modelarse como
  miembros explícitos del replica set, el monitor puede descubrir seeds
  adicionales desde respuestas secundarias y deja de degradar el estado
  local si recibe un `hello` con versión topológica más vieja.
- El driver normaliza ya fallos reales de red wire a
  `ConnectionFailure`, haciendo efectivos los retryable reads/writes
  también ante errores de `connect`/`read`/`write`; además, cada server
  mantiene estado de salud local (`healthy`, `recovering`, `degraded`,
  `unreachable`) y esa señal se usa para priorizar candidatos más sanos.
- La ejecución de comandos del driver vuelve a resolver `candidate_servers`
  contra la topología vigente en el momento de ejecutar, evitando que un
  `RequestExecutionPlan` preparado con seeds o miembros ya desfasados siga
  enviando tráfico a candidatos obsoletos tras un `refresh_topology()`.

## [2.2.0] - 2026-03-31

### Fixed

- Se corrige la semantica de operadores de actualizacion sobre arrays y
  subdocumentos para acercarla a MongoDB real: `$pull` con dicts
  parciales, `collation` en `$addToSet`/`$pull`/`$pullAll`,
  `arrayFilters`, `UndefinedType` en expresiones de control y varios
  edge cases de query/update.
- Se normaliza el tratamiento de `ObjectId`, `Decimal128` y otros
  wrappers BSON a traves de codec, comparacion, wire bridge y motores,
  evitando diferencias entre `mongoeco` y objetos BSON externos y
  eliminando fallbacks silenciosos que enmascaraban errores reales.
- Se corrigen varias rutas de agregacion y query para respetar mejor la
  semantica MongoDB, incluyendo `missing` en `$getField`, regex en
  `$eq`, `$comment` top-level, validacion de `$and/$or/$nor`,
  validacion de `$not`, soporte de `timestamp` en `$currentDate` y
  validaciones de `$rename`/`$bit`.
- El motor en memoria detecta ya conflictos MVCC entre commits
  concurrentes en lugar de sobrescribir silenciosamente cambios.
- Las excepciones publicas de `mongoeco.errors` quedan alineadas con la
  jerarquia de `pymongo.errors`, de modo que `except
  pymongo.errors.X` captura tambien las equivalentes de `mongoeco`
  cuando PyMongo esta instalado.

### Added

- Se anade soporte para updates por pipeline de agregacion en
  `update_one`, `update_many`, `find_one_and_update` y `bulk_write`,
  reutilizando el runtime de agregacion por documento y con fallback
  Python en SQLite cuando no hay traduccion SQL.
- Se amplia la proyeccion avanzada de `find` y `find_one` con soporte
  para `$slice`, `$elemMatch` y proyeccion posicional `"field.$"`,
  incluyendo los caminos manuales de `find_one_and_update` y
  `find_one_and_delete`.
- Se anade soporte para indices TTL con `expireAfterSeconds` en la API
  publica, metadatos de indices, `list_indexes()` e
  `index_information()`, junto con purga oportunista de documentos
  vencidos en los motores `MemoryEngine` y `SQLiteEngine`.
- Se amplia la cobertura sobre `types.py`, helpers de indices,
  validacion de TTL, proyeccion posicional, API de indices y contratos
  de errores compatibles con PyMongo.

### Changed

- La validacion de indices unicos en SQLite incorpora un fast path sobre
  `scalar_index_entries` para indices simples de un campo, reduciendo el
  coste de validacion frente al escaneo completo.

## [2.1.0] - 2026-03-31

### Fixed

- Se corrige la resolucion de anotaciones en
  `mongoeco.api._async.database_commands` para evitar errores en
  Python 3.13+ al combinar forward refs internas con el operador `|`.
- Se corrige un `NameError` en `mongoeco.core.aggregation.runtime`:
  `_subtract_values` dependia de `_require_numeric` sin importarlo,
  rompiendo la ruta interna de resta numero-numero.
- Se elimina la dependencia ansiosa de `bson` sobre la superficie base
  del paquete: `mongoeco`, `AsyncMongoClient` y el quick start con
  `MemoryEngine` vuelven a funcionar desde un wheel instalado en un
  entorno limpio sin extras wire.

### Added

- Se anade soporte para la forma generada por joins correlacionados que
  fijan condiciones de campo con `$and` y `$or` dentro de `$expr`,
  junto con pruebas de unidad e integracion para pipelines `$lookup`.
- Se anade soporte para reutilizar operadores de `query_filter`
  (`$exists`, `$all`, `$nin` y `$elemMatch`) dentro de `$expr` en
  pipelines `$lookup`, reutilizando la semantica de `QueryEngine` y
  actualizando los snapshots de compatibilidad.
- Se blindan con pruebas los joins correlacionados de lista que usan
  `$in` dentro de `$lookup`, incluyendo la variante con rutas
  variables punteadas sobre listas de subdocumentos.
- Se anade una prueba en interprete limpio para validar que las
  anotaciones de `AsyncDatabaseCommandService` se resuelven
  correctamente.
- Se amplian las pruebas de `admin_parsing` y `core.search` para cubrir
  validaciones, normalizacion de entradas y edge cases de busqueda
  textual y vectorial.
- Se anaden pruebas especificas para `driver.transports`,
  `engines.virtual_indexes` y los adaptadores `raw_batch_cursor`,
  elevando la cobertura de esos modulos y reforzando caminos de error,
  roundtrips wire y helpers internos de implicacion.
- Se amplia la cobertura de `change_streams` con pruebas de offsets,
  reanudacion, espera bloqueante, iteracion async y validacion de
  pipelines.
- Se refuerzan `engines.virtual_indexes`, `core.filtering` y
  `api._async.database_admin` con pruebas adicionales sobre helpers de
  implicacion, claves hashables especiales, compilacion de comandos y
  ramas de error en comandos administrativos.
- Se reorganiza la suite para facilitar mantenimiento y nuevas tandas
  de cobertura: la infraestructura sync compartida de integracion se
  mueve a `tests/support.py`, `test_aggregation.py` se divide por
  familias funcionales y `test_architecture.py` se separa por
  responsabilidades.
- Se amplian las pruebas de agregacion sobre `stages`, `runtime` y
  `scalar_expressions`, cubriendo el camino interpretado, optimizaciones
  de ventana para `sort`, helpers BSON y conversiones escalares
  internas.
- Se reorganizan las pruebas de `filtering` separando consultas y
  helpers internos en ficheros distintos, y se amplian los casos de
  cobertura sobre comparacion, tipos BSON, bitwise, membership y
  resolucion de rutas anidadas.
- Se amplian las pruebas de `bson_scalars` sobre overflows, division y
  modulo, rewrap interno, helpers de metadata numerica y rutas bitwise
  con wrappers BSON.
- Se amplia la cobertura de `json_compat`, `driver.topology_monitor`,
  `core.sorting`, `wire.protocol`, `driver.uri` y `core.operators`,
  reforzando ramas de error, roundtrips wire, parsing de URI y helpers
  internos de actualizacion.
- Se anade una prueba de regresion que bloquea `bson` en un subprocess y
  valida que la API base sigue importando y ejecutando operaciones
  simples sin depender de imports ansiosos del runtime wire.
- Se blindan los filtros top-level con `$jsonSchema` dentro de
  `$and`, `$or` y `$nor`, y se fija con pruebas el fallback Python de
  SQLite para esa condicion no traducible a SQL.
- Se anade `scripts/smoke_installed_wheel.py` para reproducir el smoke
  del wheel instalado en un entorno limpio sin reconstruir los comandos
  manualmente.
- Se anade soporte de lectura por subcampo sobre `DBRef` en filtros y
  joins, incluyendo acceso a `"$ref"`, `"$id"`, `"$db"` y `extras`
  mediante dot-paths.

### Changed

- Se endurece el parser de `OP_MSG` para exigir un body kind 0 valido y
  se simplifica `core.sorting` eliminando comparadores internos no
  usados, priorizando correccion del protocolo y mantenibilidad frente a
  cobertura artificial.
- Se desacoplan `raw batches` y el transporte wire de la importacion
  base del paquete moviendo esos imports a resolucion perezosa, lo que
  mantiene `pymongo` como dependencia opcional para esas rutas.

## [2.0.1] - 2026-03-30

### Fixed

- Se corrige un `NameError` al importar `mongoeco.engines.base` en
  Python 3.13+ porque `AsyncIndexAdminEngine` usaba `IndexKeySpec` sin
  importarlo en el modulo.

### Added

- Se anade un smoke test que importa todos los modulos bajo
  `src/mongoeco` en interpretes limpios para detectar errores de
  importacion antes de publicar una nueva version.
- Se anaden pruebas que fuerzan la resolucion de anotaciones en los
  protocolos `Async*Engine` y validan que los paquetes publicos exportan
  simbolos resolubles desde `__all__`.

### Changed

- Se prepara la matriz de CI para Python `3.13` y `3.14`.
