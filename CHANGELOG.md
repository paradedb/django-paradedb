# Changelog

All notable changes to this project will be documented in this file. The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.24.0] - 2026-12-29

### Added

- Combine search predicates with `pdb.dismax` and an optional tie breaker.
- Index JSON fields with ordered `pdb.json_dynamic` rules.

### Fixed

- Fixed `ArrayField` filters such as `filter(tags=ParadeDB(Term("office")))` raising `NotImplementedError`.

## [0.23.0] - 2026-12-21

### Removed

- **Breaking:** Dropped support for Django versions before 5.2.

## [0.22.0] - 2026-12-20

### Added

- Read the creation time of an index with `paradedb_index_created_at`. Older indexes may return a null timestamp.
- Search an indexed field alias with `MockItem.objects.filter(description=ParadeDB(MatchAny("shoes"), field_alias="description_simple"))`.

## [0.21.0] - 2026-12-15

### Changed

- **Breaking:** Require ParadeDB / pg_search 0.28.1 or newer.
- `paradedb_vector_info`, `paradedb_vector_config` and `paradedb_vector_estimator_info` call the `pdb` functions in place of the `paradedb` ones, which ParadeDB has deprecated.

### Fixed

- Score whole rows without assuming a primary key.
- Preserve fuzzy transposition settings when the prefix option is omitted.
- Allow snippet options to be set independently.

## [0.20.0] - 2026-12-09

### Removed

- **Breaking:** Removed the `json_fields` field config, which wrote the `json_fields` index option that ParadeDB has deprecated. The key is now ignored. Use `"tokenizer": Tokenizer.unicode_words(options={"columnar": True})` on the JSON field, which gives the same field settings as `{"fast": True}`.

## [0.19.0] - 2026-12-08

### Added

- Support for PostgreSQL 19.
- Support for native `pdb.vector` columns alongside existing pgvector columns.
- Support for proximity exclusion with `pdb.prox_not`.
- Synonym expansion diagnostics for inspecting tokens and their alternatives.

### Changed

- **Breaking:** Require ParadeDB / pg_search 0.28.0 or newer.
- The pgvector extension is now optional.
- **Breaking:** `VectorField` now uses `pdb.vector`. Use `PgVectorField` to keep mapping an existing pgvector column.

## [0.18.0] - 2026-11-21

### Added

- Add support for Python 3.15 with Django 6.1.

### Changed

- **Breaking:** Require Python 3.11 or newer. Python 3.10 has reached end of life.

## [0.17.0] - 2026-11-19

### Added

- Synonym search using `Expand`, which builds the `pdb.expand` subquery for `MatchAny`, `MatchAll`, `Phrase` and `Parse`.
- `ScoreExplanation`, which explains the BM25 score of a row.

### Changed

- **Breaking:** Require ParadeDB 0.27.0 or newer.
- **Breaking:** Rename the `ParadeDBIndex` option `max_leaf_size` to `target_leaf_size` and replace `vector_fields` with `quantization` for ParadeDB 0.27.0.

## [0.16.0] - 2026-11-16

### Fixed

- Search terms, snippet delimiters, and aggregation specs that contain a literal `%` no longer fail before reaching the database.
- `ParadeDBIndex` with a `condition` or storage parameter whose SQL contains a `%` can now be created without errors.

## [0.15.0] - 2026-10-16

### Added

- Cross-group facets using `CombineAgg(Agg(...))` with Django `Window`.

### Changed

- **Breaking:** Require ParadeDB 0.26.2 or newer.

## [0.14.0] - 2026-10-07

### Added

- Index partitioning, target segment count, and vector quantization configuration.
- Vector storage, configuration, and estimator diagnostics, plus aggregation visibility modes.
- Snippet-position pagination with `limit` and `offset`.
- Index layer sizes, background layer sizes, and mutable segment row limits.
- Index search tokenizer configuration.

### Changed

- **Breaking:** Remove the unused `MoreLikeThis.key_field` argument and rename the scoring argument to `field`. MLT document lookup uses the query’s left-hand field.

- **Breaking:** Remove the `key_field` argument from `ParadeDBIndex` and require ParadeDB 0.26.0 or newer.
- **Breaking:** Update vector index build options to `training_sample_ratio` and `max_leaf_size` for ParadeDB 0.26.0 and remove the obsolete cluster replication option.

## [0.13.0] - 2026-08-19

### Fixed

- `ParadeDB` search terms can now be used inside subqueries and aggregate filters. A queryset filtered with a `ParadeDB(...)` term used as `pk__in=...`, in `Exists()`/`OuterRef`, or as `Count(filter=Q(...))` raised `AttributeError: 'ParadeDB' object has no attribute 'relabeled_clone'` (or `get_refs`); the term now participates in Django's expression traversal and preserves nested expressions when queries are relabeled or rewritten.

## [0.12.0] - 2026-08-04

### Added

- Vector index build options on `ParadeDBIndex`: `centroid_ratio`, `training_samples_per_centroid`, and `cluster_replication` are emitted in the `WITH (...)` clause alongside `key_field`. They are index-wide, apply to every vector field in the index, and are validated against the ranges accepted by pg_search.

## [0.11.0] - 2026-08-04

### Added

- Native vector search support: `VectorField` for pgvector `vector(n)` columns, `L2Distance`/`CosineDistance`/`InnerProduct` distance expressions, and a `metric` option on `ParadeDBIndex` fields that emits the matching vector opclass (`vector_l2_ops`, `vector_cosine_ops`, `vector_ip_ops`). Examples no longer require the pgvector Python package.

### Changed

- **Breaking**: `BM25Index` is renamed to `ParadeDBIndex`, and indexes are always created with `USING paradedb`. This release requires pg_search 0.25.0+. Update model definitions and existing migrations to the new class name.

## [0.10.0] - 2026-07-14

### Removed

- Removed max_term_freq from MoreLikeThis.

## [0.9.0] - 2026-06-18

### Added

- Added support for passing DB functions into search queries.

## [0.8.0] - 2026-05-21

### Changed

- **BREAKING**: `Match` has been split into two classes: `MatchAny` and `MatchAll`.
- **BREAKING**: Search modifiers are now composable functions applied to search
  values or query expressions: `Boost(...)`, `Const(...)`, `Fuzzy(...)`,
  `Slop(...)`, and `Tokenized(...)`. Query expressions no longer accept
  modifier kwargs like `boost=`, `const=`, `distance=`, `slop=`, or
  `tokenizer=`.

## [0.7.0] - 2026-05-05

- Add equality comparison for Tokenizer types so that repeated `makemigrations` calls do not repeatedly create the same migration.

## [0.6.0] - 2026-03-23

### Added

- Added support for `icu` and `edge_ngram` tokenizers.

### Changed

- **BREAKING**: Removed the `Empty`, `ParseWithField`, and `Range` query expressions
  from the public search API.
- **BREAKING**: Updated tokenizers to be configured with a function-based API instead of using strings. Before: `"simple('lowercase=false')` After: `Tokenizer.simple(options={"lowercase": False})`

## [0.5.0] - 2026-03-23

### Added

- `IndexExpression` class for indexing computed expressions in `BM25Index`.
  Supports Django expressions (e.g., `Lower('title')`, `F('rating') + 1`) with
  optional tokenizer configuration. For non-text expressions, uses `pdb.alias`.

### Changed

- **BREAKING**: More like this queries now go through the main `ParadeDB` path like all other queries
- **BREAKING**: Proximity queries have a new API that exposes the full SQL api: `Proximity("running").within(1, ProxRegex("sho.*"), ordered=True).within(2, "stores").boost(1.2)`

## [0.4.0] - 2026-02-28

### Added

- `Match` query expression requiring explicit `operator='AND'` or `operator='OR'` for
  text-match queries, replacing implicit bare-string matching. (#37)
- 6 new query expression types: `Empty` (match-nothing), `Exists` (field existence),
  `FuzzyTerm` (dedicated fuzzy term via `pdb.fuzzy_term()`), `ParseWithField`
  (field-scoped query parsing via `pdb.parse_with_field()`), `Range` (range queries via
  `pdb.range()` with typed PostgreSQL ranges), and `TermSet` (set membership via
  `pdb.term_set()` with typed arrays). (#44)
- Diagnostics helpers: `paradedb_indexes()`, `paradedb_index_segments()`,
  `paradedb_verify_index()`, `paradedb_verify_all_indexes()` wrapping ParadeDB `pdb.*`
  diagnostic table functions. (#39)
- Django management commands: `paradedb_indexes`, `paradedb_index_segments`,
  `paradedb_verify_index`, `paradedb_verify_all_indexes` (requires `"paradedb"` in
  `INSTALLED_APPS`). (#39)
- Non-exact facets: `exact` parameter on `Agg` and `facets()` — pass `exact=False` for
  approximate facet aggregations. (#39)
- Partial index support: `BM25Index` now accepts a `condition` parameter (Django `Q`
  object) to create partial BM25 indexes with a `WHERE` clause. (#41)
- Concurrent index creation: `BM25Index.create_sql()` now correctly forwards the
  `concurrently` kwarg so `AddIndexConcurrently` works. (#41)
- Top-level package re-exports: all public API symbols are now importable directly from
  `paradedb` (e.g., `from paradedb import ParadeDB, Match, Score, BM25Index`). (#43)
- Centralised API constants: `api.json`, `api.py`, and `api.pyi` providing a single
  source of truth for all ParadeDB SQL operators, functions, and types. (#44)
- Schema compatibility checking: `scripts/check_schema_compat.py` and `apiignore.json`
  for bidirectional validation against ParadeDB's SQL schema. (#44)
- Schema compatibility CI workflow triggered on each ParadeDB release with failure
  notifications via GitHub Issues and Slack. (#46)
- Inline fuzzy parameters (`distance`, `prefix`, `transposition_cost_one`) on `Match`
  and `Term` query expressions. (#40)
- `ProxRegex` items (`pdb.prox_regex(...)`) can now be mixed with plain strings inside
  `ProximityArray`. (#48)

### Changed

- **BREAKING**: `ParadeDB('shoes')` (bare strings) no longer works for text matching —
  use `ParadeDB(Match('shoes', operator='AND'))` instead. (#37)
- **BREAKING**: Fuzzy search is no longer a standalone `Fuzzy(...)` expression — use
  `Match('shoez', operator='OR', distance=1)` or `Term('shoez', distance=1)`. (#37, #40)
- **BREAKING**: `operator` kwarg removed from `ParadeDB(...)` — pass it via `Match(...)`
  instead. (#51)
- JSON field aggregations now use native `json_fields` index configuration with dot
  notation (`metadata.color`) instead of column aliases. (#42)
- Tokenizer quoting improved to support invocation syntax like
  `whitespace('lowercase=false')` without over-quoting. (#40)
- Tokenizer resolution now uses a validated lookup backed by `api.json` constants. (#44)
- All hardcoded ParadeDB SQL strings replaced with constants from `paradedb.api`. (#44)
- `Match` now validates invalid combinations (tokenizer + fuzzy, multi-term fuzzy +
  boost/const) eagerly at construction time. (#57)
- `TermSet` enforces homogeneous element types. (#50)
- `MoreLikeThis` validation tightened for key field, fields, stopwords, and numeric
  options. (#50, #58)
- README quickstart rewritten to use `MockItemDjango` model with `mock_items` dataset. (#36)

### Fixed

- `BM25Index.create_sql()` now properly passes `concurrently` kwarg, fixing silent
  failures with Django's `AddIndexConcurrently`. (#41)
- Multi-term fuzzy queries generate correct SQL (`ARRAY[...]::pdb.fuzzy(N)` instead of
  invalid per-element casts). (#42, #57)
- Tokenizer + fuzzy ordering for single-term queries corrected. (#42)
- `api.json` loaded from package data when installed (source-tree fallback for dev). (#49)
- `boost`/`const` validated as finite numbers; snippet numeric options validated as
  non-negative integers. (#49)

### Removed

- **BREAKING**: `PQ` class removed — use Django `Q` objects with `Match` clauses. (#37, #40)
- **BREAKING**: `Fuzzy` standalone expression removed — use inline fuzzy params on
  `Match` and `Term`. (#37, #40)
- `TERM` removed from `ParadeOperator` literal type (only `AND` and `OR` remain). (#37)

## [0.3.0] - 2026-02-19

### Added

- `Proximity` query expression with unordered (`##`) and ordered (`##>`) forms
- `Match(...)` query expression for explicit `AND`/`OR` literal matching
- `tokenizer=` override support on `Match(...)` queries
- `tokenizer` support on `Phrase(...)`
- Scoring modifiers across query expressions via `boost` and `const`
- Extended fuzzy options on `Match(...)`/`Term(...)`: `distance`, `prefix`, `transposition_cost_one`
- `Parse(..., conjunction_mode=...)` passthrough support
- `PhrasePrefix(...)` support via `pdb.phrase_prefix(...)`
- `RegexPhrase(...)` support via `pdb.regex_phrase(...)`
- `ProximityRegex(...)` support via `pdb.prox_regex(...)` within proximity queries
- `ProximityArray(...)` support via `pdb.prox_array(...)` within proximity queries
- `RangeTerm(...)` support via `pdb.range_term(...)`
- ParadeDB operators over ad-hoc SQL expressions

### Changed

- Added validation for incompatible argument combinations:
  - `operator` on non-string `ParadeDB(...)` terms is rejected
  - mixed fuzzy operators in one query are rejected
  - multiple `Proximity(...)` terms in one query are rejected (use `ProximityArray(...)`)
- Removed wrapper-side scoring validation for `boost`/`const`; scoring options are
  forwarded to ParadeDB/PostgreSQL.
- Compatibility and packaging metadata were updated for broader support:
  Django `4.2+`, Python `3.10+`, and refreshed project metadata/dependencies.

## [0.2.0] - 2026-02-13

### Added

- `Snippets` annotation wrapper for `pdb.snippets(...)`, including support for
  custom tags, `max_num_chars`, `limit`/`offset`, and `sort_by` (`score` or
  `position`).
- `SnippetPositions` annotation wrapper for `pdb.snippet_positions(...)` to
  return byte-offset ranges for matched terms.
- Expanded `BM25Index` tokenizer DSL with:
  `tokenizers` (multiple tokenizers per field), positional `args`, `named_args`,
  and alias-aware configuration.

### Changed

- `BM25Index` now enforces explicit tokenizer declarations when tokenizer config
  keys are provided (`filters`, `stemmer`, `args`, `named_args`, `alias`), and
  requires explicit tokenizers for `json_keys`.
- Deprecated tokenizer `options` key was removed in favor of `named_args`.
- Hybrid RRF example was refactored to a single ORM query approach (no Python
  post-join).
- Project quality tooling moved from `pre-commit` to `prek`, with CI updates for
  linting/test matrix and Codecov reporting.

### Fixed

- Validation and error reporting for invalid tokenizer config shapes (mixed
  single/multi-tokenizer configuration and malformed `tokenizers` lists).
- SQL generation coverage for tokenizer configuration and snippet functions.

## [0.1.1] - 2026-02-04

### Fixed

- Release automation was corrected to publish to PyPI from the release workflow
  path instead of relying on tag-push behavior.

## [0.1.0] - 2025-01-30

### Added

- `BM25Index` for declarative BM25 index creation in Django models
- `ParadeDB` lookup wrapper with `&&&`, `|||`, `###` operators
- Boolean composition support via Django `Q` objects
- Search expressions: `Phrase`, `FuzzyTerm`, `Parse`, `Term`, `Regex`, `All`
- `MoreLikeThis` query filter for similarity search
- `Score` annotation for BM25 relevance scores
- `Snippet` annotation for highlighted text excerpts
- `ParadeDBQuerySet` with `.facets()` method for aggregations
- `ParadeDBManager` for easy model integration
- JSON field key indexing support
- Full Django ORM integration with `Q` objects and standard filters

[0.24.0]: https://github.com/paradedb/django-paradedb/compare/v0.23.0...v0.24.0
[0.23.0]: https://github.com/paradedb/django-paradedb/compare/v0.22.0...v0.23.0
[0.22.0]: https://github.com/paradedb/django-paradedb/compare/v0.21.0...v0.22.0
[0.21.0]: https://github.com/paradedb/django-paradedb/compare/v0.20.0...v0.21.0
[0.20.0]: https://github.com/paradedb/django-paradedb/compare/v0.19.0...v0.20.0
[0.19.0]: https://github.com/paradedb/django-paradedb/compare/v0.18.0...v0.19.0
[0.18.0]: https://github.com/paradedb/django-paradedb/compare/v0.17.0...v0.18.0
[0.17.0]: https://github.com/paradedb/django-paradedb/compare/v0.16.0...v0.17.0
[0.16.0]: https://github.com/paradedb/django-paradedb/compare/v0.15.0...v0.16.0
[0.15.0]: https://github.com/paradedb/django-paradedb/compare/v0.14.0...v0.15.0
[0.14.0]: https://github.com/paradedb/django-paradedb/compare/v0.13.0...v0.14.0
[0.13.0]: https://github.com/paradedb/django-paradedb/compare/v0.12.0...v0.13.0
[0.12.0]: https://github.com/paradedb/django-paradedb/compare/v0.11.0...v0.12.0
[0.11.0]: https://github.com/paradedb/django-paradedb/compare/v0.10.0...v0.11.0
[0.10.0]: https://github.com/paradedb/django-paradedb/compare/v0.9.0...v0.10.0
[0.9.0]: https://github.com/paradedb/django-paradedb/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/paradedb/django-paradedb/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/paradedb/django-paradedb/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/paradedb/django-paradedb/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/paradedb/django-paradedb/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/paradedb/django-paradedb/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/paradedb/django-paradedb/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/paradedb/django-paradedb/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/paradedb/django-paradedb/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/paradedb/django-paradedb/releases/tag/v0.1.0
