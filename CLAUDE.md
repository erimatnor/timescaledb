# TimescaleDB

TimescaleDB is a PostgreSQL extension for time-series data. It provides
automatic partitioning (hypertables/chunks), columnar compression, continuous
aggregates, and vectorized query execution.

**Version:** 2.26.0-dev (previous: 2.25.2)
**Supported PostgreSQL:** 15, 16, 17, 18

## Repository Structure

```
src/                    Apache 2.0 licensed core (hypertables, chunks, planner hooks)
tsl/                    Timescale License features (compression, caggs, columnar scan)
sql/                    Extension SQL (DDL API, upgrade scripts, catalog definitions)
test/                   Apache regression tests (sql/, expected/, isolation/)
tsl/test/               TSL regression tests
cmake/                  CMake modules
scripts/                Developer scripts (formatting, CI)
docs/                   StyleGuide.md, build docs
.github/workflows/      CI (regression, sanitizer, code style, update tests)
```

### Key Source Paths

| Area | Path |
|------|------|
| Hypertable core | `src/hypertable.c`, `src/chunk.c`, `src/dimension.c` |
| Chunk routing | `src/chunk_insert_state.c`, `src/chunk_tuple_routing.c` |
| DDL hooks | `src/process_utility.c`, `tsl/src/process_utility.c` |
| Planner hooks | `src/planner/`, `tsl/src/planner.c` |
| Apache↔TSL bridge | `src/cross_module_fn.c/.h` |
| PG version compat | `src/compat/compat.h` (`PG15`..`PG18`, `PG15_GE`, etc.) |
| Catalog tables | `src/ts_catalog/catalog.h` |
| Background workers | `src/bgw/`, `tsl/src/bgw_policy/` |
| Compression engine | `tsl/src/compression/compression.c` |
| Compression algos | `tsl/src/compression/algorithms/` (deltadelta, gorilla, dict, array, bool, uuid) |
| Compression DML | `tsl/src/compression/compression_dml.c` |
| Columnar scan | `tsl/src/nodes/columnar_scan/` |
| Columnar index scan | `tsl/src/nodes/columnar_index_scan/` |
| Vectorized agg | `tsl/src/nodes/vector_agg/` |
| Continuous aggs | `tsl/src/continuous_aggs/` |
| Extension SQL API | `sql/ddl_api.sql`, `sql/maintenance_utils.sql` |
| Upgrade scripts | `sql/updates/latest-dev.sql` |

## Build

CMake-based. The `bootstrap` script wraps cmake.

```bash
# Configure + build (using pgmanager for PG builds)
mkdir Debug18.1 && cd Debug18.1
cmake .. -DCMAKE_BUILD_TYPE=Debug -DPG_CONFIG=$(pgm pg_config 18.1-debug)
make -j$(nproc)
make install
```

Or using the bootstrap script:
```bash
./bootstrap -DCMAKE_BUILD_TYPE=Debug
cd build && make && make install
```

**Produces three shared libraries:**
- `timescaledb.so` — loader
- `timescaledb-<ver>.so` — Apache core (from `src/`)
- `timescaledb-tsl-<ver>.so` — TSL features (from `tsl/src/`)

### Formatting

```bash
make clang-format     # C/H files (clang-format >= 17)
make cmake-format     # CMakeLists.txt
make perltidy         # Perl test scripts
make format           # All three
```

## Testing

```bash
make installcheck     # Regression tests against running server
make regresscheck     # Spins up temp server for regression tests
make isolationcheck   # Concurrency/isolation tests
make provecheck       # TAP/Perl tests
```

**Test file layout:**
- `test/sql/*.sql` / `test/expected/*.sql` — Apache tests
- `tsl/test/sql/*.sql` / `tsl/test/expected/*.sql` — TSL tests
- Version-specific: `test/sql/foo-17.sql` for PG17-specific output
- Templates: `test/sql/foo.sql.in` → CMake generates versioned files

**Local dev workflow:**
```bash
cd Debug18.1 && make -j$(nproc) && make install
pgm ri mytest         # Reinitialize test instance
pgm c mytest          # Connect via psql
```

## Architecture

### Hypertables and Chunks

A hypertable is a virtual table backed by chunks (regular PG tables). Each
chunk covers a bounded range in the time dimension (and optionally space
dimensions). Tuple routing dispatches INSERTs to the correct chunk.

### Columnar Compression

Chunks are compressed into a paired internal table storing columnar batches
(up to 1000 rows each). Segmentby columns partition batches; orderby columns
control sort order within segments. Algorithms: DeltaDelta (timestamps),
Gorilla (floats), Dictionary (low-cardinality), Array (fallback), Bool, UUID.

User-facing API: `compress_chunk()` / `convert_to_columnstore()`,
`decompress_chunk()` / `convert_to_rowstore()`.

### Query Execution

Custom plan nodes read compressed data efficiently:
- **ColumnarScan** — scans compressed batches with qual pushdown (min/max, bloom)
- **ColumnarIndexScan** — index scan over columnar data
- **VectorAgg** — vectorized aggregation on compressed batches
- **DecompressChunk** — legacy decompression node

### Cross-Module Functions

TSL code is dynamically loaded. The `CrossModuleFunctions` struct in
`src/cross_module_fn.h` defines function pointers that TSL overrides at
init time (`tsl/src/init.c`). Apache stubs return errors for TSL features.

### Continuous Aggregates

Materialized partial aggregates stored in an internal hypertable. Invalidation
logs track source mutations; refresh policies incrementally re-materialize
affected time buckets.

## Code Style

- PostgreSQL coding conventions, BSD layout, 4-column tabs
- Functions/variables: `lowercase_underscore`
- Types: `UpperCamelCase` (`typedef struct MyType { ... } MyType;`)
- Module namespacing: prefix with module name (`cache_initialize`, not `initialize_cache`)
- OOP via struct embedding and function pointer vtables
- Prefer stack allocation over heap
- `FIXME` banned (CI enforces); use `TODO`
- Error messages follow PG error style guide
- License headers required (Apache for `src/`, Timescale for `tsl/`)
- See `docs/StyleGuide.md` for full details

## Committing

- Run `make clang-format` before committing
- Stage files explicitly — never use `git add -A` or `git commit -a`
- Commit messages: imperative tense, ≤50 char subject, blank line, then body
- Follow the [seven rules](https://chris.beams.io/posts/git-commit/#seven-rules)
- Link issues with `Fixes #123` or `Closes #321` in the message body
- A pre-commit hook validates message format (installed by CMake)
- Do NOT add "Co-Authored-By: Claude" or any "created by Claude" attribution

## Versioning and Upgrades

- `version.config` tracks current and previous version
- `sql/updates/latest-dev.sql` — SQL changes for current dev cycle
- `sql/updates/A--B.sql` — migration scripts between releases
- Catalog tables in `_timescaledb_catalog`, functions in `_timescaledb_functions`
