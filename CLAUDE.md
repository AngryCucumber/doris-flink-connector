# CLAUDE.md - AI Assistant Guide for doris-flink-connector

## Project Overview

Apache Doris Flink Connector — a connector enabling Apache Flink to read from and write to Apache Doris. Supports Flink versions 1.15 through 1.20. Licensed under Apache License 2.0.

- **GroupId**: `org.apache.doris`
- **ArtifactId**: `flink-doris-connector-${flink.major.version}`
- **Version**: 25.1.0-SNAPSHOT
- **Java**: 8 (source and target)

## Repository Structure

```
doris-flink-connector/
├── flink-doris-connector/          # Single Maven module (all source code)
│   ├── pom.xml                     # Module POM (the primary build file)
│   ├── src/main/java/org/apache/doris/flink/
│   │   ├── backend/                # Doris BE connectivity (Thrift-based)
│   │   ├── catalog/                # Flink Catalog implementation (DorisCatalog)
│   │   ├── cfg/                    # Configuration classes (DorisOptions, etc.)
│   │   ├── connection/             # Connection management
│   │   ├── datastream/             # DataStream API helpers
│   │   ├── deserialization/        # Deserialization schemas (Arrow, CSV, JSON)
│   │   ├── exception/              # Custom exception hierarchy
│   │   ├── lookup/                 # Lookup table functions
│   │   ├── rest/                   # REST client for Doris FE API
│   │   ├── serialization/          # Serialization (Row/RowData to formats)
│   │   ├── sink/                   # Sink implementation (DorisSink)
│   │   │   ├── batch/              # Batch writer
│   │   │   ├── committer/          # Two-phase commit logic
│   │   │   ├── copy/               # Copy-into mode writer
│   │   │   ├── schema/             # Schema change management
│   │   │   └── writer/             # Writer + serializers
│   │   ├── source/                 # Source implementation (DorisSource)
│   │   │   ├── assigners/          # Split assignment strategies
│   │   │   ├── enumerator/         # Split enumerator
│   │   │   ├── reader/             # Source readers
│   │   │   └── split/              # Split definitions
│   │   ├── table/                  # Flink SQL Table API integration
│   │   ├── tools/                  # Utility tools
│   │   └── util/                   # General utilities
│   ├── src/test/java/              # Tests (mirrors main structure)
│   └── src/test/resources/
│       ├── docker/doris/           # Docker config for test Doris instances
│       └── container/e2e/          # E2E test SQL scripts
├── tools/maven/                    # Checkstyle config files
├── .github/                        # CI workflows, PR/issue templates
├── build.sh                        # Interactive build script
├── env.sh                          # Environment validation
└── custom_env.sh.tpl               # Template for custom Maven settings
```

## Build Commands

```bash
# Standard build (default Flink 1.18)
cd flink-doris-connector && mvn clean package -DskipTests

# Build for a specific Flink version
mvn clean package -DskipTests -Dflink.version=1.20.0 -Dflink.major.version=1.20

# Run unit tests only
mvn test

# Run integration tests (requires Docker with Doris image)
mvn test -Dtest="*ITCase" -Dimage="apache/doris:doris-all-in-one-2.1.0"

# Run end-to-end tests (requires Docker)
mvn test -Dtest="*E2ECase" -Dimage="apache/doris:doris-all-in-one-2.1.0"

# Check code formatting
mvn spotless:check

# Apply code formatting
mvn spotless:apply

# Run checkstyle
mvn checkstyle:checkstyle

# Interactive build with Flink version selection
./build.sh
```

All Maven commands should be run from the `flink-doris-connector/` directory (where the pom.xml lives).

## Code Style and Formatting

### Spotless (Enforced in CI)
- Formatter: **google-java-format 1.7** with **AOSP style**
- Import order: `org.apache.flink`, `org.apache.flink.shaded`, `javax`, `java`, `scala`, then static imports
- Unused imports are automatically removed
- Run `mvn spotless:apply` before committing

### Checkstyle (8.14)
- Config: `tools/maven/checkstyle.xml`, suppressions in `tools/maven/suppressions.xml`
- Max file length: 3100 lines
- No TODOs with usernames in parentheses (e.g., `TODO(username)`)
- No trailing whitespace
- Prohibited APIs: `Throwables.propagate()`, `Boolean.getBoolean()`, `Integer.getInteger()`, `Long.getLong()`

### General Conventions
- Java 8 language level — no features from Java 9+
- UTF-8 encoding everywhere
- SLF4J for logging: `private static final Logger LOG = LoggerFactory.getLogger(ClassName.class);`
- Apache License header required on all source files

## Key Architecture Patterns

### Flink Connector APIs
- **Source**: Implements FLIP-27 (`Source<OUT, DorisSourceSplit, PendingSplitsCheckpoint>`)
- **Sink**: Implements FLIP-191 (`StatefulSink` + `TwoPhaseCommittingSink`)
- **Table**: `DorisDynamicTableFactory` implements both `DynamicTableSourceFactory` and `DynamicTableSinkFactory`
- **Catalog**: `DorisCatalog` extends `AbstractCatalog`
- **SPI**: Registered via `META-INF/services/org.apache.flink.table.factories.Factory`

### Builder Pattern
Core classes use builders for construction:
```java
DorisSource.<RowData>builder()
    .setDorisOptions(options)
    .setDorisReadOptions(readOptions)
    .setDeserializer(deserializer)
    .build();

DorisSink.Builder<RowData> builder = DorisSink.builder();
builder.setDorisOptions(options)
       .setDorisExecutionOptions(executionOptions)
       .setSerializer(serializer);
```

### Configuration
- Options defined via Flink's `ConfigOption<T>` in `DorisConfigOptions.java`
- Immutable config POJOs: `DorisOptions`, `DorisReadOptions`, `DorisExecutionOptions`, `DorisLookupOptions`
- Each has a static `Builder` inner class

### Exception Hierarchy
- `DorisException` (checked base) and `DorisRuntimeException` (unchecked base)
- Specific subtypes: `ConnectedFailedException`, `StreamLoadException`, `DorisSchemaChangeException`, `LabelAlreadyExistsException`, `DorisInternalException`, `DorisSystemException`

### Shaded Dependencies
The shade plugin relocates these to `org.apache.doris.shaded.*`:
- Arrow, Netty, Jackson, Commons Codec, Guava, Thrift

## Testing

### Frameworks
- **JUnit 4** (4.12) — not JUnit 5
- **Mockito** (4.2.0) with inline mocking
- **TestContainers** (1.17.6) for Docker-based tests
- **Flink MiniCluster** for integration tests

### Test Naming Conventions
| Pattern | Type | How to Run |
|---------|------|------------|
| `*Test.java` | Unit test | `mvn test` |
| `*ITCase.java` | Integration test | `mvn test -Dtest="*ITCase"` |
| `*E2ECase.java` | End-to-end test | `mvn test -Dtest="*E2ECase"` |

### Test Infrastructure
- `AbstractITCaseService` — base class for integration tests, manages Doris Docker container
- `AbstractE2EService` — base class for E2E tests
- IT and E2E tests require the Docker image `apache/doris:doris-all-in-one-2.1.0`
- Unit tests use `@VisibleForTesting` on internal methods/fields

## CI/CD (GitHub Actions)

| Workflow | Trigger | Purpose |
|----------|---------|---------|
| `build-connector.yml` | Push/PR | Builds for Flink 1.15–1.20 |
| `checkstyle.yaml` | PR only | Code style validation |
| `run-itcase.yml` | Manual/PR | Integration tests with Docker Doris |
| `run-e2ecase.yml` | Manual/PR | End-to-end tests with Docker Doris |
| `license-eyes.yml` | Push/PR | Apache license header check |

## Commit Message Convention

Format: `[Type](Component) Description (#PR_NUMBER)`

**Types**: `[Fix]`, `[Feature]`, `[Improve]`, `[Chore]`, `[test]`, `[source]`

**Examples**:
```
[Fix](mongdb-cdc) Schema Length Mismatch for ObjectId Non-id Fields (#588)
[Feature] support auto create table for shard table (#564)
[Improve](Stream) Optimize Flink stuck after streamload thread exits (#578)
```

## Supported Flink Versions

Build supports: 1.15.0, 1.16.0, 1.17.0, 1.18.0, 1.19.0, 1.20.0

Default Flink version in pom.xml: **1.18.0**

Note: Flink 1.15 uses `flink-python_2.12` (Scala 2.12 suffix); later versions use `flink-python`.

## Key Dependencies

| Dependency | Version | Notes |
|------------|---------|-------|
| Apache Flink | 1.18.0 (default) | Provided scope |
| Apache Arrow | 15.0.2 | For columnar data format |
| libthrift | 0.16.0 | Doris BE communication |
| Jackson | 2.13.3 | JSON serialization |
| Guava | 31.1-jre | Utilities |
| Flink CDC | 3.2.1 | MySQL/Oracle/PG/SQLServer/DB2/MongoDB CDC |
| ADBC Flight SQL | 0.12.0 | Arrow Flight SQL support |
| jsqlparser | 4.9 | SQL parsing |

## Important Notes for AI Assistants

1. **Always run `mvn spotless:apply`** (or remind the developer) after modifying Java files — CI will reject unformatted code
2. **Java 8 only** — do not use lambdas with var, try-with-resources improvements, or other post-Java-8 features. Diamond operator on anonymous classes is not allowed in Java 8
3. **All source files need Apache License headers** — use existing files as a template
4. **Single module project** — all code lives under `flink-doris-connector/`
5. **Tests use JUnit 4** — use `@Test`, `@Before`, `@After`, `@Rule` (not JUnit 5 annotations)
6. **Flink annotations**: Use `@PublicEvolving` for public API, `@VisibleForTesting` for test-accessible internals
7. **Flink validation**: Use `Preconditions.checkNotNull()` / `checkArgument()` from `org.apache.flink.util`
8. **PR template** requires: issue number, problem summary, behavior impact, test coverage, and doc updates
