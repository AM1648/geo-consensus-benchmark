# Geo-Consensus Benchmark

This project compares consensus protocols for a linearizable key-value register under
geo-distributed WAN conditions. The current bootstrap provides the Java build and test
environment. The node, client, and benchmark runner are planned.

## Development

Install a Java 21 JDK. The Gradle Wrapper downloads the pinned Gradle distribution on
first use. Use `gradlew.bat` in place of `./gradlew` on Windows.

```sh
./gradlew build           # Compile, check formatting, and run unit tests
./gradlew test            # Run unit tests
./gradlew spotlessApply   # Format Java sources
```

Shared libraries live in `core/`, protocol implementations in `protocols/`, and
the node and client in `applications/`.

- [Implementation specification](docs/spec/IMPLEMENTATION_SPEC.md)
- [Implementation plan and progress](docs/spec/IMPLEMENTATION_PLAN.md)
- [Development workflow](docs/DEVELOPMENT.md)

Licensed under the [Apache License 2.0](LICENSE).
