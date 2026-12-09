# Changelog
## Release 1.0.0
* Initial multilang release that adds support for csharp clients

## Release 1.0.1
* **Dependency update.** The native layer now builds on AWS Glue Schema Registry for Java 1.1.27, with its dependency upgrades for vulnerability fixes (#498, #499).
* **Dependency update.** `aws-c-common` is upgraded from v0.7.4 to v0.12.6 (#496).
* **Build.** `clang-tidy` no longer checks the headers of fetched dependencies (#496).

## Release 2.0.0
* **Fix.** The musl build no longer fails on an implicit `char` to `bool` conversion in the native deserializer (#541).
* **Dependency update.** The native layer now builds on AWS Glue Schema Registry for Java 3.0.1 (#533, #550, #555, #560, #563). See the root `CHANGELOG.md` for 2.0.0 to 3.0.1.
* **Security fix.** The native layer gets the Netty 4.1.138.Final pin for CVE-2026-33870 (#548), and the scala-library 2.13.18 and Jackson pins for CVE-2022-36944 and CVE-2026-110879 (#554).
* **Dependency update.** AWS SDK for Java v1 (`aws-java-sdk-sts`) is removed from the native build (#538).
* **Build.** The zlib download in the musl GraalVM image is pinned by SHA-256 (#565).
* **Build.** Publishing a `csharp-vX.Y.Z` GitHub release now starts the NuGet release build (`nuget-release.yml`) (#562).
* **Build.** A new workflow, `release-tag-check.yml`, checks release tags (#562).
* **Build.** The C# GitHub Actions build now installs Maven 3.9.15, and falls back to the Apache archive if the first download fails (#520, #521).
* **Demos.** The C# demo projects now use the `AWS.Glue.SchemaRegistry` NuGet package (#520).
