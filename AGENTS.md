# AGENTS.md — zio-mavencentral

`zio-mavencentral` is a published Scala 3 / ZIO 2 library (`com.jamesward:zio-mavencentral_3`) for
working with Maven Central: the typed read API (`MavenCentral`), jar/zip downloads, the on-disk
`JarCache`, `GavCacheMiddleware` for zio-http, GAV `PathCodec`s, and the Sonatype Central Portal
publishing client (`MavenCentral.Deploy.Sonatype`). See `README.md` for the feature overview.
It is a library: releases go through sbt-ci-release with `versionScheme := Some("semver-spec")`.

Follow the `zen-of-projects` Skill; this file records only project-specific facts and exceptions.

## Skills

Extract the Skills with `./sbta extractSkillsJars` (into `.kiro/skills/`) and read the relevant ones before working.

- For Scala 3 and ZIO code (writing or reviewing it), follow `zen-of-scala`.
- For design, domain modeling, effects and testing strategy, follow `zen-of-james`.
- For project and build conventions, follow `zen-of-projects`.

## Build, Test & Dev Workflow

- Use the MCP server named `sbta` for sbt interactions. It is the stdio server `./sbta --mcp` (configured in
  `.mcp.json` for Claude Code and `.kiro/settings/mcp.json` for Kiro), which starts sbt itself when it isn't
  running. In Claude Code its tools are deferred: load them with ToolSearch (search `sbta`). Prefer the
  structured tools (`compile`, `test` with `full`, `check` after edits, ...) and `sbt-task` for anything else.
  If it is unavailable, say so and fall back to the `./sbta` launcher. Logs: `project/target/sbta/mcp.log`
  and `project/target/sbta/boot.log`.
- Commands (CLI fallback form):
  - `./sbta "Test / compile"` — compile main + tests.
  - `./sbta testFull` — full test suite (what CI runs).
  - `./sbta "Test / compile; testFull"` — full validation (maintenance routine).
  - `./sbta "testOnly *MavenCentralSpec -- -t downloadAndExtractZip"` — a single test.
- `--sun-misc-unsafe-memory-access=allow` is added to forked test JVMs only when running on JDK 24+.
- Most tests hit the real (free) Maven Central over the network. The Sonatype `upload and verify`
  test publishes for real and only runs when `OSS_DEPLOY_USERNAME` and `OSS_DEPLOY_PASSWORD` are
  set — do not set them unless explicitly asked.
- In Claude Code cloud sessions, `MavenCentralSpec` "coordinates Maven Central rejects with 400 are
  not found, not errors" fails for the 1,200-character artifactId: the session's egress answers
  zio-http's HEAD for that path with 503 (curl gets repo1's 400), so `javadocUri` fails with
  `NotFoundOnFallback`. It passes in CI; there, treat the PR's CI as the authority for that test.
- In Claude Code cloud sessions repo1.maven.org can also answer every request with HTTP 429, and then
  more of `MavenCentralSpec` fails (`TemporaryServerError: 429: 429` or `NotFoundOnFallback`):
  `isModifiedSince groupId`, `artifactExists`, `javadocUri`, `downloadAndExtractZip*`, and `MavenCentralRepo falls
  over from a bad mirror to a working one`. The test log then shows `url=https://repo1.maven.org/...
  status_code=429` lines (the limit is intermittent, so a single curl can still get 200). If they fail
  the same way on the unchanged default branch, treat the PR's CI as the authority for those tests too.

## Hostile input

The library reads content its users don't control (artifacts and metadata from Maven Central and its
mirrors) and serves paths chosen by an app's anonymous clients (`GavCacheMiddleware`, the GAV
`PathCodec`s, `JarCache`). The first adversarial review (2026-12) fixed three of these; keep them:

- `extractZipFile` resolves each entry under the normalized destination and fails with a
  `ZipException` for an entry that escapes it (`../`, absolute names) or isn't a valid path
  (`ExtractZipSpec`).
- `JarCache.jarFileName` is injective (each coordinate escapes `%`, `_` and `/`), so two GAVs never
  share a cached file, and a failed fetch for one can't delete another's jar.
- `GavCacheMiddleware.stableEtag` percent-encodes each path segment: zio-http hands handlers decoded
  segments and writes header values as they are, so a raw segment would add response headers.

Still open (details aren't published in this public repository; the 2026-12 maintenance report
has them): no cap on bytes a
jar entry decompresses to, on extracted bytes and entry count, or on download size and duration;
an unbounded `JarCache`; `GavCacheMiddleware` treating any 4+-segment path as an immutable GAV;
malformed upstream XML surfacing as a defect; per-request cost of large directory listings; and the
shared repo1 rate limit having no per-client fairness.

## Maintenance routine

`.factory/MAINTENANCE.md`, run on a schedule by the factory.

## Releasing

- Run the `Tag Release` workflow (or push a `v<major>.<minor>.<patch>` tag, see `DEV.md`);
  `release.yml` runs `testFull` then `ci-release`.
