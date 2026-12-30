# AGENTS.md — zio-mavencentral

`zio-mavencentral` is a published Scala 3 / ZIO 2 library (`com.jamesward:zio-mavencentral_3`) for
working with Maven Central: the typed read API (`MavenCentral`), jar/zip downloads, the on-disk
`JarCache`, `GavCacheMiddleware` for zio-http, GAV `PathCodec`s, and the Sonatype Central Portal
publishing client (`MavenCentral.Deploy.Sonatype`). See `README.md` for the feature overview.
It is a library: releases go through sbt-ci-release with `versionScheme := Some("semver-spec")`.

Follow the `zen-of-projects` Skill; this file records only project-specific facts and exceptions.

## Skills

The Skills come from the `skills` MCP server (`https://mcp.jamesward.com/`, configured in `.mcp.json` and
`.kiro/settings/mcp.json`). Read the relevant ones before working. Where MCP Skills aren't listed (Claude Code
scheduled tasks), read them as resources, for example `skill://jamesward/skills/zen-of-projects/SKILL.md`.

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
`PathCodec`s, `JarCache`). Its main consumer, javadocs.dev, runs on one 1 GB dyno (400 MB heap) with
`-XX:+ExitOnOutOfMemoryError` and a 30 s router timeout, so unbounded memory there is a restart on
demand. The adversarial reviews (2026-12) set these; keep them:

- `extractZipFile` resolves each entry under the normalized destination and fails with a
  `ZipException` for an entry that escapes it (`../`, absolute names) or isn't a valid path
  (`ExtractZipSpec`).
- `JarCache.jarFileName` is injective (each coordinate escapes `%`, `_` and `/`), so two GAVs never
  share a cached file, and a failed fetch for one can't delete another's jar.
- `GavCacheMiddleware.stableEtag` percent-encodes each path segment: zio-http hands handlers decoded
  segments and writes header values as they are, so a raw segment would add response headers.
- Every limit fails typed (`MavenCentral.LimitExceeded`, `MalformedResponse`; in a `JarCache`
  `UpstreamCorruptError`, not retried, or `UpstreamUnavailableError` for time), never as a defect.
  Defaults are a few times the largest real artifacts (`aws-java-sdk-osgi` 1.12.780: a 460 MB
  javadoc jar inflating to 3.9 GB with a 522 MB entry; a sources jar with 155,882 entries and a
  20 MB central directory), and the README's "Limits" table lists them for users:
  - Responses read into memory (`MavenCentralRepo.request`, GCS listing pages) stop at
    `custom(maxBodyBytes)`, 16 MiB (largest real listing ~2.5 MB): a `Content-Length` over it fails
    before reading, a body that runs past it when it does. `LimitExceeded` doesn't trip a breaker.
    A HEAD response (`jarUri`, `javadocUri`, `sourcesUri`) is exempt: it has no body, and its
    `Content-Length` is the artifact's size. 0.21.0 and 0.22.0 checked it, so every jar over 16 MiB
    had no URL (webjars-file-service answered 503 for them).
  - Downloads to disk (`downloadJar`, `downloadAndExtractZip`, `JarCache.mavenCentralDownloader`,
    `httpDownloader`) take `DownloadLimits`: `maxBytes` 1 GiB (also checked against
    `Content-Length` first), `maxDuration` 10 minutes for the whole transfer (the 30 s
    `idleTimeout` alone let a slow, steady body run forever).
  - Zips take `ZipLimits`: `maxCentralDirectoryBytes` 64 MiB and `maxEntries` 1,000,000, checked by
    `Zips.checkCentralDirectory` from every end record (and ZIP64 record) in the last 64 KB before
    `ZipFile` reads the central directory whole into the heap (a jar that is mostly central
    directory would otherwise allocate its size on open), and again with `ZipFile.size()` (end
    records can understate the count). Extraction also counts inflated bytes, not recorded sizes:
    `maxEntryBytes` 1 GiB, `maxExtractedBytes` 8 GiB and `maxExpansionRatio` 100 (real jars inflate
    7 to 10 times, a deflate bomb ~1,000).
  - `JarCache.Limits`: `maxJars` 10,000, `maxDiskBytes` 4 GiB (least recently used idle jars
    evicted after each fetch), `maxWarmBytes` 128 MiB of central directories in warm `ZipFile`s
    (least recently used idle ones demoted after each fetch and each promotion), `zip` as above. A
    `get` hit counts as a use. Jars in use are never evicted or demoted.
  - `JarHandle.readEntry(path, maxBytes)` / `readEntryString(path, maxBytes)` count inflated bytes
    (an entry inflates past the size the central directory records); too big, or data that doesn't
    inflate, is `UpstreamCorruptError`. The one-argument forms are deprecated since 0.21.0 (remove
    in a later release); `entryStream` is unbounded by design, callers `take`.
  - Upstream XML goes through `MavenCentral.parseXml`: scala-xml's safe parser settings (no
    DOCTYPE), `maxXmlDepth` 100 (JDK 25's own secure-processing default, pinned for older JDKs);
    anything that doesn't parse is `MalformedResponse` (`latestOrFail`: `LatestUnavailable`).
  - Directory listings parse in linear time (`listedDirectory`, no regex; a `Chunk`, not `List`
    appends: 100,000 entries took over a minute of CPU before).
- Reading an entry's data (`readEntry(path, maxBytes)`, `entryStream`) fails with
  `UpstreamCorruptError` when its compressed data is invalid (`ZipException`, also a bad local
  header) or truncated (`EOFException`), at the start or partway through a stream; any other
  `IOException` there is the local disk, a defect. Both go through `JarHandle.dataFailure`
  (`JarCacheSpec` "entryStream: ..."). `streamEntry`, which dies on it, is deprecated since 0.22.0
  (remove in a later release). The central-directory lookups (`hasEntry`, `entrySize`,
  `entryNames`, `filter*`) stay `UIO`/`.orDie`: `ZipFile` holds the central directory in memory
  and validates names, comments and extra fields when it opens the jar (`openDownloaded` makes
  that `UpstreamCorruptError`), so a jar's contents can't fail them.
- `GavCacheMiddleware.isImmutableAssetPath` needs the first three segments to be coordinates Maven
  Central could hold (`isGroupId`, `isArtifactId`, `isVersion`), and both aspects take an
  `isImmutable` so an app keeps its own 4+-segment routes out. Don't tighten `gavFromPath` the
  same way: javadocs.dev's guard budgets the jar fetches it names.

Still open (details aren't published in this public repository): per-client fairness of the shared
repo1 rate limit (it belongs in the app's guard, not here).

## Maintenance routine

`.factory/MAINTENANCE.md`, run on a schedule by the factory.

## Releasing

- Run the `Tag Release` workflow (or push a `v<major>.<minor>.<patch>` tag, see `DEV.md`);
  `release.yml` runs `testFull` then `ci-release`.
