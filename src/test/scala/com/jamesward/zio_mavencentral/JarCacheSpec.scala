package com.jamesward.zio_mavencentral

import com.jamesward.zio_mavencentral.MavenCentral.{GroupArtifactVersion, JarMeta, NotFoundError, gav}
import zio.*
import zio.http.Client
import zio.test.*

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.zip.{ZipEntry, ZipOutputStream}

object JarCacheSpec extends ZIOSpecDefault:

  /** Build a real on-disk jar with the given (path -> bytes) entries. */
  private def writeJar(target: File, entries: Map[String, Array[Byte]]): Unit =
    target.getParentFile.mkdirs()
    val out = new ZipOutputStream(java.io.FileOutputStream(target))
    try
      for (path, bytes) <- entries do
        out.putNextEntry(new ZipEntry(path))
        out.write(bytes)
        out.closeEntry()
    finally out.close()

  /** Recursively delete a directory tree. Safe on missing paths. */
  private def recursivelyDelete(f: File): Unit =
    if f.isDirectory then
      val cs = f.listFiles
      if cs != null then cs.foreach(recursivelyDelete)
    f.delete()
    ()

  /** Test downloader factory: each call to `download(gav, target)` writes
   *  the corresponding fixture jar (built lazily from `entriesFor`) to
   *  `target`. Optionally awaits a gate for concurrency tests, and
   *  records call counts per GAV. */
  private def fakeDownloader(
    entriesFor: GroupArtifactVersion => Option[Map[String, Array[Byte]]],
    callCount: Ref[Map[GroupArtifactVersion, Int]],
    gate: Option[Promise[Nothing, Unit]] = None,
  ): (GroupArtifactVersion, File) => ZIO[Client, NotFoundError, JarMeta] =
    (gav, target) =>
      callCount.update(m => m.updated(gav, m.getOrElse(gav, 0) + 1)) *>
        ZIO.foreachDiscard(gate)(_.await) *>
        ZIO.fromOption(entriesFor(gav))
          .orElseFail(NotFoundError(gav.groupId, gav.artifactId, gav.version))
          .flatMap(entries => ZIO.attemptBlockingIO(writeJar(target, entries)).orDie)
          .as(JarMeta(None, None))

  private val gavA = gav("g", "a", "1")
  private val gavB = gav("g", "b", "1")
  private val gavMissing = gav("g", "missing", "1")
  private val gavCorrupt = gav("g", "corrupt", "1")

  private lazy val sampleSizes: Map[String, Long] = sampleEntries.map((name, bytes) => name -> bytes.length.toLong)

  private val sampleEntries: Map[String, Array[Byte]] = Map(
    "index.html"        -> "<html>index</html>".getBytes(StandardCharsets.UTF_8),
    "pkg/Foo.html"      -> "<html>Foo</html>".getBytes(StandardCharsets.UTF_8),
    "pkg/Bar.html"      -> "<html>Bar</html>".getBytes(StandardCharsets.UTF_8),
    "pkg/sub/Baz.html"  -> "<html>Baz</html>".getBytes(StandardCharsets.UTF_8),
    "element-list"      -> "pkg\npkg.sub\n".getBytes(StandardCharsets.UTF_8),
  )

  /** Bytes that look like they came from a botched upstream publish:
   *  a non-empty file (so `Content-Length` matches what the server
   *  promised) of all zeros — no zip End-of-Central-Directory record,
   *  so `ZipFile`'s constructor fails with `ZipException`. This is
   *  exactly the shape of the real corrupt
   *  `webvr-polyfill-dpdb/1.0.7.jar` we observed in production. */
  private val corruptBytes: Array[Byte] = new Array[Byte](16561)

  private val fixtures: GroupArtifactVersion => Option[Map[String, Array[Byte]]] =
    g => if g == gavMissing then None else Some(sampleEntries)

  /** Like [[fakeDownloader]], but writes raw bytes without zipping —
   *  used to simulate Maven Central serving a corrupt jar. */
  private def corruptDownloader(
    callCount: Ref[Map[GroupArtifactVersion, Int]],
  ): (GroupArtifactVersion, File) => ZIO[Client, NotFoundError, JarMeta] =
    (gav, target) =>
      callCount.update(m => m.updated(gav, m.getOrElse(gav, 0) + 1)) *>
        ZIO.attemptBlockingIO:
          target.getParentFile.mkdirs()
          val out = java.io.FileOutputStream(target)
          try out.write(corruptBytes) finally out.close()
        .orDie
        .as(JarMeta(None, None))

  /** Writes corrupt bytes for the first `corruptFor` calls (per GAV), then a
   *  valid jar — to exercise the bounded corrupt-download retry in
   *  [[JarCache.get]]. */
  private def flakyDownloader(
    corruptFor: Int,
    callCount: Ref[Map[GroupArtifactVersion, Int]],
  ): (GroupArtifactVersion, File) => ZIO[Client, NotFoundError, JarMeta] =
    (gav, target) =>
      callCount.updateAndGet(m => m.updated(gav, m.getOrElse(gav, 0) + 1)).flatMap: counts =>
        val n = counts.getOrElse(gav, 0)
        ZIO.attemptBlockingIO:
          target.getParentFile.mkdirs()
          if n <= corruptFor then
            val out = java.io.FileOutputStream(target)
            try out.write(corruptBytes) finally out.close()
          else
            writeJar(target, sampleEntries)
        .orDie
        .as(JarMeta(None, None))

  /** A fresh tmp dir, recursively deleted when the scope closes. */
  private def tempDir(prefix: String): ZIO[Scope, Nothing, File] =
    ZIO.attemptBlockingIO(Files.createTempDirectory(prefix).nn.toFile).orDie
      .tap(tmp => ZIO.addFinalizer(ZIO.attempt(recursivelyDelete(tmp)).ignore))

  /** Provides a fresh JarCache (rooted in a unique tmp dir) plus the
   *  call-count Ref to the test body. The cache's scope cleans up
   *  ZipFile handles; we also recursively delete the tmp dir. */
  private def withCache[E, A](
    body: (JarCache, Ref[Map[GroupArtifactVersion, Int]]) => ZIO[Client & MavenCentral.MavenCentralRepo & Scope, E, A],
    gate: Option[Promise[Nothing, Unit]] = None,
  ): ZIO[Client & MavenCentral.MavenCentralRepo & Scope, E, A] =
    for
      callCount <- Ref.make(Map.empty[GroupArtifactVersion, Int])
      tmp       <- tempDir("jar-cache-test")
      cache     <- JarCache.make(tmp, fakeDownloader(fixtures, callCount, gate))
      result    <- body(cache, callCount)
    yield result

  /** Variant of [[withCache]] with explicit warm-idle and sweep-interval
   *  durations, for tests that exercise the warm/cold sweeper. The
   *  defaults in `JarCache.make` are tuned for production (30 min /
   *  1 min); tests need much smaller values. */
  private def withTunedCache[E, A](
    warmIdleTtl: Duration,
    sweepInterval: Duration,
    coldIdleTtl: Option[Duration] = None,
  )(
    body: (JarCache, Ref[Map[GroupArtifactVersion, Int]]) => ZIO[Client & MavenCentral.MavenCentralRepo & Scope, E, A],
  ): ZIO[Client & MavenCentral.MavenCentralRepo & Scope, E, A] =
    for
      callCount <- Ref.make(Map.empty[GroupArtifactVersion, Int])
      tmp       <- tempDir("jar-cache-test")
      cache     <- JarCache.make(
                     tmp,
                     fakeDownloader(fixtures, callCount),
                     warmIdleTtl   = warmIdleTtl,
                     coldIdleTtl   = coldIdleTtl,
                     sweepInterval = sweepInterval,
                   )
      result    <- body(cache, callCount)
    yield result

  private def downloads(callCount: Ref[Map[GroupArtifactVersion, Int]], gav: GroupArtifactVersion): UIO[Int] =
    callCount.get.map(_.getOrElse(gav, 0))

  def spec = suite("JarCache")(

    test("GAVs whose coordinates differ only in where `_` and `/` fall get different files") {
      // `com.example/foo_2.13/1.0` and `com.example_foo/2.13/1.0` both used
      // to map to `com.example_foo_2.13_1.0.jar`, so a request for a GAV
      // that doesn't exist deleted the other GAV's cached jar.
      val real    = gav("com.example", "foo_2.13", "1.0")
      val clash   = gav("com.example_foo", "2.13", "1.0")
      val escaped = gav("a%5F", "b", "1")
      val body = ZIO.scoped:
        for
          callCount <- Ref.make(Map.empty[GroupArtifactVersion, Int])
          tmp       <- tempDir("jar-cache-collision-test")
          cache     <- JarCache.make(tmp, fakeDownloader(g => Option.when(g == real)(sampleEntries), callCount))
          handle    <- cache.get(real)
          missing   <- cache.get(clash).either
          stillOn   <- ZIO.attempt(File(tmp, JarCache.jarFileName(real)).exists()).orDie
          read      <- handle.readEntry("index.html").map(String(_, StandardCharsets.UTF_8))
        yield assertTrue(
          JarCache.jarFileName(real) != JarCache.jarFileName(clash),
          JarCache.jarFileName(escaped) != JarCache.jarFileName(gav("a_", "b", "1")),
          missing.isLeft,
          stillOn,
          read == "<html>index</html>",
        )
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("get downloads, opens, and reads entries via random access") {
      val body = ZIO.scoped:
        withCache: (cache, _) =>
          for
            handle    <- cache.get(gavA)
            hasFoo    <- handle.hasEntry("pkg/Foo.html")
            hasNope   <- handle.hasEntry("nope")
            fooString <- handle.readEntryString("pkg/Foo.html")
          yield assertTrue(
            handle.gav == gavA,
            hasFoo,
            !hasNope,
            fooString == "<html>Foo</html>",
          )
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("entryNames lists all entries; filterEntryNames and filterEntrySizes match predicate") {
      val body = ZIO.scoped:
        withCache: (cache, _) =>
          for
            handle <- cache.get(gavA)
            all    <- handle.entryNames
            htmls  <- handle.filterEntryNames(_.endsWith(".html"))
            sizes  <- handle.filterEntrySizes(_.endsWith(".html"))
          yield assertTrue(
            all == sampleEntries.keySet,
            htmls == Set("index.html", "pkg/Foo.html", "pkg/Bar.html", "pkg/sub/Baz.html"),
            sizes.keySet == htmls,
            sizes.forall((name, size) => size.contains(sampleSizes(name))),
          )
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("entrySize gives an entry's size, and fails with JarEntryNotFound for a missing path") {
      val body = ZIO.scoped:
        withCache: (cache, _) =>
          for
            handle  <- cache.get(gavA)
            foo     <- handle.entrySize("pkg/Foo.html")
            missing <- handle.entrySize("does-not-exist.html").either
          yield assertTrue(
            foo.contains(sampleSizes("pkg/Foo.html")),
            missing.left.toOption.contains(JarCache.JarEntryNotFound(gavA, "does-not-exist.html")),
          )
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("readFully reads exactly the bytes, whatever size the jar records") {
      val data  = Array.tabulate[Byte](100_000)(i => (i % 251).toByte)
      def read(size: Long) = JarCache.readFully(java.io.ByteArrayInputStream(data), size)
      assertTrue(
        read(data.length.toLong).sameElements(data), // recorded correctly
        read(-1L).sameElements(data),                // not recorded
        read(10L).sameElements(data),                // recorded too small
        read(200_000L).sameElements(data),           // recorded too large
        read(0L).sameElements(data),
        JarCache.readFully(java.io.ByteArrayInputStream(Array.emptyByteArray), 0L).isEmpty,
      )
    },

    test("readEntry on a missing path fails with JarEntryNotFound") {
      val body = ZIO.scoped:
        withCache: (cache, _) =>
          for
            handle <- cache.get(gavA)
            result <- handle.readEntry("does-not-exist.html").either
          yield assertTrue(result.left.toOption.contains(JarCache.JarEntryNotFound(gavA, "does-not-exist.html")))
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("streamEntry reads bytes without materializing the whole entry") {
      val body = ZIO.scoped:
        withCache: (cache, _) =>
          for
            handle   <- cache.get(gavA)
            // Use a tiny chunkSize to make sure the result is reassembled
            // from multiple chunks rather than a single read.
            asString <- handle
                          .streamEntry("pkg/Foo.html", chunkSize = 4)
                          .via(zio.stream.ZPipeline.utf8Decode)
                          .runFold("")(_ + _)
          yield assertTrue(asString == "<html>Foo</html>")
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("streamEntry on a missing path fails with JarEntryNotFound") {
      val body = ZIO.scoped:
        withCache: (cache, _) =>
          for
            handle <- cache.get(gavA)
            result <- handle.streamEntry("does-not-exist.html").runCollect.either
          yield assertTrue(result.left.toOption.contains(JarCache.JarEntryNotFound(gavA, "does-not-exist.html")))
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("repeated get for the same GAV downloads only once") {
      val body = ZIO.scoped:
        withCache: (cache, callCount) =>
          for
            _     <- cache.get(gavA)
            _     <- cache.get(gavA)
            _     <- cache.get(gavA)
            n     <- downloads(callCount, gavA)
            sized <- cache.size
          yield assertTrue(
            n == 1,
            // Cache has a single entry; the handles returned above all
            // delegate to the same `CacheEntry` (handles themselves are
            // lightweight pointers and are no longer reference-equal).
            sized == 1,
          )
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("concurrent get for the same GAV deduplicates downloads") {
      def contend(gate: Promise[Nothing, Unit])(cache: JarCache, callCount: Ref[Map[GroupArtifactVersion, Int]]) =
        for
          fibers  <- ZIO.foreachPar(1 to 16)(_ => cache.get(gavA)).fork
          // All 16 fibers contend on the in-flight download. Open
          // the gate so the single owner can finish.
          _       <- gate.succeed(())
          handles <- fibers.join
          n       <- downloads(callCount, gavA)
          sized   <- cache.size
        yield assertTrue(
          n == 1,
          handles.size == 16,
          // All callers see the single cached entry.
          sized == 1,
        )
      val body = ZIO.scoped:
        Promise.make[Nothing, Unit].flatMap(gate => withCache(contend(gate), Some(gate)))
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("get for a missing GAV fails with NotFoundError and is not cached") {
      val expected = NotFoundError(gavMissing.groupId, gavMissing.artifactId, gavMissing.version)
      val body = ZIO.scoped:
        withCache: (cache, callCount) =>
          for
            r1 <- cache.get(gavMissing).either
            r2 <- cache.get(gavMissing).either
            n  <- downloads(callCount, gavMissing)
          yield assertTrue(
            r1.left.toOption.contains(expected),
            r2.left.toOption.contains(expected),
            // A failure is not cached: a retry re-invokes the downloader.
            n == 2,
          )
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("an unreachable upstream fails with UpstreamUnavailableError, is not cached, and leaves no partial file") {
      // Writes half a jar, then fails the way a dropped connection does.
      def failing(calls: Ref[Int]): (GroupArtifactVersion, File) => ZIO[Client, JarCache.DownloadError, JarMeta] =
        (g, target) =>
          calls.update(_ + 1) *>
            ZIO.attemptBlockingIO(Files.write(target.toPath, corruptBytes)).orDie *>
            ZIO.fail(JarCache.UpstreamUnavailableError(g, "IOException (connection reset)"))
      val body = ZIO.scoped:
        for
          calls    <- Ref.make(0)
          tmp      <- tempDir("jar-cache-test")
          cache    <- JarCache.make(tmp, failing(calls))
          r1       <- cache.get(gavA).either
          r2       <- cache.get(gavA).either
          n        <- calls.get
          leftover <- ZIO.attemptBlockingIO(tmp.listFiles.nn.toList.filter(_.getName.endsWith(".jar"))).orDie
        yield assertTrue(
          r1.left.toOption.contains(JarCache.UpstreamUnavailableError(gavA, "IOException (connection reset)")),
          r2.isLeft,
          // Not cached and not retried as if corrupt: each get calls the downloader once.
          n == 2,
          leftover.isEmpty,
        )
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("httpDownloader types network failures as UpstreamUnavailableError with a readable reason") {
      // Netty's connect exceptions read "null: host/ip:port" when the JDK cause has no message.
      final class AnnotatedNoRouteToHostException(msg: String) extends java.net.NoRouteToHostException(msg)
      val noRoute: Throwable = AnnotatedNoRouteToHostException("null: repo1.maven.org/104.18.18.12:443")
      val download = JarCache.httpDownloader(_ => ZIO.fail(noRoute))
      val body = ZIO.scoped:
        for
          tmp <- ZIO.attemptBlockingIO(Files.createTempFile("jar-cache-test", ".jar").nn.toFile).orDie
          _   <- ZIO.addFinalizer(ZIO.attempt(tmp.delete()).ignore)
          r   <- download(gavA, tmp).either
        yield assertTrue(
          r.left.toOption.contains(JarCache.UpstreamUnavailableError(gavA, "NoRouteToHostException (repo1.maven.org/104.18.18.12:443)")),
        )
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("httpDownloader still dies on a non-network failure") {
      val download = JarCache.httpDownloader(_ => ZIO.fail(IllegalStateException("bug")))
      val body = ZIO.scoped:
        for
          tmp  <- ZIO.attemptBlockingIO(Files.createTempFile("jar-cache-test", ".jar").nn.toFile).orDie
          _    <- ZIO.addFinalizer(ZIO.attempt(tmp.delete()).ignore)
          exit <- download(gavA, tmp).exit
        yield assertTrue(exit.causeOption.exists(_.isDie))
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("describeUpstreamFailure names the failure") {
      assertTrue(
        JarCache.describeUpstreamFailure(java.net.UnknownHostException("repo.maven.apache.org")) ==
          "UnknownHostException (repo.maven.apache.org)",
        JarCache.describeUpstreamFailure(java.net.SocketException()) == "SocketException",
        JarCache.describeUpstreamFailure(java.io.IOException("Request to https://x timed out after 30 seconds")) ==
          "IOException (Request to https://x timed out after 30 seconds)",
      )
    },

    test("size and totalBytes reflect cached entries") {
      val body = ZIO.scoped:
        withCache: (cache, _) =>
          for
            sizeEmpty  <- cache.size
            bytesEmpty <- cache.totalBytes
            _          <- cache.get(gavA)
            _          <- cache.get(gavB)
            sizeAfter  <- cache.size
            bytesAfter <- cache.totalBytes
          yield assertTrue(
            sizeEmpty == 0,
            bytesEmpty == 0L,
            sizeAfter == 2,
            bytesAfter > 0L,
          )
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("contains returns true only after a successful get") {
      val body = ZIO.scoped:
        withCache: (cache, _) =>
          for
            before <- cache.contains(gavA)
            _      <- cache.get(gavA)
            after  <- cache.contains(gavA)
          yield assertTrue(!before, after)
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("ZipFile handles are closed when the cache scope finalizes") {
      // Open a cache, fetch a jar, then close the scope. After that
      // reading via the captured handle must fail because its ZipFile
      // was closed.
      val body = ZIO.scoped:
        for
          callCount  <- Ref.make(Map.empty[GroupArtifactVersion, Int])
          tmp        <- tempDir("jar-cache-close-test")
          handle     <- ZIO.scoped(JarCache.make(tmp, fakeDownloader(fixtures, callCount)).flatMap(_.get(gavA)))
          readResult <- handle.readEntry("pkg/Foo.html").exit
        yield assertTrue(readResult.isFailure)
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("warmCount tracks resident ZipFile handles separately from size") {
      // After a fresh fetch, the entry is warm (open ZipFile resident).
      val body = ZIO.scoped:
        withTunedCache(warmIdleTtl = 1.hour, sweepInterval = 1.hour): (cache, _) =>
          for
            _    <- cache.get(gavA)
            _    <- cache.get(gavB)
            s    <- cache.size
            warm <- cache.warmCount
          yield assertTrue(s == 2, warm == 2)
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("entries demote to cold after warmIdleTtl elapses with no access") {
      // Tiny idle TTL + tight sweep so the test doesn't have to wait long.
      // After fetching a jar and then idling for > warmIdleTtl, the
      // sweeper should close its ZipFile (warmCount → 0) but keep the
      // on-disk file (size unchanged).
      val body = ZIO.scoped:
        withTunedCache(warmIdleTtl = 100.millis, sweepInterval = 50.millis): (cache, _) =>
          for
            _    <- cache.get(gavA)
            // Wait long enough for at least one sweep after the TTL.
            _    <- ZIO.sleep(400.millis)
            s    <- cache.size
            warm <- cache.warmCount
          yield assertTrue(s == 1, warm == 0)
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("a cold entry re-promotes to warm on next access without re-downloading") {
      val body = ZIO.scoped:
        withTunedCache(warmIdleTtl = 100.millis, sweepInterval = 50.millis): (cache, callCount) =>
          for
            // Warm the entry, then let it go cold.
            handle          <- cache.get(gavA)
            _               <- ZIO.sleep(400.millis)
            warmAfterIdle   <- cache.warmCount
            // Touch the entry: should re-promote without invoking the
            // downloader again.
            foo             <- handle.readEntryString("pkg/Foo.html")
            warmAfterAccess <- cache.warmCount
            n               <- downloads(callCount, gavA)
          yield assertTrue(
            warmAfterIdle == 0,
            warmAfterAccess == 1,
            n == 1, // no re-download
            foo == "<html>Foo</html>",
          )
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("idle TTL resets on access") {
      // Access the entry inside the idle window; it must stay warm.
      val body = ZIO.scoped:
        withTunedCache(warmIdleTtl = 300.millis, sweepInterval = 50.millis): (cache, _) =>
          for
            handle          <- cache.get(gavA)
            // Touch the handle every 100ms for ~500ms (well past one TTL
            // worth of idle time, but never actually idle for 300ms).
            _               <- ZIO.foreachDiscard(1 to 5)(_ => handle.hasEntry("index.html") *> ZIO.sleep(100.millis))
            warmDuringTouch <- cache.warmCount
            // Now stop touching and let it go cold.
            _               <- ZIO.sleep(500.millis)
            warmAfterIdle   <- cache.warmCount
          yield assertTrue(warmDuringTouch == 1, warmAfterIdle == 0)
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("an in-flight stream blocks demotion until it completes") {
      // The sweeper must not close a ZipFile that an in-flight reader
      // still holds. We start a stream, let the sweeper run several
      // times while the stream is active, then let the stream complete
      // and check that demotion happens after.
      val body = ZIO.scoped:
        withTunedCache(warmIdleTtl = 50.millis, sweepInterval = 25.millis): (cache, _) =>
          for
            handle           <- cache.get(gavA)
            // `streamEntry`'s scope keeps the entry's refCount at 1
            // for the lifetime of the consumer. Run the consumer
            // slowly (with a delay between elements) so the sweeper has
            // multiple chances to attempt demotion while we're holding.
            streamFiber      <- handle
                                  .streamEntry("pkg/Foo.html", chunkSize = 1)
                                  .schedule(zio.Schedule.fixed(20.millis))
                                  .runDrain
                                  .fork
            // Let the sweeper run a few times during the stream.
            _                <- ZIO.sleep(200.millis)
            warmDuringStream <- cache.warmCount
            // Wait for the stream to finish, then for one more sweep.
            _                <- streamFiber.join
            _                <- ZIO.sleep(150.millis)
            warmAfterStream  <- cache.warmCount
          yield assertTrue(
            warmDuringStream == 1, // refCount > 0 blocked demotion
            warmAfterStream == 0,  // refCount == 0; demoted
          )
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("coldIdleTtl=None never evicts cold entries (default behavior)") {
      // With coldIdleTtl unset, an entry that has gone cold and stayed
      // idle indefinitely keeps its on-disk file and remains in the
      // cache map. Re-promotion still works without re-download.
      val body = ZIO.scoped:
        withTunedCache(warmIdleTtl = 50.millis, sweepInterval = 25.millis): (cache, callCount) =>
          for
            handle     <- cache.get(gavA)
            // Wait long enough for many sweep passes after the warm TTL.
            _          <- ZIO.sleep(500.millis)
            sized      <- cache.size
            warm       <- cache.warmCount
            downloads1 <- downloads(callCount, gavA)
            // Touch the entry; it must still be the same cached entry
            // (no re-download).
            foo        <- handle.readEntryString("pkg/Foo.html")
            downloads2 <- downloads(callCount, gavA)
          yield assertTrue(
            sized == 1,         // entry still in the cache
            warm == 0,          // demoted to cold
            downloads1 == 1,    // single original download
            downloads2 == 1,    // no re-download triggered by the touch
            foo == "<html>Foo</html>",
          )
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("coldIdleTtl evicts cold entries; re-get re-downloads") {
      // With coldIdleTtl set short, an idle cold entry is fully evicted:
      // removed from the cache map, on-disk file deleted. A subsequent
      // get for the same GAV re-runs the downloader.
      val body = ZIO.scoped:
        withTunedCache(
          warmIdleTtl   = 50.millis,
          sweepInterval = 25.millis,
          coldIdleTtl   = Some(150.millis),
        ): (cache, callCount) =>
          for
            _               <- cache.get(gavA)
            // After warmIdleTtl + coldIdleTtl + a sweep tick, the entry
            // should be evicted and removed from the map.
            _               <- ZIO.sleep(500.millis)
            sizedAfter      <- cache.size
            warmAfter       <- cache.warmCount
            downloadsBefore <- downloads(callCount, gavA)
            // Re-`get` triggers a full cache miss, which re-downloads
            // the jar (callCount increments).
            _               <- cache.get(gavA)
            downloadsAfter  <- downloads(callCount, gavA)
          yield assertTrue(
            sizedAfter == 0,         // entry was removed
            warmAfter == 0,
            downloadsBefore == 1,    // first miss
            downloadsAfter == 2,     // second miss: re-download
          )
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("access during the cold window resets the idle timer and prevents eviction") {
      val body = ZIO.scoped:
        withTunedCache(
          warmIdleTtl   = 50.millis,
          sweepInterval = 25.millis,
          coldIdleTtl   = Some(150.millis),
        ): (cache, callCount) =>
          for
            handle <- cache.get(gavA)
            // Touch the handle every 50ms for ~400ms — never idle for the
            // full coldIdleTtl. Each touch forces a brief warm period
            // (refCount + lastAccess update); the sweeper may demote
            // between touches but must NOT evict.
            _      <- ZIO.foreachDiscard(1 to 8)(_ => handle.hasEntry("index.html") *> ZIO.sleep(50.millis))
            sized  <- cache.size
            n      <- downloads(callCount, gavA)
          yield assertTrue(
            sized == 1,  // entry still cached
            n == 1,      // never re-downloaded
          )
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("a JarHandle held across an eviction fails loudly on next operation") {
      // Callers are expected to re-`get` a fresh handle after eviction.
      // Operations on the stale handle die with a defect mentioning
      // both shutdown and cold-eviction.
      val body = ZIO.scoped:
        withTunedCache(
          warmIdleTtl   = 50.millis,
          sweepInterval = 25.millis,
          coldIdleTtl   = Some(150.millis),
        ): (cache, _) =>
          for
            handle     <- cache.get(gavA)
            _          <- ZIO.sleep(500.millis) // long enough for warm-then-cold-then-evict
            readResult <- handle.readEntry("pkg/Foo.html").exit
          yield assertTrue(
            readResult.isFailure, // defect from `acquire`
          )
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("a corrupt upstream jar fails with UpstreamCorruptError, deletes the file, and is not cached") {
      // Mirrors the real production case (webvr-polyfill-dpdb/1.0.7) where
      // Maven Central returned a 200 OK with `application/java-archive`
      // and matching upstream checksums, but the bytes were all zeros —
      // not a valid zip. Pre-fix this escaped as an unhandled defect → 500.
      // The new behavior fails with a typed UpstreamCorruptError that the
      // caller can map to a 422.
      val body = ZIO.scoped:
        for
          callCount    <- Ref.make(Map.empty[GroupArtifactVersion, Int])
          tmp          <- tempDir("jar-cache-corrupt-test")
          cache        <- JarCache.make(tmp, corruptDownloader(callCount))
          first        <- cache.get(gavCorrupt).either
          // The on-disk file should have been deleted as part of the failure
          // path so it doesn't pile up alongside legitimate entries.
          onDiskExists <- ZIO.attempt(File(tmp, JarCache.jarFileName(gavCorrupt)).exists()).orDie
          // The corrupt entry should not have been registered in the cache.
          sized        <- cache.size
          cached       <- cache.contains(gavCorrupt)
          // A retry should re-invoke the downloader (corruption isn't cached).
          second       <- cache.get(gavCorrupt).either
          n            <- downloads(callCount, gavCorrupt)
        yield assertTrue(
          // Typed error rather than a defect or a NotFoundError.
          first.left.toOption.exists {
            case JarCache.UpstreamCorruptError(g, _, _) => g == gavCorrupt
            case _                                       => false
          },
          second.left.toOption.exists(_.isInstanceOf[JarCache.UpstreamCorruptError]),
          !onDiskExists,
          sized == 0,
          !cached,
          // Each get re-downloads (corruption isn't cached) and, since a
          // corrupt download is retried a bounded number of times, makes
          // `corruptRetries + 1` attempts. Two gets → 2 * (corruptRetries + 1).
          n == 2 * (JarCache.corruptRetries + 1),
        )
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

    test("a transient corrupt download recovers within the retry budget") {
      val body = ZIO.scoped:
        for
          callCount <- Ref.make(Map.empty[GroupArtifactVersion, Int])
          tmp       <- tempDir("jar-cache-flaky-test")
          // Corrupt for exactly `corruptRetries` attempts, then valid — so the
          // last retry (attempt corruptRetries + 1) succeeds and the entry is
          // cached, proving the bounded retry recovers transient corruption.
          cache     <- JarCache.make(tmp, flakyDownloader(JarCache.corruptRetries, callCount))
          result    <- cache.get(gavCorrupt).either
          n         <- downloads(callCount, gavCorrupt)
          cached    <- cache.contains(gavCorrupt)
        yield assertTrue(
          result.isRight,
          n == JarCache.corruptRetries + 1,
          cached,
        )
      body.provide(Client.default, MavenCentral.MavenCentralRepo.live)
    },

  ) @@ TestAspect.withLiveClock
