package com.jamesward.zio_mavencentral

import com.jamesward.zio_mavencentral.MavenCentral.{GroupArtifactVersion, JarMeta, MavenCentralRepo, NotFoundError}
import zio.*
import zio.concurrent.ConcurrentMap
import zio.http.{Client, Header, URL}
import zio.stream.{ZPipeline, ZSink, ZStream}

import java.io.File
import java.nio.charset.StandardCharsets
import java.util.zip.ZipFile

/**
 * On-disk jar cache with random-access reads and idle-driven heap eviction.
 *
 * Each cached GAV owns one immutable `.jar` file on disk and — when warm —
 * one open `java.util.zip.ZipFile` handle. Reads use `ZipFile`'s
 * random-access path: a `getEntry` lookup against the in-memory central
 * directory plus a `RandomAccessFile.seek` to the local file header.
 *
 * Two-tier lifetime model
 * -----------------------
 * Each cache entry is in one of two states:
 *
 *   - '''Warm''': an open `ZipFile` is held in heap (central-directory
 *     bytes, entry-offset hash table, inflater state, file handle). All
 *     reads against the entry are served directly from this handle.
 *   - '''Cold''': only the on-disk `.jar` file and the entry's metadata
 *     are retained. The heap cost of the warm `ZipFile` has been
 *     reclaimed.
 *
 * Entries enter Warm on the first access (cache miss → download → open)
 * and on any subsequent access while Cold. A periodic sweeper demotes
 * Warm entries to Cold once they have not been accessed for
 * [[warmIdleTtl]].
 *
 * If [[coldIdleTtl]] is set, the same sweeper also evicts Cold entries
 * that have not been accessed for at least that long: the entry is
 * removed from the cache and the on-disk `.jar` file is deleted. Future
 * `get` calls for the same GAV are full cache misses (re-download from
 * upstream). When `coldIdleTtl` is `None`, on-disk files persist for
 * the life of the cache and a process restart is the only natural
 * disk-side reset.
 *
 * This is the model that fits caches dominated by long-tail diversity
 * with a stable hot set: the popular working set stays warm with no
 * per-request open cost, and rarely-touched entries stop pinning heap
 * after `warmIdleTtl` (and stop pinning disk after `coldIdleTtl`)
 * without losing the on-disk download for genuinely hot GAVs.
 *
 * Concurrency
 * -----------
 * Cache misses are deduplicated per GAV via `Promise`-keyed single-flight
 * (the existing model). Each warm entry exposes its `ZipFile` through
 * an internal scoped acquire that atomically bumps a per-entry refcount
 * and returns the live `ZipFile`; the scope close decrements.
 *
 * The sweeper attempts to demote in a single atomic `Ref.modify` that
 * swaps `(refCount == 0 && idle, Some(zip))` to `(_, None)`. Either:
 *
 *   - The sweeper's modify wins: `state.zip` becomes `None`. Any reader
 *     entering after this point sees Cold, takes the promotion mutex,
 *     opens a fresh `ZipFile`, and proceeds. The taken old `ZipFile`
 *     is closed by the sweeper.
 *   - A reader's modify wins first: `refCount > 0`; the sweeper observes
 *     this and does nothing this round.
 *
 * Cold-eviction takes the entry's promotion mutex, ensuring no in-flight
 * `Cold → Warm` promotion is racing with the on-disk file delete. Any
 * `JarHandle` still held by a caller against an evicted entry will fail
 * loudly on its next operation; callers are expected to re-`get` the GAV.
 *
 * There is no window in which the sweeper closes a `ZipFile` while an
 * in-flight read holds it.
 */
final class JarCache private (
  cacheDir: File,
  jars: ConcurrentMap[GroupArtifactVersion, JarCache.CacheEntry],
  pendingFetches: ConcurrentMap[GroupArtifactVersion, Promise[JarCache.GetError, JarCache.JarHandle]],
  download: (GroupArtifactVersion, File) => ZIO[Client & MavenCentralRepo, JarCache.DownloadError, JarMeta],
  label: String,
  warmIdleTtl: Duration,
  coldIdleTtl: Option[Duration],
):
  /**
   * Get (or fetch-and-open) the cached jar for `gav`.
   *
   *   - Cache hit (Warm or Cold): returns the existing [[JarCache.JarHandle]]
   *     immediately. If the entry is Cold, the next operation on the
   *     handle will transparently re-promote it to Warm.
   *   - Cache miss: at most one fiber per GAV downloads + opens; concurrent
   *     callers for the same GAV await the same `Promise`.
   *   - Cache miss with corrupt upstream bytes: fails with
   *     [[JarCache.UpstreamCorruptError]] (not [[MavenCentral.NotFoundError]]).
   *     Maven Central is rare-but-not-impossibly known to host malformed
   *     jars from botched publishes (zero-byte payloads, truncated
   *     archives, etc.). Distinguishing this case lets callers map it
   *     to a 422-style HTTP response rather than a 404 (the artifact
   *     does exist, it's just unprocessable) or — worse — letting it
   *     escape as an unhandled defect → 500.
   *   - Cache miss when upstream can't be reached (network error, timeout,
   *     or 5xx / 429 / 403 from every mirror): fails with
   *     [[JarCache.UpstreamUnavailableError]]. Not cached and not retried
   *     here; a later `get` tries again.
   */
  def get(gav: GroupArtifactVersion): ZIO[Client & MavenCentralRepo, JarCache.GetError, JarCache.JarHandle] =
    jars.get(gav).flatMap:
      case Some(entry) =>
        ZIO.succeed(JarCache.JarHandle(entry))
      case None =>
        for
          myPromise    <- Promise.make[JarCache.GetError, JarCache.JarHandle]
          maybeWaiting <- pendingFetches.putIfAbsent(gav, myPromise)
          handle       <- maybeWaiting.fold(fetchAsWinner(gav, myPromise))(awaitInFlight(gav, _))
        yield handle

  private def awaitInFlight(
    gav: GroupArtifactVersion,
    inFlight: Promise[JarCache.GetError, JarCache.JarHandle],
  ): IO[JarCache.GetError, JarCache.JarHandle] =
    ZIO.logAnnotate(
      LogAnnotation("label", label),
      LogAnnotation("gav", gav.toString),
    )(ZIO.logInfo("Awaiting in-flight jar fetch")) *> inFlight.await

  private def fetchAsWinner(
    gav: GroupArtifactVersion,
    myPromise: Promise[JarCache.GetError, JarCache.JarHandle],
  ): ZIO[Client & MavenCentralRepo, JarCache.GetError, JarCache.JarHandle] =
    // We won the single-flight slot. Re-check `jars` before
    // downloading: a prior winner for this GAV may have
    // completed between our `jars.get` (which saw None) and our
    // `putIfAbsent`. That winner does `jars.put` *before* it
    // removes its pending slot, so if we don't re-check here we
    // can win a stale slot and redundantly re-download an entry
    // that already exists (the CI-flaky "downloads twice" race).
    for
      fresh  <- jars.get(gav).map:
                  case Some(entry) => ZIO.succeed(JarCache.JarHandle(entry))
                  case None        =>
                    // Upstream corruption is usually a transient truncated /
                    // mangled transfer that a re-download fixes (the corrupt
                    // file is deleted before we fail, so each attempt re-fetches
                    // cleanly). Retry a bounded number of times on
                    // UpstreamCorruptError only — never on NotFound (a 404
                    // won't become present by retrying).
                    fetchAndOpen(gav).retry(
                      Schedule.recurs(JarCache.corruptRetries).whileInput[JarCache.GetError]:
                        case _: JarCache.UpstreamCorruptError     => true
                        case _: NotFoundError                     => false
                        case _: JarCache.UpstreamUnavailableError => false
                    )
      handle <- fresh.onExit(exit => pendingFetches.remove(gav) *> myPromise.done(exit))
    yield handle

  /**
   * Cache miss path: download the jar, open a `ZipFile` for it, and
   * register a new [[JarCache.CacheEntry]] in `jars`.
   *
   * The fresh entry starts Warm with `refCount = 0`: the next caller
   * (typically the same fiber, immediately) will bump `refCount` via
   * `acquire` for its own operation. If no such caller arrives before
   * `warmIdleTtl` elapses, the sweeper will demote it.
   *
   * If the downloaded bytes don't parse as a valid zip (Maven Central
   * occasionally hosts malformed jars from botched publishes — e.g.
   * a 16 KB file that's all zero bytes, with a 200 OK and matching
   * MD5/SHA1 checksums on the upstream side), we delete the corrupt
   * file from disk, log a warning, and fail with
   * [[JarCache.UpstreamCorruptError]] so the route handler can
   * distinguish "cannot be parsed" from "doesn't exist."
   */
  private def fetchAndOpen(gav: GroupArtifactVersion): ZIO[Client & MavenCentralRepo, JarCache.GetError, JarCache.JarHandle] =
    val jarFile = File(cacheDir, JarCache.jarFileName(gav))
    for
      _                <- ZIO.logAnnotate(
                            LogAnnotation("label", label),
                            LogAnnotation("gav", gav.toString),
                          )(ZIO.logInfo("Downloading jar"))
      // A failed transfer can leave a partial file behind; remove it so a
      // later attempt starts clean.
      (duration, meta) <- download(gav, jarFile)
                            .tapError(_ => ZIO.attemptBlockingIO(jarFile.delete()).ignore)
                            .timed
      sizeBytes        <- ZIO.attempt(jarFile.length()).orDie
      _                <- ZIO.logAnnotate(
                            LogAnnotation("label", label),
                            LogAnnotation("gav", gav.toString),
                            LogAnnotation("sizeKb", (sizeBytes / 1024).toString),
                            LogAnnotation("durationMs", duration.toMillis.toString),
                          )(ZIO.logInfo("Downloaded jar"))
      zipFile          <- openDownloaded(gav, jarFile, sizeBytes)
      state            <- Ref.make(JarCache.EntryState(refCount = 0, zip = Some(zipFile)))
      promotionMutex   <- Semaphore.make(1)
      lastAccess       <- Ref.make(java.lang.System.nanoTime())
      entry             = JarCache.CacheEntry(gav, jarFile, sizeBytes, meta, state, promotionMutex, lastAccess)
      _                <- jars.put(gav, entry)
    yield JarCache.JarHandle(entry)

  private def openDownloaded(gav: GroupArtifactVersion, jarFile: File, sizeBytes: Long): IO[JarCache.UpstreamCorruptError, ZipFile] =
    ZIO.attemptBlockingIO(ZipFile(jarFile)).catchAll:
      case e: java.util.zip.ZipException =>
        ZIO.logAnnotate(
          LogAnnotation("label", label),
          LogAnnotation("gav", gav.toString),
          LogAnnotation("sizeBytes", sizeBytes.toString),
          LogAnnotation("error", Option(e.getMessage).getOrElse("-")),
        )(ZIO.logWarning("Corrupt jar from upstream")) *>
          ZIO.attempt(jarFile.delete()).ignore *>
          ZIO.fail(JarCache.UpstreamCorruptError(gav, sizeBytes, Option(e.getMessage).getOrElse("zip parse failed").nn))
      case e =>
        // Any other I/O failure (FS broken, OOM, etc.) is a defect —
        // not something a route handler can meaningfully recover from.
        ZIO.die(e)

  /** Number of cached jars (warm + cold). */
  def size: UIO[Int] =
    jars.toChunk.map(_.size)

  /** Total bytes across all cached `.jar` files on disk. */
  def totalBytes: UIO[Long] =
    jars.toChunk.map(_.foldLeft(0L)((acc, kv) => acc + kv._2.sizeBytes))

  /**
   * Number of currently warm entries (those holding an open `ZipFile`).
   * Counterpart to [[size]] (which counts warm + cold). The difference
   * is the count of entries whose heap cost has been reclaimed by the
   * sweeper but whose on-disk `.jar` is still cached.
   */
  def warmCount: UIO[Int] =
    jars.toChunk.flatMap: kvs =>
      ZIO.foreach(kvs)((_, e) => e.isWarm)
        .map(_.count(identity))

  /** True if the GAV is currently cached (in either state). */
  def contains(gav: GroupArtifactVersion): UIO[Boolean] =
    jars.get(gav).map(_.isDefined)

  /**
   * Sweeper body: scans every entry once. Demotes any warm entry that
   * has been idle for at least `warmIdleTtl` (closing its `ZipFile`),
   * and — if `coldIdleTtl` is set — evicts any cold entry that has been
   * idle for at least that long (deleting its on-disk `.jar` and
   * removing it from the cache map). Returns `(demoted, evicted)`
   * counts for this pass — useful for logging and tests.
   */
  private[zio_mavencentral] def sweep: UIO[(Int, Int)] =
    val warmTtlNanos    = warmIdleTtl.toNanos
    val coldTtlNanosOpt = coldIdleTtl.map(_.toNanos)
    jars.toChunk.flatMap: kvs =>
      val now = java.lang.System.nanoTime()
      ZIO.foreach(kvs): (gav, entry) =>
        for
          demoted <- entry.tryDemote(now, warmTtlNanos, label)
          evicted <- coldTtlNanosOpt.fold(ZIO.succeed(false)): ttl =>
                       entry.tryEvict(now, ttl, label).tap(jars.remove(gav).when(_))
        yield (demoted, evicted)
      .map: results =>
        (results.count(_._1), results.count(_._2))

  /**
   * Cache-shutdown finalizer. Closes every entry's `ZipFile` (if warm)
   * and marks the entry permanently closed so that any further attempt
   * to `acquire` it dies with a defect rather than re-opening a fresh
   * `ZipFile` against the on-disk file.
   *
   * On-disk files are intentionally not deleted: callers may want to
   * inspect them post-shutdown (and Heroku-style ephemeral filesystems
   * reclaim them with the dyno).
   */
  private[zio_mavencentral] def closeAll: UIO[Unit] =
    jars.toChunk.flatMap: kvs =>
      ZIO.foreachDiscard(kvs)((_, e) => e.shutdown)

object JarCache:

  /** How many times [[JarCache.get]] re-downloads a jar whose bytes fail to
   *  parse as a valid zip before giving up with [[UpstreamCorruptError]].
   *  Corruption is usually a transient truncated/mangled transfer, so a small
   *  bounded retry recovers it without hammering upstream on a genuinely bad
   *  publish. */
  private[zio_mavencentral] val corruptRetries: Int = 2

  /** Reads `in` to the end. When `size` (an entry's recorded uncompressed
   *  size) is known, allocates exactly that once. If the stream turns out
   *  longer than recorded, the rest is appended, so a wrong size never
   *  truncates; if shorter, the result is the bytes actually read. */
  private[zio_mavencentral] def readFully(in: java.io.InputStream, size: Long): Array[Byte] =
    if size < 0 || size > Int.MaxValue - 8 then in.readAllBytes().nn
    else
      val bytes = in.readNBytes(size.toInt).nn
      val next  = in.read()
      if next == -1 then bytes
      else Array.concat(bytes, Array(next.toByte), in.readAllBytes().nn)

  /** Failure type for entry lookups. Distinct from `NotFoundError`,
   *  which signals the *jar* was not found upstream. */
  case class JarEntryNotFound(gav: GroupArtifactVersion, path: String)

  /**
   * Failure type for [[JarCache.get]] when the upstream `.jar` was
   * downloaded successfully (HTTP 200, expected size) but its bytes
   * cannot be parsed as a valid zip — e.g. a botched publish that
   * left a zero-byte payload at rest in the upstream repository.
   * Distinct from `NotFoundError` (the artifact does exist; it just
   * isn't a usable jar). Callers typically map this to a 422
   * "Unprocessable" HTTP response.
   *
   * @param gav         the artifact whose jar is corrupt
   * @param sizeBytes   the size of the file that was downloaded
   * @param reason      the underlying `ZipException` message (e.g.
   *                    "zip END header not found")
   */
  case class UpstreamCorruptError(gav: GroupArtifactVersion, sizeBytes: Long, reason: String)

  /**
   * Failure type for [[JarCache.get]] when upstream could not be reached or
   * answered with a transient failure: a network error (no route, DNS, refused
   * or dropped connection, timeout) or a 5xx / 429 / 403 from every mirror.
   * Distinct from `NotFoundError` (the artifact may well exist) and from
   * [[UpstreamCorruptError]] (nothing usable was downloaded). It is not
   * cached: a later `get` tries again. Callers typically map it to a 503.
   *
   * @param gav    the artifact whose jar could not be fetched
   * @param reason a readable description of the underlying failure, e.g.
   *               "NoRouteToHostException (repo1.maven.org/104.18.18.12:443)"
   */
  case class UpstreamUnavailableError(gav: GroupArtifactVersion, reason: String)

  /** Failures a downloader passed to [[JarCache.make]] may report. */
  type DownloadError = NotFoundError | UpstreamUnavailableError

  /** Failures of [[JarCache.get]]. */
  type GetError = NotFoundError | UpstreamCorruptError | UpstreamUnavailableError

  /**
   * Whether `t` is a transient upstream failure rather than a bug: any
   * `IOException` (which covers connect/DNS/no-route failures, dropped
   * connections and the request timeouts `MavenCentral` raises) or a
   * [[MavenCentral.TemporaryServerError]].
   */
  private[zio_mavencentral] def isUpstreamFailure(t: Throwable): Boolean = t match
    case _: java.io.IOException               => true
    case _: MavenCentral.TemporaryServerError => true
    case _                                    => false

  /**
   * A readable description of an upstream failure. Netty's connect exceptions
   * read e.g. `null: repo1.maven.org/104.18.18.12:443` when the JDK cause has
   * no message, so the exception type is named and a `null` message dropped.
   */
  private[zio_mavencentral] def describeUpstreamFailure(t: Throwable): String = t match
    case e: MavenCentral.TemporaryServerError =>
      s"HTTP ${e.response.status.code} from upstream"
    case _ =>
      val kind   = t.getClass.getSimpleName.nn.stripPrefix("Annotated")
      val detail = Option(t.getMessage).map(_.stripPrefix("null: ").stripPrefix("null").trim).filter(_.nonEmpty)
      detail.fold(kind)(d => s"$kind ($d)")

  /**
   * Internal hot-path state for a [[CacheEntry]]. Held in a single `Ref`
   * so that `state.modify` can atomically combine the refcount bump with
   * the warm/cold check, removing the close-mid-read race.
   *
   * Invariants:
   *   - `refCount >= 0`
   *   - `refCount > 0`  ⇒  `zip.isDefined` (a reader can't be holding a
   *     non-existent `ZipFile`)
   *   - The sweeper will only demote when `refCount == 0`.
   */
  private[zio_mavencentral] case class EntryState(refCount: Int, zip: Option[ZipFile])

  /**
   * One slot in the cache. Holds the on-disk file location + metadata
   * permanently, and the open `ZipFile` only while warm.
   *
   * Most users interact with this through [[JarHandle]]; the entry is
   * exposed package-private so tests (and the cache itself) can drive
   * its state machine directly.
   */
  private[zio_mavencentral] final class CacheEntry(
    val gav: GroupArtifactVersion,
    val file: File,
    val sizeBytes: Long,
    val meta: JarMeta,
    state: Ref[EntryState],
    promotionMutex: Semaphore,
    lastAccess: Ref[Long],
  ):
    /**
     * Volatile flag: set to true by [[shutdown]] (cache-wide close) or by
     * [[tryEvict]] (per-entry cold-eviction) to prevent any further
     * promotion. A `Ref[Boolean]` would also work but a plain
     * `AtomicBoolean` keeps the read off the ZIO runtime on the hot
     * acquire path.
     */
    private val closedFlag: java.util.concurrent.atomic.AtomicBoolean =
      java.util.concurrent.atomic.AtomicBoolean(false)

    /**
     * Acquire the entry's `ZipFile` under a [[zio.Scope]]. Bumps `refCount`
     * on entry, decrements on scope close. The `ZipFile` is guaranteed
     * not to be closed by the sweeper for the lifetime of the scope.
     *
     * Promotes Cold→Warm if necessary. Promotion is single-flight via
     * `promotionMutex`: if multiple fibers see Cold concurrently, only
     * one opens a new `ZipFile`; the rest observe the resulting Warm
     * state and proceed.
     *
     * Failure modes are all defects (`die`):
     *   - Entry has been closed (cache shutdown or cold-eviction): the
     *     caller should re-`get` the GAV from the cache to obtain a
     *     fresh handle.
     *   - `ZipFile` constructor I/O failure: the on-disk file is corrupt
     *     or the FS is broken; not something a caller can recover from.
     */
    def acquire: ZIO[Scope, Nothing, ZipFile] =
      ZIO.acquireRelease(
        // Acquire: timestamp + atomically read-or-bump under state.modify.
        for
          // Refuse to acquire on a closed entry. This catches both the
          // app-shutdown case and the cold-evicted case; without it we'd
          // happily try to re-open a fresh `ZipFile` against a file the
          // caller is no longer entitled to use (and which, after
          // eviction, has been deleted from disk anyway).
          _   <- ZIO.dieMessage(s"JarCache entry $gav used after close (cache shutdown or cold eviction)")
                   .when(closedFlag.get())
          _   <- lastAccess.set(java.lang.System.nanoTime())
          zip <- state
                   .modify: s =>
                     s.zip match
                       case Some(zip) => (Some(zip), s.copy(refCount = s.refCount + 1))
                       case None      => (None, s)
                   .someOrElseZIO(promote)
        yield zip
      )(_ => state.update(s => s.copy(refCount = s.refCount - 1)))

    /**
     * Open a fresh `ZipFile` for this entry, transitioning Cold→Warm.
     * Single-flight via `promotionMutex` to dedupe concurrent
     * cold-path callers; under the mutex we re-check `state` because
     * another fiber may have promoted while we were queued.
     *
     * On entry: caller has *not* bumped `refCount` (the cold path
     * couldn't, since `state.modify` saw `None`). On exit: `refCount`
     * has been bumped exactly once (by us), and `state.zip` is `Some`.
     */
    private def promote: ZIO[Any, Nothing, ZipFile] =
      promotionMutex.withPermit:
        state.get.flatMap: current =>
          current.zip match
            case Some(zip) =>
              // Another fiber promoted while we were waiting on the mutex.
              // Just bump refCount against their ZipFile.
              state.update(s => s.copy(refCount = s.refCount + 1)).as(zip)
            case None =>
              for
                newZip <- ZIO.attemptBlockingIO(ZipFile(file)).orDie
                _      <- state.update(s => s.copy(refCount = s.refCount + 1, zip = Some(newZip)))
              yield newZip

    /** True if currently warm (open `ZipFile` resident). For diagnostics. */
    def isWarm: UIO[Boolean] =
      state.get.map(_.zip.isDefined)

    /**
     * Sweeper hook: try to demote this entry from Warm to Cold if it has
     * been idle for at least `idleTtlNanos` *and* no readers currently
     * hold its `ZipFile`. Returns `true` iff a `ZipFile` was actually
     * closed by this call.
     *
     * Atomicity is provided by `state.modify`: any reader's `acquire`
     * runs through the same `Ref`, so either the sweeper observes
     * `refCount == 0` and takes the `ZipFile` away in the same atomic
     * step, or a reader's bump wins first and the sweeper sees
     * `refCount > 0` and skips. Closing the taken `ZipFile` outside the
     * `Ref.modify` is safe because no other reference to it exists once
     * we've swapped `state.zip` to `None`.
     */
    private[zio_mavencentral] def tryDemote(now: Long, idleTtlNanos: Long, label: String): UIO[Boolean] =
      for
        isIdle <- lastAccess.get.map(now - _ > idleTtlNanos)
        taken  <- if !isIdle then ZIO.none
                  else
                    state.modify: s =>
                      if s.refCount == 0 && s.zip.isDefined then (s.zip, s.copy(zip = None))
                      else (None, s)
        _      <- ZIO.foreachDiscard(taken): zip =>
                    ZIO.logAnnotate(
                      LogAnnotation("label", label),
                      LogAnnotation("gav", gav.toString),
                    )(ZIO.logInfo("Demoting jar to cold")) *>
                      ZIO.attemptBlockingIO(zip.close()).ignoreLogged
      yield taken.isDefined

    /**
     * Sweeper hook: try to evict this entry entirely (delete the on-disk
     * `.jar` and mark the slot closed) if it has been cold and idle for
     * at least `idleTtlNanos`. Returns `true` iff this call performed an
     * eviction.
     *
     * Eviction is gated by `promotionMutex` so that a fiber currently
     * promoting Cold→Warm can't open a fresh `ZipFile` against a file
     * we're about to delete. We re-check `state` and `closedFlag` inside
     * the mutex because another sweep pass (or another fiber) may have
     * promoted or evicted in the meantime.
     *
     * After eviction:
     *   - `closedFlag` is set, so any caller still holding a `JarHandle`
     *     to this entry will fail loudly on its next operation. They
     *     should re-`get` the GAV from the cache to fetch a fresh entry.
     *   - The on-disk file is deleted. The next cache miss for this GAV
     *     re-downloads from upstream.
     *   - The caller is responsible for removing this entry from the
     *     cache's `jars` map (the entry doesn't have a back-reference to
     *     the map itself).
     */
    private[zio_mavencentral] def tryEvict(now: Long, idleTtlNanos: Long, label: String): UIO[Boolean] =
      lastAccess.get.flatMap: last =>
        val isIdle = (now - last) > idleTtlNanos
        if !isIdle then ZIO.succeed(false)
        else
          // Single-flight against any promote() that's racing with us.
          // Promote takes the same mutex; we win → it sees closedFlag set
          // when it next reads and dies cleanly (the caller will re-get).
          // It wins → we re-check inside the mutex and back off.
          promotionMutex.withPermit:
            state.get.flatMap: s =>
              if s.refCount == 0 && s.zip.isEmpty && !closedFlag.get() then
                ZIO.succeed(closedFlag.set(true)) *>
                  ZIO.logAnnotate(
                    LogAnnotation("label", label),
                    LogAnnotation("gav", gav.toString),
                  )(ZIO.logInfo("Evicting cold jar")) *>
                  ZIO.attempt(file.delete()).ignoreLogged.as(true)
              else
                ZIO.succeed(false)

    /**
     * Cache-shutdown hook: close any resident `ZipFile` and mark this
     * entry permanently closed. No new `acquire` will succeed after this
     * runs.
     *
     * In-flight readers that already obtained a `ZipFile` reference
     * before `shutdown` will be reading from a closed `ZipFile` (or
     * having their reads fail with `IllegalStateException`); that's the
     * same observable behavior as the previous append-only cache.
     */
    private[zio_mavencentral] def shutdown: UIO[Unit] =
      for
        _     <- ZIO.succeed(closedFlag.set(true))
        taken <- state.modify(s => (s.zip, s.copy(zip = None)))
        _     <- ZIO.foreachDiscard(taken)(zip => ZIO.attemptBlockingIO(zip.close()).ignoreLogged)
      yield ()

  /**
   * Read-only handle to one cached jar. Logical pointer to a
   * [[CacheEntry]]; obtaining a handle does not pin the entry's
   * `ZipFile` open — each operation on the handle does that for the
   * duration of the operation (or, for [[streamEntry]], the duration
   * of the resulting stream).
   *
   * `ZipFile` is documented thread-safe for concurrent reads against a
   * single instance, so multiple concurrent operations through a single
   * handle are safe.
   */
  final class JarHandle private[zio_mavencentral] (private val entry: CacheEntry):
    def gav: GroupArtifactVersion = entry.gav
    def sizeBytes: Long           = entry.sizeBytes
    def meta: JarMeta             = entry.meta

    /** True if the jar contains an entry at `path`. O(1) lookup. */
    def hasEntry(path: String): UIO[Boolean] =
      ZIO.scoped:
        entry.acquire.flatMap: zip =>
          ZIO.attemptBlockingIO(zip.getEntry(path) != null).orDie

    /**
     * The uncompressed size of the entry at `path`, from the zip's central
     * directory: an O(1) lookup that decompresses nothing. `None` when the jar
     * doesn't record the size. Pair it with [[streamEntry]] to serve an entry
     * with a `Content-Length`, and to answer a missing entry before streaming.
     */
    def entrySize(path: String): IO[JarEntryNotFound, Option[Long]] =
      ZIO.scoped:
        entry.acquire.flatMap: zip =>
          ZIO.attemptBlockingIO(Option(zip.getEntry(path))).orDie
            .someOrFail(JarEntryNotFound(entry.gav, path))
            .map(e => Option.when(e.getSize >= 0)(e.getSize))

    /** Read one entry's bytes. Random-access into the jar; no full scan.
     *  Allocates the entry's size (from the central directory) once, rather
     *  than `readAllBytes`' growing buffers plus a final copy (~2× the size). */
    def readEntry(path: String): IO[JarEntryNotFound, Array[Byte]] =
      ZIO.scoped:
        entry.acquire.flatMap: zip =>
          ZIO.attemptBlockingIO:
            val e = zip.getEntry(path)
            if e == null then null
            else
              val in = zip.getInputStream(e).nn
              try JarCache.readFully(in, e.getSize) finally in.close()
          .orDie
          .flatMap:
            case null  => ZIO.fail(JarEntryNotFound(entry.gav, path))
            case bytes => ZIO.succeed(bytes)

    /** Read one entry as a UTF-8 string. */
    def readEntryString(path: String): IO[JarEntryNotFound, String] =
      readEntry(path).map(new String(_, StandardCharsets.UTF_8))

    /**
     * Stream one entry's bytes without buffering the whole entry in heap.
     *
     * Backed by the cached `ZipFile`'s `InputStream` for the requested
     * entry, read in `chunkSize` byte chunks. The entry's refcount and
     * the `InputStream` are owned by the resulting stream's scope; both
     * are released when the stream terminates (success, failure, or
     * interrupt). Use this for serving large jar entries over HTTP —
     * [[readEntry]] allocates a single `byte[]` of the entry's full
     * uncompressed size, which is fine for small files but scales poorly
     * under concurrency on multi-MB entries.
     *
     * The entry refcount held for the lifetime of this stream prevents
     * the cache sweeper from closing the underlying `ZipFile` mid-read.
     */
    def streamEntry(path: String, chunkSize: Int = 64 * 1024): ZStream[Any, JarEntryNotFound, Byte] =
      ZStream.unwrapScoped:
        entry.acquire.map: zip =>
          ZStream.unwrap:
            ZIO.attemptBlockingIO(zip.getEntry(path)).orDie.map: e =>
              if e == null then ZStream.fail(JarEntryNotFound(entry.gav, path))
              else
                ZStream
                  .fromInputStreamScoped(
                    ZIO.fromAutoCloseable(ZIO.attemptBlockingIO(zip.getInputStream(e).nn)),
                    chunkSize,
                  )
                  .orDie

    /** All entry names (files + directories). Does not decompress any data. */
    def entryNames: UIO[Set[String]] =
      ZIO.scoped:
        entry.acquire.flatMap: zip =>
          ZIO.attemptBlockingIO:
            val it = zip.entries.nn
            val b  = Set.newBuilder[String]
            while it.hasMoreElements do
              b += it.nextElement().nn.getName.nn
            b.result()
          .orDie

    /** All entry names matching `predicate`. Single pass. */
    def filterEntryNames(predicate: String => Boolean): UIO[Set[String]] =
      ZIO.scoped:
        entry.acquire.flatMap: zip =>
          ZIO.attemptBlockingIO:
            val it = zip.entries.nn
            val b  = Set.newBuilder[String]
            while it.hasMoreElements do
              val name = it.nextElement().nn.getName.nn
              if predicate(name) then b += name
            b.result()
          .orDie

    /**
     * Uncompressed size in bytes of each entry matching `predicate`, read from
     * the zip's central directory (no data is decompressed). `None` when the
     * jar doesn't record an entry's size. Single pass.
     */
    def filterEntrySizes(predicate: String => Boolean): UIO[Map[String, Option[Long]]] =
      ZIO.scoped:
        entry.acquire.flatMap: zip =>
          ZIO.attemptBlockingIO:
            val it = zip.entries.nn
            val b  = Map.newBuilder[String, Option[Long]]
            while it.hasMoreElements do
              val e    = it.nextElement().nn
              val name = e.getName.nn
              if predicate(name) then b += name -> Option.when(e.getSize >= 0)(e.getSize)
            b.result()
          .orDie

  /**
   * Map a GAV to a flat filename, so all jars live under one dir. The
   * mapping is injective: each coordinate has `%`, `_` and `/` escaped
   * and the coordinates are joined with `_`, so two different GAVs
   * (`a/b_c/1` and `a_b/c/1`) never share a file. A shared file would
   * let a request for one GAV delete or overwrite another's cached jar.
   */
  private[zio_mavencentral] def jarFileName(gav: GroupArtifactVersion): String =
    def escape(s: String): String = s.replace("%", "%25").nn.replace("_", "%5F").nn.replace("/", "%2F").nn
    Seq(gav.groupId.toString, gav.artifactId.toString, gav.version.toString).map(escape).mkString("", "_", ".jar")

  /**
   * Concrete downloader: resolves `gav` → URL via `MavenCentral.javadocUri`
   * (or `sourcesUri`), then streams the jar bytes to `target` via
   * [[MavenCentral.downloadJar]].
   *
   * URL resolution goes through [[MavenCentral.MavenCentralRepo]], so transient
   * upstream failures (5xx / 429 / 403) trigger mirror fallback and
   * count toward each mirror's circuit breaker. There is no per-call
   * retry. Network failures and transient HTTP errors from either step
   * fail with [[JarCache.UpstreamUnavailableError]]; any other failure is
   * a defect.
   *
   * The download step (`MavenCentral.downloadJar`) hits the resolved URL
   * directly via [[zio.http.Client]], so the returned function still
   * requires `Client` in its environment.
   *
   * Production path; tests pass a different downloader that copies a
   * fixture jar into place without doing any network work.
   */
  def httpDownloader(
    uri: GroupArtifactVersion => ZIO[MavenCentralRepo, NotFoundError | MavenCentral.TemporaryServerError | Throwable, URL],
  ): (GroupArtifactVersion, File) => ZIO[Client & MavenCentralRepo, JarCache.DownloadError, JarMeta] =
    (gav, target) =>
      // Network failures and transient HTTP errors are typed (callers can say
      // "upstream unavailable, retry" instead of surfacing a defect); anything
      // else is still a bug and dies.
      def upstream(t: Throwable): IO[UpstreamUnavailableError, Nothing] =
        if isUpstreamFailure(t) then ZIO.fail(UpstreamUnavailableError(gav, describeUpstreamFailure(t)))
        else ZIO.die(t)

      val resolveUrl: ZIO[MavenCentralRepo, DownloadError, URL] =
        uri(gav)
          .catchAll:
            case nf: NotFoundError => ZIO.fail(nf)
            case t: Throwable      => upstream(t)

      resolveUrl.flatMap(MavenCentral.downloadJar(_, target).catchAll(upstream))

  /**
   * Production downloader: one streaming GET of
   * `<g>/<a>/<v>/<a>-<v>-<classifier>.jar` through [[MavenCentral.MavenCentralRepo]]
   * as an immutable file, so it comes from Google's GCS mirror when that has it
   * (keeping the bulk of the bytes off repo1) and from repo1 otherwise. Only
   * repo1's 404 is a [[NotFoundError]]; a fallback's 404 when repo1 couldn't be
   * asked, a network failure, or a 5xx / 429 / 403 from every mirror is an
   * [[UpstreamUnavailableError]]. Any other failure is a defect.
   *
   * A body that stops arriving for `idleTimeout` fails the download (as
   * upstream-unavailable, so the partial file is discarded and the next `get`
   * retries). Without it, a stalled transfer would hold its fetch slot forever:
   * the per-attempt timeout only covers getting the response headers.
   */
  def mavenCentralDownloader(classifier: String, idleTimeout: Duration = 30.seconds): (GroupArtifactVersion, File) => ZIO[Client & MavenCentralRepo, JarCache.DownloadError, JarMeta] =
    (gav, target) =>
      def upstream(t: Throwable): IO[UpstreamUnavailableError, Nothing] =
        if isUpstreamFailure(t) then ZIO.fail(UpstreamUnavailableError(gav, describeUpstreamFailure(t)))
        else ZIO.die(t)
      val path = MavenCentral.artifactPath(gav.groupId, Some(MavenCentral.ArtifactAndVersion(gav.artifactId, Some(gav.version)))) /
        s"${gav.artifactId}-${gav.version}-$classifier.jar"
      ZIO.scoped:
        ZIO.serviceWithZIO[MavenCentralRepo](_.streaming(path, kind = MavenCentral.RequestKind.Immutable))
          .catchAll(upstream)
          .flatMap: (response, _) =>
            if MavenCentral.isAbsent(response.status) then ZIO.fail(NotFoundError(gav.groupId, gav.artifactId, gav.version))
            else if !response.status.isSuccess then upstream(MavenCentral.temporaryOrUnknown(response))
            else
              response.body.asStream
                .timeoutFail(java.io.IOException(s"jar download stalled: no bytes for ${idleTimeout.render}"))(idleTimeout)
                .via(ZPipeline.rechunk(64 * 1024))
                .run(ZSink.fromPath(target.toPath))
                .catchAll(upstream)
                .as(JarMeta(response.header(Header.LastModified).map(_.value), response.header(Header.ETag)))

  /**
   * Construct a `JarCache`. The returned ZIO requires a [[zio.Scope]]; when
   * the scope closes (typically at app shutdown):
   *
   *   1. The background sweeper fiber is interrupted.
   *   2. All resident `ZipFile` handles are released and entries are
   *      marked closed (so any caller still holding a [[JarHandle]]
   *      will get a defect on the next operation rather than re-opening
   *      against the on-disk file).
   *
   * @param warmIdleTtl     How long an entry may remain warm without
   *                        being accessed before the sweeper demotes it
   *                        to cold and closes its `ZipFile`. The
   *                        sliding window resets on every operation.
   * @param coldIdleTtl     If `Some`, how long an entry may remain
   *                        idle (in any state — warm or cold) before
   *                        the sweeper evicts it entirely: deletes its
   *                        on-disk `.jar` and removes it from the
   *                        cache. The next `get` for that GAV is a
   *                        full cache miss and re-downloads from
   *                        upstream. If `None` (default), on-disk
   *                        files persist for the life of the cache and
   *                        only process restart resets the disk side.
   *                        For a meaningful semantic, this should be
   *                        `>= warmIdleTtl`; otherwise an entry would
   *                        be evicted on the same sweep pass it was
   *                        demoted on.
   * @param sweepInterval   How often the demotion/eviction sweeper
   *                        runs. Should be at most `warmIdleTtl / 2`
   *                        for the actual idle time before demotion to
   *                        be close to `warmIdleTtl`.
   */
  def make(
    cacheDir: File,
    download: (GroupArtifactVersion, File) => ZIO[Client & MavenCentralRepo, JarCache.DownloadError, JarMeta],
    label: String = "javadoc",
    warmIdleTtl: Duration = 30.minutes,
    coldIdleTtl: Option[Duration] = None,
    sweepInterval: Duration = 1.minute,
  ): ZIO[Scope, Nothing, JarCache] =
    val makeCacheDir =
      ZIO.attemptBlockingIO:
        if !cacheDir.exists() then cacheDir.mkdirs()
        ()
      .orDie

    for
      _       <- makeCacheDir
      jars    <- ConcurrentMap.empty[GroupArtifactVersion, CacheEntry]
      pending <- ConcurrentMap.empty[GroupArtifactVersion, Promise[GetError, JarHandle]]
      cache    = JarCache(cacheDir, jars, pending, download, label, warmIdleTtl, coldIdleTtl)
      // Sweeper runs for the life of the cache scope; the close-all
      // finalizer below also covers the case where the sweeper hasn't
      // had a chance to demote anything by shutdown time.
      _       <- cache.sweep.repeat(Schedule.fixed(sweepInterval)).forkScoped
      _       <- ZIO.addFinalizer(cache.closeAll)
    yield cache
