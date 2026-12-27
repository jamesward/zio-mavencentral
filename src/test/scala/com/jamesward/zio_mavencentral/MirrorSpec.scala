package com.jamesward.zio_mavencentral

import MavenCentral.{*, given}
import zio.*
import zio.http.{Body, Client, Handler, Header, MediaType, Method, Request, Response, Routes, Server, Status, URL, trailing}
import zio.stream.ZStream
import zio.test.*

import java.nio.file.Files

/**
 * The mirror policy of [[MavenCentral.MavenCentralRepo]], against a local
 * fake repo1 (authoritative, HTML listings), a fake GCS mirror, and a fake GCS
 * bucket-listing API. Each test sets what each mirror answers and checks who
 * was asked and what the caller got.
 */
object MirrorSpec extends ZIOSpecDefault:

  given CanEqual[String, String] = CanEqual.derived

  /** What a fake mirror answers for a path (relative to `maven2/`). */
  type Answer = (String, Request) => Response

  /** The fake mirrors: answers per mirror, and every request they got (mirror, path). */
  final case class Fakes(answers: Ref[Map[String, Answer]], seen: Ref[Chunk[(String, String)]], port: Int):
    def set(mirror: String)(answer: Answer): UIO[Unit] = answers.update(_ + (mirror -> answer))
    def asked(mirror: String): UIO[Chunk[String]] = seen.get.map(_.collect { case (m, p) if m == mirror => p })
    def reset: UIO[Unit] = answers.set(Map.empty) *> seen.set(Chunk.empty)
    def url(mirror: String): URL = URL.decode(s"http://localhost:$port/$mirror/maven2/").toOption.get

  private val fakesLayer: ZLayer[Server, Nothing, Fakes] =
    ZLayer.fromZIO:
      for
        answers <- Ref.make(Map.empty[String, Answer])
        seen    <- Ref.make(Chunk.empty[(String, String)])
        port    <- Server.install(Routes(Method.ANY / trailing -> fakeHandler(answers, seen)))
      yield Fakes(answers, seen, port)

  private def fakeHandler(answers: Ref[Map[String, Answer]], seen: Ref[Chunk[(String, String)]]) =
    Handler.fromFunctionZIO[Request]: request =>
      val segments = request.path.segments
      val mirror   = segments.headOption.getOrElse("")
      // `/repo1/maven2/<path>`, `/gcs/maven2/<path>`, or `/api/<bucket>/o?prefix=…`
      val path     = if mirror == "api" then request.url.queryParam("prefix").getOrElse("") else segments.drop(2).mkString("/") + (if request.path.hasTrailingSlash then "/" else "")
      seen.update(_ :+ (mirror -> path)) *> answers.get.map(_.get(mirror).fold(Response.status(Status.NotFound))(_(path, request)))

  private def repoLayer(rateLimit: RateLimit = RateLimit(), maxBodyBytes: Long = 16L << 20): ZLayer[Client & Fakes, Nothing, MavenCentralRepo] =
    // A short breaker window, so a test can trip it.
    ZLayer.service[Fakes].flatMap: env =>
      val fakes = env.get
      MavenCentralRepo.custom(
        mirrors = List(
          Mirror(fakes.url("repo1"), authoritative = true, Listings.Html),
          Mirror(fakes.url("gcs"), authoritative = false,
            Listings.GcsBucket(URL.decode(s"http://localhost:${fakes.port}/api/").toOption.get, "maven-central", "maven2/")),
        ),
        requestTimeout = 2.seconds,
        rateLimit = rateLimit,
        breaker = BreakerSettings(window = 1.second, minCalls = 5),
        maxBodyBytes = maxBodyBytes,
      )

  private val metadataXml =
    "<metadata><groupId>com.foo</groupId><artifactId>bar</artifactId><versioning><versions><version>1.0</version><version>1.1</version></versions></versioning></metadata>"

  private def ok(body: String): Answer = (_, _) => Response.text(body)
  private def status(s: Status): Answer = (_, _) => Response.status(s)

  private val ga = GroupArtifact(GroupId("com.foo"), ArtifactId("bar"))

  private def failure[E](exit: Exit[E, ?]): Option[E] = exit.causeOption.flatMap(_.failureOption)

  private def withRepo[E, A](rateLimit: RateLimit = RateLimit(), maxBodyBytes: Long = 16L << 20)(effect: ZIO[MavenCentralRepo & Client, E, A]): ZIO[Fakes & Client, E, A] =
    ZIO.serviceWithZIO[Fakes](_.reset) *> effect.provideSome[Fakes & Client](repoLayer(rateLimit, maxBodyBytes))

  private val tempJar: UIO[java.io.File] =
    ZIO.attemptBlockingIO(Files.createTempFile("mirror-spec", ".jar").nn.toFile).orDie

  private def overBudget(fakes: Fakes) =
    for
      _       <- fakes.set("repo1")(ok(metadataXml))
      _       <- fakes.set("gcs")((p, _) => if p.startsWith("com/foo/bar/") then Response.text(metadataXml) else Response.notFound)
      first   <- mavenMetadata(ga.groupId, ga.artifactId)                // repo1's one token
      second  <- mavenMetadata(ga.groupId, ga.artifactId)                // over budget: GCS
      unknown <- mavenMetadata(ga.groupId, ArtifactId("new")).exit       // GCS 404, no budget to ask repo1
      limited <- ZIO.serviceWithZIO[MavenCentralRepo](_.rateLimited)
    yield (first, second, unknown, limited)

  def spec = suite("Mirrors")(
    suite("metadata (repo1 first)")(
      test("repo1 answers; GCS isn't asked") {
        for
          fakes    <- ZIO.service[Fakes]
          meta     <- withRepo()(fakes.set("repo1")(ok(metadataXml)) *> fakes.set("gcs")(ok(metadataXml)) *> mavenMetadata(ga.groupId, ga.artifactId))
          gcsAsked <- fakes.asked("gcs")
        yield assertTrue(meta.servedBy.exists(_.encode.contains("/repo1/")), gcsAsked.isEmpty)
      },
      test("repo1 failing: GCS answers") {
        for
          fakes <- ZIO.service[Fakes]
          meta  <- withRepo()(fakes.set("repo1")(status(Status.ServiceUnavailable)) *> fakes.set("gcs")(ok(metadataXml)) *> mavenMetadata(ga.groupId, ga.artifactId))
        yield assertTrue(meta.servedBy.exists(_.encode.contains("/gcs/")), versionsOf(meta.value) == Seq(Version("1.1"), Version("1.0")))
      },
      test("repo1 failing and GCS doesn't have it: temporary, not 'not found'") {
        for
          fakes          <- ZIO.service[Fakes]
          (meta, latest) <- withRepo()(fakes.set("repo1")(status(Status.ServiceUnavailable)) *> (mavenMetadata(ga.groupId, ga.artifactId).exit <*> latestOrFail(ga).exit))
        yield assertTrue(
          failure(meta).exists(_.isInstanceOf[NotFoundOnFallback]),
          failure(latest).exists(_.isInstanceOf[LatestUnavailable]),
        )
      },
      test("repo1's 404 is final when GCS doesn't have it either") {
        for
          fakes    <- ZIO.service[Fakes]
          meta     <- withRepo()(mavenMetadata(ga.groupId, ga.artifactId).exit)
          failing  <- withRepo()(fakes.set("gcs")(status(Status.ServiceUnavailable)) *> mavenMetadata(ga.groupId, ga.artifactId).exit)
          gcsAsked <- fakes.asked("gcs")
        yield assertTrue(
          failure(meta).exists(_.isInstanceOf[GroupIdOrArtifactIdNotFoundError]),
          failure(failing).exists(_.isInstanceOf[GroupIdOrArtifactIdNotFoundError]),
          gcsAsked == Chunk("com/foo/bar/maven-metadata.xml"),
        )
      },
      test("repo1's 404 for something GCS has is wrong (Maven Central never removes): GCS answers, logged") {
        for
          fakes  <- ZIO.service[Fakes]
          latest <- withRepo()(fakes.set("gcs")(ok(metadataXml)) *> latestOrFail(ga))
          output <- ZTestLogger.logOutput
        yield assertTrue(
          latest == Version("1.1"),
          output.exists(_.message() == "Authoritative mirror said not found; a fallback has it"),
        )
      },
      test("metadata that isn't XML, or declares a DOCTYPE, is a failure, not a defect") {
        val doctype = "<?xml version=\"1.0\"?><!DOCTYPE m [<!ENTITY x SYSTEM \"file:///etc/passwd\">]><metadata>&x;</metadata>"
        for
          fakes   <- ZIO.service[Fakes]
          html    <- withRepo()(fakes.set("repo1")(ok("<html><body>Just a moment...")) *> mavenMetadata(ga.groupId, ga.artifactId).exit)
          latest  <- withRepo()(fakes.set("repo1")(ok("<html><body>Just a moment...")) *> latestOrFail(ga).exit)
          entity  <- withRepo()(fakes.set("repo1")(ok(doctype)) *> mavenMetadata(ga.groupId, ga.artifactId).exit)
          pomXml  <- withRepo()(fakes.set("gcs")(ok("not xml")) *> pom(ga.groupId, ga.artifactId, Version("1.0")).exit)
          group   <- withRepo()(fakes.set("repo1")((p, _) => if p == "com/foo/" then Response.text("<a href=\"bar/\">bar/</a>") else Response.text("<metadata")) *> searchArtifacts(ga.groupId).exit)
        yield
          def malformed(exit: Exit[?, ?]) = exit.causeOption.exists(c => c.dieOption.isEmpty && c.failureOption.exists(_.isInstanceOf[MalformedResponse]))
          assertTrue(malformed(html), malformed(entity), malformed(pomXml), malformed(group), failure(latest).exists(_.isInstanceOf[LatestUnavailable]))
      },
      test("XML nested deeper than maxXmlDepth is refused") {
        def nested(depth: Int) = "<metadata>" + "<a>" * depth + "</a>" * depth + "</metadata>"
        for
          fakes   <- ZIO.service[Fakes]
          deep    <- withRepo()(fakes.set("repo1")(ok(nested(maxXmlDepth + 50))) *> mavenMetadata(ga.groupId, ga.artifactId).exit)
          shallow <- withRepo()(fakes.set("repo1")(ok(nested(50))) *> mavenMetadata(ga.groupId, ga.artifactId).exit)
        yield assertTrue(failure(deep).exists(_.isInstanceOf[MalformedResponse]), shallow.isSuccess)
      },
      test("a response over maxBodyBytes fails without being read whole, by Content-Length or as it runs past") {
        val big = "<metadata>" + ("x" * 5000) + "</metadata>"
        val unsized: Answer = (_, _) => Response(body = Body.fromStreamChunked(ZStream.fromChunk(Chunk.fromArray(big.getBytes("UTF-8")))))
        for
          fakes   <- ZIO.service[Fakes]
          sized   <- withRepo(maxBodyBytes = 1000)(fakes.set("repo1")(ok(big)) *> fakes.set("gcs")(ok(big)) *> mavenMetadata(ga.groupId, ga.artifactId).exit)
          chunked <- withRepo(maxBodyBytes = 1000)(fakes.set("repo1")(unsized) *> fakes.set("gcs")(unsized) *> mavenMetadata(ga.groupId, ga.artifactId).exit)
          latest  <- withRepo(maxBodyBytes = 1000)(fakes.set("repo1")(ok(big)) *> fakes.set("gcs")(ok(big)) *> latestOrFail(ga).exit)
          small   <- withRepo(maxBodyBytes = 1000)(fakes.set("repo1")(ok(metadataXml)) *> mavenMetadata(ga.groupId, ga.artifactId))
        yield assertTrue(
          failure(sized).exists(_.isInstanceOf[LimitExceeded]),
          failure(chunked).exists(_.isInstanceOf[LimitExceeded]),
          failure(latest).exists(_.isInstanceOf[LatestUnavailable]),
          versionsOf(small.value) == Seq(Version("1.1"), Version("1.0")),
        )
      },
      test("an unchanged artifact revalidates with a 304") {
        val etag  = "\"abc\""
        val answer: Answer = (_, request) =>
          if request.headers.get(Header.IfNoneMatch.name).contains(etag) then Response.status(Status.NotModified)
          else Response.text(metadataXml).addHeader(Header.Custom("ETag", etag))
        for
          fakes           <- ZIO.service[Fakes]
          (first, second) <- withRepo()(
                               fakes.set("repo1")(answer) *>
                                 (mavenMetadataIfModified(ga.groupId, ga.artifactId, None, None) <*>
                                   mavenMetadataIfModified(ga.groupId, ga.artifactId, Some(Header.ETag.Strong("abc")), None))
                             )
        yield assertTrue(first.flatMap(_.maybeEtag).isDefined, second.isEmpty)
      },
    ),
    suite("jars (GCS first)")(
      test("GCS has it: repo1 isn't asked") {
        for
          fakes      <- ZIO.service[Fakes]
          target     <- tempJar
          _          <- withRepo()(fakes.set("gcs")(ok("jar bytes")) *> JarCache.mavenCentralDownloader("javadoc")(GroupArtifactVersion(ga.groupId, ga.artifactId, Version("1.0")), target))
          bytes      <- ZIO.attemptBlockingIO(Files.readString(target.toPath).nn).orDie
          repo1Asked <- fakes.asked("repo1")
          gcsAsked   <- fakes.asked("gcs")
        yield assertTrue(bytes == "jar bytes", repo1Asked.isEmpty, gcsAsked == Chunk("com/foo/bar/1.0/bar-1.0-javadoc.jar"))
      },
      test("too new for GCS: repo1 serves it") {
        for
          fakes  <- ZIO.service[Fakes]
          target <- tempJar
          _      <- withRepo()(fakes.set("repo1")(ok("from repo1")) *> JarCache.mavenCentralDownloader("javadoc")(GroupArtifactVersion(ga.groupId, ga.artifactId, Version("1.0")), target))
          bytes  <- ZIO.attemptBlockingIO(Files.readString(target.toPath).nn).orDie
        yield assertTrue(bytes == "from repo1")
      },
      test("a jar bigger than maxBodyBytes still has a URL: a HEAD's Content-Length isn't a body read into memory") {
        val jar: Answer = (_, _) => Response(body = Body.fromChunk(Chunk.fill(4096)(1.toByte)))
        for
          fakes  <- ZIO.service[Fakes]
          target <- tempJar
          url    <- withRepo(maxBodyBytes = 1000)(fakes.set("gcs")(jar) *> jarUri(ga.groupId, ga.artifactId, Version("1.0")))
          _      <- withRepo(maxBodyBytes = 1000)(fakes.set("gcs")(jar) *> downloadJar(url, target))
          size   <- ZIO.attemptBlockingIO(target.length()).orDie
        yield assertTrue(url.encode.contains("/gcs/"), size == 4096L)
      },
      test("neither has it: not found; GCS missing and repo1 failing: unavailable") {
        val gav = GroupArtifactVersion(ga.groupId, ga.artifactId, Version("1.0"))
        for
          fakes   <- ZIO.service[Fakes]
          target  <- tempJar
          missing <- withRepo()(JarCache.mavenCentralDownloader("javadoc")(gav, target).exit)
          failing <- withRepo()(fakes.set("repo1")(status(Status.BadGateway)) *> JarCache.mavenCentralDownloader("javadoc")(gav, target).exit)
        yield assertTrue(
          failure(missing).exists(_.isInstanceOf[NotFoundError]),
          failure(failing).exists(_.isInstanceOf[JarCache.UpstreamUnavailableError]),
        )
      },
      test("a body that stalls fails as unavailable and leaves no jar; a slow, steady one finishes") {
        val gav = GroupArtifactVersion(ga.groupId, ga.artifactId, Version("1.0"))
        // 1 KB, then nothing more.
        val stalled: Answer = (_, _) =>
          Response(body = Body.fromStream(ZStream.fromChunk(Chunk.fill(1024)(1.toByte)) ++ ZStream.never, 4096L))
        // 2 KB in 10 pieces 200 ms apart: 2 s in all, but never 500 ms idle.
        val steady: Answer = (_, _) =>
          Response(body = Body.fromStream(ZStream.fromIterable(List.fill(10)(Chunk.fill(205)(2.toByte))).schedule(Schedule.spaced(200.millis)).flattenChunks, 2050L))
        for
          fakes         <- ZIO.service[Fakes]
          dir           <- ZIO.attemptBlockingIO(Files.createTempDirectory("mirror-spec-stall").nn.toFile).orDie
          (took, stall) <- withRepo():
                             fakes.set("gcs")(stalled) *>
                               ZIO.scoped(JarCache.make(dir, JarCache.mavenCentralDownloader("javadoc", idleTimeout = 500.millis)).flatMap(_.get(gav))).exit
                           .timed
          leftover      <- ZIO.attemptBlockingIO(dir.listFiles.nn.toList.filter(_.getName.endsWith(".jar"))).orDie
          target        <- tempJar
          _             <- withRepo()(fakes.set("gcs")(steady) *> JarCache.mavenCentralDownloader("javadoc", idleTimeout = 500.millis)(gav, target))
          size          <- ZIO.attemptBlockingIO(target.length()).orDie
        yield assertTrue(
          failure(stall).exists(_.isInstanceOf[JarCache.UpstreamUnavailableError]),
          took < 10.seconds,
          leftover.isEmpty,
          size == 2050L,
        )
      },
      test("a jar over maxBytes is refused, by Content-Length before the body or as it runs past, and isn't retried") {
        val gav    = GroupArtifactVersion(ga.groupId, ga.artifactId, Version("1.0"))
        val limits = DownloadLimits(maxBytes = 1000)
        val sized: Answer   = (_, _) => Response(body = Body.fromChunk(Chunk.fill(4096)(1.toByte)))
        val unsized: Answer = (_, _) => Response(body = Body.fromStreamChunked(ZStream.fromChunk(Chunk.fill(4096)(1.toByte))))
        for
          fakes    <- ZIO.service[Fakes]
          target   <- tempJar
          byLength <- withRepo()(fakes.set("gcs")(sized) *> JarCache.mavenCentralDownloader("javadoc", limits = limits)(gav, target).exit)
          dir      <- ZIO.attemptBlockingIO(Files.createTempDirectory("mirror-spec-big").nn.toFile).orDie
          running  <- withRepo()(fakes.set("gcs")(unsized) *> ZIO.scoped(JarCache.make(dir, JarCache.mavenCentralDownloader("javadoc", limits = limits)).flatMap(_.get(gav))).exit)
          asked    <- fakes.asked("gcs")
          leftover <- ZIO.attemptBlockingIO(dir.listFiles.nn.toList.filter(_.getName.endsWith(".jar"))).orDie
          plain    <- withRepo()(fakes.set("gcs")(unsized) *> downloadJar(fakes.url("gcs").addPath("x.jar"), target, limits = limits).exit)
        yield assertTrue(
          failure(byLength).exists(_.isInstanceOf[JarCache.UpstreamCorruptError]),
          failure(running).exists(_.isInstanceOf[JarCache.UpstreamCorruptError]),
          asked.size == 1,
          leftover.isEmpty,
          failure(plain).exists(_.isInstanceOf[LimitExceeded]),
        )
      },
      test("a download slower than maxDuration fails as unavailable, though it never stalls") {
        val gav = GroupArtifactVersion(ga.groupId, ga.artifactId, Version("1.0"))
        // 2 KB in 10 pieces 200 ms apart: never idle for long, but 2 s in all.
        val slow: Answer = (_, _) =>
          Response(body = Body.fromStream(ZStream.fromIterable(List.fill(10)(Chunk.fill(205)(2.toByte))).schedule(Schedule.spaced(200.millis)).flattenChunks, 2050L))
        for
          fakes         <- ZIO.service[Fakes]
          target        <- tempJar
          (took, exit)  <- withRepo()(fakes.set("gcs")(slow) *>
                             JarCache.mavenCentralDownloader("javadoc", idleTimeout = 1.second, limits = DownloadLimits(maxDuration = 500.millis))(gav, target).exit).timed
          plain         <- withRepo()(fakes.set("gcs")(slow) *> downloadJar(fakes.url("gcs").addPath("x.jar"), target, limits = DownloadLimits(maxDuration = 500.millis)).exit)
        yield assertTrue(
          failure(exit).exists(_.isInstanceOf[JarCache.UpstreamUnavailableError]),
          took < 1500.millis,
          failure(plain).exists(_.isInstanceOf[java.io.IOException]),
        )
      },
      test("artifactExists checks the POM, which GCS has") {
        for
          fakes      <- ZIO.service[Fakes]
          exists     <- withRepo()(fakes.set("gcs")((p, _) => if p.endsWith("bar-1.0.pom") then Response.ok else Response.notFound) *> artifactExists(ga.groupId, ga.artifactId, Version("1.0")))
          repo1Asked <- fakes.asked("repo1")
        yield assertTrue(exists, repo1Asked.isEmpty)
      },
    ),
    suite("listings")(
      test("repo1's HTML listing; GCS's bucket listing when repo1 fails or says it isn't there; empty on GCS isn't 'not found'") {
        val html = "<html><body>\n<a href=\"bar/\">bar/</a>\n<a href=\"baz/\">baz/</a>\n</body></html>"
        for
          fakes      <- ZIO.service[Fakes]
          fromRepo1  <- withRepo()(fakes.set("repo1")((p, _) => if p == "com/foo/" then Response.text(html).contentType(MediaType.text.html) else Response.notFound) *> searchArtifacts(ga.groupId))
          fromGcs    <- withRepo()(
                          fakes.set("repo1")(status(Status.ServiceUnavailable)) *>
                            fakes.set("api")((_, _) => Response.json("""{"prefixes":["maven2/com/foo/bar/","maven2/com/foo/qux/"]}""")) *>
                            searchArtifacts(ga.groupId)
                        )
          emptyOnGcs <- withRepo()(
                          fakes.set("repo1")(status(Status.ServiceUnavailable)) *> fakes.set("api")((_, _) => Response.json("{}")) *> searchArtifacts(ga.groupId).exit
                        )
          absent     <- withRepo()(searchArtifacts(ga.groupId).exit)
          // repo1 says it isn't there, but GCS lists it: repo1 is wrong.
          wrongRepo1 <- withRepo()(
                          fakes.set("api")((_, _) => Response.json("""{"prefixes":["maven2/com/foo/bar/"]}""")) *> searchArtifacts(ga.groupId)
                        )
        yield assertTrue(
          wrongRepo1.value == Seq(ArtifactId("bar")),
          wrongRepo1.servedBy.exists(_.encode.contains("/gcs/")),
          fromRepo1.value == Seq(ArtifactId("bar"), ArtifactId("baz")),
          fromGcs.value == Seq(ArtifactId("bar"), ArtifactId("qux")),
          fromGcs.servedBy.exists(_.encode.contains("/gcs/")),
          failure(emptyOnGcs).exists(_.isInstanceOf[NotFoundOnFallback]),
          failure(absent).exists(_.isInstanceOf[GroupIdNotFoundError]),
        )
      },
      test("a listing of 100,000 artifacts parses in linear time") {
        val html = (0 until 100_000).map(i => s"<a href=\"artifact-$i/\" title=\"artifact-$i/\">artifact-$i/</a>  2024-01-01 00:00  -").mkString("<html><body>\n", "\n", "\n</body></html>")
        for
          fakes         <- ZIO.service[Fakes]
          (took, names) <- withRepo()(fakes.set("repo1")((p, _) => if p == "com/foo/" then Response.text(html) else Response.notFound) *>
                             searchArtifacts(ga.groupId).timeout(20.seconds)).timed
        yield assertTrue(names.exists(_.value.size == 100_000), took < 5.seconds)
      },
      test("parseBucketPage reads prefixes and the next page token") {
        val (names, token) = parseBucketPage("maven2/com/foo/")("""{"nextPageToken":"t1","prefixes":["maven2/com/foo/a/","maven2/com/foo/b_2.13/"]}""")
        assertTrue(names == Seq("a", "b_2.13"), token.contains("t1"))
      },
    ),
    suite("repo1 budget and breakers")(
      test("over budget: GCS answers what it has; a 'not found' still needs repo1") {
        for
          fakes                             <- ZIO.service[Fakes]
          (first, second, unknown, limited) <- withRepo(RateLimit(perSecond = 0.001, burst = 1, authoritativeWait = 100.millis)):
                                                 overBudget(fakes)
        yield assertTrue(
          first.servedBy.exists(_.encode.contains("/repo1/")),
          second.servedBy.exists(_.encode.contains("/gcs/")),
          failure(unknown).exists(_.isInstanceOf[NotFoundOnFallback]),
          limited >= 2L,
        )
      },
      test("a failing repo1 trips its breaker: requests stop going to it, and the change is logged") {
        for
          fakes      <- ZIO.service[Fakes]
          _          <- withRepo():
                          fakes.set("repo1")(status(Status.ServiceUnavailable)) *> fakes.set("gcs")(ok(metadataXml)) *>
                            ZIO.foreachDiscard(1 to 30)(_ => mavenMetadata(ga.groupId, ga.artifactId).delay(50.millis)) *>
                            fakes.seen.set(Chunk.empty) *>
                            ZIO.foreachDiscard(1 to 5)(_ => mavenMetadata(ga.groupId, ga.artifactId))
          repo1After <- fakes.asked("repo1")
          output     <- ZTestLogger.logOutput
        yield assertTrue(repo1After.isEmpty, output.exists(_.message() == "Mirror circuit breaker changed state"))
      },
      test("every mirror down: temporary") {
        for
          fakes  <- ZIO.service[Fakes]
          latest <- withRepo()(fakes.set("repo1")(status(Status.ServiceUnavailable)) *> fakes.set("gcs")(status(Status.ServiceUnavailable)) *> latestOrFail(ga).exit)
        yield assertTrue(failure(latest).exists(_.isInstanceOf[LatestUnavailable]))
      },
    ),
  ).provide(Server.defaultWith(_.onAnyOpenPort), Client.default, fakesLayer) @@ TestAspect.withLiveClock @@ TestAspect.sequential @@ TestAspect.timeout(2.minutes)
