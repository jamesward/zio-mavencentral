package com.jamesward.zio_mavencentral

import zio.*
import zio.http.*
import zio.test.*

object GavCacheMiddlewareSpec extends ZIOSpecDefault:

  given CanEqual[Status, Status] = CanEqual.derived

  private def req(method: Method, path: String): Request =
    Request(method = method, url = URL.decode("http://localhost" + path).toOption.get)

  private val sampleResponse = Response.text("hello").status(Status.Ok)

  // Sends `GET <rawPath>` (as written, not re-encoded) with `If-None-Match: *` to a real
  // server running the aspects, and returns the raw response head.
  private def rawResponseHead(rawPath: String): ZIO[Server, Throwable, String] =
    val routes = Routes(Method.GET / trailing -> Handler.fromResponse(sampleResponse)) @@
      GavCacheMiddleware.notModified() @@ GavCacheMiddleware.cacheHeaders()
    for
      port <- Server.install(routes)
      head <- ZIO.attemptBlockingIO:
                val socket = java.net.Socket("127.0.0.1", port)
                try
                  socket.setSoTimeout(5000)
                  val out = socket.getOutputStream.nn
                  out.write(s"GET $rawPath HTTP/1.1\r\nHost: localhost\r\nIf-None-Match: *\r\nConnection: close\r\n\r\n".getBytes(java.nio.charset.StandardCharsets.US_ASCII))
                  out.flush()
                  val text = String(socket.getInputStream.nn.readAllBytes(), java.nio.charset.StandardCharsets.ISO_8859_1)
                  text.split("\r\n\r\n", 2).head
                finally socket.close()
    yield head

  def spec = suite("GavCacheMiddleware")(

    test("a percent-encoded CR LF in the path can't add a response header") {
      rawResponseHead("/g/a/1/x%0D%0AX-Injected:%20yes").map: head =>
        val lines = head.split("\r\n").toList
        assertTrue(
          lines.headOption.exists(_.contains("304")),
          !lines.exists(_.toLowerCase.nn.startsWith("x-injected")),
          lines.exists(_.toLowerCase.nn.startsWith("etag:")),
        )
    }.provide(Server.defaultWithPort(0)),

    suite("gavFromPath")(
      test("parses a 3-segment path") {
        val gav = GavCacheMiddleware.gavFromPath(Path.empty / "g" / "a" / "1")
        assertTrue(
          gav.exists(_.toString == "g/a/1"),
        )
      },
      test("parses when there are extra trailing segments") {
        val gav = GavCacheMiddleware.gavFromPath(Path.empty / "org.foo" / "bar" / "1.2.3" / "subdir" / "Baz.html")
        assertTrue(
          gav.exists(_.toString == "org.foo/bar/1.2.3"),
        )
      },
      test("returns None when path is too short") {
        assertTrue(
          GavCacheMiddleware.gavFromPath(Path.empty / "only-one").isEmpty,
          GavCacheMiddleware.gavFromPath(Path.empty / "two" / "segments").isEmpty,
        )
      },
    ),

    suite("isImmutableAssetPath")(
      test("true for GET on a 4+ segment GAV path with concrete version") {
        assertTrue(GavCacheMiddleware.isImmutableAssetPath(req(Method.GET, "/g/a/1.0/file.html")))
      },
      test("true for HEAD on a GAV path") {
        assertTrue(GavCacheMiddleware.isImmutableAssetPath(req(Method.HEAD, "/g/a/1.0/file.html")))
      },
      test("false for the special `latest` version") {
        assertTrue(!GavCacheMiddleware.isImmutableAssetPath(req(Method.GET, "/g/a/latest/file.html")))
      },
      test("false for non-GET/HEAD methods") {
        assertTrue(
          !GavCacheMiddleware.isImmutableAssetPath(req(Method.POST, "/g/a/1.0/file.html")),
          !GavCacheMiddleware.isImmutableAssetPath(req(Method.PUT, "/g/a/1.0/file.html")),
        )
      },
      test("false when the first three segments can't be Maven coordinates") {
        assertTrue(
          !GavCacheMiddleware.isImmutableAssetPath(req(Method.GET, "/.well-known/acme-challenge/token/x")),
          !GavCacheMiddleware.isImmutableAssetPath(req(Method.GET, "/api/v1/users:me/x")),
          !GavCacheMiddleware.isImmutableAssetPath(req(Method.GET, "/g/a%20b/1.0/x")),
          !GavCacheMiddleware.isImmutableAssetPath(req(Method.GET, "/g/a/1.0%3F/x")),
          !GavCacheMiddleware.isImmutableAssetPath(req(Method.GET, "/g..h/a/1.0/x")),
          GavCacheMiddleware.isImmutableAssetPath(req(Method.GET, "/org.scala-lang/scala3-library_3/3.6.2+1-RC1/x.html")),
        )
      },
      test("false when path has fewer than 4 segments") {
        // 3-segment path is the GAV root with no asset suffix; the middleware
        // is only meant to stamp the asset responses themselves.
        assertTrue(!GavCacheMiddleware.isImmutableAssetPath(req(Method.GET, "/g/a/1.0")))
      },
    ),

    suite("cacheHeaders aspect")(
      test("stamps stable validators + cache-control on a GAV asset response") {
        val handler  = Handler.succeed(sampleResponse)
        val withAspect = handler @@ GavCacheMiddleware.cacheHeaders()
        ZIO.scoped(withAspect.runZIO(req(Method.GET, "/g/a/1.0/file.html"))).merge.map: r =>
          val etag = r.header(Header.ETag)
          val lm   = r.header(Header.LastModified)
          val cc   = r.header(Header.CacheControl)
          assertTrue(
            r.status == Status.Ok,
            etag.exists(_.renderedValue.contains("/g/a/1.0/file.html")),
            // Epoch is the pinned Last-Modified
            lm.exists(_.renderedValue.contains("1970")),
            cc.isDefined,
          )
      },
      test("leaves non-GAV paths untouched (path too short)") {
        val response = Response.text("hi").status(Status.Ok).addHeader(Header.ETag.Strong("orig"))
        val handler  = Handler.succeed(response)
        val withAspect = handler @@ GavCacheMiddleware.cacheHeaders()
        ZIO.scoped(withAspect.runZIO(req(Method.GET, "/groupId"))).merge.map: r =>
          assertTrue(
            r.header(Header.ETag).exists(_.renderedValue == "\"orig\""),
            r.header(Header.CacheControl).isEmpty,
          )
      },
      test("an app's own isImmutable keeps its non-GAV routes out") {
        val handler    = Handler.succeed(sampleResponse)
        val isGav      = (r: Request) => GavCacheMiddleware.isImmutableAssetPath(r) && !r.path.segments.headOption.contains("api")
        val withAspect = handler @@ GavCacheMiddleware.cacheHeaders(isImmutable = isGav)
        for
          api <- ZIO.scoped(withAspect.runZIO(req(Method.GET, "/api/v1/users/me"))).merge
          gav <- ZIO.scoped(withAspect.runZIO(req(Method.GET, "/g/a/1.0/file.html"))).merge
        yield assertTrue(api.header(Header.CacheControl).isEmpty, gav.header(Header.CacheControl).isDefined)
      },
      test("leaves /latest paths untouched") {
        val handler  = Handler.succeed(sampleResponse)
        val withAspect = handler @@ GavCacheMiddleware.cacheHeaders()
        ZIO.scoped(withAspect.runZIO(req(Method.GET, "/g/a/latest/file.html"))).merge.map: r =>
          assertTrue(r.header(Header.CacheControl).isEmpty)
      },
    ),

    suite("notModified aspect")(
      test("returns 304 when If-None-Match is set on a GAV path") {
        val handler  = Handler.succeed(sampleResponse)
        val withAspect = handler @@ GavCacheMiddleware.notModified()
        val request = req(Method.GET, "/g/a/1.0/file.html")
          .addHeader(Header.IfNoneMatch.Any)
        ZIO.scoped(withAspect.runZIO(request)).merge.map: r =>
          assertTrue(
            r.status == Status.NotModified,
            r.header(Header.ETag).isDefined,
          )
      },
      test("returns 304 when If-Modified-Since is set on a GAV path") {
        val handler  = Handler.succeed(sampleResponse)
        val withAspect = handler @@ GavCacheMiddleware.notModified()
        for
          now <- ZIO.succeed(java.time.ZonedDateTime.now())
          r   <- ZIO.scoped(withAspect.runZIO(req(Method.GET, "/g/a/1.0/file.html").addHeader(Header.IfModifiedSince(now)))).merge
        yield assertTrue(r.status == Status.NotModified)
      },
      test("falls through to the handler when no validator is present") {
        val handler  = Handler.succeed(sampleResponse)
        val withAspect = handler @@ GavCacheMiddleware.notModified()
        ZIO.scoped(withAspect.runZIO(req(Method.GET, "/g/a/1.0/file.html"))).merge.map: r =>
          assertTrue(r.status == Status.Ok)
      },
      test("falls through for a path that isn't a GAV even with a validator") {
        val handler    = Handler.succeed(sampleResponse)
        val withAspect = handler @@ GavCacheMiddleware.notModified()
        val request    = req(Method.GET, "/.well-known/acme-challenge/token/x").addHeader(Header.IfNoneMatch.Any)
        ZIO.scoped(withAspect.runZIO(request)).merge.map: r =>
          assertTrue(r.status == Status.Ok)
      },
      test("falls through for /latest paths even with a validator") {
        val handler  = Handler.succeed(sampleResponse)
        val withAspect = handler @@ GavCacheMiddleware.notModified()
        val request = req(Method.GET, "/g/a/latest/file.html").addHeader(Header.IfNoneMatch.Any)
        ZIO.scoped(withAspect.runZIO(request)).merge.map: r =>
          assertTrue(r.status == Status.Ok)
      },
    ),

  )
