package com.jamesward.zio_mavencentral

import zio.*
import zio.test.*

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.zip.{ZipEntry, ZipOutputStream}

object ExtractZipSpec extends ZIOSpecDefault:

  private def tempDir(prefix: String): ZIO[Scope, Nothing, File] =
    ZIO.attemptBlockingIO(Files.createTempDirectory(prefix).nn.toFile).orDie
      .tap(tmp => ZIO.addFinalizer(ZIO.attemptBlockingIO(deleteTree(tmp)).ignore))

  private def deleteTree(f: File): Unit =
    if f.isDirectory then Option(f.listFiles).foreach(_.foreach(deleteTree))
    f.delete()
    ()

  private def writeZip(target: File, names: Seq[String]): Unit =
    val out = ZipOutputStream(java.io.FileOutputStream(target))
    try
      names.foreach: name =>
        out.putNextEntry(ZipEntry(name))
        out.write(name.getBytes(StandardCharsets.UTF_8))
        out.closeEntry()
    finally out.close()

  // Extracts a zip holding `names` into `<tmp>/dest/extract`, returning the result
  // and every regular file under `<tmp>` afterwards (relative paths).
  private def extract(names: Seq[String]): ZIO[Scope, Nothing, (Exit[Throwable, Set[String]], Set[String])] =
    for
      tmp    <- tempDir("extract-zip-test")
      zip     = File(tmp, "in.zip")
      dest    = File(tmp, "dest/extract")
      _      <- ZIO.attemptBlockingIO(writeZip(zip, names)).orDie
      result <- MavenCentral.extractZipFile(zip.toPath, dest).exit
      files  <- ZIO.attemptBlockingIO:
                  import scala.jdk.CollectionConverters.*
                  Files.walk(tmp.toPath).nn.iterator().nn.asScala
                    .filter(Files.isRegularFile(_))
                    .map(p => tmp.toPath.relativize(p).toString)
                    .toSet
                .orDie
    yield (result, files)

  // One entry of `bytes` zeros: deflate packs it about 1,000 to 1.
  private def writeBomb(target: File, bytes: Long): Unit =
    val out = ZipOutputStream(java.io.BufferedOutputStream(java.io.FileOutputStream(target)))
    try
      out.putNextEntry(ZipEntry("bomb.bin"))
      val zeros = new Array[Byte](1 << 20)
      (0L until bytes / zeros.length).foreach(_ => out.write(zeros))
      out.closeEntry()
    finally out.close()

  def spec = suite("extractZipFile")(
    test("extracts entries, including nested directories") {
      ZIO.scoped:
        extract(Seq("a.txt", "pkg/b.txt", "pkg/./c.txt")).map: (result, files) =>
          assertTrue(
            result.getOrElse(_ => Set.empty[String]) == Set("a.txt", "pkg/b.txt", "pkg/./c.txt"),
            files == Set("in.zip", "dest/extract/a.txt", "dest/extract/pkg/b.txt", "dest/extract/pkg/c.txt"),
          )
    },
    test("an entry that climbs out of the destination fails and writes nothing outside it") {
      ZIO.scoped:
        extract(Seq("../evil.txt", "../../evil2.txt", "pkg/../../evil3.txt")).map: (result, files) =>
          assertTrue(
            result.causeOption.flatMap(_.failureOption).exists(_.isInstanceOf[java.util.zip.ZipException]),
            files == Set("in.zip"),
          )
    },
    test("a decompression bomb stops at the default expansion limit, far short of its size") {
      ZIO.scoped:
        for
          tmp    <- tempDir("extract-zip-bomb")
          zip     = File(tmp, "bomb.zip")
          dest    = File(tmp, "dest")
          _      <- ZIO.attemptBlockingIO(writeBomb(zip, 256L << 20)).orDie
          result <- MavenCentral.extractZipFile(zip.toPath, dest).exit
          wrote  <- ZIO.attemptBlockingIO(File(dest, "bomb.bin").length()).orDie
          packed <- ZIO.attemptBlockingIO(zip.length()).orDie
        yield assertTrue(
          result.causeOption.flatMap(_.failureOption).exists(_.isInstanceOf[MavenCentral.LimitExceeded]),
          wrote <= packed * MavenCentral.ZipLimits().maxExpansionRatio + (1 << 16),
        )
    },
    test("an entry over maxEntryBytes, more entries than maxEntries, or a central directory over its limit fails") {
      def failsWith(names: Seq[String], limits: MavenCentral.ZipLimits, reason: String) =
        for
          tmp    <- tempDir("extract-zip-limits")
          zip     = File(tmp, "in.zip")
          _      <- ZIO.attemptBlockingIO(writeZip(zip, names)).orDie
          result <- MavenCentral.extractZipFile(zip.toPath, File(tmp, "dest"), limits).exit
        yield result.causeOption.flatMap(_.failureOption).exists {
          case e: MavenCentral.LimitExceeded => e.reason.contains(reason)
          case _                             => false
        }
      ZIO.scoped:
        for
          entry   <- failsWith(Seq(("abcdefghi/" * 120) + "x"), MavenCentral.ZipLimits(maxEntryBytes = 1000), "inflates past the 1000-byte limit")
          entries <- failsWith(Seq("a", "b", "c"), MavenCentral.ZipLimits(maxEntries = 2), "3 entries")
          cen     <- failsWith((1 to 100).map(i => s"$i" * 50), MavenCentral.ZipLimits(maxCentralDirectoryBytes = 1000), "central directory")
          fits    <- failsWith(Seq("a", "b"), MavenCentral.ZipLimits(maxEntries = 2, maxEntryBytes = 10), "")
        yield assertTrue(entry, entries, cen, !fits)
    },
    test("an absolute entry name fails") {
      ZIO.scoped:
        for
          tmp            <- tempDir("extract-zip-abs")
          outside         = File(tmp, "outside.txt")
          (result, _)    <- extract(Seq(outside.getAbsolutePath))
        yield assertTrue(
          result.causeOption.flatMap(_.failureOption).exists(_.isInstanceOf[java.util.zip.ZipException]),
          !outside.exists(),
        )
    },
  )
