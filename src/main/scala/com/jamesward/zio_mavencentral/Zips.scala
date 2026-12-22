package com.jamesward.zio_mavencentral

import com.jamesward.zio_mavencentral.MavenCentral.{LimitExceeded, ZipLimits}
import zio.*
import zio.stream.ZStream

import java.io.{File, InputStream}
import java.nio.channels.FileChannel
import java.nio.file.{Files, StandardOpenOption}
import java.nio.{ByteBuffer, ByteOrder}

/** Bounded reads of zips and downloads whose bytes come from upstream. */
private[zio_mavencentral] object Zips:

  /** What a zip's end records say about its central directory. */
  final case class CentralDirectory(bytes: Long, entries: Long)

  private val endSig       = 0x06054b50
  private val zip64LocSig  = 0x07064b50
  private val zip64EndSig  = 0x06064b50
  private val endHeader    = 22
  private val zip64LocSize = 20
  private val zip64EndSize = 56
  // The end record sits within its own size plus the longest comment of the zip's end.
  private val endSearch    = endHeader + 0xffff

  /**
   * The largest central directory size and entry count the zip's end records give.
   * `ZipFile` reads the central directory whole into the heap, sized from these
   * records, before any limit of ours could see an entry. The records are the
   * publisher's, so every end record in the last 64 KB is read (and the ZIP64 record
   * each one points to), and the largest values are kept: there is no picking a
   * small one that `ZipFile` would pass over. No end record at all gives zeros, and
   * `ZipFile` then fails to open the file.
   */
  def centralDirectory(file: File): CentralDirectory =
    val channel = FileChannel.open(file.toPath, StandardOpenOption.READ).nn
    try
      val size  = channel.size()
      val start = math.max(0L, size - endSearch)
      val tail  = read(channel, start, (size - start).toInt)
      (0 to tail.limit() - endHeader)
        .filter(i => tail.getInt(i) == endSig)
        .map: i =>
          val classic = CentralDirectory(Integer.toUnsignedLong(tail.getInt(i + 12)), (tail.getShort(i + 10) & 0xffff).toLong)
          zip64(channel, size, start + i).fold(classic)(z => CentralDirectory(math.max(z.bytes, classic.bytes), math.max(z.entries, classic.entries)))
        .foldLeft(CentralDirectory(0, 0))((a, b) => CentralDirectory(math.max(a.bytes, b.bytes), math.max(a.entries, b.entries)))
    finally channel.close()

  // The ZIP64 end record the locator just before the end record at `endPos` points to.
  private def zip64(channel: FileChannel, size: Long, endPos: Long): Option[CentralDirectory] =
    Option.when(endPos >= zip64LocSize)(read(channel, endPos - zip64LocSize, zip64LocSize))
      .filter(loc => loc.limit() == zip64LocSize && loc.getInt(0) == zip64LocSig)
      .map(_.getLong(8))
      .filter(pos => pos >= 0 && pos <= size - zip64EndSize)
      .map(pos => read(channel, pos, zip64EndSize))
      .filter(end => end.limit() == zip64EndSize && end.getInt(0) == zip64EndSig)
      .map(end => CentralDirectory(end.getLong(40), end.getLong(32)))

  private def read(channel: FileChannel, position: Long, length: Int): ByteBuffer =
    val buffer = ByteBuffer.allocate(length).nn.order(ByteOrder.LITTLE_ENDIAN).nn
    while buffer.hasRemaining && channel.read(buffer, position + buffer.position()) > 0 do ()
    buffer.flip()
    buffer

  /** Fails with [[LimitExceeded]] when the zip's end records give a central directory or
   *  entry count over `limits`, before `ZipFile` reads it. Returns the central directory's size. */
  def checkCentralDirectory(file: File, limits: ZipLimits): IO[LimitExceeded, Long] =
    ZIO.attemptBlockingIO(centralDirectory(file)).orDie.flatMap: cen =>
      // A negative ZIP64 value is over any limit: `ZipFile` would read it as huge or fail.
      if cen.bytes < 0 || cen.bytes > limits.maxCentralDirectoryBytes then
        ZIO.fail(LimitExceeded(s"its central directory is ${cen.bytes} bytes, over the ${limits.maxCentralDirectoryBytes}-byte limit", file.length()))
      else if cen.entries < 0 || cen.entries > limits.maxEntries then
        ZIO.fail(LimitExceeded(s"it has ${cen.entries} entries, over the ${limits.maxEntries} limit", file.length()))
      else ZIO.succeed(cen.bytes)

  /** Fails with [[LimitExceeded]] when an opened zip has more entries than `limits` allow
   *  (its end records can understate the count, which `ZipFile` then counts itself). */
  def checkEntries(zip: java.util.zip.ZipFile, file: File, limits: ZipLimits): IO[LimitExceeded, Unit] =
    val entries = zip.size()
    ZIO.fail(LimitExceeded(s"it has $entries entries, over the ${limits.maxEntries} limit", file.length()))
      .when(entries > limits.maxEntries).unit

  /** All of `in`, or `None` if it holds more than `max` bytes; at most `max + 1` are read.
   *  `size` (an entry's recorded size, which may be wrong) sizes the first read when it fits. */
  def readAtMost(in: InputStream, size: Long, max: Int): Option[Array[Byte]] =
    val first = in.readNBytes(if size >= 0 && size <= max then size.toInt else max).nn
    val rest  = in.readNBytes(max - first.length).nn
    val bytes = if rest.isEmpty then first else Array.concat(first, rest)
    Option.when(in.read() == -1)(bytes)

  /** `stream`, failing with `tooBig(bytesSeen)` once more than `max` bytes have gone by. */
  def atMost[R](stream: ZStream[R, Throwable, Byte], max: Long, tooBig: Long => Throwable): ZStream[R, Throwable, Byte] =
    stream.chunks
      .mapAccumZIO(0L): (seen, chunk) =>
        val total = seen + chunk.size
        if total > max then ZIO.fail(tooBig(total)) else ZIO.succeed((total, chunk))
      .flattenChunks

  /**
   * Copies `in` to a new file at `target`, failing with [[LimitExceeded]] once more than
   * `max` bytes have come out of it, whatever size its zip entry records. Returns the
   * bytes written. The partial file stays; the caller owns the destination.
   */
  def copyAtMost(in: InputStream, target: java.nio.file.Path, max: Long, name: String): Long =
    val out = Files.newOutputStream(target, StandardOpenOption.CREATE_NEW).nn
    try
      val buffer = Array.ofDim[Byte](64 * 1024)
      Iterator.continually(in.read(buffer)).takeWhile(_ != -1).foldLeft(0L): (written, n) =>
        val total = written + n
        if total > max then throw LimitExceeded(s"zip entry $name inflates past the $max-byte limit", total)
        out.write(buffer, 0, n)
        total
    finally out.close()
