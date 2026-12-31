/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.comet.objectstore

import java.net.URI
import java.util.Locale
import java.util.regex.Pattern

import scala.util.Try

import org.apache.commons.lang3.StringUtils
import org.apache.hadoop.conf.Configuration
import org.apache.spark.sql.comet.util.Utils

import org.apache.comet.CometConf.{COMET_LIBHDFS_SCHEMES_KEY, COMET_S3_COMPLIANT_SCHEMES_KEY}

object NativeConfig {

  private val objectStoreConfigPrefixes = Map(
    // Amazon S3. Schemes listed in `COMET_S3_COMPLIANT_SCHEMES_KEY` reuse this same `fs.s3a.*`
    // surface, resolved per-URI in `extractObjectStoreOptions`.
    "s3" -> Seq("fs.s3a."),
    "s3a" -> Seq("fs.s3a."),
    // Google Cloud Storage configurations
    "gs" -> Seq("fs.gs."),
    // Azure Blob Storage configurations (can use both prefixes). ABFS (abfs, abfss) is not
    // forwarded by prefix: `AbfsAuthResolver` resolves its authentication for the one account.
    "wasb" -> Seq("fs.azure.", "fs.wasb."),
    "wasbs" -> Seq("fs.azure.", "fs.wasb."))

  // Some alias filesystems report the literal authority "default" when the URI has none (e.g.
  // `scheme:///bucket/key`); the real bucket is then promoted from the URL path. Keys under this
  // authority map to the per-bucket `fs.s3a.bucket.<resolved-bucket>.*` scope, NOT global
  // `fs.s3a.*`, because native `get_config` checks per-bucket before global.
  private val vendorDefaultAuthority = "default"

  /**
   * The S3 settings Comet plumbs, in the three spellings it has to speak: the vendor-style
   * camelCase property (`fs.<alias>.<authority>.<vendorName>`), the Hadoop S3A suffix
   * (`fs.s3a.<s3aSuffix>`), and the iceberg-rust catalog key. The camelCase spellings are the
   * ones vendor-branded S3A forks expose; they are not a Hadoop or AWS standard. Single source of
   * truth so adding a setting is one edit rather than one per direction; the user-facing table in
   * `docs/source/user-guide/latest/datasources.md` mirrors the first two columns.
   */
  private val s3Properties: Seq[(String, String, String)] = Seq(
    ("awsAccessKeyId", "access.key", "s3.access-key-id"),
    ("awsSecretAccessKey", "secret.key", "s3.secret-access-key"),
    ("awsSessionToken", "session.token", "s3.session-token"),
    ("endpoint", "endpoint", "s3.endpoint"),
    ("region", "endpoint.region", "s3.region"),
    ("pathStyleAccess", "path.style.access", "s3.path-style-access"))

  // Vendor property -> `fs.s3a` suffix. Unknown properties are dropped.
  private val vendorPropertyToS3aSuffix: Map[String, String] =
    s3Properties.map { case (vendor, s3aSuffix, _) => vendor -> s3aSuffix }.toMap

  /** Maps a Hadoop `fs.s3a.*` property suffix to its GLOBAL iceberg-rust `s3.*` key. */
  private[comet] val s3aSuffixToIcebergGlobalKey: Map[String, String] =
    s3Properties.map { case (_, s3aSuffix, icebergKey) => s3aSuffix -> icebergKey }.toMap

  /** A URI's scheme, lowercased; None when it has none. */
  def lowerScheme(uri: URI): Option[String] =
    Option(uri.getScheme).map(_.toLowerCase(Locale.ROOT))

  // Comma-separated scheme list -> trimmed, lowercased set (case-insensitive). Shared with
  // CometScanRule's scheme gate so the JVM admit-decision and native rewrite parse identically.
  private[comet] def parseSchemeSet(raw: String): Set[String] =
    Option(raw)
      .map(Utils.stringToSeq(_).map(_.toLowerCase(Locale.ROOT)).toSet)
      .getOrElse(Set.empty)

  // Opt-in S3-compliant alias schemes from the Hadoop config `fs.comet.s3Compliant.schemes`
  // (comma-separated, trimmed, lowercased, empty/missing => none). The native gate no longer
  // claims them, so the opt-in is resolved wherever the Hadoop config is available: the scan gate
  // (CometScanRule) and the Iceberg write path's data-bucket resolution.
  def resolveS3CompliantSchemes(hadoopConf: Configuration): Set[String] =
    parseSchemeSet(hadoopConf.get(COMET_S3_COMPLIANT_SCHEMES_KEY))

  /**
   * Java-callable view of [[resolveS3CompliantSchemes]], so `CometFileKeyUnwrapper` folds exactly
   * the schemes this object admits instead of parsing the config a second time. Public (not
   * `private[comet]`) so Scala emits the static forwarder the Java caller uses.
   */
  def resolveS3CompliantSchemesAsJava(hadoopConf: Configuration): java.util.Set[String] = {
    import scala.jdk.CollectionConverters._
    resolveS3CompliantSchemes(hadoopConf).asJava
  }

  /**
   * The S3 bucket a URI addresses: its host, as native reads it (the raw authority without user
   * info or port), or the first path segment for the authorityless `blob:///bucket/key` form
   * (matching the native rewrite that promotes it into the host). Returns None for a
   * non-S3-family scheme, so a local Hadoop-catalog `file:///tmp/warehouse/...` or a `gs://`
   * location yields no bucket rather than a surprising `tmp`: only `s3`/`s3a`/`s3n` and the
   * opted-in `s3CompliantSchemes` share the `fs.s3a.*` per-bucket surface. Callers therefore need
   * no scheme check of their own.
   */
  private[apache] def bucketForUri(uri: URI, s3CompliantSchemes: Set[String]): Option[String] = {
    if (!lowerScheme(uri).exists(isS3FamilyScheme(_, s3CompliantSchemes))) {
      None
    } else {
      Some(trailingPort.matcher(hostAndPort(uri)).replaceFirst(""))
        .filter(_.nonEmpty)
        .orElse(
          Option(uri.getPath)
            .map(_.stripPrefix("/"))
            .map(_.takeWhile(_ != '/'))
            .filter(_.nonEmpty))
    }
  }

  private val trailingPort = Pattern.compile(":[0-9]*$")

  /** The raw authority without user info, which native drops from every non-ABFS URI. */
  private def hostAndPort(uri: URI): String = {
    val rawAuthority = Option(uri.getRawAuthority).getOrElse("")
    rawAuthority.substring(rawAuthority.lastIndexOf('@') + 1)
  }

  /**
   * As in native, the user ends at the first `:` and the host follows the last `@`. An authority
   * with no password is returned as is.
   */
  private[objectstore] def authorityWithoutPassword(uri: URI): String = {
    val rawAuthority = Option(uri.getRawAuthority).getOrElse("")
    val at = rawAuthority.lastIndexOf('@')
    if (at < 0 || (at > 0 && rawAuthority.lastIndexOf(':', at - 1) < 0)) {
      rawAuthority
    } else {
      val user = rawAuthority.take(at).takeWhile(_ != ':')
      val host = rawAuthority.substring(at + 1)
      if (user.isEmpty) host else s"$user@$host"
    }
  }

  /** `scheme://[user@]host[:port]` of `uri`, for messages: no password, path or query. */
  private[comet] def displayAuthority(uri: URI): String =
    s"${lowerScheme(uri).getOrElse("file")}://${authorityWithoutPassword(uri)}"

  /**
   * `uri` for a message that names a path: no password, query or fragment (where a SAS token or a
   * signature would be). Other user info shows as `***@`, except an ABFS user, which is the
   * container. The raw path keeps its percent encoding, and a URI with no user info keeps its own
   * spelling (`file:/p` and `file:///p` stay apart). A `?` that Hadoop's `Path` encoded as `%3F`
   * is part of the path and stays. An opaque URI shows only its scheme. An `@` after the
   * authority may be the end of user info whose `/`, `?` or `#` ended the authority early, so
   * such a URI shows as `scheme://<unparseable>`, as does a real path, query or fragment with an
   * `@`, which cannot be told apart from one.
   */
  private[comet] def displayPath(uri: URI): String = {
    val rawAuthority = Option(uri.getRawAuthority).getOrElse("")
    val at = rawAuthority.lastIndexOf('@')
    val afterAuthority =
      Seq(uri.getRawPath, uri.getRawQuery, uri.getRawFragment).flatMap(Option(_))
    if (uri.isOpaque) {
      s"${uri.getScheme}:"
    } else if (afterAuthority.exists(_.contains('@'))) {
      lowerScheme(uri).fold("<unparseable>")(scheme => s"$scheme://<unparseable>")
    } else if (at < 0) {
      val shown = uri.toString
      val end = shown.indexWhere(c => c == '?' || c == '#')
      if (end < 0) shown else shown.substring(0, end)
    } else {
      val scheme = Option(uri.getScheme).map(_ + ":").getOrElse("")
      val authority =
        if (isAbfs(uri)) authorityWithoutPassword(uri)
        else s"***@${rawAuthority.substring(at + 1)}"
      s"$scheme//$authority${Option(uri.getRawPath).getOrElse("")}"
    }
  }

  private val uriScheme = Pattern.compile("[A-Za-z][A-Za-z0-9+.-]*")

  /**
   * [[displayPath]] of a location held as a string, such as an Iceberg data location. A location
   * that `URI` cannot parse shows as `scheme://<unparseable>`, or as `<unparseable>` when it has
   * no `scheme://` prefix, such as `file:/a b` or a plain path.
   */
  private[apache] def displayLocation(location: String): String =
    Try(new URI(location)).map(displayPath).getOrElse {
      val scheme = location.take(math.max(location.indexOf("://"), 0))
      if (uriScheme.matcher(scheme).matches()) {
        s"${scheme.toLowerCase(Locale.ROOT)}://<unparseable>"
      } else {
        "<unparseable>"
      }
    }

  private def isSchemeChar(c: Char): Boolean =
    (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
      c == '+' || c == '.' || c == '-'

  // The characters that end a location in free text: whitespace as `\s` matches it.
  private val locationEnds = " \t\n\u000B\f\r"

  private val quotes = "\"'`"

  // What may follow the closing quote of a location.
  private val closingPunctuation = ".,:;)]}"

  /**
   * `text` with each `scheme://` location in it shown by [[displayLocation]], for an exception
   * message that may quote one. A location runs to the next whitespace, so a quote, `)`, `,` or
   * `:` in it does not end it early, and one after it is read as part of it. The exception is a
   * location right after a quote: when the same quote ends it, with only closing punctuation
   * after, that quote and punctuation are copied as they are. Quoted locations with no whitespace
   * between them are read as one. Null gives null.
   *
   * A location holding unencoded whitespace is cut there, and the rest of it is not redacted.
   * Text without `scheme://`, such as Hadoop's `Relative path in absolute URI: ...`, passes
   * through, and credentials in `;` parameters are not recognized.
   */
  private[apache] def redactLocations(text: String): String = {
    var separator = if (text == null) -1 else text.indexOf("://")
    if (separator < 0) {
      text
    } else {
      // Linear: `:` and `/` are not scheme characters, so a scan back stops at the `://` before
      // it, and never goes back past a location already shown.
      val shown = new java.lang.StringBuilder()
      var copied = 0
      while (separator >= 0) {
        var start = separator
        while (start > copied && isSchemeChar(text.charAt(start - 1))) start -= 1
        while (start < separator && !text.charAt(start).isLetter) start += 1
        if (start == separator) {
          separator = text.indexOf("://", separator + 1)
        } else {
          var end = separator + 3
          while (end < text.length && locationEnds.indexOf(text.charAt(end).toInt) < 0) end += 1
          if (start > 0 && quotes.indexOf(text.charAt(start - 1).toInt) >= 0) {
            // The `/` before the location's first character stops this scan.
            var last = end - 1
            while (closingPunctuation.indexOf(text.charAt(last).toInt) >= 0) last -= 1
            if (text.charAt(last) == text.charAt(start - 1)) end = last
          }
          // A bare `scheme://` names no location, so it stays as written.
          if (end > separator + 3) {
            shown.append(text, copied, start).append(displayLocation(text.substring(start, end)))
            copied = end
          }
          separator = text.indexOf("://", end)
        }
      }
      shown.append(text, copied, text.length).toString
    }
  }

  private val MaxRedactedCauses = 16

  /**
   * A copy of `e` for a log or a rethrow. Each exception down the cause chain keeps its class
   * name and stack trace and shows its message through [[redactLocations]]. The chain stops at a
   * cause already copied, or after `MaxRedactedCauses` exceptions. Suppressed exceptions are not
   * copied, since their messages could quote a location. A message, cause or stack trace that
   * cannot be read is left out.
   */
  private[apache] def redactedThrowable(e: Throwable): Throwable = {
    val seen = java.util.Collections.newSetFromMap(
      new java.util.IdentityHashMap[Throwable, java.lang.Boolean]())
    def copy(t: Throwable, depth: Int): Throwable = {
      seen.add(t)
      val name = t.getClass.getName
      val message = Try(Option(t.getMessage).map(redactLocations)).toOption.flatten
        .fold(name)(m => s"$name: $m")
      val cause = Option(Try(t.getCause).getOrElse(null))
        .filter(c => depth < MaxRedactedCauses && !seen.contains(c))
        .map(copy(_, depth + 1))
        .orNull
      val redacted = new RuntimeException(message, cause)
      // `setStackTrace` also rejects null.
      Try(redacted.setStackTrace(t.getStackTrace)).getOrElse(redacted.setStackTrace(Array.empty))
      redacted
    }
    copy(e, 1)
  }

  /**
   * The schemes native reads through libhdfs: the `fs.comet.libhdfs.schemes` list, or only `hdfs`
   * when it is unset or blank, as native `is_hdfs_scheme` decides.
   */
  def resolveLibhdfsSchemes(hadoopConf: Configuration): Set[String] = {
    val raw = hadoopConf.get(COMET_LIBHDFS_SCHEMES_KEY)
    if (StringUtils.isBlank(raw)) Set("hdfs") else parseSchemeSet(raw)
  }

  /**
   * The libhdfs schemes of one scan. `libhdfs` holds those both the session and the scan list,
   * which native reads through libhdfs. `scanOnly` holds those listed only through the scan's
   * reader options, which the scan gates decline.
   */
  case class ScanLibhdfsSchemes(libhdfs: Set[String], scanOnly: Set[String])

  /**
   * Splits the `fs.comet.libhdfs.schemes` lists of `sessionConf` (the session's Hadoop conf) and
   * `scanConf` (the same plus the scan's reader options). Native routes a scheme to libhdfs by
   * the scan's list, but libhdfs builds its configuration from the executor classpath
   * (`core-site.xml`), not the scan's options, so a reader option cannot add a libhdfs scheme.
   */
  def resolveScanLibhdfsSchemes(
      sessionConf: Configuration,
      scanConf: Configuration): ScanLibhdfsSchemes =
    resolveScanLibhdfsSchemes(resolveLibhdfsSchemes(sessionConf), scanConf)

  /**
   * As above, with the session's list already resolved by [[resolveLibhdfsSchemes]], so a caller
   * planning many scans copies the session's Hadoop conf once.
   */
  def resolveScanLibhdfsSchemes(
      sessionSchemes: Set[String],
      scanConf: Configuration): ScanLibhdfsSchemes = {
    val scan = resolveLibhdfsSchemes(scanConf)
    ScanLibhdfsSchemes(sessionSchemes.intersect(scan), scan -- sessionSchemes)
  }

  // Schemes the URL standard treats as special: never an S3 alias, and their host is lowercased.
  private val urlSpecialSchemes = Set("file", "http", "https", "ftp", "ws", "wss")

  /**
   * A native object store: its registry key, `scheme://authority`, and whether libhdfs serves it.
   * Native planning tells stores apart by both, since `s3` routed through libhdfs and native
   * `s3a` share a key.
   */
  case class ObjectStoreKey(key: String, isLibhdfs: Boolean) {
    override def toString: String = if (isLibhdfs) s"$key (libhdfs)" else key
  }

  /**
   * The object store native planning resolves for `uri`. Mirrors native
   * `normalize_object_store_url` followed by `object_store_url_key`: a libhdfs scheme (decided on
   * the scheme as written) keeps its spelling, `s3a` and opted-in aliases become `s3` with a
   * hostless bucket promoted from the path, user info is dropped except for ABFS containers, and
   * a path without a scheme is local. The one divergence is a default port of a special scheme
   * (`https://host:443`), which native drops; that only splits files across more partitions.
   * Files with different keys cannot share a native partition.
   */
  def objectStoreKey(
      uri: URI,
      s3CompliantSchemes: Set[String],
      libhdfsSchemes: Set[String]): ObjectStoreKey = {
    val scheme = lowerScheme(uri).getOrElse("file")
    val isLibhdfs = libhdfsSchemes.contains(scheme)
    val authority =
      if (scheme == "abfs" || scheme == "abfss") authorityWithoutPassword(uri)
      else hostAndPort(uri)
    val isS3Alias = !isLibhdfs &&
      (scheme == "s3a" ||
        (s3CompliantSchemes.contains(scheme) && !urlSpecialSchemes.contains(scheme)))
    val key = if (isS3Alias) {
      val bucket =
        if (authority.nonEmpty) authority
        else Option(uri.getRawPath).getOrElse("").stripPrefix("/").takeWhile(_ != '/')
      s"s3://$bucket"
    } else if (urlSpecialSchemes.contains(scheme)) {
      s"$scheme://${authority.toLowerCase(Locale.ROOT)}"
    } else {
      s"$scheme://$authority"
    }
    ObjectStoreKey(key, isLibhdfs)
  }

  // s3/s3a/s3n and any opted-in alias share the authorityless path-promotion semantics above.
  private[apache] def isS3FamilyScheme(scheme: String, s3CompliantSchemes: Set[String]): Boolean =
    scheme == "s3" || scheme == "s3a" || scheme == "s3n" || s3CompliantSchemes.contains(scheme)

  /**
   * Translate the vendor-style `fs.<scheme>.<authority>.<property>` keys collected by
   * `extractObjectStoreOptions` into the `fs.s3a.*` shape object_store's AmazonS3Builder reads.
   * Recognized properties are `vendorPropertyToS3aSuffix`; unknown ones are dropped.
   *
   * Keys land at the per-bucket `fs.s3a.bucket.<bucket>.*` scope (for the `default` authority the
   * bucket is `defaultBucket`, promoted from the URL path) -- the scope native `get_config`
   * checks first. The authority is taken greedily (split at the LAST dot) so dotted bucket names
   * survive.
   *
   * An `endpoint` also synthesizes `path.style.access=true` as a soft default, suppressed by an
   * explicit vendor `pathStyleAccess` or by a per-bucket `fs.s3a.*` setting the caller already
   * copied into `s3aOptions` (including `false`, the escape hatch). A GLOBAL
   * `fs.s3a.path.style.access` is deliberately not consulted: it may target other s3a workloads,
   * and per-bucket wins over global natively anyway.
   *
   * `vendorEntries` are `(authority.property, substituted value)` pairs, i.e. the key with its
   * `fs.<scheme>.` prefix already stripped.
   */
  private def translateVendorKeys(
      vendorEntries: Seq[(String, String)],
      s3aOptions: collection.Map[String, String],
      defaultBucket: Option[String]): Map[String, String] = {
    val out = scala.collection.mutable.Map[String, String]()

    val matched = vendorEntries.flatMap { case (authorityAndProperty, value) =>
      val dot = authorityAndProperty.lastIndexOf('.')
      if (dot <= 0) None
      else {
        vendorPropertyToS3aSuffix
          .get(authorityAndProperty.substring(dot + 1))
          .map(suffix => (authorityAndProperty.substring(0, dot), suffix, value))
      }
    }
    // Apply `default`-authority keys BEFORE explicit ones. A `default` key (promoted to the
    // URL-path bucket) and an explicit `fs.<scheme>.<bucket>.*` can resolve to the same
    // `fs.s3a.bucket.<bucket>.*` scope, and the explicit spelling must win -- which it does only
    // when written last. Otherwise the winner is whichever config entry is yielded last (hash
    // order), so the same config could pick either endpoint from one run to the next.
    val (defaults, explicit) = matched.partition(_._1 == vendorDefaultAuthority)

    (defaults ++ explicit).foreach { case (authority, suffix, value) =>
      val bucket =
        if (authority == vendorDefaultAuthority) defaultBucket else Some(authority)
      val scope = bucket.map(b => s"fs.s3a.bucket.$b").getOrElse("fs.s3a")
      out(s"$scope.$suffix") = value
      val userPinnedPathStyle =
        bucket.exists(b => s3aOptions.contains(s"fs.s3a.bucket.$b.path.style.access"))
      if (suffix == "endpoint" && !userPinnedPathStyle) {
        out.getOrElseUpdate(s"$scope.path.style.access", "true")
      }
    }
    out.toMap
  }

  /**
   * Extract object store configs (S3, GCS, Azure, ...) from the Hadoop configuration for native
   * DataFusion. Captures global and per-bucket keys; native code prefers per-bucket.
   *
   * For `abfs`/`abfss` the `fs.azure.*` namespace is not copied. [[AbfsAuthResolver]] asks the
   * classpath's hadoop-azure which mechanism and values apply to the URI's account and forwards
   * them as `comet.azure.*` markers plus global-named keys.
   *
   * A scheme listed in `COMET_S3_COMPLIANT_SCHEMES_KEY` reuses the `fs.s3a.*` surface, and its
   * vendor `fs.<scheme>.<authority>.*` keys are translated to `fs.s3a.*` (see
   * `translateVendorKeys`) AFTER the `fs.s3a.*` pass, so real vendor values override conflicting
   * `fs.s3a.*` that would otherwise misdirect credentials to a 403. Empty by default: no alias
   * scheme unless opted in.
   *
   * The result feeds object_store's parse_url_opts natively.
   */
  def extractObjectStoreOptions(hadoopConf: Configuration, uri: URI): Map[String, String] = {
    val (options, aliasOptions) = objectStoreOptionsAndAliasOptions(hadoopConf, uri)
    options ++ aliasOptions
  }

  /**
   * The object store options for a scan of `uris`: `extractObjectStoreOptions` of one URI per
   * scheme, and of one per bucket for an opted-in alias. Each scheme forwards keys under its own
   * prefixes. An alias bucket keeps only the settings translated for that bucket, applied after
   * every scheme's own keys so that they win over a raw `fs.s3a.bucket.<bucket>.*` key. An alias
   * read through libhdfs translates nothing, since only a native S3 store reads those keys. ABFS
   * forwards one account's resolution under global keys, so scans go through
   * `extractScanObjectStoreOptions`, which never unions ABFS files.
   */
  private[objectstore] def extractObjectStoreOptions(
      hadoopConf: Configuration,
      uris: Iterable[URI]): Map[String, String] = {
    val s3CompliantSchemes = resolveS3CompliantSchemes(hadoopConf)
    val libhdfsSchemes = resolveLibhdfsSchemes(hadoopConf)
    val representatives = scala.collection.mutable.LinkedHashMap[(String, Option[String]), URI]()
    uris.foreach { uri =>
      val scheme = lowerScheme(uri).getOrElse("file")
      val aliasBucket =
        if (s3CompliantSchemes.contains(scheme)) bucketForUri(uri, s3CompliantSchemes) else None
      representatives.getOrElseUpdate((scheme, aliasBucket), uri)
    }
    val parts = representatives.values.toSeq.map { uri =>
      val (options, aliasOptions) = objectStoreOptionsAndAliasOptions(hadoopConf, uri)
      val scope = bucketForUri(uri, s3CompliantSchemes)
        .map(bucket => s"fs.s3a.bucket.$bucket")
        .getOrElse("fs.s3a")
      val ownKeys =
        if (objectStoreKey(uri, s3CompliantSchemes, libhdfsSchemes).isLibhdfs) Set.empty[String]
        else vendorPropertyToS3aSuffix.values.map(suffix => s"$scope.$suffix").toSet
      (options, aliasOptions.filter { case (key, _) => ownKeys.contains(key) })
    }
    parts.map(_._1).foldLeft(Map.empty[String, String])(_ ++ _) ++
      parts.map(_._2).foldLeft(Map.empty[String, String])(_ ++ _)
  }

  /**
   * The options `extractObjectStoreOptions` forwards for `uri`, as the keys copied from the
   * Hadoop configuration and the alias settings translated over them.
   */
  private def objectStoreOptionsAndAliasOptions(
      hadoopConf: Configuration,
      uri: URI): (Map[String, String], Map[String, String]) = {
    val scheme = Option(uri.getScheme).map(_.toLowerCase(Locale.ROOT)).getOrElse("file")

    import scala.jdk.CollectionConverters._
    val options = scala.collection.mutable.Map[String, String]() ++= schemeListOptions(hadoopConf)
    val s3CompliantSchemes = resolveS3CompliantSchemes(hadoopConf)

    // ABFS: Hadoop resolves the mechanism and values for this URI's account on the driver, and
    // only those travel to native (never another account's keys, never the whole namespace).
    if (scheme == "abfs" || scheme == "abfss") {
      return (
        options.toMap ++ AbfsAuthResolver.toOptions(AbfsAuthResolver.resolve(hadoopConf, uri)),
        Map.empty)
    }

    // Prefixes for this scheme; a configured S3-compliant alias reuses the fs.s3a.* surface.
    val prefixes = objectStoreConfigPrefixes.get(scheme).orElse {
      if (s3CompliantSchemes.contains(scheme)) objectStoreConfigPrefixes.get("s3a") else None
    }
    if (prefixes.isEmpty) {
      return (options.toMap, Map.empty)
    }

    // A configured S3-compliant alias also contributes vendor keys, but those must be applied
    // AFTER the whole fs.s3a.* pass (so real vendor values win a conflict). Collect them during
    // the single walk of the config below rather than making a second pass: `iterator()` rebuilds
    // a full copy of the property map on every call.
    // Empty when the scheme is not an opted-in alias, so the guard below costs one `nonEmpty`
    // rather than an Option allocation per Hadoop property.
    val vendorPrefix = if (s3CompliantSchemes.contains(scheme)) s"fs.$scheme." else ""
    val vendorEntries = scala.collection.mutable.ArrayBuffer[(String, String)]()

    hadoopConf.iterator().asScala.foreach { entry =>
      val key = entry.getKey
      if (prefixes.get.exists(prefix => key.startsWith(prefix))) {
        options(key) = substitutedValue(hadoopConf, key, entry.getValue)
      } else if (vendorPrefix.nonEmpty && key.startsWith(vendorPrefix)) {
        vendorEntries +=
          key.substring(vendorPrefix.length) -> substitutedValue(hadoopConf, key, entry.getValue)
      }
    }

    // Pass the resolved bucket so `fs.<scheme>.default.*` lands at that bucket's scope.
    val defaultBucket = bucketForUri(uri, s3CompliantSchemes)
    val aliasOptions =
      if (vendorEntries.isEmpty) Map.empty[String, String]
      else translateVendorKeys(vendorEntries.toSeq, options, defaultBucket)

    (options.toMap, aliasOptions)
  }

  /** The scheme lists consumed on the native side; both are empty by default. */
  private def schemeListOptions(hadoopConf: Configuration): Map[String, String] =
    Seq(COMET_LIBHDFS_SCHEMES_KEY, COMET_S3_COMPLIANT_SCHEMES_KEY).flatMap { key =>
      Option(hadoopConf.get(key)).filter(StringUtils.isNotBlank).map(key -> _)
    }.toMap

  /**
   * The object store options for a scan over `uris`, or the reason the native scan cannot read
   * them. A scan without ABFS files forwards the options of every scheme it reads (see
   * `extractObjectStoreOptions` over a scan's files). ABFS authentication is resolved for the
   * container and account of one URI and forwarded under global key names, so a scan whose ABFS
   * files span more than one container or account, or that mixes ABFS and other schemes, is
   * declined, and one that stays in a single container forwards the resolution of its first file.
   * A resolution the native store cannot use (see [[AbfsAuthResolver.nativeFallbackReason]])
   * declines the scan too, so that Spark reads it instead of every task failing.
   */
  def extractScanObjectStoreOptions(
      hadoopConf: Configuration,
      uris: Iterable[URI]): Either[String, Map[String, String]] = {
    val iter = uris.iterator
    if (!iter.hasNext) {
      return Right(Map.empty)
    }
    val first = iter.next()
    val firstIsAbfs = isAbfs(first)
    while (iter.hasNext) {
      val uri = iter.next()
      if (isAbfs(uri) != firstIsAbfs) {
        return Left(
          "Native scan does not support a scan that mixes ABFS and other file systems " +
            s"(${first.getScheme} and ${uri.getScheme})")
      }
      if (firstIsAbfs && uri.getRawAuthority != first.getRawAuthority) {
        // Hadoop reads the whole user info, password too, as the container.
        val (a, b) = (displayAuthority(first), displayAuthority(uri))
        val stores = if (a == b) s"$a, with different user info" else s"$a and $b"
        return Left(
          "Native scan does not support ABFS files from more than one container or account " +
            s"($stores)")
      }
    }
    if (firstIsAbfs) {
      val outcome = AbfsAuthResolver.resolve(hadoopConf, first)
      AbfsAuthResolver.nativeFallbackReason(first, outcome) match {
        case Some(reason) => Left(reason)
        case None => Right(schemeListOptions(hadoopConf) ++ AbfsAuthResolver.toOptions(outcome))
      }
    } else {
      Right(extractObjectStoreOptions(hadoopConf, uris))
    }
  }

  private[comet] def isAbfs(uri: URI): Boolean =
    lowerScheme(uri).exists(scheme => scheme == "abfs" || scheme == "abfss")

  /**
   * The value Hadoop's own consumers observe for `key`. `Configuration#get` expands any `${...}`
   * variable reference in the stored value against other conf entries and system properties,
   * while `Configuration.Entry#getValue` (what `iterator()` surfaces) is the raw, unexpanded
   * literal. Forwarding the raw literal here would diverge from every Hadoop-side consumer
   * whenever a value contains such a reference. Substitution is bounded (Hadoop caps recursion at
   * `MAX_SUBST`, currently 20 passes) and purely in-memory, so resolving it here is cheap and has
   * no side effects.
   *
   * Falls back to `rawValue` when `get` returns `null` (deprecated-key aliasing can do this even
   * though `key` came from the conf's own iterator) or when it raises `IllegalStateException` (a
   * substitution cycle that never converges) -- either way, forwarding the raw literal preserves
   * the extraction's prior behavior for that entry rather than aborting the whole object store's
   * option extraction.
   */
  private def substitutedValue(
      hadoopConf: Configuration,
      key: String,
      rawValue: String): String = {
    try {
      Option(hadoopConf.get(key)).getOrElse(rawValue)
    } catch {
      case _: IllegalStateException => rawValue
    }
  }
}
