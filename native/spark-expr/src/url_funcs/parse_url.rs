// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Spark-compatible parse_url / try_parse_url UDFs.
//!
//! The upstream datafusion-spark crate uses the `url` crate (WHATWG URL Standard),
//! which diverges from Spark's java.net.URI (RFC 3986) on several edge cases.
//! This module splits raw URI components at the RFC 3986 Appendix B delimiters.

use std::cell::RefCell;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, LargeStringArray, StringArray, StringArrayType, StringViewArray,
};
use arrow::datatypes::DataType;
use datafusion::common::cast::{as_large_string_array, as_string_array, as_string_view_array};
use datafusion::common::{exec_err, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature, Volatility,
};
use regex::Regex;

use crate::SparkError;

// Splits a server-based authority, [userinfo@]host[:port], into its user info and host as
// java.net.URI does. Returns None for any other authority, such as "a_b.com" or "u@v@h".
fn parse_server_authority(authority: &str) -> Option<(Option<&str>, &str)> {
    let (userinfo, host_port) = match authority.split_once('@') {
        Some((userinfo, host_port)) => (Some(userinfo), host_port),
        None => (None, authority),
    };
    if userinfo.is_some_and(|u| u.contains(['[', ']'])) {
        return None;
    }
    let (host, port) = if let Some(rest) = host_port.strip_prefix('[') {
        let (reference, rest) = rest.split_once(']')?;
        if !is_ipv6_reference(reference) {
            return None;
        }
        let port = match rest {
            "" => "",
            _ => rest.strip_prefix(':')?,
        };
        (&host_port[..reference.len() + 2], port)
    } else {
        let (host, port) = host_port.split_once(':').unwrap_or((host_port, ""));
        if !is_hostname(host) && !is_ipv4_address(host) {
            return None;
        }
        (host, port)
    };
    // java.net.URI stores the port in an int; an empty port is allowed.
    let valid_port = port.is_empty()
        || (port.bytes().all(|b| b.is_ascii_digit()) && port.parse::<i32>().is_ok());
    valid_port.then_some((userinfo, host))
}

// Dot-separated labels of ASCII letters, digits and inner dashes, with an optional trailing dot.
// When there are several labels, the last one must start with a letter.
fn is_hostname(host: &str) -> bool {
    let mut last_label_start = 0;
    let mut prev = b'.';
    for (i, b) in host.bytes().enumerate() {
        match b {
            b'-' if prev != b'.' => {}
            b'.' if prev != b'.' && prev != b'-' => {}
            _ if b.is_ascii_alphanumeric() => {
                if prev == b'.' {
                    last_label_start = i;
                }
            }
            _ => return false,
        }
        prev = b;
    }
    !host.is_empty()
        && prev != b'-'
        && (last_label_start == 0 || host.as_bytes()[last_label_start].is_ascii_alphabetic())
}

fn is_ipv4_address(address: &str) -> bool {
    let is_octet = |octet: &str| {
        octet.bytes().all(|b| b.is_ascii_digit()) && octet.parse::<u32>().is_ok_and(|n| n <= 255)
    };
    address.split('.').count() == 4 && address.split('.').all(is_octet)
}

// The text between the brackets of an IPv6 host: an address and an optional "%scope".
// Ipv6Addr::from_str is stricter: it rejects leading zeros in an embedded IPv4 address.
fn is_ipv6_reference(reference: &str) -> bool {
    let (address, scope) = match reference.split_once('%') {
        Some((address, scope)) => (address, Some(scope)),
        None => (reference, None),
    };
    let is_scope_id = |scope: &str| {
        !scope.is_empty()
            && scope
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.'))
    };
    if scope.is_some_and(|scope| !is_scope_id(scope)) {
        return false;
    }
    match address.split_once("::") {
        Some((head, tail)) => matches!(
            (ipv6_groups(head, false), ipv6_groups(tail, true)),
            (Some(head), Some(tail)) if head + tail < 8
        ),
        None => ipv6_groups(address, true) == Some(8),
    }
}

// Counts colon-separated groups of 16 bits. An IPv4 address counts as two and may only come last.
fn ipv6_groups(groups: &str, allow_ipv4: bool) -> Option<usize> {
    if groups.is_empty() {
        return Some(0);
    }
    let mut count = 0;
    let mut groups = groups.split(':').peekable();
    while let Some(group) = groups.next() {
        if (1..=4).contains(&group.len()) && group.bytes().all(|b| b.is_ascii_hexdigit()) {
            count += 1;
        } else if allow_ipv4 && groups.peek().is_none() && is_ipv4_address(group) {
            count += 2;
        } else {
            return None;
        }
    }
    Some(count)
}

thread_local! {
    // The query regex is derived solely from `key`, which is almost always
    // constant across a batch (e.g. `parse_url(col, 'QUERY', 'v')`). Naive code
    // recompiles it for every row; cache the last (key, compiled regex) pair so
    // it is compiled once per distinct key instead. A `None` regex records that
    // `key` failed to compile as a pattern.
    static QUERY_KEY_REGEX: RefCell<Option<(String, Option<Regex>)>> =
        const { RefCell::new(None) };
}

fn extract_query_value<'a>(query: &'a str, key: &str) -> Option<&'a str> {
    // Spark uses Pattern.compile("(&|^)" + key + "=([^&]*)") with no escaping,
    // so the key is treated as a regex pattern.
    QUERY_KEY_REGEX.with(|cell| {
        let mut slot = cell.borrow_mut();
        // Drop the cached entry when the key changes, then (re)build lazily.
        if slot.as_ref().map(|(k, _)| k.as_str()) != Some(key) {
            *slot = None;
        }
        let (_, re) = slot.get_or_insert_with(|| {
            let pattern = format!("(&|^){}=([^&]*)", key);
            (key.to_string(), Regex::new(&pattern).ok())
        });
        let re = re.as_ref()?;
        re.captures(query)
            .and_then(|caps| caps.get(2).map(|m| m.as_str()))
    })
}

fn is_escape_at(bytes: &[u8], i: usize) -> bool {
    matches!(bytes.get(i + 1..i + 3), Some([h, l]) if h.is_ascii_hexdigit() && l.is_ascii_hexdigit())
}

// Characters java.net.URI rejects in every component, plus '%' not followed by two hex digits.
fn has_invalid_uri_chars(s: &str) -> bool {
    let bytes = s.as_bytes();
    let bad_byte = bytes.iter().enumerate().any(|(i, &b)| match b {
        b' ' | b'"' | b'<' | b'>' | b'\\' | b'^' | b'`' | b'{' | b'|' | b'}' | 0x7f => true,
        b'%' => !is_escape_at(bytes, i),
        _ => b < 0x20,
    });
    // Non-ASCII characters are allowed unless they are control or space characters.
    bad_byte || (!s.is_ascii() && s.chars().any(|c| c.is_control() || c.is_whitespace()))
}

// The '%' that starts an IPv6 scope ID ("[fe80::1%eth0]") is not an escape, so this checks the text
// on either side of it. parse_server_authority rejects a '%' that is not in that position.
fn has_invalid_uri_chars_around_scope_id(value: &str, authority: &str) -> bool {
    let percent = authority
        .find('[')
        .and_then(|open| authority[open..].find('%').map(|i| open + i));
    match (value.find("//"), percent) {
        (Some(slashes), Some(percent)) => {
            let percent = slashes + 2 + percent;
            has_invalid_uri_chars(&value[..percent]) || has_invalid_uri_chars(&value[percent + 1..])
        }
        _ => true,
    }
}

fn invalid_url_err(value: &str) -> datafusion::common::DataFusionError {
    SparkError::InvalidUrl {
        url: value.to_string(),
    }
    .into()
}

// These slices preserve the raw URI components, including empty query/fragment values.
#[derive(Debug, PartialEq)]
struct UriParts<'a> {
    scheme: Option<&'a str>,
    authority: Option<&'a str>,
    path: &'a str,
    // FILE is the contiguous raw path and optional query, including the '?'.
    file: &'a str,
    query: Option<&'a str>,
    fragment: Option<&'a str>,
}

fn decompose_uri(value: &str) -> UriParts<'_> {
    let (scheme, rest) = match value.find([':', '/', '?', '#']) {
        Some(i) if i > 0 && value.as_bytes()[i] == b':' => (Some(&value[..i]), &value[i + 1..]),
        _ => (None, value),
    };
    let (authority, tail) = if let Some(rest) = rest.strip_prefix("//") {
        let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        (Some(&rest[..end]), &rest[end..])
    } else {
        (None, rest)
    };
    let (file, fragment) = match tail.split_once('#') {
        Some((file, fragment)) => (file, Some(fragment)),
        None => (tail, None),
    };
    let (path, query) = match file.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (file, None),
    };
    UriParts {
        scheme,
        authority,
        path,
        file,
        query,
        fragment,
    }
}

fn parse_url_component<'a>(
    value: &'a str,
    part: &str,
    key: Option<&str>,
) -> Result<Option<&'a str>> {
    if key.is_some() && part != "QUERY" {
        return Ok(None);
    }

    if value.is_empty() {
        return match part {
            "PATH" | "FILE" => Ok(Some(value)),
            _ => Ok(None),
        };
    }

    let UriParts {
        scheme,
        authority,
        path,
        file,
        query,
        fragment,
    } = decompose_uri(value);

    if has_invalid_uri_chars(value)
        && authority.is_none_or(|a| has_invalid_uri_chars_around_scope_id(value, a))
    {
        return Err(invalid_url_err(value));
    }

    // A value without a scheme is a relative reference; a leading ':' is an empty
    // scheme name, which java.net.URI rejects ("Expected scheme name at index 0").
    if value.starts_with(':') {
        return Err(invalid_url_err(value));
    }

    // java.net.URI: scheme = alpha *( alpha | digit | "+" | "-" | "." ), followed by a
    // non-empty scheme-specific part; one not starting with '/' makes the URI opaque.
    let mut opaque = false;
    if let Some(scheme) = scheme {
        let mut bytes = scheme.bytes();
        let valid_scheme = bytes.next().is_some_and(|b| b.is_ascii_alphabetic())
            && bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'));
        let scheme_specific = &value[scheme.len() + 1..];
        if !valid_scheme || scheme_specific.is_empty() || scheme_specific.starts_with('#') {
            return Err(invalid_url_err(value));
        }
        opaque = !scheme_specific.starts_with('/');
    }

    // java.net.URI rejects an empty authority ("//", "http://") unless a path,
    // query or fragment follows it ("Expected authority").
    if authority == Some("") && file.is_empty() && fragment.is_none() {
        return Err(invalid_url_err(value));
    }

    if fragment.is_some_and(|f| f.contains('#')) {
        return Err(invalid_url_err(value));
    }

    // An opaque URI (mailto:x) has only a scheme, a scheme-specific part and a fragment.
    if opaque {
        return Ok(match part {
            "PROTOCOL" => scheme,
            "REF" => fragment,
            _ => None,
        });
    }

    // java.net.URI allows '[' and ']' in a query or fragment, but not in a hierarchical path.
    if path.contains(['[', ']']) {
        return Err(invalid_url_err(value));
    }

    // java.net.URI treats an authority that is not server-based as registry-based, which has no
    // host or user info. Brackets are only legal in a server-based one.
    let has_bracket = authority.is_some_and(|a| a.bytes().any(|b| matches!(b, b'[' | b']')));
    let server = if has_bracket || matches!(part, "HOST" | "USERINFO") {
        authority.and_then(parse_server_authority)
    } else {
        None
    };
    if has_bracket && server.is_none() {
        return Err(invalid_url_err(value));
    }

    match part {
        "HOST" => Ok(server.map(|(_, host)| host)),
        "PATH" => Ok(Some(path)),
        "QUERY" => match key {
            None => Ok(query),
            Some(k) => Ok(query.and_then(|q| extract_query_value(q, k))),
        },
        "REF" => Ok(fragment),
        "PROTOCOL" => Ok(scheme),
        "FILE" => Ok(Some(file)),
        "AUTHORITY" => Ok(authority.filter(|a| !a.is_empty())),
        "USERINFO" => Ok(server.and_then(|(userinfo, _)| userinfo)),
        _ => Ok(None),
    }
}

// ---------------------------------------------------------------------------
// CometParseUrl UDF (failOnError = true)
// ---------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct CometParseUrl {
    signature: Signature,
}

impl Default for CometParseUrl {
    fn default() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::String(2), TypeSignature::String(3)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for CometParseUrl {
    fn name(&self) -> &str {
        "parse_url"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        invoke_parse_url(&args.args, |x| x)
    }
}

// ---------------------------------------------------------------------------
// CometTryParseUrl UDF (failOnError = false)
// ---------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct CometTryParseUrl {
    signature: Signature,
}

impl Default for CometTryParseUrl {
    fn default() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::String(2), TypeSignature::String(3)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for CometTryParseUrl {
    fn name(&self) -> &str {
        "try_parse_url"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        invoke_parse_url(&args.args, |x| match x {
            Err(_) => Ok(None),
            ok => ok,
        })
    }
}

fn invoke_parse_url(
    args: &[ColumnarValue],
    handle: impl for<'s> Fn(Result<Option<&'s str>>) -> Result<Option<&'s str>>,
) -> Result<ColumnarValue> {
    let is_scalar = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
    let arrays = ColumnarValue::values_to_arrays(args)?;
    let result = dispatch_parse_url(&arrays, handle)?;
    if is_scalar {
        ScalarValue::try_from_array(&result, 0).map(ColumnarValue::Scalar)
    } else {
        Ok(ColumnarValue::Array(result))
    }
}

// ---------------------------------------------------------------------------
// Array dispatch
// ---------------------------------------------------------------------------

fn dispatch_parse_url(
    args: &[ArrayRef],
    handle: impl for<'s> Fn(Result<Option<&'s str>>) -> Result<Option<&'s str>>,
) -> Result<ArrayRef> {
    if args.len() < 2 || args.len() > 3 {
        return exec_err!("parse_url expects 2 or 3 arguments, but got {}", args.len());
    }
    let url = &args[0];
    let part = &args[1];

    if args.len() == 3 {
        let key = &args[2];
        match (url.data_type(), part.data_type(), key.data_type()) {
            (DataType::Utf8, DataType::Utf8, DataType::Utf8) => {
                process_parse_url::<_, _, _, StringArray>(
                    as_string_array(url)?,
                    as_string_array(part)?,
                    as_string_array(key)?,
                    handle,
                )
            }
            (DataType::Utf8View, DataType::Utf8View, DataType::Utf8View) => {
                process_parse_url::<_, _, _, StringViewArray>(
                    as_string_view_array(url)?,
                    as_string_view_array(part)?,
                    as_string_view_array(key)?,
                    handle,
                )
            }
            (DataType::LargeUtf8, DataType::LargeUtf8, DataType::LargeUtf8) => {
                process_parse_url::<_, _, _, LargeStringArray>(
                    as_large_string_array(url)?,
                    as_large_string_array(part)?,
                    as_large_string_array(key)?,
                    handle,
                )
            }
            _ => exec_err!(
                "parse_url expects STRING arguments, got ({}, {}, {})",
                url.data_type(),
                part.data_type(),
                key.data_type()
            ),
        }
    } else {
        let null_keys = StringArray::new_null(url.len());

        match (url.data_type(), part.data_type()) {
            (DataType::Utf8, DataType::Utf8) => process_parse_url::<_, _, _, StringArray>(
                as_string_array(url)?,
                as_string_array(part)?,
                &null_keys,
                handle,
            ),
            (DataType::Utf8View, DataType::Utf8View) => {
                process_parse_url::<_, _, _, StringViewArray>(
                    as_string_view_array(url)?,
                    as_string_view_array(part)?,
                    &null_keys,
                    handle,
                )
            }
            (DataType::LargeUtf8, DataType::LargeUtf8) => {
                process_parse_url::<_, _, _, LargeStringArray>(
                    as_large_string_array(url)?,
                    as_large_string_array(part)?,
                    &null_keys,
                    handle,
                )
            }
            _ => exec_err!(
                "parse_url expects STRING arguments, got ({}, {})",
                url.data_type(),
                part.data_type()
            ),
        }
    }
}

fn process_parse_url<'a, A, B, C, T>(
    url_array: &'a A,
    part_array: &'a B,
    key_array: &'a C,
    handle: impl for<'s> Fn(Result<Option<&'s str>>) -> Result<Option<&'s str>>,
) -> Result<ArrayRef>
where
    &'a A: StringArrayType<'a>,
    &'a B: StringArrayType<'a>,
    &'a C: StringArrayType<'a>,
    T: Array + FromIterator<Option<&'a str>> + 'static,
{
    url_array
        .iter()
        .zip(part_array.iter())
        .zip(key_array.iter())
        .map(|((url, part), key)| {
            if let (Some(url), Some(part)) = (url, part) {
                handle(parse_url_component(url, part, key))
            } else {
                Ok(None)
            }
        })
        .collect::<Result<T>>()
        .map(|array| Arc::new(array) as ArrayRef)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sa(vals: &[Option<&str>]) -> ArrayRef {
        Arc::new(StringArray::from(vals.to_vec())) as ArrayRef
    }

    // -----------------------------------------------------------------------
    // Unit tests for parse_url_component
    // -----------------------------------------------------------------------

    #[test]
    fn uri_decomposition_matches_appendix_b_regex() {
        let regex =
            Regex::new(r"^(([^:/?#]+):)?(//([^/?#]*))?([^?#]*)(\?([^#]*))?(#(.*))?$").unwrap();
        for url in [
            "https://u:p@host:80/p?q#f",
            "HTTP://host?#",
            "ftp://[::1]:80//a/b",
            "mailto:a@b",
            "例:é?k=值#片",
            "//host/p?x=1#f?y",
            "scheme:///p",
            "https:/p",
            "relative/path:part",
            ":leading",
            "?#",
            "x:/p?a=?b#f#x",
            "",
        ] {
            let caps = regex.captures(url).unwrap();
            let component = |i| caps.get(i).map(|m| m.as_str());
            let path = component(5).unwrap();
            let query = component(7);
            let file = query.map_or_else(|| path.to_owned(), |q| format!("{path}?{q}"));
            assert_eq!(
                decompose_uri(url),
                UriParts {
                    scheme: component(2),
                    authority: component(4),
                    path,
                    file: &file,
                    query,
                    fragment: component(9),
                },
                "{url}"
            );
        }
    }

    #[test]
    fn file_and_query_components() -> Result<()> {
        for (url, part, key, expected) in [
            ("http://h?x=1#f?y", "FILE", None, "?x=1"),
            ("http://h?#", "FILE", None, "?"),
            ("HTTP://h/p?#f", "FILE", None, "/p?"),
            ("ftp://h/p?x=1#f", "FILE", None, "/p?x=1"),
            ("https://h/é?k=值#片", "PATH", None, "/é"),
            // The key may introduce capture groups; both Spark and the existing
            // matcher return group 2 of the full pattern, not its last group.
            ("https://h/?abc=1&v=2", "QUERY", Some("(abc)"), "abc"),
            ("https://h/?abc=1&v=2", "QUERY", Some("v"), "2"),
        ] {
            let result = parse_url_component(url, part, key)?.unwrap();
            assert_eq!(result, expected);
        }
        // Extraction must still reject an invalid component after the requested host.
        assert!(parse_url_component("https://host/p#invalid fragment", "HOST", None).is_err());
        Ok(())
    }

    #[test]
    fn string_view_host_does_not_retain_url_buffer() -> Result<()> {
        let url = format!("https://long.example.com/{}", "x".repeat(128 * 1024));
        let urls = Arc::new(StringViewArray::from(vec![url.as_str()]));
        let parts = Arc::new(StringViewArray::from(vec!["HOST"]));
        let output = dispatch_parse_url(&[urls, parts], |x| x)?;
        let hosts = as_string_view_array(&output)?;
        assert_eq!(hosts.value(0), "long.example.com");
        assert!(hosts.get_buffer_memory_size() < url.len());
        Ok(())
    }

    #[test]
    fn test_host() -> Result<()> {
        assert_eq!(
            parse_url_component("https://example.com/a?x=1", "HOST", None)?,
            Some("example.com")
        );
        Ok(())
    }

    #[test]
    fn test_path_normal() -> Result<()> {
        assert_eq!(
            parse_url_component("https://example.com/a/b", "PATH", None)?,
            Some("/a/b")
        );
        Ok(())
    }

    #[test]
    fn test_fix1_empty_string_path() -> Result<()> {
        assert_eq!(parse_url_component("", "PATH", None)?, Some(""));
        assert_eq!(parse_url_component("", "FILE", None)?, Some(""));
        assert_eq!(parse_url_component("", "HOST", None)?, None);
        assert_eq!(parse_url_component("", "QUERY", None)?, None);
        assert_eq!(parse_url_component("", "PROTOCOL", None)?, None);
        assert_eq!(parse_url_component("", "REF", None)?, None);
        assert_eq!(parse_url_component("", "AUTHORITY", None)?, None);
        assert_eq!(parse_url_component("", "USERINFO", None)?, None);
        Ok(())
    }

    #[test]
    fn test_fix2_file_without_path() -> Result<()> {
        assert_eq!(
            parse_url_component("http://host?foo=bar", "FILE", None)?,
            Some("?foo=bar")
        );
        Ok(())
    }

    #[test]
    fn test_fix3_path_trailing_slash() -> Result<()> {
        assert_eq!(
            parse_url_component("https://example.com/", "PATH", None)?,
            Some("/")
        );
        Ok(())
    }

    #[test]
    fn test_fix4_query_key_no_decode() -> Result<()> {
        assert_eq!(
            parse_url_component(
                "http://example.com/path?key=value%20encoded",
                "QUERY",
                Some("key")
            )?,
            Some("value%20encoded")
        );
        Ok(())
    }

    #[test]
    fn test_query_no_key() -> Result<()> {
        assert_eq!(
            parse_url_component("https://ex.com/p?a=1&b=2", "QUERY", None)?,
            Some("a=1&b=2")
        );
        Ok(())
    }

    #[test]
    fn test_query_with_key() -> Result<()> {
        assert_eq!(
            parse_url_component("https://ex.com/p?a=1&b=2", "QUERY", Some("a"))?,
            Some("1")
        );
        assert_eq!(
            parse_url_component("https://ex.com/p?a=1&b=2", "QUERY", Some("c"))?,
            None
        );
        Ok(())
    }

    #[test]
    fn test_ref_protocol_userinfo_file_authority() -> Result<()> {
        let url = "ftp://user:pwd@ftp.example.com:21/files?x=1#frag";
        assert_eq!(parse_url_component(url, "REF", None)?, Some("frag"));
        assert_eq!(parse_url_component(url, "PROTOCOL", None)?, Some("ftp"));
        assert_eq!(
            parse_url_component(url, "USERINFO", None)?,
            Some("user:pwd")
        );
        assert_eq!(parse_url_component(url, "FILE", None)?, Some("/files?x=1"));
        // Authority includes port (matches java.net.URI)
        assert_eq!(
            parse_url_component(url, "AUTHORITY", None)?,
            Some("user:pwd@ftp.example.com:21")
        );
        Ok(())
    }

    #[test]
    fn test_malformed_no_scheme() -> Result<()> {
        assert_eq!(parse_url_component("notaurl", "HOST", None)?, None);
        Ok(())
    }

    #[test]
    fn test_malformed_with_invalid_chars() {
        let result = parse_url_component("not a url at all", "HOST", None);
        assert!(result.is_err());
    }

    #[test]
    fn test_malformed_with_scheme_separator() {
        let result = parse_url_component("://missing-scheme", "HOST", None);
        assert!(result.is_err());
    }

    #[test]
    fn test_ipv6_host() -> Result<()> {
        assert_eq!(
            parse_url_component("http://[::1]:8080/path", "HOST", None)?,
            Some("[::1]")
        );
        Ok(())
    }

    #[test]
    fn test_null_handling_array() -> Result<()> {
        let urls = sa(&[Some("https://example.com/path?k=v"), None]);
        let parts = sa(&[Some("HOST"), Some("HOST")]);
        let out = dispatch_parse_url(&[urls, parts], |x| x)?;
        let out_sa = out.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(out_sa.value(0), "example.com");
        assert!(out_sa.is_null(1));
        Ok(())
    }

    #[test]
    fn test_three_arg_query_key() -> Result<()> {
        let urls = sa(&[
            Some("https://example.com/a?x=1&y=2"),
            Some("https://ex.com/?a=1"),
        ]);
        let parts = sa(&[Some("QUERY"), Some("QUERY")]);
        let keys = sa(&[Some("y"), Some("b")]);
        let out = dispatch_parse_url(&[urls, parts, keys], |x| x)?;
        let out_sa = out.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(out_sa.value(0), "2");
        assert!(out_sa.is_null(1));
        Ok(())
    }

    #[test]
    fn test_try_parse_url_tolerates_errors() -> Result<()> {
        fn handler(x: Result<Option<&str>>) -> Result<Option<&str>> {
            match x {
                Err(_) => Ok(None),
                ok => ok,
            }
        }
        let urls = sa(&[Some("://bad"), Some("http://ok.com/p")]);
        let parts = sa(&[Some("HOST"), Some("HOST")]);
        let out = dispatch_parse_url(&[urls, parts], handler)?;
        let out_sa = out.as_any().downcast_ref::<StringArray>().unwrap();
        assert!(out_sa.is_null(0));
        assert_eq!(out_sa.value(1), "ok.com");
        Ok(())
    }

    #[test]
    fn test_spaces_in_url() {
        let result = parse_url_component("http://ho st/path", "HOST", None);
        assert!(result.is_err());
    }

    #[test]
    fn test_double_slashes_in_path() -> Result<()> {
        assert_eq!(
            parse_url_component("http://example.com//double//slashes", "PATH", None)?,
            Some("//double//slashes")
        );
        Ok(())
    }

    #[test]
    fn test_empty_query() -> Result<()> {
        assert_eq!(
            parse_url_component("http://example.com/path?", "QUERY", None)?,
            Some("")
        );
        Ok(())
    }

    #[test]
    fn test_file_with_no_fragment() -> Result<()> {
        assert_eq!(
            parse_url_component("http://example.com#frag", "FILE", None)?,
            Some("")
        );
        Ok(())
    }

    #[test]
    fn test_duplicate_query_keys() -> Result<()> {
        assert_eq!(
            parse_url_component("http://example.com/path?a=1&a=2", "QUERY", Some("a"))?,
            Some("1")
        );
        Ok(())
    }

    #[test]
    fn test_query_value_contains_equals() -> Result<()> {
        assert_eq!(
            parse_url_component("http://host/p?a=b=c", "QUERY", Some("a"))?,
            Some("b=c")
        );
        assert_eq!(
            parse_url_component("http://host/p?tok=abc=def=&x=1", "QUERY", Some("tok"))?,
            Some("abc=def=")
        );
        Ok(())
    }

    #[test]
    fn test_three_arg_non_query_returns_null() -> Result<()> {
        assert_eq!(
            parse_url_component("http://host/path", "HOST", Some("key"))?,
            None
        );
        assert_eq!(
            parse_url_component("http://host/path", "PATH", Some("key"))?,
            None
        );
        Ok(())
    }

    #[test]
    fn test_host_empty_port() -> Result<()> {
        assert_eq!(
            parse_url_component("http://host:/path", "HOST", None)?,
            Some("host")
        );
        Ok(())
    }

    #[test]
    fn test_empty_authority() -> Result<()> {
        assert_eq!(
            parse_url_component("http:///path", "AUTHORITY", None)?,
            None
        );
        Ok(())
    }

    #[test]
    fn test_regex_metachar_in_query_key() -> Result<()> {
        // Spark treats key as regex: ".bc" matches "abc"
        assert_eq!(
            parse_url_component("http://h/p?abc=1", "QUERY", Some(".bc"))?,
            Some("1")
        );
        assert_eq!(
            parse_url_component("http://h/p?abc=1", "QUERY", Some("a.c"))?,
            Some("1")
        );
        // Literal key that doesn't match as regex
        assert_eq!(
            parse_url_component("http://h/p?abc=1", "QUERY", Some("x.c"))?,
            None
        );
        Ok(())
    }

    #[test]
    fn test_non_digit_port_returns_null_host() -> Result<()> {
        assert_eq!(parse_url_component("http://host:abc/", "HOST", None)?, None);
        // Other parts still work
        assert_eq!(
            parse_url_component("http://host:abc/", "PATH", None)?,
            Some("/")
        );
        assert_eq!(
            parse_url_component("http://host:abc/", "AUTHORITY", None)?,
            Some("host:abc")
        );
        Ok(())
    }

    #[test]
    fn test_unbalanced_ipv6_bracket() {
        let result = parse_url_component("http://[::1/path", "AUTHORITY", None);
        assert!(result.is_err());
        let result = parse_url_component("http://[::1/path", "PATH", None);
        assert!(result.is_err());
        let result = parse_url_component("http://[::1/path", "HOST", None);
        assert!(result.is_err());
    }

    #[test]
    fn test_invisible_chars() -> Result<()> {
        // DEL, NBSP, NEL and U+2028 are illegal for java.net.URI; other non-ASCII is allowed.
        for url in ["/p\u{7f}q", "/p\u{a0}q", "/p\u{85}q", "/p?a=\u{2028}"] {
            assert!(parse_url_component(url, "PATH", None).is_err(), "{url:?}");
        }
        assert_eq!(
            parse_url_component("/p\u{e9}q", "PATH", None)?,
            Some("/p\u{e9}q")
        );
        Ok(())
    }

    // The expected values in the next three tests are the output of java.net.URI on JDK 17.
    #[test]
    fn server_based_authority_matches_java_uri() -> Result<()> {
        for (authority, host, userinfo) in [
            ("a.b.", "a.b.", None),
            ("1a", "1a", None),
            ("123", "123", None),
            ("@h", "h", Some("")),
            ("u%41:p@h", "h", Some("u%41:p")),
            ("é@h", "h", Some("é")),
            ("h:2147483647", "h", None),
            ("h:000000000000080", "h", None),
            ("1.2.3.4:80", "1.2.3.4", None),
            ("001.2.3.0004", "001.2.3.0004", None),
            ("[1:2:3:4:5:6:7:8]:80", "[1:2:3:4:5:6:7:8]", None),
            ("u@[::1]:", "[::1]", Some("u")),
            ("[::ffff:1.2.3.4]", "[::ffff:1.2.3.4]", None),
            ("[1:2:3:4:5:6:1.2.3.4]", "[1:2:3:4:5:6:1.2.3.4]", None),
            ("[1::]", "[1::]", None),
            ("[::]", "[::]", None),
            ("[fe80::1%eth0]:80", "[fe80::1%eth0]", None),
            ("[fe80::1%25en_0.1]", "[fe80::1%25en_0.1]", None),
        ] {
            let url = format!("http://{authority}/p");
            for (part, expected) in [
                ("HOST", Some(host)),
                ("USERINFO", userinfo),
                ("AUTHORITY", Some(authority)),
                ("PATH", Some("/p")),
            ] {
                assert_eq!(
                    parse_url_component(&url, part, None)?,
                    expected,
                    "{part} of {url}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn registry_based_authority_has_no_host_or_userinfo() -> Result<()> {
        for authority in [
            "a_b.com",
            "u@v@h",
            "u@a_b.com:80",
            "-a.com",
            "a-.com",
            "a..b",
            ".a",
            "a.1",
            "a.1b",
            "é.com",
            "%41.com",
            "a~b",
            "a,b",
            "u@",
            "@",
            ":80",
            "u@:80",
            "h:80:90",
            "h:-1",
            "h:2147483648",
            "1.2.3",
            "1.2.3.4.5",
            "1.2.3.256",
            "1.2.3.4a",
        ] {
            let url = format!("http://{authority}/p?q=1#f");
            for (part, expected) in [
                ("HOST", None),
                ("USERINFO", None),
                ("AUTHORITY", Some(authority)),
                ("PROTOCOL", Some("http")),
                ("PATH", Some("/p")),
                ("QUERY", Some("q=1")),
                ("FILE", Some("/p?q=1")),
                ("REF", Some("f")),
            ] {
                assert_eq!(
                    parse_url_component(&url, part, None)?,
                    expected,
                    "{part} of {url}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn urls_java_uri_rejects_are_errors_for_every_part() {
        for url in [
            "http://[]/p",
            "http://[g]/p",
            "http://[1.2.3.4]/p",
            "http://[1:2:3]/p",
            "http://[12345::]/p",
            "http://[1:2:3:4:5:6:7::8]/p",
            "http://[1::2::3]/p",
            "http://[:::1]/p",
            "http://[::1.2.3]/p",
            "http://[::1]x/p",
            "http://[::1]:x/p",
            "http://[::1]:2147483648/p",
            "http://[::1]]/p",
            "http://a[::1]/p",
            "http://u@v@[::1]/p",
            "http://u[x]@h/p",
            "http://]/p",
            "http://[fe80::1%]/p",
            "http://[fe80::1%a-b]/p",
            "http://[fe80::1%é]/p",
            "http://[fe80::1%a%b]/p",
            "http://[%eth0]/p",
            "http://u%zz@[fe80::1%eth0]/p",
            "http://[fe80::1%eth0]/%zz",
            "http://[fe80::1%eth0]/?a=%zz",
            "http://h/[fe80::1%eth0]",
            "http://h?[fe80::1%eth0]",
            "http://h%eth0/p",
        ] {
            for part in [
                "HOST",
                "PATH",
                "QUERY",
                "REF",
                "PROTOCOL",
                "FILE",
                "AUTHORITY",
                "USERINFO",
            ] {
                assert!(
                    parse_url_component(url, part, None).is_err(),
                    "{part} of {url}"
                );
            }
        }
    }
}
