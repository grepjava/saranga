//! Certificate subject names as Java prints them:
//! `X500Principal.getName()` (RFC 2253: `CN=client,OU=test,O=acme`), which
//! the certificate login modules match users against, and
//! `X509Certificate.getSubjectDN().getName()` (`CN=client, OU=test,
//! O=acme`), which Artemis puts in messages.
//!
//! Both list the relative names last first. RFC 2253 knows a short list of
//! keywords and writes other attributes as `OID=#hex-of-DER`; the older form
//! knows more keywords (`EMAILADDRESS`, `SERIALNUMBER`, ...).

use x509_parser::prelude::{FromDer, X509Certificate};
use x509_parser::x509::{AttributeTypeAndValue, X509Name};

/// Keywords both forms use.
const RFC2253_KEYWORDS: &[(&str, &str)] = &[
    ("2.5.4.3", "CN"),
    ("2.5.4.6", "C"),
    ("2.5.4.7", "L"),
    ("2.5.4.8", "ST"),
    ("2.5.4.10", "O"),
    ("2.5.4.11", "OU"),
    ("2.5.4.9", "STREET"),
    ("0.9.2342.19200300.100.1.25", "DC"),
    ("0.9.2342.19200300.100.1.1", "UID"),
];

/// Further keywords of `X500Name.toString`.
const LEGACY_KEYWORDS: &[(&str, &str)] = &[
    ("2.5.4.12", "T"),
    ("2.5.4.4", "SURNAME"),
    ("2.5.4.42", "GIVENNAME"),
    ("2.5.4.43", "INITIALS"),
    ("2.5.4.44", "GENERATION"),
    ("2.5.4.46", "DNQ"),
    ("2.5.4.5", "SERIALNUMBER"),
    ("1.2.840.113549.1.9.1", "EMAILADDRESS"),
    ("1.3.6.1.4.1.42.2.11.2.1", "IP"),
];

/// The subject of a DER certificate: (RFC 2253, legacy) forms.
pub fn subject_names(der: &[u8]) -> Option<(String, String)> {
    let (_, cert) = X509Certificate::from_der(der).ok()?;
    let subject = cert.subject();
    Some((rfc2253(subject), legacy(subject)))
}

/// The URIs among a DER certificate's subject alternative names.
pub fn san_uris(der: &[u8]) -> Vec<String> {
    use x509_parser::extensions::GeneralName;
    let Ok((_, cert)) = X509Certificate::from_der(der) else {
        return Vec::new();
    };
    let Ok(Some(san)) = cert.subject_alternative_name() else {
        return Vec::new();
    };
    san.value
        .general_names
        .iter()
        .filter_map(|n| match n {
            GeneralName::URI(u) => Some((*u).to_owned()),
            _ => None,
        })
        .collect()
}

fn keyword(oid: &str, table: &[&[(&str, &'static str)]]) -> Option<&'static str> {
    table
        .iter()
        .flat_map(|t| t.iter())
        .find(|(o, _)| *o == oid)
        .map(|(_, k)| *k)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// The DER encoding of an attribute value (tag, length, contents).
fn value_der(ava: &AttributeTypeAndValue<'_>) -> Vec<u8> {
    let any = ava.attr_value();
    // Universal, primitive string types: the tag number is the tag byte.
    let mut out = vec![any.tag().0 as u8];
    let len = any.data.len();
    if len < 0x80 {
        out.push(len as u8);
    } else {
        let bytes: Vec<u8> = len
            .to_be_bytes()
            .into_iter()
            .skip_while(|&b| b == 0)
            .collect();
        out.push(0x80 | bytes.len() as u8);
        out.extend(bytes);
    }
    out.extend_from_slice(any.data);
    out
}

/// `X500Principal.getName()`: `AVA.toRFC2253String`.
pub fn rfc2253(name: &X509Name<'_>) -> String {
    let rdns: Vec<String> = name
        .iter()
        .map(|rdn| {
            rdn.iter()
                .map(|ava| {
                    let oid = ava.attr_type().to_id_string();
                    match (keyword(&oid, &[RFC2253_KEYWORDS]), ava.as_str()) {
                        (Some(k), Ok(v)) => format!("{k}={}", escape_rfc2253(v)),
                        (Some(k), Err(_)) => format!("{k}=#{}", hex(&value_der(ava))),
                        (None, _) => format!("{oid}=#{}", hex(&value_der(ava))),
                    }
                })
                .collect::<Vec<_>>()
                .join("+")
        })
        .collect();
    rdns.into_iter().rev().collect::<Vec<_>>().join(",")
}

/// `AVA.toRFC2253String`: the special characters escaped wherever they
/// are and a NUL written `\00`, then every leading and trailing space (or
/// carriage return) escaped.
fn escape_rfc2253(v: &str) -> String {
    let mut body = String::with_capacity(v.len());
    for c in v.chars() {
        if c == '\0' {
            body.push_str("\\00");
            continue;
        }
        if ",=+<>#;\"\\".contains(c) {
            body.push('\\');
        }
        body.push(c);
    }
    let chars: Vec<char> = body.chars().collect();
    let blank = |c: &&char| **c == ' ' || **c == '\r';
    let lead = chars.iter().take_while(blank).count();
    let trail = chars.len() - chars.iter().rev().take_while(blank).count();
    let mut out = String::with_capacity(chars.len() + 4);
    for (i, c) in chars.into_iter().enumerate() {
        if i < lead || i >= trail {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// `X500Name.toString()`.
pub fn legacy(name: &X509Name<'_>) -> String {
    let rdns: Vec<String> = name
        .iter()
        .map(|rdn| {
            rdn.iter()
                .map(|ava| {
                    let oid = ava.attr_type().to_id_string();
                    let key = keyword(&oid, &[RFC2253_KEYWORDS, LEGACY_KEYWORDS])
                        .map(str::to_owned)
                        .unwrap_or_else(|| format!("OID.{oid}"));
                    match ava.as_str() {
                        Ok(v) => format!("{key}={}", quote_legacy(v)),
                        Err(_) => format!("{key}=#{}", hex(&value_der(ava))),
                    }
                })
                .collect::<Vec<_>>()
                .join(" + ")
        })
        .collect();
    rdns.into_iter().rev().collect::<Vec<_>>().join(", ")
}

/// RFC 1779 quoting: a value with special characters is quoted.
fn quote_legacy(v: &str) -> String {
    let special = v.chars().any(|c| ",+=\n<>#;\\\"".contains(c))
        || v.starts_with(' ')
        || v.ends_with(' ')
        // `AVA.toKeywordValueString`: "multiple internal whitespace".
        || v.contains("  ")
        || v.is_empty();
    if special && !v.is_empty() {
        format!("\"{}\"", v.replace('\\', "\\\\").replace('"', "\\\""))
    } else {
        v.to_owned()
    }
}

/// Normalises a Distinguished Name string to RFC 2253 form, matching
/// `new X500Principal(dn).getName()`.
pub fn normalise_rfc2253(dn: &str) -> Result<String, String> {
    let trimmed = dn.trim();
    if trimmed.is_empty() {
        return Ok(String::new());
    }
    let rdns = split_unquoted(trimmed, |c| c == ',' || c == ';')?;
    let mut out_rdns = Vec::with_capacity(rdns.len());
    for rdn in rdns {
        let rdn = rdn.trim();
        if rdn.is_empty() {
            return Err(format!("empty RDN in DN: {dn:?}"));
        }
        let avas = split_unquoted(rdn, |c| c == '+')?;
        let mut out_avas = Vec::with_capacity(avas.len());
        for ava in avas {
            out_avas.push(normalise_ava(ava)?);
        }
        out_rdns.push(out_avas.join("+"));
    }
    Ok(out_rdns.join(","))
}

fn split_unquoted(input: &str, is_sep: impl Fn(char) -> bool) -> Result<Vec<&str>, String> {
    let mut parts = Vec::new();
    let mut start = 0;
    let mut in_quotes = false;
    let mut escaped = false;
    for (i, c) in input.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if c == '\\' {
            escaped = true;
            continue;
        }
        if c == '"' {
            in_quotes = !in_quotes;
            continue;
        }
        if !in_quotes && is_sep(c) {
            parts.push(&input[start..i]);
            start = i + c.len_utf8();
        }
    }
    if escaped {
        return Err(format!("trailing escape in DN: {input:?}"));
    }
    if in_quotes {
        return Err(format!("unterminated quote in DN: {input:?}"));
    }
    parts.push(&input[start..]);
    Ok(parts)
}

enum AttrType {
    /// Standard RFC 2253 keyword (e.g. `CN`, `OU`, `O`).
    Rfc2253(&'static str),
    /// Non-RFC 2253 attribute represented by its dotted OID (e.g. `1.2.840.113549.1.9.1`).
    Oid(String),
}

fn resolve_attr_type(raw: &str) -> Result<AttrType, String> {
    let key = raw.trim();
    if key.is_empty() {
        return Err("empty attribute type in DN".to_owned());
    }
    let upper = key.to_ascii_uppercase();
    // Standard RFC 2253 keywords and common RFC 1779 aliases.
    let canonical_keyword = match upper.as_str() {
        "CN" => Some("CN"),
        "C" => Some("C"),
        "L" => Some("L"),
        "ST" | "S" => Some("ST"),
        "O" => Some("O"),
        "OU" => Some("OU"),
        "STREET" => Some("STREET"),
        "DC" => Some("DC"),
        "UID" | "USERID" => Some("UID"),
        _ => None,
    };
    if let Some(kw) = canonical_keyword {
        return Ok(AttrType::Rfc2253(kw));
    }
    // Legacy keywords known to Java's X500Name / AVAKeyword.
    let legacy_oid = match upper.as_str() {
        "T" | "TITLE" => Some("2.5.4.12"),
        "SURNAME" | "SN" => Some("2.5.4.4"),
        "GIVENNAME" => Some("2.5.4.42"),
        "INITIALS" => Some("2.5.4.43"),
        "GENERATION" | "GENERATIONQUALIFIER" => Some("2.5.4.44"),
        "DNQ" | "DNQUALIFIER" => Some("2.5.4.46"),
        "SERIALNUMBER" => Some("2.5.4.5"),
        "EMAILADDRESS" | "E" | "EMAIL" => Some("1.2.840.113549.1.9.1"),
        "IP" => Some("1.3.6.1.4.1.42.2.11.2.1"),
        _ => None,
    };
    if let Some(oid) = legacy_oid {
        return Ok(AttrType::Oid(oid.to_owned()));
    }
    // Dotted numeric OID, optionally prefixed with `OID.` (case-insensitive).
    let oid = if upper.starts_with("OID.") {
        &key[4..]
    } else {
        key
    };
    if is_valid_oid(oid) {
        if let Some(kw) = keyword(oid, &[RFC2253_KEYWORDS]) {
            return Ok(AttrType::Rfc2253(kw));
        }
        return Ok(AttrType::Oid(oid.to_owned()));
    }
    Err(format!("invalid attribute type in DN: {key:?}"))
}

fn is_valid_oid(oid: &str) -> bool {
    let mut parts = oid.split('.');
    let Some(first) = parts.next().and_then(|s| s.parse::<u32>().ok()) else {
        return false;
    };
    let Some(second) = parts.next().and_then(|s| s.parse::<u32>().ok()) else {
        return false;
    };
    if first > 2 || (first < 2 && second >= 40) {
        return false;
    }
    parts.all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
}

fn normalise_ava(ava: &str) -> Result<String, String> {
    let Some(eq) = ava.find('=') else {
        return Err(format!("missing '=' in AVA: {ava:?}"));
    };
    let attr_type = resolve_attr_type(&ava[..eq])?;
    let raw_val = ava[eq + 1..].trim_start();

    if let Some(hex_part) = raw_val.strip_prefix('#') {
        let hex_trimmed = hex_part.trim_end();
        if hex_trimmed.is_empty()
            || !hex_trimmed.len().is_multiple_of(2)
            || !hex_trimmed.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(format!("invalid hex DER value in DN: {raw_val:?}"));
        }
        let lower = hex_trimmed.to_ascii_lowercase();
        let name = match attr_type {
            AttrType::Rfc2253(kw) => kw.to_owned(),
            AttrType::Oid(oid) => oid,
        };
        return Ok(format!("{name}=#{lower}"));
    }

    let decoded = if let Some(rest) = raw_val.strip_prefix('"') {
        decode_quoted_value(rest)?
    } else {
        decode_unquoted_value(raw_val)?
    };

    match attr_type {
        AttrType::Rfc2253(kw) => Ok(format!("{kw}={}", escape_rfc2253(&decoded))),
        AttrType::Oid(oid) => {
            let der = encode_der_string(&oid, &decoded);
            Ok(format!("{oid}=#{}", hex(&der)))
        }
    }
}

fn flush_hex_bytes(hex_buf: &mut Vec<u8>, out: &mut String) -> Result<(), String> {
    if !hex_buf.is_empty() {
        let s = std::str::from_utf8(hex_buf)
            .map_err(|e| format!("invalid UTF-8 hex escape in DN: {e}"))?;
        out.push_str(s);
        hex_buf.clear();
    }
    Ok(())
}

fn parse_hex_byte(a: char, b: char) -> Option<u8> {
    let hi = a.to_digit(16)?;
    let lo = b.to_digit(16)?;
    Some(((hi << 4) | lo) as u8)
}

fn decode_quoted_value(rest: &str) -> Result<String, String> {
    let mut chars = rest.chars().peekable();
    let mut out = String::new();
    let mut hex_buf = Vec::new();
    let mut closed = false;
    while let Some(c) = chars.next() {
        if c == '"' {
            flush_hex_bytes(&mut hex_buf, &mut out)?;
            closed = true;
            break;
        }
        if c == '\\' {
            let Some(next) = chars.next() else {
                return Err("trailing backslash in quoted DN value".to_owned());
            };
            if let Some(&second) = chars.peek()
                && let Some(byte) = parse_hex_byte(next, second)
            {
                chars.next();
                hex_buf.push(byte);
                continue;
            }
            flush_hex_bytes(&mut hex_buf, &mut out)?;
            out.push(next);
        } else {
            flush_hex_bytes(&mut hex_buf, &mut out)?;
            out.push(c);
        }
    }
    if !closed {
        return Err("unterminated quote in DN value".to_owned());
    }
    if chars.any(|c| !c.is_whitespace()) {
        return Err("unexpected characters after closing quote in DN value".to_owned());
    }
    Ok(out)
}

fn decode_unquoted_value(raw: &str) -> Result<String, String> {
    let mut chars = raw.chars().peekable();
    let mut out = String::new();
    let mut hex_buf = Vec::new();
    let mut trailing_ws = String::new();
    while let Some(c) = chars.next() {
        if c == '"' {
            return Err("unescaped quote in DN value".to_owned());
        }
        if c == '\\' {
            if !trailing_ws.is_empty() {
                flush_hex_bytes(&mut hex_buf, &mut out)?;
                out.push_str(&trailing_ws);
                trailing_ws.clear();
            }
            let Some(next) = chars.next() else {
                return Err("trailing backslash in DN value".to_owned());
            };
            if let Some(&second) = chars.peek()
                && let Some(byte) = parse_hex_byte(next, second)
            {
                chars.next();
                hex_buf.push(byte);
                continue;
            }
            flush_hex_bytes(&mut hex_buf, &mut out)?;
            out.push(next);
        } else if c.is_whitespace() {
            flush_hex_bytes(&mut hex_buf, &mut out)?;
            trailing_ws.push(c);
        } else {
            if !trailing_ws.is_empty() {
                out.push_str(&trailing_ws);
                trailing_ws.clear();
            }
            flush_hex_bytes(&mut hex_buf, &mut out)?;
            out.push(c);
        }
    }
    flush_hex_bytes(&mut hex_buf, &mut out)?;
    Ok(out)
}

fn is_printable_string(s: &str) -> bool {
    s.bytes().all(|b| {
        b.is_ascii_alphanumeric()
            || matches!(
                b,
                b' ' | b'\'' | b'(' | b')' | b'+' | b',' | b'-' | b'.' | b'/' | b':' | b'=' | b'?'
            )
    })
}

fn encode_der_string(oid: &str, value: &str) -> Vec<u8> {
    let tag: u8 = if oid == "1.2.840.113549.1.9.1" && value.is_ascii() {
        0x16 // IA5String
    } else if is_printable_string(value) {
        0x13 // PrintableString
    } else {
        0x0c // UTF8String
    };
    let data = value.as_bytes();
    let mut out = Vec::with_capacity(2 + data.len());
    out.push(tag);
    let len = data.len();
    if len < 0x80 {
        out.push(len as u8);
    } else {
        let bytes: Vec<u8> = len
            .to_be_bytes()
            .into_iter()
            .skip_while(|&b| b == 0)
            .collect();
        out.push(0x80 | bytes.len() as u8);
        out.extend(bytes);
    }
    out.extend_from_slice(data);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escapes() {
        assert_eq!(escape_rfc2253("a,b"), "a\\,b");
        assert_eq!(escape_rfc2253(" x "), "\\ x\\ ");
        assert_eq!(escape_rfc2253("#1"), "\\#1");
        assert_eq!(quote_legacy("a,b"), "\"a,b\"");
        assert_eq!(quote_legacy("plain"), "plain");
    }

    #[test]
    fn normalises_rfc2253_dns() {
        assert_eq!(
            normalise_rfc2253("CN=alice, OU=eng, O=acme").unwrap(),
            "CN=alice,OU=eng,O=acme"
        );
        assert_eq!(
            normalise_rfc2253("cn = alice , ou = eng ; o = acme").unwrap(),
            "CN=alice,OU=eng,O=acme"
        );
        assert_eq!(
            normalise_rfc2253(r#"CN="Alice, Jr.", O=acme"#).unwrap(),
            r"CN=Alice\, Jr.,O=acme"
        );
        assert_eq!(
            normalise_rfc2253(r"CN=\20alice\20, O=acme").unwrap(),
            r"CN=\ alice\ ,O=acme"
        );
        assert_eq!(
            normalise_rfc2253("CN=a + OU=b, O=c").unwrap(),
            "CN=a+OU=b,O=c"
        );
        assert_eq!(
            normalise_rfc2253("2.5.4.3=alice, OID.2.5.4.10=acme").unwrap(),
            "CN=alice,O=acme"
        );
        assert_eq!(
            normalise_rfc2253("EMAILADDRESS=a@b.com, CN=alice").unwrap(),
            "1.2.840.113549.1.9.1=#16076140622e636f6d,CN=alice"
        );
        assert_eq!(normalise_rfc2253("").unwrap(), "");
        assert!(normalise_rfc2253("not a dn").is_err());
        assert!(normalise_rfc2253("UNKNOWN=foo").is_err());
        assert!(normalise_rfc2253("CN=\"unterminated").is_err());
    }

    /// The values as Java 25's `X500Principal` writes them,
    /// `getName(RFC2253)` and `toString()` (`X500Name.toString`).
    #[test]
    fn as_java_writes_them() {
        for (value, rfc2253, legacy) in [
            ("a=b", "a\\=b", "\"a=b\""),
            ("a#b", "a\\#b", "\"a#b\""),
            ("#a", "\\#a", "\"#a\""),
            ("  a  ", "\\ \\ a\\ \\ ", "\"  a  \""),
            ("a  b", "a  b", "\"a  b\""),
            ("a   b  c", "a   b  c", "\"a   b  c\""),
            ("a,b", "a\\,b", "\"a,b\""),
            ("x+y", "x\\+y", "\"x+y\""),
            ("a<b>c;d", "a\\<b\\>c\\;d", "\"a<b>c;d\""),
            ("q\"q", "q\\\"q", "\"q\\\"q\""),
            ("back\\slash", "back\\\\slash", "\"back\\\\slash\""),
            ("a\tb", "a\tb", "a\tb"),
            (" a", "\\ a", "\" a\""),
        ] {
            assert_eq!(escape_rfc2253(value), rfc2253, "RFC 2253 of {value:?}");
            assert_eq!(quote_legacy(value), legacy, "legacy of {value:?}");
        }
    }
}
