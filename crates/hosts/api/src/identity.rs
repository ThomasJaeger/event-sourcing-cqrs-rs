//! Who sent a gated request: the identity the Web host forwards, signed with a secret the two
//! hosts share (the C# reference's ADR 0028). The signature is checked over the header's exact
//! text before that text is read, and an identity that does not verify, or verifies and does not
//! read, is refused. The roles the header names are read only to refuse a header C# refuses: a
//! request runs under the roles the current-roles read model holds for its actor.

use std::fmt;

use access::Role;
use axum::http::HeaderMap;
use base64::Engine as _;
use base64::alphabet;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use uuid::Uuid;

use crate::config::ConfigError;

/// The header that names the actor and the roles the Web host signed in: `{actor:N};{role},{role}`.
pub(crate) const IDENTITY_HEADER: &str = "x-forwarded-identity";

/// The base64url HMAC-SHA256 of the identity header's exact text under the shared secret.
pub(crate) const SIGNATURE_HEADER: &str = "x-forwarded-identity-signature";

/// The shortest secret C# accepts, counted as .NET counts a string's length: in UTF-16 code units.
const MINIMUM_SECRET_LENGTH: usize = 32;

/// Base64url as .NET's `Base64Url` reads it: the URL-safe alphabet alone, padding optional and
/// canonical when present, and the spare bits of the last character zero. Whitespace is taken out
/// before this reads the text.
const SIGNATURE_TEXT: GeneralPurpose = GeneralPurpose::new(
    &alphabet::URL_SAFE,
    GeneralPurposeConfig::new()
        .with_decode_padding_mode(DecodePaddingMode::Indifferent)
        .with_decode_allow_trailing_bits(false),
);

/// The key both hosts compute the signature with: the shared secret's UTF-8 bytes.
#[derive(Clone)]
pub struct SigningKey {
    mac: Hmac<Sha256>,
}

impl SigningKey {
    /// The key for a secret, refused as C# refuses it: blank, or shorter than 32 characters.
    pub fn from_secret(secret: Option<&str>) -> Result<Self, ConfigError> {
        let secret = match secret {
            Some(secret) if !secret.chars().all(char::is_whitespace) => secret,
            _ => return Err(ConfigError::SecretNotSet),
        };
        if secret.encode_utf16().count() < MINIMUM_SECRET_LENGTH {
            return Err(ConfigError::SecretTooShort);
        }
        let mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes())
            .map_err(|_| ConfigError::SigningKeyRefused)?;
        Ok(Self { mac })
    }

    /// True when `signature` is the base64url HMAC-SHA256 of `value` under this key, compared in
    /// constant time.
    pub(crate) fn signed(&self, value: &str, signature: &str) -> bool {
        let Some(presented) = signature_bytes(signature) else {
            return false;
        };
        let mut mac = self.mac.clone();
        mac.update(value.as_bytes());
        mac.verify_slice(&presented).is_ok()
    }

    /// The signature the Web host sends for `value`. Tests sign with it; the host never signs.
    pub fn sign(&self, value: &str) -> String {
        let mut mac = self.mac.clone();
        mac.update(value.as_bytes());
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
    }
}

/// Never the key: a configuration gets logged.
impl fmt::Debug for SigningKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SigningKey(..)")
    }
}

/// .NET's base64 readers skip spaces, tabs and line breaks wherever they fall; nothing else.
fn signature_bytes(signature: &str) -> Option<Vec<u8>> {
    if signature.is_empty() {
        return None;
    }
    let compact: String = signature
        .chars()
        .filter(|c| !matches!(c, ' ' | '\t' | '\r' | '\n'))
        .collect();
    SIGNATURE_TEXT.decode(compact).ok()
}

/// Why a gated request names no actor.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Unidentified {
    /// No identity, no signature, a signature that does not verify, or an identity that does not
    /// read: C#'s 401.
    Unauthenticated,
    /// A header this host reads is not UTF-8, which Kestrel answers 400 before any code sees it.
    NotUtf8,
}

/// The actor a request's signed identity names.
pub(crate) fn actor_of(key: &SigningKey, headers: &HeaderMap) -> Result<Uuid, Unidentified> {
    let identity = header_text(headers, IDENTITY_HEADER)?.ok_or(Unidentified::Unauthenticated)?;
    let signature = header_text(headers, SIGNATURE_HEADER)?.ok_or(Unidentified::Unauthenticated)?;
    if !key.signed(&identity, &signature) {
        return Err(Unidentified::Unauthenticated);
    }
    actor_named(&identity).ok_or(Unidentified::Unauthenticated)
}

/// A header's text as ASP.NET Core reads it: every line of it, joined with commas. `None` when the
/// request does not carry the header.
pub(crate) fn header_text(headers: &HeaderMap, name: &str) -> Result<Option<String>, Unidentified> {
    let mut lines = headers.get_all(name).iter().peekable();
    if lines.peek().is_none() {
        return Ok(None);
    }
    lines
        .map(|line| std::str::from_utf8(line.as_bytes()))
        .collect::<Result<Vec<_>, _>>()
        .map(|lines| Some(lines.join(",")))
        .map_err(|_| Unidentified::NotUtf8)
}

/// The actor of an identity in C#'s form, `{actor:N};{role},{role}`: 32 hex digits that are not
/// all zero, then roles that each name a role. `None` for anything C# does not read.
pub(crate) fn actor_named(identity: &str) -> Option<Uuid> {
    if identity.chars().all(char::is_whitespace) {
        return None;
    }
    let (actor, roles) = identity.split_once(';').unwrap_or((identity, ""));
    let actor = actor.trim();
    if actor.len() != 32 || !actor.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let actor = Uuid::try_parse(actor)
        .ok()
        .filter(|actor| !actor.is_nil())?;
    roles
        .split(',')
        .map(str::trim)
        .filter(|token| !token.is_empty())
        .try_for_each(|token| role_named(token).map(drop))?;
    Some(actor)
}

/// The role a token names as .NET's `Enum.TryParse` reads it, and only if the role exists: its
/// exact name, or a number, signed or not, that is a role's.
fn role_named(token: &str) -> Option<Role> {
    match token.as_bytes().first() {
        Some(b'0'..=b'9' | b'+' | b'-') => role_numbered(token),
        _ => Role::from_name(token),
    }
}

/// A role's number in .NET's invariant integer form: an optional sign and ASCII digits, inside an
/// `int`. A number that is out of range is no role, and neither is a negative one.
fn role_numbered(token: &str) -> Option<Role> {
    let (negative, digits) = match token.as_bytes().first() {
        Some(b'-') => (true, &token[1..]),
        Some(b'+') => (false, &token[1..]),
        _ => (false, token),
    };
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let magnitude = digits.bytes().try_fold(0_i64, |total, digit| {
        total
            .checked_mul(10)?
            .checked_add(i64::from(digit - b'0'))
            .filter(|total| *total <= 1_i64 << 31)
    })?;
    let number = i32::try_from(if negative { -magnitude } else { magnitude }).ok()?;
    u64::try_from(number).ok().and_then(Role::from_number)
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
mod tests {
    use axum::http::HeaderValue;

    use super::*;

    const SECRET: &str = "api-exchange-spec-forwarded-identity-secret";
    const ADMIN: &str = "0a9f7c2e4d6b4c1a9f3e2b8d5e7a1c40;Admin";
    // C# signed ADMIN under SECRET; specs/api/exchanges.json carries the same signature.
    const ADMIN_SIGNATURE: &str = "tV_d_PUEG_mF0n3R5Jw3mCR-MRfbeyCsAnbvFeCHCkY";

    fn key() -> SigningKey {
        SigningKey::from_secret(Some(SECRET)).unwrap()
    }

    #[test]
    fn the_signature_is_the_one_csharp_computes() {
        assert_eq!(key().sign(ADMIN), ADMIN_SIGNATURE);
        assert!(key().signed(ADMIN, ADMIN_SIGNATURE));
    }

    #[test]
    fn a_signature_reads_with_padding_and_whitespace_and_nothing_else() {
        let accepted = [
            format!("{ADMIN_SIGNATURE}="),
            format!(
                " {}\t{}\r\n{} ",
                &ADMIN_SIGNATURE[..5],
                &ADMIN_SIGNATURE[5..20],
                &ADMIN_SIGNATURE[20..]
            ),
        ];
        for signature in &accepted {
            assert!(key().signed(ADMIN, signature), "refused '{signature}'");
        }
        let refused = [
            String::new(),
            "   ".to_owned(),
            format!("{ADMIN_SIGNATURE}=="),
            format!("{ADMIN_SIGNATURE}%3D"),
            format!("{}={}", &ADMIN_SIGNATURE[..20], &ADMIN_SIGNATURE[20..]),
            // The spare bits of the last character set.
            format!("{}Z", &ADMIN_SIGNATURE[..42]),
            ADMIN_SIGNATURE.replace('_', "/").replace('-', "+"),
            format!("{ADMIN_SIGNATURE}\u{a0}"),
        ];
        for signature in &refused {
            assert!(!key().signed(ADMIN, signature), "accepted '{signature}'");
        }
        assert!(!key().signed(&format!("{ADMIN},Support"), ADMIN_SIGNATURE));
    }

    #[test]
    fn a_secret_is_refused_as_csharp_refuses_it() {
        for blank in [None, Some(""), Some(" \t\u{3000}")] {
            assert!(matches!(
                SigningKey::from_secret(blank),
                Err(ConfigError::SecretNotSet)
            ));
        }
        let short = "x".repeat(31);
        assert!(matches!(
            SigningKey::from_secret(Some(&short)),
            Err(ConfigError::SecretTooShort)
        ));
        // Thirty-two UTF-16 code units, though more bytes.
        let wide = "é".repeat(32);
        assert!(SigningKey::from_secret(Some(&wide)).is_ok());
        // Sixteen characters outside the BMP are thirty-two code units, as .NET counts them.
        let astral = "😀".repeat(16);
        assert!(SigningKey::from_secret(Some(&astral)).is_ok());
        assert!(format!("{:?}", key()).contains(".."));
        assert!(!format!("{:?}", key()).contains(SECRET));
    }

    #[test]
    fn an_identity_reads_in_each_form_csharp_reads() {
        let actor = Uuid::parse_str("0a9f7c2e-4d6b-4c1a-9f3e-2b8d5e7a1c40").unwrap();
        for identity in [
            ADMIN,
            "0A9F7C2E4D6B4C1A9F3E2B8D5E7A1C40;Admin",
            "0a9f7c2e4d6b4c1a9f3e2b8d5e7a1c40",
            "0a9f7c2e4d6b4c1a9f3e2b8d5e7a1c40;",
            " 0a9f7c2e4d6b4c1a9f3e2b8d5e7a1c40 ; Admin ,, Support ,",
            "0a9f7c2e4d6b4c1a9f3e2b8d5e7a1c40;2,+1,03,-0,0000000000000000000003",
            "0a9f7c2e4d6b4c1a9f3e2b8d5e7a1c40;Customer,System",
        ] {
            assert_eq!(actor_named(identity), Some(actor), "{identity}");
        }
    }

    #[test]
    fn an_identity_csharp_does_not_read_names_no_actor() {
        for identity in [
            "",
            "  ",
            "not-a-guid;Admin",
            "00000000000000000000000000000000;Admin",
            "0a9f7c2e-4d6b-4c1a-9f3e-2b8d5e7a1c40;Admin",
            "{0a9f7c2e4d6b4c1a9f3e2b8d5e7a1c40};Admin",
            "0a9f7c2e4d6b4c1a9f3e2b8d5e7a1c4;Admin",
            "0a9f7c2e4d6b4c1a9f3e2b8d5e7a1c40;NotARole",
            "0a9f7c2e4d6b4c1a9f3e2b8d5e7a1c40;admin",
            "0a9f7c2e4d6b4c1a9f3e2b8d5e7a1c40;7",
            "0a9f7c2e4d6b4c1a9f3e2b8d5e7a1c40;-1",
            "0a9f7c2e4d6b4c1a9f3e2b8d5e7a1c40;+",
            "0a9f7c2e4d6b4c1a9f3e2b8d5e7a1c40;1a",
            "0a9f7c2e4d6b4c1a9f3e2b8d5e7a1c40;2147483648",
            "0a9f7c2e4d6b4c1a9f3e2b8d5e7a1c40;0x1",
            "0a9f7c2e4d6b4c1a9f3e2b8d5e7a1c40;Admin;Support",
            "0a9f7c2e4d6b4c1a9f3e2b8d5e7a1c40;\u{663}",
        ] {
            assert_eq!(actor_named(identity), None, "{identity}");
        }
    }

    #[test]
    fn a_header_sent_twice_reads_as_its_lines_joined_with_a_comma() {
        let mut headers = HeaderMap::new();
        headers.append(
            IDENTITY_HEADER,
            HeaderValue::from_static("0a9f7c2e4d6b4c1a9f3e2b8d5e7a1c40;Admin"),
        );
        headers.append(IDENTITY_HEADER, HeaderValue::from_static("Support"));
        assert_eq!(
            header_text(&headers, IDENTITY_HEADER),
            Ok(Some(
                "0a9f7c2e4d6b4c1a9f3e2b8d5e7a1c40;Admin,Support".to_owned()
            ))
        );
        assert_eq!(header_text(&headers, SIGNATURE_HEADER), Ok(None));
        headers.append(SIGNATURE_HEADER, HeaderValue::from_bytes(b"\xff").unwrap());
        assert_eq!(
            header_text(&headers, SIGNATURE_HEADER),
            Err(Unidentified::NotUtf8)
        );
    }

    #[test]
    fn a_request_names_its_actor_only_with_a_verified_identity() {
        let actor = Uuid::parse_str("0a9f7c2e-4d6b-4c1a-9f3e-2b8d5e7a1c40").unwrap();
        let headers = |identity: Option<&str>, signature: Option<&str>| {
            let mut headers = HeaderMap::new();
            if let Some(identity) = identity {
                headers.insert(IDENTITY_HEADER, HeaderValue::from_str(identity).unwrap());
            }
            if let Some(signature) = signature {
                headers.insert(SIGNATURE_HEADER, HeaderValue::from_str(signature).unwrap());
            }
            headers
        };
        let signed_but_unreadable = "0a9f7c2e4d6b4c1a9f3e2b8d5e7a1c40;admin";
        assert_eq!(
            actor_of(&key(), &headers(Some(ADMIN), Some(ADMIN_SIGNATURE))),
            Ok(actor)
        );
        for (identity, signature) in [
            (None, None),
            (None, Some(ADMIN_SIGNATURE)),
            (Some(ADMIN), None),
            (Some(ADMIN), Some("AAAA")),
            (
                Some(signed_but_unreadable),
                Some(key().sign(signed_but_unreadable).as_str()),
            ),
        ] {
            assert_eq!(
                actor_of(&key(), &headers(identity, signature)),
                Err(Unidentified::Unauthenticated),
                "{identity:?} {signature:?}"
            );
        }
    }
}
