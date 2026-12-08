//! Money: `i64` centavos only (CONTRACTS §0.1). Never a float.

use serde::{Serialize, Serializer};
use serde_json::value::RawValue;

/// Largest input amount: 9 999 999 999.99.
pub const MAX_INPUT_CENTAVOS: i64 = 999_999_999_999;

/// Parses the *raw JSON literal* of an Importe: a JSON string or number whose text matches
/// `^(0|[1-9][0-9]{0,9})\.[0-9]{2}$`, in `1 ..= MAX_INPUT_CENTAVOS` centavos.
pub fn parse_importe(raw: &str) -> Option<i64> {
    let text = match raw.as_bytes() {
        [b'"', inner @ .., b'"'] => {
            // Escapes would allow two spellings of one value; forbid them.
            if inner.contains(&b'\\') || inner.contains(&b'"') {
                return None;
            }
            &raw[1..raw.len() - 1]
        }
        _ => raw,
    };
    let (int, frac) = text.split_once('.')?;
    let int_ok = int == "0"
        || (matches!(int.as_bytes().first(), Some(b'1'..=b'9'))
            && int.len() <= 10
            && int.bytes().all(|b| b.is_ascii_digit()));
    let frac_ok = frac.len() == 2 && frac.bytes().all(|b| b.is_ascii_digit());
    if !int_ok || !frac_ok {
        return None;
    }
    let c = int
        .parse::<i64>()
        .ok()?
        .checked_mul(100)?
        .checked_add(frac.parse::<i64>().ok()?)?;
    (1..=MAX_INPUT_CENTAVOS).contains(&c).then_some(c)
}

/// `-150.00`, `0.05`, `8000.00`. Safe for `i64::MIN`.
pub fn format_importe(c: i64) -> String {
    let sign = if c < 0 { "-" } else { "" };
    let abs = c.unsigned_abs();
    format!("{sign}{}.{:02}", abs / 100, abs % 100)
}

/// Serializes as a JSON number literal with exactly two decimals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Importe(pub i64);

impl Serialize for Importe {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        RawValue::from_string(format_importe(self.0))
            .map_err(serde::ser::Error::custom)?
            .serialize(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn accepts() {
        assert_eq!(parse_importe("12.20"), Some(1220));
        assert_eq!(parse_importe("\"12.20\""), Some(1220));
        assert_eq!(parse_importe("0.01"), Some(1));
        assert_eq!(parse_importe("9999999999.99"), Some(MAX_INPUT_CENTAVOS));
    }

    #[test]
    fn rejects_every_forbidden_literal() {
        for bad in [
            "12",
            "12.2",
            "12.200",
            "012.20",
            "+12.20",
            "-12.20",
            "0.00",
            "1e3",
            "1.2e1",
            "\"12,20\"",
            "\" 12.20\"",
            "NaN",
            "Infinity",
            "null",
            "true",
            "\"12.2\\u0030\"",
            "10000000000.00",
            "\"\"",
            "12.20 ",
            ".20",
            "12.",
            "\"12.20",
        ] {
            assert_eq!(parse_importe(bad), None, "{bad}");
        }
    }

    #[test]
    fn round_trip_fixed() {
        for x in [1, 99, 100, 1220, MAX_INPUT_CENTAVOS] {
            assert_eq!(parse_importe(&format_importe(x)), Some(x));
        }
        assert_eq!(format_importe(-15000), "-150.00");
        assert_eq!(format_importe(5), "0.05");
        assert_eq!(format_importe(i64::MIN), "-92233720368547758.08");
        assert_eq!(serde_json::to_string(&Importe(800000)).unwrap(), "8000.00");
    }

    proptest! {
        #[test]
        fn round_trip(x in 1..=MAX_INPUT_CENTAVOS) {
            prop_assert_eq!(parse_importe(&format_importe(x)), Some(x));
        }
    }
}
