//! RFC 8785 (JCS) canonical JSON for cross-repository digests (contract `mdn-jcs-v1`).
//!
//! Use [`jcs_string`] for every digest another repository recomputes, such as the AI FDE
//! proposal `artifact_digest` that MDN-Foundry verifies. The conformance vectors in
//! `contracts/canonical-json/mdn-jcs-v1.json` are byte-identical in MDN-Agents, MDN-Foundry
//! and MDN-Apollo; the number formatting mirrors MDN-Apollo `spoke-rs` (`canonical_json`).
//!
//! Internal identities that are recomputed against persisted values, such as
//! `compute_agent_version_digest`, keep their own versioned serialization.

use serde_json::{Number, Value};

/// Largest integer that an IEEE-754 double represents exactly (`Number.MAX_SAFE_INTEGER`).
const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

/// Serializes `value` as RFC 8785 canonical JSON: object keys sorted by UTF-16 code units,
/// numbers formatted like ECMAScript `Number::toString`, strings escaped like `JSON.stringify`.
pub(crate) fn jcs_string(value: &Value) -> String {
    let mut out = String::new();
    write_jcs(value, &mut out);
    out
}

fn write_jcs(value: &Value, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(flag) => out.push_str(if *flag { "true" } else { "false" }),
        Value::Number(number) => out.push_str(&ecmascript_number_to_string(number)),
        Value::String(text) => write_json_string(text, out),
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_jcs(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by(|(left, _), (right, _)| left.encode_utf16().cmp(right.encode_utf16()));
            out.push('{');
            for (index, (key, item)) in entries.into_iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_json_string(key, out);
                out.push(':');
                write_jcs(item, out);
            }
            out.push('}');
        }
    }
}

/// serde_json escapes a valid Unicode string exactly as ECMAScript `JSON.stringify` does.
fn write_json_string(text: &str, out: &mut String) {
    out.push_str(&serde_json::to_string(text).unwrap_or_else(|_| "\"\"".to_string()));
}

/// Formats a JSON number like ECMAScript `Number::toString(10)`: integers beyond
/// `MAX_SAFE_INTEGER` round to the nearest double, `-0` becomes `0`, and exponents carry a sign.
pub(crate) fn ecmascript_number_to_string(number: &Number) -> String {
    if let Some(signed) = number.as_i64() {
        if signed.unsigned_abs() <= MAX_SAFE_INTEGER {
            return signed.to_string();
        }
    } else if let Some(unsigned) = number.as_u64()
        && unsigned <= MAX_SAFE_INTEGER
    {
        return unsigned.to_string();
    }
    match number.as_f64() {
        Some(value) => format_double(value),
        None => number.to_string(),
    }
}

fn format_double(value: f64) -> String {
    if !value.is_finite() {
        return "null".to_string();
    }
    if value == 0.0 {
        return "0".to_string();
    }
    let sign = if value.is_sign_negative() { "-" } else { "" };
    let Some((digits, exponent)) = shortest_digits(value.abs()) else {
        return value.to_string();
    };
    let digits = digits.as_str();
    let digit_count = digits.len() as i32;
    let point = exponent + 1;

    if digit_count <= point && point <= 21 {
        format!(
            "{sign}{digits}{}",
            "0".repeat((point - digit_count) as usize)
        )
    } else if 0 < point && point <= 21 {
        let (integer, fraction) = digits.split_at(point as usize);
        format!("{sign}{integer}.{fraction}")
    } else if -6 < point && point <= 0 {
        format!("{sign}0.{}{digits}", "0".repeat((-point) as usize))
    } else {
        let shown = point - 1;
        let exponent_sign = if shown >= 0 { '+' } else { '-' };
        let (first, rest) = digits.split_at(1);
        let fraction = if rest.is_empty() {
            String::new()
        } else {
            format!(".{rest}")
        };
        format!(
            "{sign}{first}{fraction}e{exponent_sign}{}",
            shown.unsigned_abs()
        )
    }
}

/// The shortest significant digits that round-trip to `magnitude` (positive and finite), and the
/// decimal exponent of the first digit. When two shortest digit strings are equally close to the
/// exact value, ECMAScript takes the one whose last digit is even, while Rust's `{:e}` takes the
/// larger one; such ties are settled here. `1000000000000000.25` is `1000000000000000.2`.
fn shortest_digits(magnitude: f64) -> Option<(String, i32)> {
    let (digits, exponent) = scientific_digits(&format!("{magnitude:e}"))?;
    // Two candidates one unit apart can both round-trip only with at least 16 significant digits.
    if digits.len() < 16 {
        return Some((digits, exponent));
    }
    // The exact decimal expansion of a double has at most 767 significant digits.
    let (exact, exact_exponent) = scientific_digits(&format!("{magnitude:.800e}"))?;
    let (Some(lower), Some(rest)) = (exact.get(..digits.len()), exact.get(digits.len()..)) else {
        return Some((digits, exponent));
    };
    if exact_exponent != exponent || rest != "5" {
        return Some((digits, exponent));
    }
    let round_trips = |candidate: &str| {
        let text = format!("{}.{}e{exponent}", &candidate[..1], &candidate[1..]);
        text.parse::<f64>().ok() == Some(magnitude)
    };
    let upper = increment_digits(lower).filter(|upper| upper.len() == lower.len());
    let lower_is_even = lower.bytes().last().is_some_and(|digit| digit % 2 == 0);
    let chosen = match (round_trips(lower), upper.filter(|upper| round_trips(upper))) {
        (true, Some(upper)) if !lower_is_even => upper,
        (true, _) => lower.to_string(),
        (false, Some(upper)) => upper,
        (false, None) => return Some((digits, exponent)),
    };
    Some((chosen.trim_end_matches('0').to_string(), exponent))
}

/// Splits Rust scientific notation (`<d>[.<digits>]e<exponent>`) into its significant digits,
/// without trailing zeros, and its exponent.
fn scientific_digits(text: &str) -> Option<(String, i32)> {
    let (mantissa, exponent) = text.split_once('e')?;
    let digits: String = mantissa.chars().filter(|ch| *ch != '.').collect();
    Some((
        digits.trim_end_matches('0').to_string(),
        exponent.parse().ok()?,
    ))
}

/// Adds one to a decimal digit string; `None` when every digit is `9`.
fn increment_digits(digits: &str) -> Option<String> {
    let mut bytes = digits.as_bytes().to_vec();
    for digit in bytes.iter_mut().rev() {
        if *digit == b'9' {
            *digit = b'0';
        } else {
            *digit += 1;
            return String::from_utf8(bytes).ok();
        }
    }
    None
}

/// The serializer `compute_artifact_digest` used before `mdn-jcs-v1`: keys sorted by UTF-8
/// bytes and numbers in serde_json format. Use it only to verify digests persisted before the
/// switch; never for new digests.
pub(crate) fn legacy_sorted_json_string(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(flag) => flag.to_string(),
        Value::Number(number) => number.to_string(),
        Value::String(text) => serde_json::to_string(text).unwrap_or_else(|_| "\"\"".to_string()),
        Value::Array(items) => {
            let rendered: Vec<String> = items.iter().map(legacy_sorted_json_string).collect();
            format!("[{}]", rendered.join(","))
        }
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let rendered: Vec<String> = keys
                .into_iter()
                .map(|key| {
                    let encoded_key =
                        serde_json::to_string(key).unwrap_or_else(|_| "\"\"".to_string());
                    format!("{encoded_key}:{}", legacy_sorted_json_string(&map[key]))
                })
                .collect();
            format!("{{{}}}", rendered.join(","))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    const VECTORS: &str = include_str!("../../../contracts/canonical-json/mdn-jcs-v1.json");

    #[test]
    fn jcs_string_matches_shared_mdn_jcs_v1_vectors() {
        let document: Value = serde_json::from_str(VECTORS).expect("vector file parses");
        assert_eq!(document["contract"], "mdn-jcs-v1");
        let cases = document["cases"].as_array().expect("cases array");
        assert!(cases.len() >= 20, "vector file lost cases: {}", cases.len());
        for case in cases {
            let name = case["name"].as_str().expect("case name");
            let input: Value = serde_json::from_str(case["input"].as_str().expect("case input"))
                .unwrap_or_else(|error| panic!("{name}: input does not parse: {error}"));
            let canonical = jcs_string(&input);
            assert_eq!(
                canonical,
                case["canonical"].as_str().expect("canonical"),
                "{name}"
            );
            assert_eq!(
                hex::encode(Sha256::digest(canonical.as_bytes())),
                case["sha256"].as_str().expect("sha256"),
                "{name}"
            );
        }
    }

    #[test]
    fn legacy_serializer_keeps_serde_number_format_for_persisted_digests() {
        let value: Value = serde_json::from_str(
            r#"{"threshold":1.0,"big":1e3,"wide":1e20,"neg_zero":-0.0,"n":9007199254740993}"#,
        )
        .expect("input parses");
        // Pinned so a serde_json upgrade that changes this format fails here instead of breaking
        // verification of persisted legacy digests.
        assert_eq!(
            legacy_sorted_json_string(&value),
            r#"{"big":1000.0,"n":9007199254740993,"neg_zero":-0.0,"threshold":1.0,"wide":1e+20}"#
        );
        assert_eq!(
            jcs_string(&value),
            r#"{"big":1000,"n":9007199254740992,"neg_zero":0,"threshold":1,"wide":100000000000000000000}"#
        );
    }
}
