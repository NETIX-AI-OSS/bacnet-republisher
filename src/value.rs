use crate::model::TelemetryValue;
use bacnet_types::enums::{ObjectType, PropertyIdentifier};
use std::fmt::Write;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodeError {
    Empty,
    UnsupportedTag(u8),
    Truncated,
    InvalidUtf8,
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => formatter.write_str("empty BACnet value"),
            Self::UnsupportedTag(tag) => {
                write!(formatter, "unsupported BACnet application tag {tag}")
            }
            Self::Truncated => formatter.write_str("truncated BACnet value"),
            Self::InvalidUtf8 => formatter.write_str("invalid BACnet character string"),
        }
    }
}

impl std::error::Error for DecodeError {}

pub fn decode_scalar_value(bytes: &[u8]) -> Result<TelemetryValue, DecodeError> {
    let Some(first) = bytes.first().copied() else {
        return Err(DecodeError::Empty);
    };

    let tag = first >> 4;
    let length_code = first & 0x07;

    match tag {
        0 => Ok(TelemetryValue::Text("null".to_string())),
        1 => Ok(TelemetryValue::Text((length_code != 0).to_string())),
        2 => decode_unsigned(bytes).map(|value| TelemetryValue::Number(value as f64)),
        3 => decode_signed(bytes).map(|value| TelemetryValue::Number(value as f64)),
        4 => decode_real(bytes),
        5 => decode_double(bytes),
        7 => decode_character_string(bytes),
        9 => decode_unsigned(bytes).map(|value| TelemetryValue::Text(value.to_string())),
        12 => decode_object_id(bytes).map(|(object_type, instance)| {
            TelemetryValue::Text(format!("{},{}", object_type_name(object_type), instance))
        }),
        other => Err(DecodeError::UnsupportedTag(other)),
    }
}

pub fn property_identifier_from_text(value: &str) -> Option<PropertyIdentifier> {
    let normalized = normalize_identifier(value);
    if let Ok(raw) = normalized.parse::<u32>() {
        return Some(PropertyIdentifier::from_raw(raw));
    }
    PropertyIdentifier::ALL_NAMED
        .iter()
        .find(|(name, _)| normalize_identifier(name) == normalized)
        .map(|(_, value)| *value)
}

pub fn object_type_from_text(value: &str) -> Option<ObjectType> {
    let normalized = normalize_identifier(value);
    if let Ok(raw) = normalized.parse::<u32>() {
        return Some(ObjectType::from_raw(raw));
    }
    ObjectType::ALL_NAMED
        .iter()
        .find(|(name, _)| normalize_identifier(name) == normalized)
        .map(|(_, value)| *value)
}

pub fn object_type_name(object_type: ObjectType) -> String {
    ObjectType::ALL_NAMED
        .iter()
        .find(|(_, value)| *value == object_type)
        .map(|(name, _)| name.to_ascii_lowercase())
        .unwrap_or_else(|| object_type.to_raw().to_string())
}

fn hex(bytes: &[u8]) -> String {
    let mut value = String::new();
    for byte in bytes {
        let _ = write!(&mut value, "{byte:02X}");
    }
    value
}

pub(crate) fn decode_unsigned(bytes: &[u8]) -> Result<u64, DecodeError> {
    let payload = application_payload(bytes)?;
    let mut value = 0u64;
    for byte in payload {
        value = (value << 8) | u64::from(*byte);
    }
    Ok(value)
}

fn decode_signed(bytes: &[u8]) -> Result<i64, DecodeError> {
    let payload = application_payload(bytes)?;
    if payload.is_empty() {
        return Ok(0);
    }
    let negative = payload[0] & 0x80 != 0;
    let mut value = if negative { -1i64 } else { 0i64 };
    for byte in payload {
        value = (value << 8) | i64::from(*byte);
    }
    Ok(value)
}

fn decode_real(bytes: &[u8]) -> Result<TelemetryValue, DecodeError> {
    let payload = application_payload(bytes)?;
    if payload.len() != 4 {
        return Err(DecodeError::Truncated);
    }
    let raw = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
    Ok(TelemetryValue::Number(f32::from_bits(raw) as f64))
}

fn decode_double(bytes: &[u8]) -> Result<TelemetryValue, DecodeError> {
    let payload = application_payload(bytes)?;
    if payload.len() != 8 {
        return Err(DecodeError::Truncated);
    }
    let raw = u64::from_be_bytes([
        payload[0], payload[1], payload[2], payload[3], payload[4], payload[5], payload[6],
        payload[7],
    ]);
    Ok(TelemetryValue::Number(f64::from_bits(raw)))
}

fn decode_character_string(bytes: &[u8]) -> Result<TelemetryValue, DecodeError> {
    let payload = application_payload(bytes)?;
    if payload.is_empty() {
        return Ok(TelemetryValue::Text(String::new()));
    }
    let encoding = payload[0];
    let data = &payload[1..];
    match encoding {
        0 | 3 | 4 | 5 => std::str::from_utf8(data)
            .map(|value| TelemetryValue::Text(value.to_string()))
            .map_err(|_| DecodeError::InvalidUtf8),
        _ => Ok(TelemetryValue::Text(hex(data))),
    }
}

pub(crate) fn decode_object_id(bytes: &[u8]) -> Result<(ObjectType, u32), DecodeError> {
    let payload = application_payload(bytes)?;
    if payload.len() != 4 {
        return Err(DecodeError::Truncated);
    }
    let raw = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
    let object_type = ObjectType::from_raw((raw >> 22) & 0x3ff);
    let instance = raw & 0x3f_ffff;
    Ok((object_type, instance))
}

fn application_payload(bytes: &[u8]) -> Result<&[u8], DecodeError> {
    let Some(first) = bytes.first().copied() else {
        return Err(DecodeError::Empty);
    };
    let length_code = first & 0x07;
    let (offset, length) = match length_code {
        0..=4 => (1, length_code as usize),
        5 => {
            let Some(length) = bytes.get(1).copied() else {
                return Err(DecodeError::Truncated);
            };
            (2, length as usize)
        }
        _ => return Err(DecodeError::UnsupportedTag(first >> 4)),
    };
    let end = offset + length;
    if end > bytes.len() {
        return Err(DecodeError::Truncated);
    }
    Ok(&bytes[offset..end])
}

fn normalize_identifier(value: &str) -> String {
    value
        .trim()
        .chars()
        .filter(|character| !matches!(character, '_' | '-' | ' '))
        .flat_map(char::to_lowercase)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_scalar_application_tags() {
        let mut double_pkt = vec![(5u8 << 4) | 5u8, 8u8];
        double_pkt.extend_from_slice(&1234.5678f64.to_bits().to_be_bytes());
        let mut oid_pkt = vec![0xC4u8];
        oid_pkt.extend_from_slice(&((1u32 << 22) | 7u32).to_be_bytes());

        let cases: &[(&[u8], TelemetryValue)] = &[
            (&[0x00], TelemetryValue::Text("null".to_string())),
            (&[0x10], TelemetryValue::Text("false".to_string())),
            (&[0x11], TelemetryValue::Text("true".to_string())),
            (&[0x22, 0x01, 0x02], TelemetryValue::Number(258.0)),
            (&[0x30], TelemetryValue::Number(0.0)),
            (&[0x31, 0x7F], TelemetryValue::Number(127.0)),
            (&[0x31, 0xFF], TelemetryValue::Number(-1.0)),
            (&[0x32, 0xFF, 0x00], TelemetryValue::Number(-256.0)),
            (
                &[0x44, 0x42, 0x90, 0x00, 0x00],
                TelemetryValue::Number(72.0),
            ),
            (&double_pkt, TelemetryValue::Number(1234.5678)),
            (&[0x70], TelemetryValue::Text(String::new())),
            (&[0x73, 0x00, b'h', b'i'], TelemetryValue::Text("hi".into())),
            (
                &[0x73, 0x01, 0xAB, 0xCD],
                TelemetryValue::Text("ABCD".into()),
            ),
            (&[0x91, 62], TelemetryValue::Text("62".to_string())),
            (
                &oid_pkt,
                TelemetryValue::Text("analog_output,7".to_string()),
            ),
        ];
        for (bytes, expected) in cases {
            assert_eq!(decode_scalar_value(bytes).as_ref(), Ok(expected));
        }
        assert_eq!(object_type_name(ObjectType::from_raw(999)), "999");
    }

    #[test]
    fn rejects_malformed_and_unsupported_values() {
        let cases: &[(&[u8], DecodeError)] = &[
            (&[], DecodeError::Empty),
            (&[0x61, 0x00], DecodeError::UnsupportedTag(6)),
            (&[0x26], DecodeError::UnsupportedTag(2)),
            (&[0x43, 0x00, 0x00, 0x00], DecodeError::Truncated),
            (&[0x55, 0x08, 0, 0, 0, 0], DecodeError::Truncated),
            (&[0x55], DecodeError::Truncated),
            (&[0xC3, 0x00, 0x00, 0x00], DecodeError::Truncated),
            (&[0x73, 0x00, 0xFF, 0xFE], DecodeError::InvalidUtf8),
        ];
        for (bytes, expected) in cases {
            let err = decode_scalar_value(bytes).unwrap_err();
            assert_eq!(&err, expected);
            assert!(!err.to_string().is_empty());
        }
    }

    #[test]
    fn resolves_object_types_and_property_identifiers() {
        for (input, expected) in [
            ("present value", Some(PropertyIdentifier::PRESENT_VALUE)),
            ("PRESENT-VALUE", Some(PropertyIdentifier::PRESENT_VALUE)),
            ("85", Some(PropertyIdentifier::PRESENT_VALUE)),
            ("not_a_property", None),
        ] {
            assert_eq!(property_identifier_from_text(input), expected);
        }
        for (input, expected) in [
            ("analog_input", Some(ObjectType::ANALOG_INPUT)),
            ("0", Some(ObjectType::ANALOG_INPUT)),
            ("1", Some(ObjectType::ANALOG_OUTPUT)),
            ("not_an_object", None),
        ] {
            assert_eq!(object_type_from_text(input), expected);
        }
    }
}
