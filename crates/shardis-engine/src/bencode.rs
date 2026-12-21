//! Bounded bencoding for tracker replies, peer extensions and v1 metadata.
//! Byte strings borrow their input. Dictionary order is deliberately not
//! significant here, so hashes must always be computed over the original bytes.

use std::{
    collections::{BTreeMap, btree_map::Entry},
    io,
};

pub(crate) const MAX_BYTES: usize = 2 * 1024 * 1024;
const MAX_DEPTH: usize = 32;
const MAX_VALUES: usize = 65_536; // Includes dictionary keys.

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Value<'a> {
    Int(i64),
    Bytes(&'a [u8]),
    List(Vec<Value<'a>>),
    Dict(BTreeMap<&'a [u8], Value<'a>>),
}

impl<'a> Value<'a> {
    pub(crate) fn get(&self, key: &[u8]) -> Option<&Self> {
        match self {
            Self::Dict(fields) => fields.get(key),
            _ => None,
        }
    }

    pub(crate) fn int(&self) -> Option<i64> {
        match self {
            Self::Int(value) => Some(*value),
            _ => None,
        }
    }

    pub(crate) fn bytes(&self) -> Option<&'a [u8]> {
        match self {
            Self::Bytes(value) => Some(value),
            _ => None,
        }
    }

    pub(crate) fn list(&self) -> Option<&[Value<'a>]> {
        match self {
            Self::List(values) => Some(values),
            _ => None,
        }
    }
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid or oversized bencoding")
}

pub(crate) fn parse(data: &[u8]) -> io::Result<Value<'_>> {
    if data.len() > MAX_BYTES {
        return Err(invalid());
    }
    let (value, used) = prefix(data)?;
    if used != data.len() {
        return Err(invalid());
    }
    Ok(value)
}

/// BEP 9 data messages append an opaque block after the bencoded header.
pub(crate) fn prefix(data: &[u8]) -> io::Result<(Value<'_>, usize)> {
    let n = data.len().min(MAX_BYTES);
    let mut decoder = Decoder {
        rest: &data[..n],
        budget: MAX_VALUES,
    };
    let value = decoder.value(0)?;
    Ok((value, n - decoder.rest.len()))
}

struct Decoder<'a> {
    rest: &'a [u8],
    budget: usize,
}

impl<'a> Decoder<'a> {
    fn number(&mut self, delimiter: u8) -> io::Result<i64> {
        // At most 20 characters including a minus sign, then the delimiter.
        let end = self
            .rest
            .iter()
            .take(21)
            .position(|&b| b == delimiter)
            .ok_or_else(invalid)?;
        let text = &self.rest[..end];
        let digits = text.strip_prefix(b"-").unwrap_or(text);
        if digits.is_empty()
            || !digits.iter().all(u8::is_ascii_digit)
            || (digits[0] == b'0' && text.len() != 1)
        {
            return Err(invalid());
        }
        self.rest = &self.rest[end + 1..];
        std::str::from_utf8(text)
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or_else(invalid)
    }

    fn bytes(&mut self) -> io::Result<&'a [u8]> {
        let n = usize::try_from(self.number(b':')?).map_err(|_| invalid())?;
        let (bytes, rest) = self.rest.split_at_checked(n).ok_or_else(invalid)?;
        self.rest = rest;
        Ok(bytes)
    }

    fn value(&mut self, depth: usize) -> io::Result<Value<'a>> {
        if depth > MAX_DEPTH || self.budget == 0 {
            return Err(invalid());
        }
        self.budget -= 1;
        match self.rest.first().copied().ok_or_else(invalid)? {
            b'i' => {
                self.rest = &self.rest[1..];
                Ok(Value::Int(self.number(b'e')?))
            }
            b'0'..=b'9' => self.bytes().map(Value::Bytes),
            b'l' => {
                self.rest = &self.rest[1..];
                let mut values = Vec::new();
                while self.rest.first() != Some(&b'e') {
                    values.push(self.value(depth + 1)?);
                }
                self.rest = &self.rest[1..];
                Ok(Value::List(values))
            }
            b'd' => {
                self.rest = &self.rest[1..];
                let mut fields = BTreeMap::new();
                while self.rest.first() != Some(&b'e') {
                    self.budget = self.budget.checked_sub(1).ok_or_else(invalid)?;
                    let Entry::Vacant(field) = fields.entry(self.bytes()?) else {
                        return Err(invalid());
                    };
                    field.insert(self.value(depth + 1)?);
                }
                self.rest = &self.rest[1..];
                Ok(Value::Dict(fields))
            }
            _ => Err(invalid()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_length_preserves_opaque_bytes_and_unsorted_fields() {
        let wire = b"d1:zi-9223372036854775808e1:al0:i9223372036854775807eee\0\xffee";
        let (header, end) = prefix(wire).unwrap();
        assert_eq!(&wire[end..], b"\0\xffee");
        assert_eq!(header.get(b"z").unwrap().int(), Some(i64::MIN));
        let list = header.get(b"a").unwrap().list().unwrap();
        assert_eq!(list[0].bytes(), Some(&[][..]));
        assert_eq!(list[1].int(), Some(i64::MAX));
        assert!(parse(wire).is_err());
        assert_eq!(parse(&wire[..end]).unwrap(), header);
    }

    #[test]
    fn rejects_noncanonical_numbers_truncation_and_duplicate_keys() {
        for encoded in [
            "",
            "i",
            "ie",
            "i-0e",
            "i+0e",
            "i-01e",
            "i00e",
            "i1.0e",
            "i9223372036854775808e",
            "i-9223372036854775809e",
            "0",
            "00:",
            "-1:a",
            "1:",
            "18446744073709551616:",
            "llie",
            "di1e1:xe",
            "d1:ae",
            "d1:a0:1:a0:e",
            "ld0:i1e0:i2eee",
        ] {
            assert!(parse(encoded.as_bytes()).is_err(), "{encoded}");
        }
        let complete = b"d1:al2:hi0:i-1eee";
        for end in 0..complete.len() {
            assert!(parse(&complete[..end]).is_err());
        }
        assert!(parse(complete).is_ok());
    }

    #[test]
    fn nesting_and_node_limits_apply_even_to_empty_values() {
        let nested = |n| format!("{}i0e{}", "l".repeat(n), "e".repeat(n));
        assert!(parse(nested(MAX_DEPTH).as_bytes()).is_ok());
        assert!(parse(nested(MAX_DEPTH + 1).as_bytes()).is_err());
        let many = format!("l{}e", "0:".repeat(MAX_VALUES));
        assert!(parse(many.as_bytes()).is_err());
    }
}
