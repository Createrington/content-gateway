use axum::{
    body::Bytes,
    http::{HeaderValue, StatusCode},
};

use super::Entry;
use crate::upstream::Answer;

const FORMAT: u8 = 1;

pub(super) fn encode(entry: &Entry) -> Vec<u8> {
    let body = &entry.answer.body;
    let content_type = entry
        .answer
        .content_type
        .as_ref()
        .map_or(&[][..], HeaderValue::as_bytes);
    let row = entry.row.as_ref().and_then(|row| {
        let start = (row.as_ptr() as usize).checked_sub(body.as_ptr() as usize)?;
        let end = start.checked_add(row.len())?;
        (end <= body.len()).then_some((u32::try_from(start).ok()?, u32::try_from(end).ok()?))
    });

    let mut bytes = Vec::with_capacity(48 + content_type.len() + body.len());
    bytes.push(FORMAT);
    bytes.extend_from_slice(&entry.answer.status.as_u16().to_be_bytes());
    for ms in [
        entry.stored_at_ms,
        entry.fresh_until_ms,
        entry.stale_until_ms,
    ] {
        bytes.extend_from_slice(&ms.to_be_bytes());
    }
    match entry.owner {
        Some(owner) => {
            bytes.push(1);
            bytes.extend_from_slice(&owner.to_be_bytes());
        }
        None => bytes.push(0),
    }
    match row {
        Some((start, end)) => {
            bytes.push(1);
            bytes.extend_from_slice(&start.to_be_bytes());
            bytes.extend_from_slice(&end.to_be_bytes());
        }
        None => bytes.push(0),
    }
    let content_type_length = u16::try_from(content_type.len()).unwrap_or(0);
    bytes.extend_from_slice(&content_type_length.to_be_bytes());
    bytes.extend_from_slice(&content_type[..usize::from(content_type_length)]);
    bytes.extend_from_slice(body);
    bytes
}

pub(super) fn decode(bytes: Vec<u8>) -> Option<Entry> {
    let bytes = Bytes::from(bytes);
    let mut at = 0;
    let mut take = |length: usize| {
        let part = bytes.get(at..at + length)?;
        at += length;
        Some(part)
    };
    if take(1)? != [FORMAT] {
        return None;
    }
    let status = StatusCode::from_u16(u16::from_be_bytes(take(2)?.try_into().ok()?)).ok()?;
    let mut ms = || Some(u64::from_be_bytes(take(8)?.try_into().ok()?));
    let (stored_at_ms, fresh_until_ms, stale_until_ms) = (ms()?, ms()?, ms()?);
    let owner = match take(1)? {
        [0] => None,
        [1] => Some(u64::from_be_bytes(take(8)?.try_into().ok()?)),
        _ => return None,
    };
    let row = match take(1)? {
        [0] => None,
        [1] => {
            let start = u32::from_be_bytes(take(4)?.try_into().ok()?);
            let end = u32::from_be_bytes(take(4)?.try_into().ok()?);
            Some((usize::try_from(start).ok()?, usize::try_from(end).ok()?))
        }
        _ => return None,
    };
    let content_type_length = usize::from(u16::from_be_bytes(take(2)?.try_into().ok()?));
    let content_type = match take(content_type_length)? {
        [] => None,
        value => Some(HeaderValue::from_bytes(value).ok()?),
    };
    let body = bytes.slice(at..);
    let row = match row {
        Some((start, end)) if start <= end && end <= body.len() => Some(body.slice(start..end)),
        Some(_) => return None,
        None => None,
    };
    Some(Entry {
        answer: Answer {
            status,
            content_type,
            body,
        },
        row,
        owner,
        stored_at_ms,
        fresh_until_ms,
        stale_until_ms,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(body: &'static str) -> Entry {
        Entry::new(Answer::json(Bytes::from_static(body.as_bytes())), 0, 1_000)
    }

    #[test]
    fn an_entry_comes_back_from_its_stored_form_as_it_was() {
        let body = Bytes::from_static(br#"{"data":{"id":50,"modId":5}}"#);
        let row = body.slice(8..body.len() - 1);
        let kept = Entry {
            row: Some(row),
            owner: Some(5),
            ..Entry::new(
                Answer {
                    status: StatusCode::OK,
                    content_type: Some(HeaderValue::from_static("application/json; charset=utf-8")),
                    body,
                },
                1_000,
                60_000,
            )
        };
        let back = decode(encode(&kept)).unwrap();
        assert_eq!(back, kept);
        assert_eq!(back.row.unwrap(), r#"{"id":50,"modId":5}"#);

        let not_found = Entry::new(Answer::not_found(), 1_000, 60_000);
        assert_eq!(decode(encode(&not_found)).unwrap(), not_found);
    }

    #[test]
    fn a_stored_form_that_does_not_read_is_no_entry() {
        assert_eq!(decode(Vec::new()), None);
        assert_eq!(decode(vec![FORMAT + 1, 0, 200]), None);
        let mut cut = encode(&entry("one"));
        cut.truncate(10);
        assert_eq!(decode(cut), None);
    }

    #[test]
    fn a_stored_row_outside_its_body_is_no_entry() {
        let body = Bytes::from_static(b"{\"data\":[1]}");
        let kept = Entry {
            row: Some(body.slice(9..10)),
            ..Entry::new(
                Answer {
                    status: StatusCode::OK,
                    content_type: None,
                    body: body.clone(),
                },
                1_000,
                60_000,
            )
        };
        let stored = encode(&kept);
        assert_eq!(decode(stored.clone()).unwrap(), kept);
        let row_at = 1 + 2 + 3 * 8 + 1 + 1;
        let with_row = |start: u32, end: u32| {
            let mut stored = stored.clone();
            stored[row_at..row_at + 4].copy_from_slice(&start.to_be_bytes());
            stored[row_at + 4..row_at + 8].copy_from_slice(&end.to_be_bytes());
            decode(stored)
        };
        let length = u32::try_from(body.len()).unwrap();
        assert!(with_row(0, length).is_some());
        assert_eq!(with_row(0, length + 1), None);
        assert_eq!(with_row(5, 4), None);
    }
}
