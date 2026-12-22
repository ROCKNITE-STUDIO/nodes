//! Relay optimisations compatible with the Node.js wire format.
use axum::body::Bytes;
use serde_json::Value;

pub const RELAY: u8 = 0x01;
pub const DATA_RELAY: u8 = 0x02;
pub const COALESCED: u8 = 0x03;
pub const DATA_RELAY_BATCH: u8 = 0x04;
pub const VOICE: u8 = 0x05;
pub const VOICE_FROM: u8 = 0x06;

// Keep aggregate frames manageable, even on a node with unlimited lobby capacity.
const MAX_BATCH_FRAME: usize = 1024 * 1024;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Caps {
    pub binary: bool,
    pub voice: bool,
    pub batch: bool,
}

impl Caps {
    pub fn from_hello(payload: &Value) -> Self {
        Self {
            voice: payload["lobby_controls"] == true && payload["voice_v1"] == true,
            binary: payload.get("binary").and_then(Value::as_bool) == Some(true),
            batch: payload.get("batch").and_then(Value::as_bool) == Some(true),
        }
    }

    pub fn negotiated(self) -> bool {
        self.binary || self.batch
    }
}

#[derive(Debug)]
pub enum RelayData {
    Json(String),
    Binary(Bytes),
}

pub fn json_single(lobby_id: &str, uid: &str, data: &str) -> String {
    format!(
        "{{\"v\":1,\"op\":\"data_relay\",\"payload\":{{\"lobby_id\":{},\"from\":{},\"data\":{}}}}}",
        serde_json::to_string(lobby_id).expect("string serializable"),
        serde_json::to_string(uid).expect("string serializable"),
        data
    )
}

// UID length is in bytes, not Unicode scalar values.
pub fn binary_single(uid: &str, data: &[u8]) -> Option<Bytes> {
    binary_from(DATA_RELAY, uid, data)
}

pub fn binary_from(kind: u8, uid: &str, data: &[u8]) -> Option<Bytes> {
    let len = u8::try_from(uid.len()).ok()?;
    let mut out = Vec::with_capacity(2 + uid.len() + data.len());
    out.extend_from_slice(&[kind, len]);
    out.extend_from_slice(uid.as_bytes());
    out.extend_from_slice(data);
    Some(out.into())
}

pub struct JsonItem {
    pub uid: String,
    pub single: String,
    fragment: String,
}

impl JsonItem {
    pub fn new(lobby_id: &str, uid: &str, data: &str) -> Self {
        let quoted = serde_json::to_string(uid).expect("string serializable");
        Self {
            uid: uid.to_owned(),
            single: json_single(lobby_id, uid, data),
            fragment: format!("{{\"from\":{quoted},\"data\":{data}}}"),
        }
    }
}

pub struct BinaryItem {
    pub uid: String,
    pub single: Bytes,
    fragment: Vec<u8>,
}

impl BinaryItem {
    pub fn new(uid: &str, data: &[u8]) -> Option<Self> {
        let single = binary_single(uid, data)?;
        let len = u32::try_from(data.len()).ok()?;
        let mut fragment = Vec::with_capacity(5 + uid.len() + data.len());
        fragment.push(uid.len() as u8);
        fragment.extend_from_slice(uid.as_bytes());
        fragment.extend_from_slice(&len.to_be_bytes());
        fragment.extend_from_slice(data);
        Some(Self { uid: uid.to_owned(), single, fragment })
    }
}

/// A large tick may be split across frames. Oversized individual items retain
/// their single-message format rather than growing the aggregate beyond its cap.
pub fn json_batches<'a>(
    lobby_id: &str,
    items: impl Iterator<Item = &'a JsonItem>,
) -> Vec<String> {
    let prefix = format!(
        "{{\"v\":1,\"op\":\"data_relay_batch\",\"payload\":{{\"lobby_id\":{},\"items\":[",
        serde_json::to_string(lobby_id).expect("string serializable")
    );
    let suffix = "]}}";
    let mut out = Vec::new();
    let mut frame = prefix.clone();
    for item in items {
        if frame.len() + item.fragment.len() + suffix.len() + 1 > MAX_BATCH_FRAME
            && frame.len() > prefix.len()
        {
            frame.push_str(suffix);
            out.push(std::mem::replace(&mut frame, prefix.clone()));
        }
        if prefix.len() + item.fragment.len() + suffix.len() > MAX_BATCH_FRAME {
            out.push(item.single.clone());
            continue;
        }
        if frame.len() > prefix.len() {
            frame.push(',');
        }
        frame.push_str(&item.fragment);
    }
    if frame.len() > prefix.len() {
        frame.push_str(suffix);
        out.push(frame);
    }
    out
}

pub fn binary_batches<'a>(items: impl Iterator<Item = &'a BinaryItem>) -> Vec<Bytes> {
    fn flush(frame: &mut Vec<u8>, count: &mut u16, out: &mut Vec<Bytes>) {
        if *count > 0 {
            frame[1..3].copy_from_slice(&count.to_be_bytes());
            out.push(std::mem::replace(frame, vec![DATA_RELAY_BATCH, 0, 0]).into());
            *count = 0;
        }
    }
    let mut out = Vec::new();
    let mut frame = vec![DATA_RELAY_BATCH, 0, 0];
    let mut count = 0u16;
    for item in items {
        if count == u16::MAX || frame.len() + item.fragment.len() > MAX_BATCH_FRAME {
            flush(&mut frame, &mut count, &mut out);
        }
        if 3 + item.fragment.len() > MAX_BATCH_FRAME {
            out.push(item.single.clone());
            continue;
        }
        frame.extend_from_slice(&item.fragment);
        count += 1;
    }
    flush(&mut frame, &mut count, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn exact_binary_wire_format_and_utf8_length() {
        let data = [0, 255, 7];
        assert_eq!(&binary_single("é", &data).unwrap()[..], &[2, 2, 195, 169, 0, 255, 7]);
        let a = BinaryItem::new("a", &data).unwrap();
        let b = BinaryItem::new("b", &[]).unwrap();
        let frames = binary_batches([&a, &b].into_iter());
        assert_eq!(frames.len(), 1);
        assert_eq!(&frames[0][..], &[4, 0, 2, 1, 97, 0, 0, 0, 3, 0, 255, 7, 1, 98, 0, 0, 0, 0]);
        assert!(binary_single(&"x".repeat(256), &data).is_none());
    }

    #[test]
    fn json_preserves_data_and_escaped_identifiers() {
        let a = JsonItem::new("l\"obby", "a\\", "{\"x\":3}");
        let frames = json_batches("l\"obby", [&a].into_iter());
        assert_eq!(frames.len(), 1);
        let parsed: Value = serde_json::from_str(&frames[0]).unwrap();
        assert_eq!(parsed, json!({"v":1,"op":"data_relay_batch","payload":{
            "lobby_id":"l\"obby","items":[{"from":"a\\","data":{"x":3}}]
        }}));
    }

    #[test]
    fn large_batches_split_without_losing_items() {
        let blob = vec![0xAA; MAX_BATCH_FRAME / 2];
        let a = BinaryItem::new("a", &blob).unwrap();
        let b = BinaryItem::new("b", &blob).unwrap();
        let frames = binary_batches([&a, &b].into_iter());
        assert_eq!(frames.len(), 2);
        assert!(frames.iter().all(|f| f.len() <= MAX_BATCH_FRAME && f[..3] == [4, 0, 1]));
        let data = serde_json::to_string(&"x".repeat(MAX_BATCH_FRAME / 2)).unwrap();
        let a = JsonItem::new("l", "a", &data);
        let b = JsonItem::new("l", "b", &data);
        let frames = json_batches("l", [&a, &b].into_iter());
        assert_eq!(frames.len(), 2);
        assert!(frames.iter().all(|f| f.len() <= MAX_BATCH_FRAME));
    }
}
