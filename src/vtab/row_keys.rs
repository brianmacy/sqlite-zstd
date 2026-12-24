//! Row identity for WITHOUT ROWID tables.
//!
//! SQLite identifies a virtual table row by a 64-bit rowid: to tell rows apart (an OR over two indexes) and to name
//! the row to UPDATE or DELETE. A WITHOUT ROWID table has none, so each primary key is given an id when SQLite asks.

use std::collections::HashMap;

use super::raw_value::RawValue;

/// Ids handed out for primary keys. One key always has one id, and an id is never reused for another key.
#[derive(Default)]
pub(crate) struct RowKeys {
    last_id: i64,
    ids: HashMap<Vec<u8>, i64>,
    keys: HashMap<i64, Vec<RawValue>>,
}

impl RowKeys {
    pub(crate) fn id_of(&mut self, key: Vec<RawValue>) -> i64 {
        let encoded = encode(&key);
        if let Some(id) = self.ids.get(&encoded) {
            return *id;
        }
        self.last_id += 1;
        self.ids.insert(encoded, self.last_id);
        self.keys.insert(self.last_id, key);
        self.last_id
    }

    pub(crate) fn key_of(&self, id: i64) -> Option<&[RawValue]> {
        self.keys.get(&id).map(Vec::as_slice)
    }

    /// Forgets every key. Ids keep counting up, so an id from before is unknown rather than another row's.
    pub(crate) fn clear(&mut self) {
        self.ids.clear();
        self.keys.clear();
    }
}

/// An unambiguous byte form of a key: each value has a type tag, and text and blobs carry their length.
fn encode(key: &[RawValue]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut put = |tag: u8, bytes: &[u8]| {
        out.push(tag);
        out.extend_from_slice(&bytes.len().to_le_bytes());
        out.extend_from_slice(bytes);
    };
    for value in key {
        match value {
            RawValue::Null => put(0, &[]),
            RawValue::Integer(n) => put(1, &n.to_le_bytes()),
            RawValue::Real(f) => put(2, &f.to_le_bytes()),
            RawValue::Text(t) => put(3, t),
            RawValue::Blob(b) => put(4, b),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_one_id_per_key_and_never_reused() {
        let mut keys = RowKeys::default();
        let all = [
            vec![RawValue::Null],
            vec![RawValue::Integer(1)],
            vec![RawValue::Real(1.0)],
            vec![RawValue::Text("ab".into()), RawValue::Text("c".into())],
            vec![RawValue::Text("a".into()), RawValue::Text("bc".into())],
            vec![RawValue::Blob(b"ab".to_vec())],
        ];
        let ids: Vec<i64> = all.iter().map(|key| keys.id_of(key.clone())).collect();
        assert_eq!(ids, [1, 2, 3, 4, 5, 6]);
        assert_eq!(keys.id_of(all[3].clone()), 4);
        assert_eq!(keys.key_of(4), Some(all[3].as_slice()));

        keys.clear();
        assert_eq!(keys.key_of(4), None);
        assert_eq!(keys.id_of(all[3].clone()), 7);
    }
}
