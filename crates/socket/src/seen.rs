use crate::wal::{Reader, WalRecord, segments};
use anyhow::Result;
use serde_json::Value;
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::Path;

pub const PER_THREAD: usize = 4096;

#[derive(Default)]
pub struct Seen {
    order: VecDeque<String>,
    set: HashSet<String>,
}

impl Seen {
    pub fn contains(&self, hash: &str) -> bool {
        self.set.contains(hash)
    }

    pub fn insert(&mut self, hash: String) {
        if !self.set.insert(hash.clone()) {
            return;
        }
        self.order.push_back(hash);
        while self.order.len() > PER_THREAD {
            if let Some(old) = self.order.pop_front() {
                self.set.remove(&old);
            }
        }
    }
}

pub fn hash_key(v: &Value) -> Option<String> {
    match v {
        Value::Null => None,
        Value::String(s) if s.is_empty() => None,
        Value::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    }
}

pub fn from_wal(dir: &Path, last_seq: u64) -> Result<HashMap<String, Seen>> {
    let mut by_thread: HashMap<String, Seen> = HashMap::new();
    let Some(&(first_seq, _)) = segments(dir)?.first() else {
        return Ok(by_thread);
    };
    let mut reader = Reader::open(dir, first_seq.saturating_sub(1))?;
    while let Some((_, payload)) = reader.next(last_seq)? {
        if let Ok(WalRecord::Post {
            post, hash: Some(hash), ..
        }) = serde_json::from_slice::<WalRecord>(&payload)
        {
            by_thread.entry(post.thread).or_default().insert(hash);
        }
    }
    Ok(by_thread)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn forgets_the_oldest_hash_past_the_limit() {
        let mut s = Seen::default();
        for i in 0..=PER_THREAD {
            s.insert(i.to_string());
        }
        assert!(!s.contains("0"));
        assert!(s.contains("1"));
        assert!(s.contains(&PER_THREAD.to_string()));
    }

    #[test]
    fn a_repeated_hash_does_not_push_others_out() {
        let mut s = Seen::default();
        s.insert("a".into());
        for _ in 0..PER_THREAD * 2 {
            s.insert("b".into());
        }
        assert!(s.contains("a"));
    }

    #[test]
    fn hash_keys_ignore_empty_values() {
        assert_eq!(hash_key(&json!(null)), None);
        assert_eq!(hash_key(&json!("")), None);
        assert_eq!(hash_key(&json!("x1")).as_deref(), Some("x1"));
        assert_eq!(hash_key(&json!(12)).as_deref(), Some("12"));
    }
}
