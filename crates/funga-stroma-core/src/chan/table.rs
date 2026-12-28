//! Keyed table: a large collection as a state with a version per entry, so a writer updates one
//! entry in place and a reader fetches only the entries that changed.
use crate::chan::state::{Cause, CellMutate, CellOps, Meta, SharedCell};
use crate::erased::{ErasedState, ErasedTable, check_core_write};
use crate::kind::{Bytes, Codec, DecodeError};
use crate::notify::Notify;
use crate::slot::SlotCore;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Weak};

#[derive(Default)]
pub struct Table<V> {
    entries: HashMap<Vec<u8>, (u64, V)>,
    by_ver: BTreeMap<u64, Vec<u8>>,
    tombs: HashMap<Vec<u8>, u64>,
    ver: u64,
}

impl<V> Table<V> {
    pub fn new() -> Self {
        Table {
            entries: HashMap::new(),
            by_ver: BTreeMap::new(),
            tombs: HashMap::new(),
            ver: 0,
        }
    }
    pub fn version(&self) -> u64 {
        self.ver
    }
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    pub fn get(&self, k: &[u8]) -> Option<&V> {
        self.entries.get(k).map(|e| &e.1)
    }
    pub fn upsert(&mut self, k: Vec<u8>, v: V) {
        self.ver += 1;
        if let Some(t) = self.tombs.remove(&k) {
            self.by_ver.remove(&t);
        }
        if let Some((old, _)) = self.entries.insert(k.clone(), (self.ver, v)) {
            self.by_ver.remove(&old);
        }
        self.by_ver.insert(self.ver, k);
    }
    pub fn remove(&mut self, k: &[u8]) {
        if let Some((old, _)) = self.entries.remove(k) {
            self.ver += 1;
            self.by_ver.remove(&old);
            self.tombs.insert(k.to_vec(), self.ver);
            self.by_ver.insert(self.ver, k.to_vec());
        }
    }
    /// Entries changed after `since`: (key, Some(value) | None if removed).
    pub fn changes_since(&self, since: u64) -> impl Iterator<Item = (&Vec<u8>, Option<&V>)> {
        self.by_ver
            .range(since + 1..)
            .map(move |(_, k)| (k, self.entries.get(k).map(|e| &e.1)))
    }
    pub fn iter(&self) -> impl Iterator<Item = (&Vec<u8>, &V)> {
        self.entries.iter().map(|(k, e)| (k, &e.1))
    }
}

/// A state value that is a keyed table (a typed newtype, or `Table<Bytes>` for foreign kinds).
pub trait TableValue: Default + Send + Sync + 'static {
    type V: Codec + Send + Sync + 'static;
    fn table(&self) -> &Table<Self::V>;
    fn table_mut(&mut self) -> &mut Table<Self::V>;
}
impl TableValue for Table<Bytes> {
    type V = Bytes;
    fn table(&self) -> &Table<Bytes> {
        self
    }
    fn table_mut(&mut self) -> &mut Table<Bytes> {
        self
    }
}

/// Byte-level table bridge over a Shared-backed cell holding a table value.
pub struct TableBridge<T: TableValue> {
    pub cell: Arc<SharedCell<T>>,
    pub(crate) core: Weak<SlotCore>,
}

impl<T: TableValue> TableBridge<T> {
    pub fn new(cell: Arc<SharedCell<T>>, core: Weak<SlotCore>) -> Self {
        Self { cell, core }
    }
}

impl<T: TableValue> ErasedTable for TableBridge<T> {
    fn changes_since(&self, since: u64) -> (u64, Vec<(Bytes, Option<Bytes>)>) {
        let Some((t, _)) = self.cell.look() else {
            return (0, vec![]);
        };
        let t = t.table();
        let out = t
            .changes_since(since)
            .map(|(k, v)| (Bytes::new(k.clone()), v.map(|v| Bytes::new(v.to_bytes()))))
            .collect();
        (t.version(), out)
    }
    fn get(&self, key: &[u8]) -> Option<Bytes> {
        self.cell
            .look()
            .and_then(|(t, _)| t.table().get(key).map(|v| Bytes::new(v.to_bytes())))
    }
    fn len(&self) -> usize {
        self.cell.look().map(|(t, _)| t.table().len()).unwrap_or(0)
    }
    fn upsert(&self, key: &[u8], val: &[u8], cause: Option<Cause>) -> Result<(), DecodeError> {
        check_core_write(&self.core)?;
        let v = T::V::from_bytes(val)?;
        if self.cell.meta().is_none() {
            self.cell.put(T::default(), cause);
        }
        self.cell.modify_if(
            |t| {
                t.table_mut().upsert(key.to_vec(), v);
                true
            },
            cause,
        );
        Ok(())
    }
    fn remove(&self, key: &[u8], cause: Option<Cause>) {
        if check_core_write(&self.core).is_err() {
            return;
        }
        self.cell.modify_if(
            |t| {
                t.table_mut().remove(key);
                true
            },
            cause,
        );
    }
}

impl<T: TableValue> ErasedState for TableBridge<T> {
    /// Whole-table encoding.
    fn latest(&self) -> Option<(Meta, Bytes)> {
        let (t, m) = self.cell.look()?;
        let t = t.table();
        let mut out = Vec::new();
        (t.len() as u32).encode(&mut out);
        for (k, v) in t.iter() {
            (k.len() as u32).encode(&mut out);
            out.extend_from_slice(k);
            let b = v.to_bytes();
            (b.len() as u32).encode(&mut out);
            out.extend(b);
        }
        Some((m, Bytes::new(out)))
    }
    fn latest_bounded(&self, max_bytes: Option<usize>) -> Result<Option<(Meta, Bytes)>, crate::CallError> {
        let Some(lim) = max_bytes else {
            return Ok(self.latest());
        };
        let Some((t, m)) = self.cell.look() else {
            return Ok(None);
        };
        let t = t.table();
        // Preflight table framing (entry count + every entry's key-len, key, value-len) and every
        // known value length before allocating a single byte. Do not abandon framing preflight when
        // an entry returns `encoded_len() == None`.
        let count_u32 = u32::try_from(t.len()).map_err(|_| crate::CallError::OutOfMemory)?;
        let mut min_bytes = 4usize;
        if min_bytes > lim {
            return Err(crate::CallError::OutOfMemory);
        }
        let mut all_known = true;
        for (k, v) in t.iter() {
            let _ = u32::try_from(k.len()).map_err(|_| crate::CallError::OutOfMemory)?;
            min_bytes = min_bytes
                .checked_add(4)
                .and_then(|x| x.checked_add(k.len()))
                .and_then(|x| x.checked_add(4))
                .ok_or(crate::CallError::OutOfMemory)?;
            match v.encoded_len() {
                Some(vlen) => {
                    let _ = u32::try_from(vlen).map_err(|_| crate::CallError::OutOfMemory)?;
                    min_bytes = min_bytes.checked_add(vlen).ok_or(crate::CallError::OutOfMemory)?;
                }
                None => {
                    all_known = false;
                }
            }
            if min_bytes > lim {
                return Err(crate::CallError::OutOfMemory);
            }
        }
        let mut enc = crate::kind::BoundedEncoder::with_limit(lim);
        if all_known {
            enc.reserve_hint(min_bytes)?;
        }
        enc.write_u32(count_u32)?;
        for (k, v) in t.iter() {
            let klen = u32::try_from(k.len()).map_err(|_| crate::CallError::OutOfMemory)?;
            enc.write_u32(klen)?;
            enc.write_bytes(k)?;
            let len_pos = enc.len();
            enc.write_u32(0)?;
            let val_start = enc.len();
            // Fail closed without calling unbounded `v.to_bytes()` if an entry's manual Codec
            // provides neither `encoded_len()` nor a streaming `encode_bounded(...)`.
            if !v.encode_bounded(&mut enc)? {
                return Err(crate::CallError::OutOfMemory);
            }
            let val_len = enc
                .len()
                .checked_sub(val_start)
                .and_then(|n| u32::try_from(n).ok())
                .ok_or(crate::CallError::OutOfMemory)?;
            enc.patch_u32(len_pos, val_len)?;
        }
        Ok(Some((m, Bytes::new(enc.into_vec()))))
    }
    fn meta(&self) -> Option<Meta> {
        self.cell.meta()
    }
    fn order_seq(&self) -> u64 {
        self.cell.order_seq()
    }
    fn add_order_seq_watcher(&self) {
        self.cell.add_order_seq_watcher();
    }
    fn remove_order_seq_watcher(&self) {
        self.cell.remove_order_seq_watcher();
    }
    fn publish(&self, _b: &[u8], _c: Option<Cause>) -> Result<(), DecodeError> {
        Err(DecodeError("tables are written per entry".into()))
    }
    fn notifier(&self) -> Arc<Notify> {
        self.cell.notifier().clone()
    }
    fn table(&self) -> Option<&dyn ErasedTable> {
        Some(self)
    }
}
