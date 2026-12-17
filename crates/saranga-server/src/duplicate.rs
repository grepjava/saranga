//! Duplicate detection: per address, the last `id-cache-size` duplicate IDs
//! seen (`_AMQ_DUPL_ID`). Ported from `PersistentDuplicateIDCache` and
//! `InMemoryDuplicateIDCache`; with `persist-id-cache` each ID is a
//! `DUPLICATE_ID` record in the message journal, deleted when the ID falls
//! out of the cache.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use saranga_buffer::{PropertyValue, SimpleString};
use saranga_message::CoreMessage;
use saranga_storage::RecordCodec;
use saranga_storage::codec::DuplicateIdEncoding;

use crate::message::HDR_DUPLICATE_DETECTION_ID;
use crate::storage::{Storage, StoreResult, ids};

/// `Message.getDuplicateIDBytes`: a string ID as its `SimpleString` bytes,
/// a byte array as it is.
pub fn duplicate_id_bytes(message: &CoreMessage) -> Option<Vec<u8>> {
    match message.properties.get_str(HDR_DUPLICATE_DETECTION_ID)? {
        PropertyValue::String(s) => Some(s.as_bytes().to_vec()),
        PropertyValue::Bytes(b) => Some(b.clone()),
        _ => None,
    }
}

/// One address's cache: a ring of `size` slots, each holding an ID and its
/// journal record.
pub struct DuplicateIdCache {
    address: String,
    size: usize,
    /// ID to its slot.
    index: HashMap<Vec<u8>, usize>,
    slots: Vec<Option<(Vec<u8>, i64)>>,
    /// The next slot to fill.
    pos: usize,
    /// IDs taken by sends not yet done, with how many: they count as
    /// present, but take no slot until the send succeeds.
    reserved: HashMap<Vec<u8>, usize>,
    /// `None` for an in-memory cache.
    storage: Option<Arc<Storage>>,
}

impl DuplicateIdCache {
    pub fn new(address: &str, size: usize, storage: Option<Arc<Storage>>) -> Self {
        Self {
            address: address.to_owned(),
            size,
            index: HashMap::new(),
            slots: Vec::new(),
            pos: 0,
            reserved: HashMap::new(),
            storage,
        }
    }

    pub fn address(&self) -> &str {
        &self.address
    }

    /// Whether duplicate detection is on: a cache of size 0 is Artemis's
    /// `NoOpDuplicateIDCache`, for which no ID is ever a duplicate.
    pub fn is_enabled(&self) -> bool {
        self.size > 0
    }

    /// Whether IDs are journaled: a cache of size 0 journals nothing
    /// ([`Self::store_tx`]), so a transaction holding only its ID has no
    /// record to commit.
    pub fn is_persistent(&self) -> bool {
        self.storage.is_some() && self.size > 0
    }

    /// Whether the cache has a journal: [`Self::load`] deletes there the
    /// records it does not keep, all of them for a cache of size 0.
    pub fn has_storage(&self) -> bool {
        self.storage.is_some()
    }

    /// Whether the ID is held, or taken by a send not yet done. A cache of
    /// size 0 holds nothing (`NoOpDuplicateIDCache`).
    pub fn contains(&self, id: &[u8]) -> bool {
        self.size > 0 && (self.index.contains_key(id) || self.reserved.contains_key(id))
    }

    /// Takes an ID for a send under way: another send of it is a duplicate
    /// from now on, but nothing leaves the cache until [`Self::confirm`].
    pub fn reserve(&mut self, id: &[u8]) {
        if self.size == 0 {
            return;
        }
        *self.reserved.entry(id.to_vec()).or_default() += 1;
    }

    /// Gives back an ID [`Self::reserve`] took, for a send that failed.
    pub fn release(&mut self, id: &[u8]) {
        self.take_reserved(id);
    }

    fn take_reserved(&mut self, id: &[u8]) -> bool {
        let Some(n) = self.reserved.get_mut(id) else {
            return false;
        };
        *n -= 1;
        if *n == 0 {
            self.reserved.remove(id);
        }
        true
    }

    /// The send that reserved the ID succeeded: it takes its slot, unless
    /// [`Self::clear`] or [`Self::remove`] already removed the reservation.
    pub fn confirm(&mut self, id: Vec<u8>, record: i64) {
        if self.size == 0 {
            return;
        }
        if self.take_reserved(&id) {
            self.add_in_memory(id, record);
        } else if let Some(s) = &self.storage
            && let Err(e) = s.delete_record(record)
        {
            tracing::warn!("AMQ222055: Error on deleting duplicate cache: {e}");
        }
    }

    /// `load`: the IDs found in the journal, oldest first. Those beyond the
    /// cache size are deleted, in one transaction.
    pub fn load(&mut self, ids: Vec<(Vec<u8>, i64)>, next_id: impl Fn() -> i64) -> StoreResult<()> {
        let mut excess = ids.len().saturating_sub(self.size);
        let mut tx = None;
        for (id, record) in ids {
            if excess > 0 {
                excess -= 1;
                if let Some(s) = &self.storage {
                    let t = *tx.get_or_insert_with(&next_id);
                    s.delete_record_tx(t, record)?;
                }
                continue;
            }
            self.index.insert(id.clone(), self.slots.len());
            self.slots.push(Some((id, record)));
        }
        if let (Some(s), Some(t)) = (&self.storage, tx) {
            s.commit_unsynced(t, false)?;
        }
        self.pos = if self.slots.len() == self.size {
            0
        } else {
            self.slots.len()
        };
        Ok(())
    }

    /// `addToCacheInMemory`: takes the next slot, deleting the record of the
    /// ID it held.
    pub fn add_in_memory(&mut self, id: Vec<u8>, record: i64) {
        if self.size == 0 {
            return;
        }
        if self.pos < self.slots.len() {
            if let Some((old, old_record)) = self.slots[self.pos].take() {
                // The ID may be held again in a later slot: the index then
                // points there, and keeps it.
                if self.index.get(&old) == Some(&self.pos) {
                    self.index.remove(&old);
                }
                if let Some(s) = &self.storage
                    && let Err(e) = s.delete_record(old_record)
                {
                    tracing::warn!("AMQ222055: Error on deleting duplicate cache: {e}");
                }
            }
            self.index.insert(id.clone(), self.pos);
            self.slots[self.pos] = Some((id, record));
        } else {
            self.index.insert(id.clone(), self.pos);
            self.slots.push(Some((id, record)));
        }
        self.pos += 1;
        if self.pos == self.size {
            self.pos = 0;
        }
    }

    /// `deleteFromCache(id, tx)`: removes an ID (including any in-flight
    /// reservation) and, when persistent, deletes its record inside transaction
    /// `tx`. Returns `(removed, persistent)`.
    pub fn remove_in_tx(&mut self, id: &[u8], tx: i64) -> StoreResult<(bool, bool)> {
        let mut persistent = false;
        if let Some(&slot) = self.index.get(id)
            && let Some((_, record)) = self.slots[slot]
            && let Some(s) = &self.storage
        {
            s.delete_record_tx(tx, record)?;
            persistent = true;
        }
        let mut removed = self.reserved.remove(id).is_some();
        if let Some(slot) = self.index.remove(id) {
            self.slots[slot] = None;
            removed = true;
        }
        Ok((removed, persistent))
    }

    /// `deleteFromCache`: removes an ID (including any in-flight reservation)
    /// and deletes its record. False when it was not there.
    pub fn remove(&mut self, id: &[u8]) -> bool {
        let mut removed = self.reserved.remove(id).is_some();
        if let Some(slot) = self.index.remove(id) {
            if let Some((_, record)) = self.slots[slot].take()
                && let Some(s) = &self.storage
                && let Err(e) = s.delete_record(record)
            {
                tracing::warn!("AMQ222055: Error on deleting duplicate cache: {e}");
            }
            removed = true;
        }
        removed
    }

    /// `getMap`: the IDs held, oldest first, with their records.
    pub fn entries(&self) -> Vec<(Vec<u8>, i64)> {
        let n = self.slots.len();
        (0..n)
            .map(|i| (self.pos + i) % n.max(1))
            .filter_map(|i| self.slots[i].clone())
            .collect()
    }

    /// How many IDs it holds (`getMap().size()`).
    pub fn len(&self) -> usize {
        self.index.len()
    }

    pub fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    /// `clear`: every ID's record is deleted, in one transaction.
    pub fn clear(&mut self, next_id: impl Fn() -> i64) {
        let records: Vec<i64> = self.slots.iter().flatten().map(|(_, r)| *r).collect();
        self.slots.clear();
        self.index.clear();
        self.reserved.clear();
        self.pos = 0;
        let Some(s) = &self.storage else {
            return;
        };
        if records.is_empty() {
            return;
        }
        let tx = next_id();
        let written = records
            .into_iter()
            .try_for_each(|r| s.delete_record_tx(tx, r))
            .and_then(|()| s.commit_unsynced(tx, true));
        if let Err(e) = written {
            tracing::warn!("AMQ222055: Error on deleting duplicate cache: {e}");
        }
    }

    /// Journals a new ID inside transaction `tx` (`storeDuplicateIDTransactional`).
    /// A cache of size 0 journals nothing (`NoOpDuplicateIDCache`): it would
    /// never hold the ID, so nothing would delete its record.
    pub fn store_tx(&self, tx: i64, id: &[u8], record: i64) -> StoreResult<()> {
        let Some(s) = &self.storage else {
            return Ok(());
        };
        if self.size == 0 {
            return Ok(());
        }
        let body = DuplicateIdEncoding {
            address: SimpleString::from(self.address.as_str()),
            duplicate_id: id.to_vec(),
        }
        .encode();
        s.add_record_tx(tx, record, ids::DUPLICATE_ID, body)
    }
}

pub type CacheRef = Arc<Mutex<DuplicateIdCache>>;

pub fn lock(c: &CacheRef) -> MutexGuard<'_, DuplicateIdCache> {
    c.lock().unwrap_or_else(|e| e.into_inner())
}

/// An ID a transaction adds to its cache once it commits
/// (`AddDuplicateIDOperation`).
#[derive(Clone)]
pub struct PendingId {
    pub cache: CacheRef,
    pub id: Vec<u8>,
    pub record: i64,
}

impl std::fmt::Debug for PendingId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PendingId({})", self.record)
    }
}

impl PendingId {
    pub fn apply(self) {
        lock(&self.cache).confirm(self.id, self.record);
    }

    /// Holds the ID, already checked, as a duplicate: a prepared branch's
    /// after recovery, as it held it once prepared.
    pub fn reserve(&self) -> Reservation {
        lock(&self.cache).reserve(&self.id);
        Reservation {
            cache: self.cache.clone(),
            id: self.id.clone(),
            armed: true,
        }
    }

    /// Takes a committing transaction's IDs, each as a duplicate from now
    /// on, unless one is already held (by a send, or by another
    /// transaction that committed or is committing it): that ID is
    /// returned, and none is taken. The guards are dropped once
    /// [`Self::apply`] has given the IDs their slots, or when the commit's
    /// record could not be written.
    ///
    /// Every cache involved is locked, in one order, before any ID is
    /// checked: two transactions committing the same IDs in different
    /// orders cannot each take one and both fail on the other's.
    pub fn hold(ids: &[PendingId]) -> Result<Vec<Reservation>, Vec<u8>> {
        let key = |c: &CacheRef| Arc::as_ptr(c) as usize;
        let mut caches: Vec<&CacheRef> = ids.iter().map(|d| &d.cache).collect();
        caches.sort_by_key(|c| key(c));
        caches.dedup_by_key(|c| key(c));
        let mut guards: Vec<(usize, std::sync::MutexGuard<'_, DuplicateIdCache>)> =
            caches.iter().map(|c| (key(c), lock(c))).collect();
        let mut taken: Vec<(usize, &[u8])> = Vec::with_capacity(ids.len());
        for d in ids {
            let k = key(&d.cache);
            let g = &mut guards
                .iter_mut()
                .find(|(gk, _)| *gk == k)
                .expect("locked above")
                .1;
            if g.contains(&d.id) {
                // Nothing taken stays taken.
                for (k, id) in taken {
                    if let Some((_, g)) = guards.iter_mut().find(|(gk, _)| *gk == k) {
                        g.release(id);
                    }
                }
                return Err(d.id.clone());
            }
            g.reserve(&d.id);
            taken.push((k, &d.id));
        }
        drop(guards);
        Ok(ids
            .iter()
            .map(|d| Reservation {
                cache: d.cache.clone(),
                id: d.id.clone(),
                armed: true,
            })
            .collect())
    }
}

/// An ID [`PendingId::hold`] holds, given back when this is dropped.
pub struct Reservation {
    cache: CacheRef,
    id: Vec<u8>,
    armed: bool,
}

impl Reservation {
    /// Transfers ownership of the reservation to [`PendingId::apply`] so
    /// dropping this guard does not release it a second time.
    pub(crate) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl std::fmt::Debug for Reservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Reservation({})", String::from_utf8_lossy(&self.id))
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.armed {
            lock(&self.cache).release(&self.id);
        }
    }
}

/// The caches of every address (`PostOfficeImpl.duplicateIDCaches`).
pub struct DuplicateIdCaches {
    caches: Mutex<HashMap<String, CacheRef>>,
    default_size: usize,
    storage: Option<Arc<Storage>>,
}

impl DuplicateIdCaches {
    /// `storage` is set when IDs are journaled (persistence and
    /// `persist-id-cache` both on).
    pub fn new(default_size: i32, storage: Option<Arc<Storage>>) -> Self {
        Self {
            caches: Mutex::default(),
            default_size: default_size.max(0) as usize,
            storage,
        }
    }

    /// `duplicateIDCacheExists`.
    pub fn exists(&self, address: &str) -> bool {
        self.caches
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(address)
    }

    /// `deleteDuplicateCache`: the cache goes, and its records with it.
    pub fn delete(&self, address: &str, next_id: impl Fn() -> i64) {
        let removed = self
            .caches
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(address);
        if let Some(c) = removed {
            lock(&c).clear(next_id);
        }
    }

    /// `getDuplicateIDCache`: created on first use, sized by the address's
    /// `id-cache-size` or the broker's.
    pub fn get(&self, address: &str, size: Option<i32>) -> CacheRef {
        let mut caches = self.caches.lock().unwrap_or_else(|e| e.into_inner());
        caches
            .entry(address.to_owned())
            .or_insert_with(|| {
                let size = size.map_or(self.default_size, |s| s.max(0) as usize);
                Arc::new(Mutex::new(DuplicateIdCache::new(
                    address,
                    size,
                    self.storage.clone(),
                )))
            })
            .clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Two transactions committing the same two IDs in opposite orders:
    /// one of them gets both, never neither.
    #[test]
    fn crossed_holds_never_both_fail() {
        let a: CacheRef = Arc::new(Mutex::new(DuplicateIdCache::new("a", 100, None)));
        let b: CacheRef = Arc::new(Mutex::new(DuplicateIdCache::new("b", 100, None)));
        let pending = |c: &CacheRef, id: &[u8]| PendingId {
            cache: c.clone(),
            id: id.to_vec(),
            record: 1,
        };
        let one = vec![pending(&a, b"1"), pending(&b, b"2")];
        let two = vec![pending(&b, b"2"), pending(&a, b"1")];
        for _ in 0..20_000 {
            let barrier = Arc::new(std::sync::Barrier::new(2));
            let (b1, b2) = (barrier.clone(), barrier);
            let (o, t) = (one.clone(), two.clone());
            let h1 = std::thread::spawn(move || {
                b1.wait();
                PendingId::hold(&o).is_ok()
            });
            let h2 = std::thread::spawn(move || {
                b2.wait();
                PendingId::hold(&t).is_ok()
            });
            let (r1, r2) = (h1.join().unwrap(), h2.join().unwrap());
            assert!(r1 || r2, "both transactions failed");
            assert!(!lock(&a).contains(b"1") && !lock(&b).contains(b"2"));
        }
    }

    #[test]
    fn ring_evicts_the_oldest() {
        let mut c = DuplicateIdCache::new("a", 2, None);
        c.add_in_memory(b"1".to_vec(), 10);
        c.add_in_memory(b"2".to_vec(), 11);
        assert!(c.contains(b"1") && c.contains(b"2"));
        c.add_in_memory(b"3".to_vec(), 12);
        assert!(!c.contains(b"1"));
        assert!(c.contains(b"2") && c.contains(b"3"));
    }

    /// An ID held twice stays until its newer slot is evicted.
    #[test]
    fn an_id_held_twice_stays_until_its_newer_slot_goes() {
        let mut c = DuplicateIdCache::new("a", 3, None);
        c.add_in_memory(b"same".to_vec(), 1);
        c.add_in_memory(b"same".to_vec(), 2);
        c.add_in_memory(b"other".to_vec(), 3);
        c.add_in_memory(b"new".to_vec(), 4);
        assert!(c.contains(b"same"), "evicting the older slot dropped it");
        c.add_in_memory(b"newer".to_vec(), 5);
        assert!(!c.contains(b"same"));
        // The same ID replacing itself in its own slot is kept.
        let mut c = DuplicateIdCache::new("a", 1, None);
        c.add_in_memory(b"x".to_vec(), 1);
        c.add_in_memory(b"x".to_vec(), 2);
        assert!(c.contains(b"x"));
    }

    /// A reserved ID counts as present but takes no slot: giving it back
    /// leaves the cache as it was, confirming it takes the next slot.
    #[test]
    fn a_reservation_takes_a_slot_only_once_confirmed() {
        let mut c = DuplicateIdCache::new("a", 1, None);
        c.add_in_memory(b"1".to_vec(), 1);
        c.reserve(b"2");
        assert!(c.contains(b"1") && c.contains(b"2"));
        c.release(b"2");
        assert!(c.contains(b"1") && !c.contains(b"2"));
        c.reserve(b"2");
        c.reserve(b"2");
        c.release(b"2");
        assert!(c.contains(b"2"), "one of two reservations is left");
        c.confirm(b"2".to_vec(), 2);
        assert!(!c.contains(b"1") && c.contains(b"2"));
        assert_eq!(c.len(), 1);
    }

    #[test]
    fn clear_and_remove_drop_reserved_ids() {
        let mut c = DuplicateIdCache::new("a", 2, None);
        c.reserve(b"1");
        assert!(c.contains(b"1"));
        assert!(c.remove(b"1"));
        assert!(!c.contains(b"1"));
        c.confirm(b"1".to_vec(), 1);
        assert!(!c.contains(b"1"), "a removed reservation is not re-added");

        c.reserve(b"2");
        assert!(c.contains(b"2"));
        c.clear(|| 99);
        assert!(!c.contains(b"2"));
        c.confirm(b"2".to_vec(), 2);
        assert!(!c.contains(b"2"), "a cleared reservation is not re-added");
    }

    #[test]
    fn load_keeps_the_newest() {
        let mut c = DuplicateIdCache::new("a", 2, None);
        c.load(
            vec![(b"1".to_vec(), 1), (b"2".to_vec(), 2), (b"3".to_vec(), 3)],
            || 99,
        )
        .unwrap();
        assert!(!c.contains(b"1"));
        assert!(c.contains(b"2") && c.contains(b"3"));
        c.add_in_memory(b"4".to_vec(), 4);
        assert!(!c.contains(b"2") && c.contains(b"4"));
    }

    #[test]
    fn string_and_bytes_ids() {
        let mut m = CoreMessage::default();
        m.properties.insert(
            HDR_DUPLICATE_DETECTION_ID.into(),
            PropertyValue::String(SimpleString::from("ab")),
        );
        assert_eq!(duplicate_id_bytes(&m), Some(vec![b'a', 0, b'b', 0]));
        m.properties.insert(
            HDR_DUPLICATE_DETECTION_ID.into(),
            PropertyValue::Bytes(vec![1, 2]),
        );
        assert_eq!(duplicate_id_bytes(&m), Some(vec![1, 2]));
    }

    #[test]
    fn remove_in_tx_drops_reserved_and_stored_entries() {
        let cache: CacheRef = Arc::new(Mutex::new(DuplicateIdCache::new("a", 4, None)));
        {
            let mut c = lock(&cache);
            c.add_in_memory(b"k1".to_vec(), 1);
            assert!(c.contains(b"k1"));
            assert_eq!(c.remove_in_tx(b"k1", 10).unwrap(), (true, false));
            assert!(!c.contains(b"k1"));
            assert_eq!(c.remove_in_tx(b"k1", 11).unwrap(), (false, false));
        }

        // A pending ID whose reservation is removed in a transaction is not
        // re-added when its original transaction applies.
        let p = PendingId {
            cache: cache.clone(),
            id: b"k2".to_vec(),
            record: 2,
        };
        let mut held = PendingId::hold(std::slice::from_ref(&p)).unwrap();
        assert_eq!(lock(&cache).remove_in_tx(b"k2", 12).unwrap(), (true, false));
        assert!(!lock(&cache).contains(b"k2"));
        for r in &mut held {
            r.disarm();
        }
        p.apply();
        assert!(!lock(&cache).contains(b"k2"));
    }
}
