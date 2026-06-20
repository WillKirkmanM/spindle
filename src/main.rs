use std::collections::{HashSet, VecDeque};
use std::hash::Hash;
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

#[derive(Debug)]
pub struct DirtyBatch<K> {
    pub generation: u64,
    pub keys: Vec<K>,
}

#[derive(Debug)]
struct Inner<K> {
    generation: u64,
    closed: bool,
    pending: VecDeque<K>,
    present: HashSet<K>,
}

#[derive(Debug)]
pub struct Spindle<K> {
    inner: Mutex<Inner<K>>,
    dirty: Condvar,
    space: Condvar,
    capacity: Option<usize>,
}

impl<K> Spindle<K>
where
    K: Eq + Hash + Clone,
{
    pub fn new() -> Self {
        Self::with_capacity(None)
    }

    pub fn bounded(capacity: usize) -> Self {
        assert!(capacity > 0, "capacity must be greater than zero");
        Self::with_capacity(Some(capacity))
    }

    fn with_capacity(capacity: Option<usize>) -> Self {
        Self {
            inner: Mutex::new(Inner {
                generation: 0,
                closed: false,
                pending: VecDeque::new(),
                present: HashSet::new(),
            }),
            dirty: Condvar::new(),
            space: Condvar::new(),
            capacity,
        }
    }

    pub fn mark(&self, key: K) -> bool {
        let mut inner = self.inner.lock().unwrap();

        loop {
            if inner.closed {
                return false;
            }

            if inner.present.contains(&key) {
                return true;
            }

            if self
                .capacity
                .is_some_and(|capacity| inner.present.len() >= capacity)
            {
                inner = self.space.wait(inner).unwrap();
                continue;
            }

            let was_empty = inner.pending.is_empty();
            inner.present.insert(key.clone());
            inner.pending.push_back(key);

            if was_empty {
                inner.generation = inner.generation.wrapping_add(1);
                self.dirty.notify_all();
            } else {
                self.dirty.notify_one();
            }

            return true;
        }
    }

    pub fn mark_many<I>(&self, keys: I) -> usize
    where
        I: IntoIterator<Item = K>,
    {
        keys.into_iter().filter(|key| self.mark(key.clone())).count()
    }

    pub fn wait_dirty(&self) -> bool {
        let mut inner = self.inner.lock().unwrap();

        while inner.pending.is_empty() && !inner.closed {
            inner = self.dirty.wait(inner).unwrap();
        }

        !inner.pending.is_empty()
    }

    pub fn drain(&self) -> DirtyBatch<K> {
        self.drain_up_to(usize::MAX)
    }

    pub fn drain_up_to(&self, max: usize) -> DirtyBatch<K> {
        let mut inner = self.inner.lock().unwrap();
        let generation = inner.generation;
        let mut keys = Vec::new();

        for _ in 0..max {
            let Some(key) = inner.pending.pop_front() else {
                break;
            };

            inner.present.remove(&key);
            keys.push(key);
        }

        if !keys.is_empty() {
            self.space.notify_all();
        }

        DirtyBatch { generation, keys }
    }

    pub fn close(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.closed = true;
        self.dirty.notify_all();
        self.space.notify_all();
    }
}

impl<K> Default for Spindle<K>
where
    K: Eq + Hash + Clone,
{
    fn default() -> Self {
        Self::new()
    }
}

fn main() {
    let spindle = Arc::new(Spindle::bounded(64));
    let mut producers = Vec::new();

    for producer_id in 0..4 {
        let spindle = Arc::clone(&spindle);
        producers.push(thread::spawn(move || {
            for n in 0..25 {
                let key = format!("resource-{}", n % 8);
                spindle.mark(key);

                if n % 7 == 0 {
                    spindle.mark_many([
                        format!("producer-{producer_id}-summary"),
                        "shared-index".to_string(),
                    ]);
                }

                thread::sleep(Duration::from_millis(2));
            }
        }));
    }

    let drainer = {
        let spindle = Arc::clone(&spindle);
        thread::spawn(move || {
            while spindle.wait_dirty() {
                let batch = spindle.drain_up_to(10);

                if !batch.keys.is_empty() {
                    println!(
                        "generation {:02}: drained {:02} unique keys: {:?}",
                        batch.generation,
                        batch.keys.len(),
                        batch.keys
                    );
                }
            }

            let final_batch = spindle.drain();
            if !final_batch.keys.is_empty() {
                println!(
                    "generation {:02}: final drain {:02} unique keys: {:?}",
                    final_batch.generation,
                    final_batch.keys.len(),
                    final_batch.keys
                );
            }
        })
    };

    for producer in producers {
        producer.join().unwrap();
    }

    spindle.close();
    drainer.join().unwrap();
}
