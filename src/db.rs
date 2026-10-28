use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::oneshot;

pub const NUM_DBS: usize = 16;


pub type Delivery = (Vec<u8>, Vec<u8>);

pub enum Value {
    Str(Vec<u8>),
    List(VecDeque<Vec<u8>>),
}

#[derive(Debug, PartialEq, Eq)]
pub struct WrongType;


struct Waiter {
    tx: oneshot::Sender<Delivery>,
    front: bool,
    keys: Vec<Vec<u8>>,
}

#[derive(Default)]
pub struct DbState {
    pub data: HashMap<Vec<u8>, Value>,
    queues: HashMap<Vec<u8>, VecDeque<u64>>,
    waiters: HashMap<u64, Waiter>,
    next_waiter_id: u64,
}

impl DbState {
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, WrongType> {
        match self.data.get(key) {
            None => Ok(None),
            Some(Value::Str(s)) => Ok(Some(s.clone())),
            Some(Value::List(_)) => Err(WrongType),
        }
    }

    pub fn set(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.data.insert(key, Value::Str(value));
    }

    pub fn exists(&self, key: &[u8]) -> bool {
        self.data.contains_key(key)
    }

    pub fn push(
        &mut self,
        key: Vec<u8>,
        elems: Vec<Vec<u8>>,
        front: bool,
    ) -> Result<usize, WrongType> {
        let len = {
            let entry = self
                .data
                .entry(key.clone())
                .or_insert_with(|| Value::List(VecDeque::new()));
            match entry {
                Value::List(list) => {
                    for e in elems {
                        if front {
                            list.push_front(e);
                        } else {
                            list.push_back(e);
                        }
                    }
                    list.len()
                }
                Value::Str(_) => return Err(WrongType),
            }
        };

        self.serve_waiters(&key);
        Ok(len)
    }


    pub fn pop(&mut self, key: &[u8], front: bool) -> Result<Option<Vec<u8>>, WrongType> {
        match self.data.get(key) {
            None => return Ok(None),
            Some(Value::Str(_)) => return Err(WrongType),
            Some(Value::List(_)) => {}
        }
        Ok(self.pop_list(key, front))
    }

    fn pop_list(&mut self, key: &[u8], front: bool) -> Option<Vec<u8>> {
        let list = match self.data.get_mut(key) {
            Some(Value::List(l)) => l,
            _ => return None,
        };
        let v = if front { list.pop_front() } else { list.pop_back() };
        let now_empty = list.is_empty();
        if now_empty {
            self.data.remove(key);
        }
        v
    }


    fn restore(&mut self, key: &[u8], value: Vec<u8>, front: bool) {
        let entry = self
            .data
            .entry(key.to_vec())
            .or_insert_with(|| Value::List(VecDeque::new()));

        if let Value::List(list) = entry {
            if front {
                list.push_front(value);
            } else {
                list.push_back(value);
            }
        }
    }

    fn add_waiter(&mut self, keys: &[Vec<u8>], front: bool, tx: oneshot::Sender<Delivery>) -> u64 {
        let id = self.next_waiter_id;
        self.next_waiter_id += 1;
        for k in keys {
            self.queues.entry(k.clone()).or_default().push_back(id);
        }
        self.waiters.insert(
            id,
            Waiter {
                tx,
                front,
                keys: keys.to_vec(),
            },
        );
        id
    }

    /// Forget a waiter everywhere. Does nothing if it was already served.
    fn remove_waiter(&mut self, id: u64) {
        if let Some(w) = self.waiters.remove(&id) {
            self.unqueue(id, &w.keys);
        }
    }

    fn unqueue(&mut self, id: u64, keys: &[Vec<u8>]) {
        for k in keys {
            if let Some(q) = self.queues.get_mut(k.as_slice()) {
                q.retain(|&x| x != id);
                if q.is_empty() {
                    self.queues.remove(k.as_slice());
                }
            }
        }
    }

    fn serve_waiters(&mut self, key: &[u8]) {
        loop {
            let has_items = matches!(self.data.get(key), Some(Value::List(l)) if !l.is_empty());
            if !has_items {
                break;
            }
            let id = match self.queues.get_mut(key).and_then(|q| q.pop_front()) {
                Some(id) => id,
                None => break,
            };
            let Some(waiter) = self.waiters.remove(&id) else {
                continue; // stale id
            };
            self.unqueue(id, &waiter.keys);
            if waiter.tx.is_closed() {
                continue; // client already gone; try the next one
            }
            let Some(value) = self.pop_list(key, waiter.front) else {
                break;
            };
            if let Err((_, value)) = waiter.tx.send((key.to_vec(), value)) {
                // Receiver vanished between the check and the send.
                self.restore(key, value, waiter.front);
            }
        }
        if self.queues.get(key).map_or(false, |q| q.is_empty()) {
            self.queues.remove(key);
        }
    }
}

pub struct Server {
    dbs: Vec<Mutex<DbState>>, // always NUM_DBS long
}

struct WaitGuard<'a> {
    server: &'a Server,
    db: usize,
    id: u64,
    front: bool,
    rx: oneshot::Receiver<Delivery>,
    done: bool,
}

impl Drop for WaitGuard<'_> {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        let mut state = self.server.lock(self.db);
        state.remove_waiter(self.id);
        // We hold the lock and are no longer registered, so nothing can be
        // sent to us anymore: try_recv gives a definitive answer.
        if let Ok((key, value)) = self.rx.try_recv() {
            state.restore(&key, value, self.front);
            state.serve_waiters(&key);
        }
    }
}

impl Server {
    pub fn new() -> Arc<Server> {
        let dbs = (0..NUM_DBS).map(|_| Mutex::new(DbState::default())).collect();
        Arc::new(Server { dbs })
    }


    pub fn lock(&self, index: usize) -> MutexGuard<'_, DbState> {
        self.dbs[index].lock().unwrap()
    }

    pub async fn blocking_pop(
        &self,
        db: usize,
        keys: &[Vec<u8>],
        front: bool,
        timeout: Option<Duration>,
    ) -> Result<Option<Delivery>, WrongType> {

        let mut guard = {
            let mut state = self.lock(db);
            for key in keys {
                if let Some(v) = state.pop(key, front)? {
                    return Ok(Some((key.clone(), v)));
                }
            }
            let (tx, rx) = oneshot::channel();
            let id = state.add_waiter(keys, front, tx);
            WaitGuard {
                server: self,
                db,
                id,
                front,
                rx,
                done: false,
            }
        };

        let received = match timeout {
            None => (&mut guard.rx).await.ok(),
            Some(d) => match tokio::time::timeout(d, &mut guard.rx).await {
                Ok(r) => r.ok(),
                Err(_elapsed) => None,
            },
        };
        if let Some(delivery) = received {
            guard.done = true;
            return Ok(Some(delivery));
        }


        let late = {
            let mut state = self.lock(db);
            state.remove_waiter(guard.id);
            guard.rx.try_recv().ok()
        };
        guard.done = true;
        Ok(late)
    }
}

