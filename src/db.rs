use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::oneshot;

pub const NUM_DBS: usize = 16;


pub type Delivery = (Vec<u8>, Vec<u8>);

pub enum Value {
    Str(Vec<u8>),
    List(VecDeque<Vec<u8>>),
    Set(HashSet<Vec<u8>>),
}


#[derive(Debug, PartialEq, Eq)]
pub struct WrongType;


#[derive(Debug, PartialEq, Eq)]
pub enum IncrError {
    WrongType,
    NotInteger,
    Overflow,
}


fn parse_canonical_i64(bytes: &[u8]) -> Option<i64> {
    let s = std::str::from_utf8(bytes).ok()?;
    let n: i64 = s.parse().ok()?;
    if n.to_string() == s {
        Some(n)
    } else {
        None
    }
}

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
            Some(_) => Err(WrongType), // list or set
        }
    }

    pub fn set(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.data.insert(key, Value::Str(value));
    }

    pub fn exists(&self, key: &[u8]) -> bool {
        self.data.contains_key(key)
    }

    pub fn sadd(&mut self, key: Vec<u8>, members: Vec<Vec<u8>>) -> Result<usize, WrongType> {
        let entry = self
            .data
            .entry(key)
            .or_insert_with(|| Value::Set(HashSet::new()));
        match entry {
            Value::Set(set) => Ok(members.into_iter().filter(|m| set.insert(m.clone())).count()),
            _ => Err(WrongType),
        }
    }


    pub fn incr(&mut self, key: &[u8]) -> Result<i64, IncrError> {
        let current = match self.data.get(key) {
            None => 0,
            Some(Value::Str(s)) => parse_canonical_i64(s).ok_or(IncrError::NotInteger)?,
            Some(_) => return Err(IncrError::WrongType),
        };
        let next = current.checked_add(1).ok_or(IncrError::Overflow)?;
        self.data
            .insert(key.to_vec(), Value::Str(next.to_string().into_bytes()));
        Ok(next)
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
                _ => return Err(WrongType),
            }
        };

        self.serve_waiters(&key);
        Ok(len)
    }

    pub fn pop(&mut self, key: &[u8], front: bool) -> Result<Option<Vec<u8>>, WrongType> {
        match self.data.get(key) {
            None => return Ok(None),
            Some(Value::List(_)) => {}
            Some(_) => return Err(WrongType),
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
    dbs: Vec<Mutex<DbState>>,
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

#[cfg(test)]
mod tests {
    use super::*;

    fn v(s: &str) -> Vec<u8> {
        s.as_bytes().to_vec()
    }

    #[test]
    fn lpush_inserts_one_by_one() {
        let mut db = DbState::default();
        assert_eq!(db.push(v("k"), vec![v("1"), v("2"), v("3")], true), Ok(3));
        match db.data.get(&v("k")[..]) {
            Some(Value::List(l)) => {
                let items: Vec<_> = l.iter().cloned().collect();
                assert_eq!(items, vec![v("3"), v("2"), v("1")]);
            }
            _ => panic!("expected list"),
        }
    }

    #[test]
    fn rpush_appends_in_order() {
        let mut db = DbState::default();
        db.push(v("k"), vec![v("1"), v("2")], false).unwrap();
        assert_eq!(db.push(v("k"), vec![v("3")], false), Ok(3));
        match db.data.get(&v("k")[..]) {
            Some(Value::List(l)) => {
                let items: Vec<_> = l.iter().cloned().collect();
                assert_eq!(items, vec![v("1"), v("2"), v("3")]);
            }
            _ => panic!("expected list"),
        }
    }

    #[test]
    fn wrong_types() {
        let mut db = DbState::default();
        db.set(v("s"), v("x"));
        assert_eq!(db.push(v("s"), vec![v("a")], true), Err(WrongType));
        db.push(v("l"), vec![v("a")], true).unwrap();
        assert_eq!(db.get(b"l"), Err(WrongType));
        db.set(v("l"), v("str"));
        assert_eq!(db.get(b"l"), Ok(Some(v("str"))));
    }

    #[test]
    fn databases_are_independent() {
        let server = Server::new();
        server.lock(0).set(v("k"), v("zero"));
        assert!(!server.lock(1).exists(b"k"));
        assert!(server.lock(0).exists(b"k"));
    }

    #[test]
    fn pop_removes_empty_list() {
        let mut db = DbState::default();
        db.push(v("l"), vec![v("a")], false).unwrap();
        assert_eq!(db.pop(b"l", true), Ok(Some(v("a"))));
        assert!(!db.exists(b"l"));
        assert_eq!(db.pop(b"l", true), Ok(None));
    }

    #[test]
    fn sadd_counts_only_new_members() {
        let mut db = DbState::default();
        assert_eq!(db.sadd(v("s"), vec![v("a"), v("b"), v("a")]), Ok(2));
        assert_eq!(db.sadd(v("s"), vec![v("a"), v("c")]), Ok(1));
        db.set(v("str"), v("x"));
        assert_eq!(db.sadd(v("str"), vec![v("a")]), Err(WrongType));
        assert_eq!(db.get(b"s"), Err(WrongType)); // GET on a set
        assert_eq!(db.pop(b"s", true), Err(WrongType)); // list pop on a set
    }

    #[test]
    fn incr_rules() {
        let mut db = DbState::default();
        assert_eq!(db.incr(b"n"), Ok(1));
        assert_eq!(db.incr(b"n"), Ok(2));
        assert_eq!(db.get(b"n"), Ok(Some(v("2"))));
        db.set(v("bad"), v("abc"));
        assert_eq!(db.incr(b"bad"), Err(IncrError::NotInteger));
        db.set(v("plus"), v("+5"));
        assert_eq!(db.incr(b"plus"), Err(IncrError::NotInteger));
        db.set(v("max"), v("9223372036854775807"));
        assert_eq!(db.incr(b"max"), Err(IncrError::Overflow));
        db.push(v("l"), vec![v("a")], true).unwrap();
        assert_eq!(db.incr(b"l"), Err(IncrError::WrongType));
    }

    #[tokio::test]
    async fn blocked_pop_is_served_by_push() {
        let server = Server::new();
        let s2 = Arc::clone(&server);
        let h = tokio::spawn(async move { s2.blocking_pop(0, &[v("l")], true, None).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(server.lock(0).push(v("l"), vec![v("x")], false), Ok(1));
        assert_eq!(h.await.unwrap(), Ok(Some((v("l"), v("x")))));
        let state = server.lock(0);
        assert!(!state.exists(b"l"));
        assert!(state.waiters.is_empty() && state.queues.is_empty());
    }

    #[tokio::test]
    async fn timeout_unregisters_waiter() {
        let server = Server::new();
        let r = server
            .blocking_pop(0, &[v("a"), v("b")], true, Some(Duration::from_millis(50)))
            .await;
        assert_eq!(r, Ok(None));
        let state = server.lock(0);
        assert!(state.waiters.is_empty() && state.queues.is_empty());
    }

    #[tokio::test]
    async fn cancelled_waiter_is_cleaned_up() {
        let server = Server::new();
        let s2 = Arc::clone(&server);
        let h = tokio::spawn(async move {
            s2.blocking_pop(0, &[v("a"), v("b")], true, None).await
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        h.abort();
        tokio::time::sleep(Duration::from_millis(50)).await;
        {
            let state = server.lock(0);
            assert!(state.waiters.is_empty() && state.queues.is_empty());
        }

        server.lock(0).push(v("a"), vec![v("x")], false).unwrap();
        assert!(server.lock(0).exists(b"a"));
    }
}