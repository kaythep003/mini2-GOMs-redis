
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};

pub const NUM_DBS: usize = 16;

pub enum Value {
    Str(Vec<u8>),
    List(VecDeque<Vec<u8>>),
}


#[derive(Debug, PartialEq, Eq)]
pub struct WrongType;

#[derive(Default)]
pub struct DbState {
    pub data: HashMap<Vec<u8>, Value>,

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
        let entry = self
            .data
            .entry(key)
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
                Ok(list.len())
            }
            Value::Str(_) => Err(WrongType),
        }
    }
}

pub struct Server {
    dbs: Vec<Mutex<DbState>>,
}

impl Server {
    pub fn new() -> Arc<Server> {
        let dbs = (0..NUM_DBS).map(|_| Mutex::new(DbState::default())).collect();
        Arc::new(Server { dbs })
    }


    pub fn lock(&self, index: usize) -> MutexGuard<'_, DbState> {

        self.dbs[index].lock().unwrap()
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
        // SET overwrites a list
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
}