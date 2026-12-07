# mini2 - Micro-Redis

 `main.rs` -- Reads the `--port` flag , binds the listener, and calls `serve`.

 `server.rs` -- Library root. Declares the modules and runs the accept loop: one tokio task per client.

 `frame.rs` -- RESP2 layer: the `Frame` type, an incremental parser, and the encoder.

 `connection.rs` -- The loop for one client: read bytes, parse requests, run them, write replies.

 `commands.rs` -- Turns a request into a command, checks the arguments, and builds the reply.

 `db.rs` -- The 16 databases, the value types, and the blocking-pop (`BLPOP`/`BRPOP`).



### 1. Build

```bash
cargo build --release
```

### 2. Start the server

```bash
cargo run --release -- --port 6380
```

Without `--port` it automatically listens on 6379.

### 3. Example of redis-cli commmands on other terminal 

```bash
redis-cli -p 6380 PING                  # PONG
redis-cli -p 6380 SET a 1
redis-cli -p 6380 GET a                 # "1"
redis-cli -p 6380 -n 1 SET k v          # -n sends SELECT 1 first
redis-cli -p 6380 -n 1 GET k            # "v"
redis-cli -p 6380 GET k                 # (nil): this is database 0
```


### 4. Blocking commands using two terminals

Terminal A (hangs until something arrives):

```bash
redis-cli -p 6380 BLPOP jobs 0
```

Terminal B:

```bash
redis-cli -p 6380 RPUSH jobs hello
```

Terminal A immediately prints `1) jobs` and `2) hello` and exits. 

```bash
redis-cli -p 6380 BLPOP jobs 2          # (nil) after 2 seconds
redis-cli -p 6380 BLPOP a b c 0         # waits on three keys; a push to any one wakes it
```

Start two `BLPOP jobs 0` clients, then push two elements: the client that started
waiting first gets the first element. Terminate on a waiting client and push
again, the element would still be kept.

### 5. Run the tests

```bash
cargo test
```

### Supported commands

1. `PING [message]` | `+PONG`, or the message as a bulk string. Never takes a database lock (exempt from linearizability).
3. `SELECT index` | Chooses database 0 to 15 (default 0). Only allowed as the first command of a session; later calls return an error.
5.  `GET key` | The string value, or nil. `WRONGTYPE` if the key holds a list or set. 
6.  `SET key value` |Overwrites any existing value, including a list. 
7.  `EXISTS key [key ...]` | How many of the keys exist. A key repeated in the arguments is counted each time. 
8. `LPUSH` / `RPUSH key element [element ...]` | Pushes to the head or tail and returns the new length. `LPUSH k a b c` gives the list `c b a`. 
9.  `BLPOP` / `BRPOP key [key ...] timeout` | Pops from the head or tail of the first non-empty list, checking keys in the order given. Replies with `[key, value]`. Blocks if all are empty. **At most 5 keys.** The timeout is a float in seconds; `0` waits forever; a timeout replies with a null array. 
10. `SADD key member [member ...]` | Adds members to a set and returns how many were new. 
11. `INCR key` | Adds one to an integer string (missing key counts as 0) and returns the new value.  


## Linearizability 

Every command takes its database's lock once, does all
of its work, and releases it. So each command happens at a single moment (while it
holds the lock), and commands on the same database are totally ordered. Commands on
different databases never interact, and no command ever needs two locks, so there
are no deadlocks. The lock is held only for short in-memory work and is never held
across an `.await`.

**Blocking commands** :

1. **Check and register are atomic.** `BLPOP` looks at its keys and, if all are empty,
   registers as a waiter in the same lock hold that pushes use. A push cannot slip in
   between, so a wake-up cannot be missed.
   
   Functions: `Server::blocking_pop` (takes the lock with `Server::lock`, tries
   `DbState::pop` on each key in order, then registers with `DbState::add_waiter`).

   
2. **Pushes hand elements over directly.** After a push stores its elements (and
   remembers the length to return), it gives elements to waiting clients, still under
   the lock. The blocked pop takes effect at the moment of the push that supplied its
   element. A non-empty list therefore never has waiters, so a new `BLPOP` can never
   jump ahead of a client that was already waiting.
   
   Functions: `DbState::push` (stores the elements, then calls `DbState::serve_waiters`,
   which takes each element with `DbState::pop_list` and sends it through the waiter's channel).

   
3. **First come, first served.** Each key has a queue of waiters. The oldest one is served first.
   `BLPOP` takes from the head and `BRPOP` from the tail, whichever the waiter asked for.


   Functions: `DbState::add_waiter` (adds the waiter id to the end of each key's queue),
   `DbState::serve_waiters` (serves the oldest id first), `DbState::pop_list` (takes from the
   head or tail depending on the waiter's `front` flag); the `BLPOP`/`BRPOP` arm of `execute`
   in `commands.rs` sets that direction.

   
4. **A client waiting on several keys is served once.** It owns a single channel
   but is listed in the queue of each key. When it is served, it is removed from all
   its other queues in the same step.

   
   Functions: `DbState::add_waiter` (one channel, one id listed in every key's queue),
   `DbState::serve_waiters`, `DbState::unqueue` and `DbState::remove_waiter` (remove the id
   from the other queues).

   
5. **Timeout race.** If the timeout fires just as a push delivers an element, the
   client takes the lock, unregisters itself, and only then looks in its channel.
   After it is unregistered nobody can deliver to it, so the answer is final: the
   element is returned instead of being lost.

   
   Functions: `Server::blocking_pop` (waits with `tokio::time::timeout`, then takes the lock,
   calls `DbState::remove_waiter`, and checks the channel with `try_recv`); `parse_timeout`
   in `commands.rs` turns the timeout argument into a duration (or "wait forever").

   
6. **Disconnects.** While a command runs, the connection task keeps watching the
   socket. If the client leaves, the waiting command is dropped and a small guard
   removes the waiter. If an element was already delivered but never read, it is put
   back at the end it came from and offered to the next waiter.

   
   Functions: `handle` in `connection.rs` (`tokio::select!` keeps reading the socket while
   a command runs); the `Drop` implementation of `WaitGuard` in `db.rs`, which calls
   `DbState::remove_waiter`, `DbState::restore` and `DbState::serve_waiters`.




## Pipelining (Multiplexing)

- The connection keeps a byte buffer, parses every complete request in it, and
  answers them in order. A request that arrived only partly waits for more bytes.
- Replies always come back in the order the commands were sent, because one task
  handles one connection one command at a time.
- If a blocking command is in the middle of a pipeline, the commands behind it wait
  until it finishes, as in real Redis. Their bytes stay in the buffer and are not lost.
- Pipelining does not make a group of commands atomic: another client's command can run
  between two commands of the same pipeline. Only each single command is atomic.
-  `handle` in `connection.rs` (keeps the buffer, walks it with the
  `pos` offset, drops handled bytes with `buf.drain`, runs each request in order and writes
  each reply); `parse` in `frame.rs` (returns `None` for a partly received request, with the
  helpers `parse_at` and `read_line`); `parse_command` and `execute` in `commands.rs`
  (turn a request into a reply); `Frame::encode` in `frame.rs` (writes the reply bytes);
  `serve` in `server.rs` (one task per connection).
```
# Send three commands in one write, using RESP arrays
printf '*1\r\n$4\r\nPING\r\n*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\n1\r\n*2\r\n$3\r\nGET\r\n$1\r\nk\r\n' | nc -q1 127.0.0.1 6380
```

## Atomicity 
### 2 commands are implemented 
- **`SADD key member`** returns 1 only to the client that actually added the member.When many clients add the same member, exactly one gets 1 as return value and owns it.
  
- **`INCR key`** reads, adds one and writes back under the lock, so concurrent increments
  never lose an update and no two clients ever receive the same value. A non-integer
  value gives `ERR value is not an integer or out of range`, and overflow is reported instead of wrapping.

  ```
redis-cli -p 6380 incr counter          # (integer) 1
redis-cli -p 6380 incr counter          # (integer) 2
redis-cli -p 6380 get counter           # "2"
redis-cli -p 6380 set s hello
redis-cli -p 6380 incr s                # error: value is not an integer
redis-cli -p 6380 rpush l x
redis-cli -p 6380 incr l                # WRONGTYPE
redis-cli -p 6380 set big 9223372036854775807
redis-cli -p 6380 incr big              # error: increment would overflow
  ```


