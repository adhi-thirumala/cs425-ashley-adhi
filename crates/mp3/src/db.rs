use crate::error::{DKVSError, Result};
use crate::types::{Entry, kv::GetResponse};
use bytes::Bytes;
use tokio::task::yield_now;
use turso::{Builder, Database, transaction::TransactionBehavior};

static SCHEMA: &str = "CREATE TABLE IF NOT EXISTS kv (
    key TEXT PRIMARY KEY,
    value BLOB NOT NULL,
    time INT NOT NULL,
    last_ip TEXT NOT NULL,
    last_port INT NOT NULL
);";

static PUT: &str = "INSERT INTO kv (key, value, time, last_ip, last_port) VALUES (?1, ?2, ?3, ?4, ?5) 
    ON CONFLICT (key) DO UPDATE
    SET value = excluded.value, time = excluded.time, last_ip = excluded.last_ip, last_port = excluded.last_port
    WHERE (excluded.time, excluded.last_ip, excluded.last_port) > (kv.time, kv.last_ip, kv.last_port);";

static GET: &str = "SELECT time, last_ip, last_port, value FROM kv WHERE key = ?1;";
static GET_ALL_KEYS: &str = "SELECT key FROM kv";
static GET_TIME: &str = "SELECT time, last_ip, last_port FROM kv WHERE key = ?1;";
static CLEAR: &str = "DELETE FROM kv";

macro_rules! concurrent {
  ($db: expr, $sql: expr, $params: expr) => {
    loop {
      let mut conn = $db.connect()?;
      conn.pragma_update("synchronous", "OFF").await?;
      conn.pragma_update("temp_store", "MEMORY").await?;
      let tx = conn
        .transaction_with_behavior(TransactionBehavior::Concurrent)
        .await?;
      let res = match tx.execute($sql, $params).await {
        Ok(_) => tx.commit().await,
        Err(e) => Err(e),
      };
      match res {
        Ok(()) => return Ok(()),
        Err(e) if is_retryable(&e) => yield_now().await,
        Err(e) => return Err(e.into()),
      }
    }
  };
}

#[derive(Clone)]
pub struct Store {
  db: Database,
}

impl Store {
  pub async fn new(file_name: &str) -> Self {
    let db = Builder::new_local(file_name)
      .with_io("io_uring") //twk
      .build()
      .await
      .expect("failed to make database");
    let conn = db.connect().expect("failed to connect to database");
    conn
      .pragma_update("journal_mode", "'mvcc'")
      .await
      .expect("failed to set mvcc");
    conn
      .execute(SCHEMA, ())
      .await
      .expect("failed to initialize schema");
    Self { db }
  }

  /// only put if timestamp is bigger? - requires mut bc of transaction concurrent
  pub async fn put(&self, key: &str, entry: &Entry) -> Result<()> {
    concurrent!(
      self.db,
      PUT,
      (
        key,
        &entry.value[..],
        entry.timestamp,
        &entry.addr[..],
        entry.port
      )
    );
  }

  pub async fn get(&self, key: &str, value: bool) -> Result<GetResponse> {
    let conn = self.db.connect()?;
    conn.pragma_update("synchronous", "OFF").await?;
    Ok(GetResponse {
      entry: conn
        .query(if value { GET } else { GET_TIME }, [key])
        .await?
        .next()
        .await?
        .map(|row| {
          let timestamp = row.get(0)?;
          let addr = row.get(1)?;
          let port = row.get(2)?;
          let value = if value {
            Bytes::from(row.get::<Vec<_>>(3)?)
          } else {
            Bytes::new()
          };
          Ok::<_, DKVSError>(Entry {
            value,
            timestamp,
            addr,
            port,
          })
        })
        .transpose()?,
    })
  }

  pub async fn get_all(&self) -> Result<Vec<String>> {
    let mut rows = self.db.connect()?.query(GET_ALL_KEYS, ()).await?;
    let mut keys = vec![];
    while let Some(row) = rows.next().await? {
      keys.push(row.get(0)?)
    }
    Ok(keys)
  }

  pub async fn clear(&self) -> Result<()> {
    concurrent!(self.db, CLEAR, ());
  }
}

fn is_retryable(e: &turso::Error) -> bool {
  matches!(e, turso::Error::Busy(_) | turso::Error::BusySnapshot(_))
    || matches!(e, turso::Error::Error(msg) if msg == "Write-write conflict")
}
