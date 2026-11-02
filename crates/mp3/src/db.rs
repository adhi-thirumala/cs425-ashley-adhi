use crate::types::{Entry, kv::GetResponse};
use anyhow::Result;
use bytes::Bytes;
use tokio::task::yield_now;
use turso::{Builder, Database, transaction::TransactionBehavior};

static SCHEMA: &str = "CREATE TABLE IF NOT EXISTS kv (
    key TEXT PRIMARY KEY,
    value BLOB,
    time INT NOT NULL,
    last_ip TEXT NOT NULL,
    last_port INT NOT NULL
);";

static PUT: &str = "INSERT INTO kv (key, value, time, last_ip, last_port) VALUES (?1, ?2, ?3, ?4, ?5) 
    ON CONFLICT (key) DO UPDATE
    SET value = excluded.value, time = excluded.time, last_ip = excluded.last_ip, last_port = excluded.last_port
    WHERE (excluded.time, excluded.last_ip, excluded.last_port) > (kv.time, kv.last_ip, kv.last_port);";

static GET: &str = "SELECT (value, time, last_ip, last_port) FROM kv WHERE key = ?1;";
static GET_TIME: &str = "SELECT (time, last_ip, last_port) FROM kv WHERE key = ?1;";
static CLEAR: &str = "DELETE FROM kv";

macro_rules! concurrent {
  ($db: expr, $sql: expr, $params: expr) => {
    let mut conn = $db.connect()?;
    loop {
      let tx = conn
        .transaction_with_behavior(TransactionBehavior::Concurrent)
        .await?;
      match tx
        .execute($sql, $params)
        .await
        .and_then(|_| Ok(async { tx.commit().await }))
      {
        Ok(val) => return Ok(val.await?),
        Err(e) if is_retryable(&e) => {
          yield_now().await;
        }
        Err(e) => {
          return Err(e.into());
        }
      }
    }
  };
}

pub struct Store {
  db: Database,
}

impl Store {
  pub async fn new(file_name: &str) -> Self {
    let db = Builder::new_local(file_name.into())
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

  pub async fn get(&self, key: &str) -> Result<GetResponse> {
    //no need for transactions here since its one operation - unless we want to also embed the
    //timestamp checking logic into this - but that seems not useful - maybe we will find out that
    //we make too many DB round trips or something
    let conn = self.db.connect()?;
    match conn.query(GET, [key]).await {
      Ok(mut rows) => {
        let row = rows.next().await?;
        match row {
          Some(row) => {
            let value = row.get::<Vec<u8>>(0)?;
            let timestamp = row.get(1)?;
            let addr = row.get(2)?;
            let port = row.get(3)?;
            let entry = Some(Entry {
              value: Bytes::from(value),
              timestamp,
              addr,
              port,
            });
            Ok(GetResponse { entry })
          }
          None => Ok(GetResponse { entry: None }),
        }
      }
      Err(e) => Err(e.into()),
    }
  }
  pub async fn get_time(&self, key: &str) -> Result<GetResponse> {
    let conn = self.db.connect()?;
    match conn.query(GET_TIME, [key]).await {
      Ok(mut rows) => {
        let row = rows.next().await?;
        match row {
          Some(row) => {
            let timestamp = row.get(0)?;
            let addr = row.get(1)?;
            let port = row.get(2)?;
            let entry = Some(Entry {
              value: Bytes::new(),
              timestamp,
              addr,
              port,
            });
            Ok(GetResponse { entry })
          }
          None => Ok(GetResponse { entry: None }),
        }
      }
      Err(e) => Err(e.into()),
    }
  }
  pub async fn clear(&self) -> Result<()> {
    concurrent!(self.db, CLEAR, ());
  }
}

fn is_retryable(e: &turso::Error) -> bool {
  matches!(e, turso::Error::Busy(_) | turso::Error::BusySnapshot(_))
    || matches!(e, turso::Error::Error(msg) if msg.contains("conflict"))
}
