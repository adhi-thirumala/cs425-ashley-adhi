use anyhow::Result;
use tokio::task::yield_now;
use turso::{Builder, Connection, Database, transaction::TransactionBehavior};

static SCHEMA: &str = "CREATE TABLE IF NOT EXISTS kv (
    key TEXT PRIMARY KEY,
    value BLOB,
    time INT NOT NULL 
);";

static PUT: &str = "INSERT INTO kv (key, value, time) VALUES (?1, ?2, ?3) 
    ON CONFLICT (key) DO UPDATE
    SET value = excluded.value, time = excluded.time 
    WHERE excluded.time > kv.time;";

static GET: &str = "SELECT (value, time) FROM kv WHERE key = ?1;";

pub struct Store {
  db: Database,
  conn: Connection,
}

pub struct ValueTimestamp {
  pub value: Vec<u8>,
  pub timestamp: u64,
}

impl Store {
  pub async fn new(file_name: &str) -> Self {
    let db = Builder::new_local(file_name.into())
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
    Self { db, conn }
  }

  /// only put if timestamp is bigger? - requires mut bc of transaction concurrent
  pub async fn put(&mut self, key: String, vt: ValueTimestamp) -> Result<()> {
    loop {
      let tx = self
        .conn
        .transaction_with_behavior(TransactionBehavior::Concurrent)
        .await?;
      match tx
        .execute(PUT, (key.as_str(), vt.value.as_slice(), vt.timestamp))
        .await
        .and_then(|_| Ok(async { tx.commit().await }))?
        .await
      {
        Ok(_) => return Ok(()),
        Err(e) if is_retryable(&e) => {
          yield_now().await;
        }
        Err(e) => {
          return Err(e.into());
        }
      }
    }
  }

  pub async fn get(&self, key: String) -> Result<Option<ValueTimestamp>> {
    //no need for transactions here since its one operation - unless we want to also embed the
    //timestamp checking logic into this - but that seems not useful - maybe we will find out that
    //we make too many DB round trips or something
    match self.conn.prepare_cached(GET).await?.query_row([key]).await {
      Ok(row) => {
        let value = row.get(0)?;
        let timestamp = row.get(1)?;
        Ok(Some(ValueTimestamp { value, timestamp }))
      }
      Err(turso::Error::QueryReturnedNoRows) => Ok(None),
      Err(e) => Err(e.into()),
    }
  }
}

//db is clonable, connection should be remade - one connection per task bc one connection is also
//one transaction
impl Clone for Store {
  fn clone(&self) -> Self {
    let conn = self
      .db
      .connect()
      .expect("failed to connect to database when cloning");
    Self {
      db: self.db.clone(),
      conn,
    }
  }
}

fn is_retryable(e: &turso::Error) -> bool {
  matches!(e, turso::Error::Busy(_) | turso::Error::BusySnapshot(_))
    || matches!(e, turso::Error::Error(msg) if msg.contains("conflict"))
}
