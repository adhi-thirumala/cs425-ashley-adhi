use anyhow::Result;
use turso::{Builder, Connection, Database};

static SCHEMA: &str = "CREATE TABLE IF NOT EXISTS kv (
    key TEXT PRIMARY KEY,
    value BLOB,
    time INT NOT NULL 
);";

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

  pub async fn put(&self, key: String, value: Vec<u8>, timestamp: u64) -> Result<()> {
    loop {
      //timestamp logic potentially? or we do that out of here and we just force this to overwrite
    }
  }

  pub async fn get(&self, key: String) -> Result<Option<(Vec<u8>, u64)>> {
    //no need for transactions here since its one operation - unless we want to also embed the
    //timestamp checking logic into this - but that seems not useful - maybe we will find out that
    //we make too many DB round trips or something
    let mut stmt = self
      .conn
      .prepare_cached("SELECT (value, time) FROM kv WHERE key = ?1;")
      .await?;
    match stmt.query_row([key]).await {
      Ok(_) => todo!(),
      Err(turso::Error::QueryReturnedNoRows) => todo!(),
      Err(e) => todo!(),
    };
    todo!()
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
