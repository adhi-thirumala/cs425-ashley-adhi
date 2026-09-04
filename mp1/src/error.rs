use thiserror::Error;

#[dervive(Error, Debug)]
pub enum Error {
    #[error("asdf")]
    CapnprotoError(#[from] std::io::Error),
}

