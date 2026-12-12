//! Node-local durable segment log (the design notes §5).

#![forbid(unsafe_code)]

// (README.md, Build, test, run: fallocate, /proc and /sys, and durability tested on Linux alone)
#[cfg(not(target_os = "linux"))]
compile_error!("the icecore node runs on Linux only (README.md); the client SDKs build anywhere");
// Record lengths, offsets and counts are u32 and u64 on disk; read into usize to index a
// slice, they widen and never truncate (TigerStyle audit R2.7)
#[cfg(not(target_pointer_width = "64"))]
compile_error!(
    "icecore-storage takes usize as 64 bits: a u64 offset read from disk must not truncate"
);
pub mod clock;
pub mod log;
pub mod record;

pub use log::{
    Config, DropFiles, Entry, Failpoints, Flush, Log, Progress, Reader, Record, SEG_HEADER, Sealed,
    Stats,
};

/// Node-local log sequence number: one per record, contiguous, never reused.
pub type Lsn = u64;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("corrupt: {0}")]
    Corrupt(String),
    /// A file of a format newer than this build reads: a newer release wrote it.
    #[error("newer format: {0}")]
    Newer(String),
    /// A file of a format older than this build reads: a release before it wrote it.
    #[error("older format: {0}")]
    Older(String),
    #[error("fatal: log refused further writes after: {0}")]
    Fatal(String),
    #[error("invalid argument: {0}")]
    Invalid(String),
    /// Another log holds the directory (its `LOCK`): two would write over each other.
    #[error("locked: {0}")]
    Locked(String),
}

pub type Result<T> = std::result::Result<T, Error>;
