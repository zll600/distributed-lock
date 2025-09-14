pub mod error;
pub mod lock;

pub use error::{LockError, Result};
pub use lock::{LockConfig, RedisLock};