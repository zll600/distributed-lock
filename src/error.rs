use thiserror::Error;

#[derive(Error, Debug)]
pub enum LockError {
    #[error("Redis error: {0}")]
    Redis(#[from] redis::RedisError),
    
    #[error("Failed to acquire lock after {attempts} attempts")]
    AcquireFailed { attempts: u32 },
    
    #[error("Lock not held by this instance")]
    NotOwned,
    
    #[error("Lock expired")]
    Expired,
    
    #[error("Heartbeat failed: {reason}")]
    HeartbeatFailed { reason: String },
    
    #[error("Invalid configuration: {0}")]
    InvalidConfig(String),
}

pub type Result<T> = std::result::Result<T, LockError>;