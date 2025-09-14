use crate::error::{LockError, Result};
use redis::{aio::ConnectionManager, Script};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio::time::interval;
use uuid::Uuid;

const EXTEND_SCRIPT: &str = r#"
    if redis.call("get", KEYS[1]) == ARGV[1] then
        return redis.call("pexpire", KEYS[1], ARGV[2])
    else
        return 0
    end
"#;

const RELEASE_SCRIPT: &str = r#"
    if redis.call("get", KEYS[1]) == ARGV[1] then
        return redis.call("del", KEYS[1])
    else
        return 0
    end
"#;

pub struct RedisLock {
    connection: Arc<Mutex<ConnectionManager>>,
    key: String,
    value: String,
    ttl_ms: u64,
    heartbeat_handle: Option<JoinHandle<()>>,
}

pub struct LockConfig {
    pub ttl: Duration,
    pub heartbeat_interval: Option<Duration>,
    pub retry_attempts: u32,
    pub retry_delay: Duration,
}

impl Default for LockConfig {
    fn default() -> Self {
        Self {
            ttl: Duration::from_secs(30),
            heartbeat_interval: Some(Duration::from_secs(10)),
            retry_attempts: 3,
            retry_delay: Duration::from_millis(100),
        }
    }
}

impl RedisLock {
    pub async fn acquire(
        connection: ConnectionManager,
        key: String,
        config: LockConfig,
    ) -> Result<Self> {
        let value = Uuid::new_v4().to_string();
        let ttl_ms = config.ttl.as_millis() as u64;
        
        if let Some(heartbeat) = config.heartbeat_interval {
            if heartbeat >= config.ttl {
                return Err(LockError::InvalidConfig(
                    "Heartbeat interval must be less than TTL".to_string()
                ));
            }
        }
        
        let connection = Arc::new(Mutex::new(connection));
        
        for attempt in 1..=config.retry_attempts {
            let mut conn = connection.lock().await;
            let result: bool = redis::cmd("SET")
                .arg(&key)
                .arg(&value)
                .arg("NX")
                .arg("PX")
                .arg(ttl_ms)
                .query_async(&mut *conn)
                .await?;
            
            if result {
                drop(conn);
                
                let heartbeat_handle = if let Some(interval_duration) = config.heartbeat_interval {
                    let heartbeat_interval_ms = interval_duration.as_millis() as u64;
                    Some(Self::start_heartbeat(
                        Arc::clone(&connection),
                        key.clone(),
                        value.clone(),
                        ttl_ms,
                        heartbeat_interval_ms,
                    ))
                } else {
                    None
                };
                
                return Ok(RedisLock {
                    connection,
                    key,
                    value,
                    ttl_ms,
                    heartbeat_handle,
                });
            }
            
            drop(conn);
            
            if attempt < config.retry_attempts {
                let delay = config.retry_delay * (2_u32.pow(attempt - 1));
                tokio::time::sleep(delay).await;
            }
        }
        
        Err(LockError::AcquireFailed {
            attempts: config.retry_attempts,
        })
    }
    
    fn start_heartbeat(
        connection: Arc<Mutex<ConnectionManager>>,
        key: String,
        value: String,
        ttl_ms: u64,
        interval_ms: u64,
    ) -> JoinHandle<()> {
        tokio::spawn(async move {
            let mut ticker = interval(Duration::from_millis(interval_ms));
            ticker.tick().await;
            
            loop {
                ticker.tick().await;
                
                let mut conn = connection.lock().await;
                let script = Script::new(EXTEND_SCRIPT);
                let result: redis::RedisResult<i32> = script
                    .key(&key)
                    .arg(&value)
                    .arg(ttl_ms)
                    .invoke_async(&mut *conn)
                    .await;
                
                match result {
                    Ok(0) => {
                        break;
                    }
                    Ok(_) => {
                    }
                    Err(e) => {
                        eprintln!("Heartbeat error: {}", e);
                        break;
                    }
                }
            }
        })
    }
    
    pub async fn release(mut self) -> Result<()> {
        self.release_internal().await
    }
    
    async fn release_internal(&mut self) -> Result<()> {
        if let Some(handle) = self.heartbeat_handle.take() {
            handle.abort();
        }
        
        let mut conn = self.connection.lock().await;
        let script = Script::new(RELEASE_SCRIPT);
        let result: i32 = script
            .key(&self.key)
            .arg(&self.value)
            .invoke_async(&mut *conn)
            .await?;
        
        if result == 0 {
            Err(LockError::NotOwned)
        } else {
            Ok(())
        }
    }
    
    pub async fn extend(&self, additional_ttl: Duration) -> Result<()> {
        let mut conn = self.connection.lock().await;
        let script = Script::new(EXTEND_SCRIPT);
        let new_ttl_ms = self.ttl_ms + additional_ttl.as_millis() as u64;
        let result: i32 = script
            .key(&self.key)
            .arg(&self.value)
            .arg(new_ttl_ms)
            .invoke_async(&mut *conn)
            .await?;
        
        if result == 0 {
            Err(LockError::NotOwned)
        } else {
            Ok(())
        }
    }
    
    pub fn key(&self) -> &str {
        &self.key
    }
    
    pub fn value(&self) -> &str {
        &self.value
    }
}

impl Drop for RedisLock {
    fn drop(&mut self) {
        if let Some(handle) = self.heartbeat_handle.take() {
            handle.abort();
        }
        
        let connection = Arc::clone(&self.connection);
        let key = self.key.clone();
        let value = self.value.clone();
        
        tokio::spawn(async move {
            let mut conn = connection.lock().await;
            let script = Script::new(RELEASE_SCRIPT);
            let _: redis::RedisResult<i32> = script
                .key(key)
                .arg(value)
                .invoke_async(&mut *conn)
                .await;
        });
    }
}