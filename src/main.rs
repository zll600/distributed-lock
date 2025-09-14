use distributed_lock::{LockConfig, RedisLock};
use redis::aio::ConnectionManager;
use std::time::Duration;
use tokio::time::sleep;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = redis::Client::open("redis://127.0.0.1/")?;
    let connection = ConnectionManager::new(client).await?;
    
    println!("=== Redis Distributed Lock with Heartbeat Demo ===\n");
    
    println!("1. Basic lock acquisition and release:");
    basic_lock_demo(connection.clone()).await?;
    
    println!("\n2. Long-running task with heartbeat:");
    heartbeat_demo(connection.clone()).await?;
    
    println!("\n3. Multiple clients competing for lock:");
    competition_demo(connection.clone()).await?;
    
    Ok(())
}

async fn basic_lock_demo(connection: ConnectionManager) -> Result<(), Box<dyn std::error::Error>> {
    let config = LockConfig {
        ttl: Duration::from_secs(10),
        heartbeat_interval: None,
        retry_attempts: 3,
        retry_delay: Duration::from_millis(100),
    };
    
    let lock = RedisLock::acquire(
        connection,
        "demo:basic_lock".to_string(),
        config,
    ).await?;
    
    println!("  ✓ Lock acquired: key={}, value={}", lock.key(), lock.value());
    
    sleep(Duration::from_secs(2)).await;
    println!("  - Performed some work...");
    
    lock.release().await?;
    println!("  ✓ Lock released successfully");
    
    Ok(())
}

async fn heartbeat_demo(connection: ConnectionManager) -> Result<(), Box<dyn std::error::Error>> {
    let config = LockConfig {
        ttl: Duration::from_secs(5),
        heartbeat_interval: Some(Duration::from_secs(2)),
        retry_attempts: 3,
        retry_delay: Duration::from_millis(100),
    };
    
    let lock = RedisLock::acquire(
        connection,
        "demo:heartbeat_lock".to_string(),
        config,
    ).await?;
    
    println!("  ✓ Lock acquired with heartbeat: key={}", lock.key());
    println!("  - TTL: 5 seconds, Heartbeat: every 2 seconds");
    
    for i in 1..=8 {
        sleep(Duration::from_secs(1)).await;
        println!("  - Working... ({}/8 seconds)", i);
    }
    
    println!("  - Work completed after 8 seconds (lock maintained via heartbeat)");
    
    lock.release().await?;
    println!("  ✓ Lock released successfully");
    
    Ok(())
}

async fn competition_demo(connection: ConnectionManager) -> Result<(), Box<dyn std::error::Error>> {
    let lock_key = "demo:competition_lock".to_string();
    
    let mut handles = vec![];
    
    for client_id in 1..=3 {
        let conn = connection.clone();
        let key = lock_key.clone();
        
        let handle = tokio::spawn(async move {
            let config = LockConfig {
                ttl: Duration::from_secs(3),
                heartbeat_interval: Some(Duration::from_secs(1)),
                retry_attempts: 10,
                retry_delay: Duration::from_millis(200),
            };
            
            println!("  Client {} attempting to acquire lock...", client_id);
            
            match RedisLock::acquire(conn, key, config).await {
                Ok(lock) => {
                    println!("  ✓ Client {} acquired lock!", client_id);
                    sleep(Duration::from_secs(2)).await;
                    println!("  Client {} completed work", client_id);
                    lock.release().await.ok();
                    println!("  Client {} released lock", client_id);
                }
                Err(e) => {
                    println!("  ✗ Client {} failed to acquire lock: {}", client_id, e);
                }
            }
        });
        
        handles.push(handle);
        sleep(Duration::from_millis(100)).await;
    }
    
    for handle in handles {
        handle.await?;
    }
    
    Ok(())
}
