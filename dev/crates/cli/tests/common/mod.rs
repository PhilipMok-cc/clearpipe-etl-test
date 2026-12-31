use std::fs::File;
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;

/// A port for a program that is about to start. Not one that the system chooses: it may give the same
/// one to any other connection before the program has it, and tests run at the same time.
pub fn free_port() -> u16 {
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let from = (std::process::id() % 1200) as u16 * 10;
    loop {
        // Below the ports that Linux (32768) and a Mac or Windows (49152) hand out by themselves.
        let port = 20000 + (from + NEXT.fetch_add(1, Ordering::Relaxed)) % 12000;
        // Other tests, also of another folder, choose at the same time. The lock ends with this process.
        let Ok(mine) = File::create(std::env::temp_dir().join(format!("clearpipe-test-port-{port}"))) else { continue };
        // Asked by connecting, not by listening: on a Mac a program that another thread starts at that
        // moment can inherit the listener, and keep the port.
        let taken = || TcpStream::connect_timeout(&SocketAddr::from(([127, 0, 0, 1], port)), Duration::from_millis(100)).is_ok();
        if mine.try_lock().is_ok() && !taken() {
            std::mem::forget(mine);
            return port;
        }
    }
}
