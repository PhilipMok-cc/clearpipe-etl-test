//! Messages of a program that keeps running: on the screen, and in a file of the day where the
//! folder is given by [`FOLDER`]. Programs that it starts get the same variable.

use std::fs::OpenOptions;
use std::io::Write;

/// Environment variable with the folder for the log files.
pub const FOLDER: &str = "CLEARPIPE_LOGS";

/// Something went wrong.
#[macro_export]
macro_rules! log {
    ($($a:tt)*) => {{
        let text = format!($($a)*);
        eprintln!("{text}");
        $crate::log::keep(&text);
    }};
}

/// Something that is good to know.
#[macro_export]
macro_rules! tell {
    ($($a:tt)*) => {{
        let text = format!($($a)*);
        println!("{text}");
        $crate::log::keep(&text);
    }};
}

/// Add a line to the file of today. A full disk must not stop the program.
pub fn keep(text: &str) {
    let Some(dir) = std::env::var_os(FOLDER).filter(|d| !d.is_empty()) else { return };
    let now = chrono::Local::now();
    let path = std::path::Path::new(&dir).join(format!("clearpipe-{}.log", now.format("%Y-%m-%d")));
    let line = format!("{} {}\n", now.format("%Y-%m-%d %H:%M:%S"), text.replace('\n', "\n    "));
    // One write, so that lines of several programs do not get mixed.
    let _ = OpenOptions::new().create(true).append(true).open(path).and_then(|mut f| f.write_all(line.as_bytes()));
}
