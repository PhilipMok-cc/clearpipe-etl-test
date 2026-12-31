//! Two sets of data next to each other, row by row: the old system and the new one, day after day,
//! until there is no difference left that nobody can explain.

pub mod def;
pub mod keep;
mod parity;
mod rows;
mod run;
mod suggest;
mod workbook;

pub use def::Def;
pub use keep::{Explained, Found, Kept, Verdict};
pub use rows::{rows, Asked, Page};
pub use run::{run, Place};
pub use suggest::{suggest, Suggested};
pub use workbook::{workbook, Words};

pub use parity::{compare_sides, verify_files, verify_parity, Ask, Difference, Kind, ParityReport, Reading, Rule, Shared, Side, Together, Total};
