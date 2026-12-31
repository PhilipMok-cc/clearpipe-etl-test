//! Versions of the design files of a project: what people write, never data, results or passwords.
//!
//! They are kept in a git repository of their own, `.clearpipe/history.git`, which has no working
//! folder. A repository that the project has itself, or lies in, is neither read nor changed.

pub mod files;
mod baseline;
mod package;
mod release;
mod store;

pub use baseline::{check_name, About, Baseline, Need};
pub use files::{collect, stamp, File, Found, LeftOut};
pub use package::{stamp_of, Info, Package, ENDING};
pub use release::{changed, copied, forget_before, in_use, installed, keep, keep_before, kept, kept_package, on_trial, release_folder, switch, switch_back, Installed, Step};
pub use store::{diff, layout_only, Change, How, Line, State, Store, Version, FOLDER};
