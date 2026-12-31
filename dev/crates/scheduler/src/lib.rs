//! Schedules across pipelines: what runs, when, in which order, and what to do when it fails.
//!
//! Definitions live in `schedules/*.sched.md` and `calendars/*.toml`; run state lives in one
//! SQLite file that only the master writes.

pub mod alert;
mod arrivals;
pub use ir::calendar;
pub mod claim;
pub mod cluster;
pub mod def;
pub mod fleet;
pub mod master;
pub mod program;
pub mod project;
pub mod run_if;
pub mod runner;
pub mod state;
pub mod view;
pub mod when;
pub mod worker;

pub use master::{clock_text, Scheduler};
pub use project::{Project, Settings};
