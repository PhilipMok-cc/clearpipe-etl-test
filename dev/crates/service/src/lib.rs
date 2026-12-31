//! Services: what other systems set off at any time, by a call, by sending a file or by a message in
//! Kafka.
//!
//! Definitions live in `services/*.svc.md`. One program serves all of them on its own address, so
//! the designer and the scheduler can be restarted without it; the master starts it and watches
//! over it. The two only talk through `.clearpipe/services.db`.

pub mod arrive;
pub mod away;
pub mod def;
pub mod form;
pub mod http;
pub mod inbox;
pub mod json;
pub mod listen;
pub mod live;
pub mod load;
pub mod mapping;
pub mod reserve;
pub mod serve;
pub mod settings;
pub mod store;
pub mod view;
pub mod watch;
pub mod work;
