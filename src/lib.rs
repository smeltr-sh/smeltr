// A test file compiled by both the crate's own tests and `tests/` names the crate `smeltr`; this makes the name
// resolve in the crate's tests too.
#[cfg(test)]
extern crate self as smeltr;

pub mod config_file;
pub mod core;
mod cpu_cache;
pub mod crypto;
#[cfg(test)]
mod delta_read_back;
mod disk;
pub mod embedded;
pub mod enrollment_code;
pub mod expr;
// The library's tests use only part of this file and `tests/harness` all of it, so a library build would warn of
// what only the harness uses.
#[cfg(test)]
#[allow(dead_code)]
mod fake;
pub mod format;
#[cfg(test)]
mod fuzz;
pub mod heartbeat;
#[cfg(test)]
mod iceberg_read_back;
pub mod io;
pub mod leader;
pub mod logs;
pub mod lookup;
pub mod memory_bank;
pub mod metrics;
pub mod ops;
pub mod paths;
pub mod plan;
#[cfg(test)]
#[path = "../tests/harness/port.rs"]
mod port;
pub mod process;
pub mod regex_cache;
#[cfg(test)]
mod releases;
mod resources;
pub mod runtime;
pub mod schema;
pub mod startup_config;
pub mod sync;
pub mod topology;
pub mod version;
#[cfg(test)]
#[path = "../tests/harness/wait.rs"]
mod wait;
pub mod worker;

// In the library, not the binary, so the tests and the profiling suites run on the allocator that ships.
#[global_allocator]
static ALLOCATOR: core::buffer::Counting = core::buffer::Counting;
