//! The Delta destination: Parquet files under a Delta table's root, each commit the next entry of its `_delta_log`,
//! written only where none is.

mod checkpoint;
mod checksum;
mod default;
#[cfg(test)]
pub(crate) mod fake_store;
mod identity;
pub mod log;
pub(crate) mod schema;
mod sort;
pub(crate) mod source;
pub(crate) mod table;
mod unity;
