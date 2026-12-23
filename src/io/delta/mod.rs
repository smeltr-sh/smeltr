//! The Delta destination: Parquet files under a Delta table's root, each commit the next entry of its `_delta_log`,
//! written only where none is.

mod checkpoint;
#[cfg(test)]
pub(crate) use checkpoint::tests::Aged;
mod default;
mod identity;
pub mod log;
pub(crate) mod schema;
pub(crate) mod source;
pub(crate) mod table;
mod unity;
