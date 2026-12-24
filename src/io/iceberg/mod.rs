//! Iceberg tables through a REST catalog. The destination records the file destination's Parquet files in the table: a
//! committer writes a manifest and a manifest list (Avro) and asks the catalog to make them the table's next snapshot.
//! The source ([`source`]) sends the rows each snapshot of the main branch adds. Both read the table's files, without
//! the rows its delete files delete, through `read`.
//!
//! ```mermaid
//! flowchart LR
//!   R[row] -->|TablePartitioner<br/>the table's spec| F[Parquet file<br/>field ids from the table's schema]
//!   F -->|DataFile, footer stats| M[manifest<br/>Avro]
//!   M --> L[manifest list<br/>the parent's manifests, small ones merged]
//!   L -->|add-snapshot, asserting the parent| C[catalog commit]
//!   C -->|409| L
//! ```
//!
//! The table's schema is the route's record: a missing table is created from it, a field the table lacks is added as
//! an optional column, and a type the table holds otherwise is refused (`schema`). The table's partition spec is
//! followed (`transform`). Tables of format versions 2 and 3 are written, and a missing table is created at the one its
//! destination names.

pub mod catalog;
pub(crate) mod expiry;
pub mod manifest;
pub mod metadata;
pub(crate) mod puffin;
mod read;
pub(crate) mod schema;
pub(crate) mod sort;
pub(crate) mod source;
pub(crate) mod statistics;
pub(crate) mod table;
pub mod transform;
