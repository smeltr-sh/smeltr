//! Parquet object bodies, cut straight from a batch's columns.
//!
//! A `Schema` is a route's record (`plan::dictionary::record_type`) as Arrow columns, every one nullable. `Chunk::cut`
//! reads the rows a route sends to Parquet off the batch's record view (`format::record`), once per batch, while the
//! columns are still alive; each row leaves egress as its place in that chunk (`Columns`). `FileWriter` gathers rows
//! from their chunks into one Parquet file, a row group at a time, sorted when its table has a sort order (`io::sort`);
//! `write` is the whole file in one call.
//!
//! What a type is written as, where the engine and Parquet differ:
//! - `datetime` is `Timestamp(µs, UTC)`; `duration` is `Int64` microseconds.
//! - `bytes` is `Binary`, the bytes as they are.
//! - A variant is `Utf8` holding the value as a string (`json::as_string`): a string as itself, with no quotes, any
//!   other value as its JSON. A chunk keeps each variant's own bytes beside its string too, for a table that holds a
//!   variant with its type: as Parquet's variant (`parquet_variant`), or in a PostgreSQL JSON column
//!   (`Schema::variant`).
//! - An open struct has one more `Utf8` child, `__other_keys`: a JSON object of the keys its fields do not name,
//!   null when there are none. A destination writes it as its other keys setting says (`OtherKeys`, `written_type`):
//!   under the name the setting gives, or not at all.
//! - A float JSON cannot hold is null, as the JSON writer leaves it out.
//!
//! Where the record types a place wider than the column holding it (the tag field, met with what the pipeline writes
//! there), each row is read into the record's type by the declared-type table (`tag::decode_column`). A row that does
//! not fit is marked in the chunk, and refused alone where it is delivered.
//!
//! A table may hold a leaf narrower than the record types it (`narrows`): an `i64` in an 8, 16 or 32-bit integer, an
//! `f64` in a 32-bit float, a `datetime` in a date (its UTC day) or a timestamp without a zone. A route's rows are cut
//! once, to the record's own types, for every destination on it; a table's file converts each value as it writes it,
//! a float rounded, and a row whose value the column cannot hold is refused alone where it is delivered
//! (`Schema::unfit`).
//!
//! A table may also hold a struct, a variant or an open struct's other keys as a map, with each member that holds a
//! value as an entry (`map_array`). A row that is no object, or has a member the map's values cannot hold, is refused
//! as a narrowed column's row is.

use crate::sync::Mutex;
use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, FixedSizeBinaryArray, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, ListArray, MapArray, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray, new_null_array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType as Arrow, Field, FieldRef, Fields, Schema as ArrowSchema, TimeUnit};
use parquet::arrow::arrow_writer::{ArrowColumnWriter, ArrowRowGroupWriterFactory, ArrowWriterOptions, compute_leaves};
use parquet::arrow::{ArrowSchemaConverter, ArrowWriter};
use parquet::basic::{Compression as Codec, LogicalType};
use parquet::bloom_filter::{BITSET_MIN_LENGTH, Sbbf};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::{WriterProperties, WriterPropertiesBuilder};
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::{ColumnPath, SchemaDescriptor, Type as ParquetType, TypePtr};

use crate::core::bits;
use crate::core::buffer::BufferPool;
use crate::core::column::{Column, DataType, Scalar, StrBuilder, VarType};
use crate::core::variant::{self, Encoded, Value};
use crate::format::json;
use crate::format::record::{self, RecordView};
use crate::format::tag;
use crate::io::files::{Refused, TAKE_BYTES};
use crate::io::parquet_variant;
use crate::io::settings::Compression;
use crate::io::sketch::{Sketch, Sketching};
use crate::io::sort::curve::{Spread, Spreading};
use crate::io::sort::{SortOrder, Sorter};
use crate::io::table::uuid_bytes;
use crate::memory_bank::MemoryAccount;
use crate::plan::config::OtherKeys;

/// The name of the column of a chunk's open struct that holds its other keys. A field of the record may take the
/// same name, so the column is found by its place (`Struct::others`).
pub(crate) const OTHER_KEYS: &str = "__other_keys";

/// A record type as Parquet columns. Cloning shares it.
#[derive(Clone, Debug)]
pub struct Schema {
    root: Arc<Node>,
    arrow: Arc<ArrowSchema>,
    /// The record as the destination writes it (`written_type`); `named` holds its columns.
    own: Arc<Node>,
    /// The record's columns under the destination's names, for a table matched to them by name.
    named: Arc<ArrowSchema>,
    /// The schema a file is written with, when it differs from `arrow` in names and metadata, a table format's field
    /// ids or physical column names, or in a leaf a table holds narrower. Rows are cut to and matched against `arrow`.
    written: Option<Arc<ArrowSchema>>,
    /// Whether `written` may refuse a row (`refuses_rows`), so a row's values are checked against it.
    checked: bool,
    /// What each of `written`'s root fields takes where the record does not write it; null for one beyond.
    defaults: Arc<[WriteDefault]>,
    /// The Parquet logical type of each column of `written` Arrow has none for, by its field id.
    annotations: Arc<[(i32, LogicalType)]>,
    /// Columns the destination computes, written after the record's own.
    computed: Vec<Arc<dyn Computed>>,
    /// The record's columns that hold a partition's values, each by the partition field's name and its index.
    partition_columns: Vec<(String, usize)>,
    /// Whether its files leave out `partition_columns`.
    leaves_out_partitions: bool,
    /// The record's variants as their own bytes, and their Arrow schema, when it has any (`variant_bytes`).
    variants: Option<(Arc<Node>, Arc<ArrowSchema>)>,
    /// Whether the record's own variants are written as Parquet's variant, annotated so (`with_native_variants`).
    native_variants: bool,
    /// How its files hold the variants of the columns a table holds as Parquet's variant; whole when `None`.
    shredding: Option<Shredding>,
    row_groups: RowGroups,
    /// The field ids of the top-level columns whose distinct values its files sketch.
    sketched: Vec<i32>,
    /// What sorts each of its files (`with_sorted`); None when they keep the order their rows came in.
    sorter: Option<Arc<Sorter>>,
}

/// Where the row groups of a file end.
#[derive(Clone, Copy, Debug)]
pub struct RowGroups {
    /// Bytes a row group holds before it ends.
    pub bytes: usize,
    /// Whether `bytes` counts rows as Arrow holds them, before encoding, rather than compressed.
    pub uncompressed: bool,
}

/// How a file's variant columns are shredded: their common keys in typed columns of their own.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Shredding {
    /// How many of the file's first rows the keys are chosen from.
    pub(crate) rows: usize,
    /// The most columns a file gains.
    pub(crate) columns: usize,
}

/// The number of rows, from the start of a file, that the shredded keys are chosen from when the table does not set a
/// number. It is Iceberg's default for `write.parquet.variant-inference-buffer-size`.
pub(crate) const SHRED_BY_ROWS: usize = 100;

/// The most columns shredding adds to a file: two for each of 300 keys, a typed column and one for the values that do
/// not fit it. Iceberg's own writer shreds at most 300 keys of one object.
const MOST_SHREDDED_COLUMNS: usize = 600;

impl Shredding {
    /// Shredding by the first `rows` rows of each file written with `props`. Each column that shredding adds needs
    /// memory for a codec. A file gains only as many columns as have codecs that fit in an eighth of `memory`.
    pub(crate) fn within(rows: usize, props: &WriterProperties, memory: &MemoryAccount) -> Shredding {
        let codec = columns_codec_bytes(1, props).max(1);
        Shredding {
            rows,
            columns: (memory.most() / 8 / codec).min(MOST_SHREDDED_COLUMNS),
        }
    }
}

/// What a field of a written schema takes in each row where the record does not write it.
#[derive(Clone, Debug)]
pub(crate) enum WriteDefault {
    /// A field the record does not write, or a key's column (`OtherKeys::Each`): one row of the field's type, which a
    /// row takes when it does not write the field, or lacks the key or holds null for it.
    Value(ArrayRef),
    /// A struct the record writes: its fields', in the written schema's order.
    Struct(Vec<WriteDefault>),
    /// A list the record writes: its element's.
    List(Box<WriteDefault>),
    /// A leaf the record writes.
    Written,
}

/// A column a destination computes for each row it writes, after the record's own, such as a table's identity.
pub(crate) trait Computed: std::fmt::Debug + Send + Sync {
    /// The column as the file carries it.
    fn field(&self) -> Arc<Field>;
    /// Why `columns`' row can take no value. Each row admitted is filled at most once, after it is admitted.
    fn admit(&self, columns: &Columns) -> Result<(), Refused>;
    /// The column's values for `batch`'s rows, each admitted, `batch` under the record's own names.
    fn fill(&self, batch: &RecordBatch) -> ArrayRef;
}

#[derive(Debug)]
struct Node {
    ty: DataType,
    kind: Kind,
    arrow: Arrow,
}

#[derive(Debug)]
enum Kind {
    Bool,
    Int,
    Float,
    Time,
    Text,
    Binary,
    Variant,
    /// A variant as its own bytes (`core::variant`), in the tree of a record's variants (`variant_bytes`).
    VariantBytes,
    List(Box<Node>, Arc<Field>),
    Struct(Struct),
}

#[derive(Debug)]
struct Struct {
    fields: Vec<(String, Node)>,
    /// The place of each field's value in the batch's struct: the index of its column, or None for a key among the
    /// struct's other keys (`OtherKeys::Each`). A field starts at its own index; `sourced` points it at its index in
    /// the batch's struct.
    sources: Vec<Option<usize>>,
    /// The place of the struct's other keys in the batch's struct: the index of its `OTHER_KEYS` column, which the cut
    /// puts after the struct's fields. None where the batch's struct is closed. A field of the record may take the
    /// same name, so the column is found by this place and never by its name.
    others: Option<usize>,
    /// The record's fields that never hold a value. They are not columns (`columns`).
    valueless: Vec<String>,
    open: bool,
    arrow: Fields,
}

impl Struct {
    /// Returns whether the record names `key` in this struct, a field that never holds a value included, so a row's
    /// value at `key` is not counted among the other keys.
    fn names(&self, key: &str) -> bool {
        self.fields.iter().any(|(name, _)| name == key) || self.valueless.iter().any(|name| name == key)
    }

    /// The struct of `children`, valid on a row where any child is, its other keys included.
    fn array(&self, children: Vec<ArrayRef>) -> ArrayRef {
        let rows = children.first().map_or(0, |c| c.len());
        let valid: Vec<bool> = (0..rows).map(|i| children.iter().any(|c| c.is_valid(i))).collect();
        Arc::new(StructArray::new(self.arrow.clone(), children, nulls(valid)))
    }
}

/// A batch's rows as one route's record, in Parquet's columns: what a row bound for Parquet points into. Lives as
/// long as any row that points into it.
#[derive(Debug, PartialEq)]
pub struct Chunk {
    batch: RecordBatch,
    /// The record's variants as their own bytes, beside the strings `batch` holds for them, for a table that holds
    /// a variant with its type.
    variants: Option<RecordBatch>,
    /// `batch` and `variants`, each as one struct column, so a walk of one row starts at the root (`Schema::unfit`).
    root: (ArrayRef, Option<ArrayRef>),
    /// Why each row that does not fit the record is refused, by its place in the chunk, ascending.
    unfit: Vec<(u32, String)>,
    /// Each row's own bytes of the chunk, for an object's size.
    sizes: Vec<u32>,
    /// What the whole chunk holds in memory, for the queue's accounting: one row held holds all of it.
    bytes: usize,
}

/// One row as columns: its place in a chunk.
#[derive(Clone, Debug, PartialEq)]
pub struct Columns {
    pub chunk: Arc<Chunk>,
    pub row: u32,
}

impl Schema {
    /// This schema, its files writing each open struct's other keys in a column named `rest` (`with_other_keys`). Err
    /// when the record cannot be written as Parquet: its root is no struct, a struct has no columns, or an open struct
    /// has a field named `rest`.
    pub fn new(record: &DataType) -> Result<Schema, String> {
        Schema::route(record)?.with_other_keys(&OtherKeys::default())
    }

    /// The schema a route's rows are cut to, for every destination on the route: each names or drops the other keys
    /// as its own setting says (`with_other_keys`). Err when the record cannot be written as Parquet: its root is no
    /// struct, or a struct has no columns.
    pub(crate) fn route(record: &DataType) -> Result<Schema, String> {
        if !matches!(record, DataType::Struct(..)) {
            return Err(format!("the record is of type {record}, and Parquet writes a struct"));
        }
        let root = node(record, "")?;
        let Kind::Struct(s) = &root.kind else {
            unreachable!("checked above")
        };
        let arrow = Arc::new(ArrowSchema::new(s.arrow.clone()));
        let root = Arc::new(root);
        let variants = variant_bytes(&root).map(|v| {
            let Arrow::Struct(fields) = &v.arrow else {
                unreachable!("the root is a struct")
            };
            let schema = Arc::new(ArrowSchema::new(fields.clone()));
            (Arc::new(v), schema)
        });
        Ok(Schema {
            own: root.clone(),
            named: arrow.clone(),
            root,
            arrow,
            written: None,
            checked: false,
            defaults: Arc::new([]),
            annotations: Arc::new([]),
            computed: Vec::new(),
            partition_columns: Vec::new(),
            leaves_out_partitions: false,
            variants,
            native_variants: false,
            shredding: None,
            row_groups: RowGroups {
                bytes: TAKE_BYTES,
                uncompressed: false,
            },
            sketched: Vec::new(),
            sorter: None,
        })
    }

    /// This schema, its files writing each open struct's other keys as `other_keys` says; under `each`, as it is
    /// before any key arrives. Err where a field takes the other keys' column's name, or a struct would write no column.
    pub(crate) fn with_other_keys(self, other_keys: &OtherKeys) -> Result<Schema, String> {
        let record = self.root.ty.clone();
        self.writing(&record, other_keys)
    }

    /// This schema, its files writing `widened`, its record widened by the keys seen (`other_keys::widened`): a column
    /// for each key at each open struct, after the struct's own (`OtherKeys::Each`). Each row's key is read from its
    /// struct's `OTHER_KEYS` column as it is written.
    pub(crate) fn with_keys(self, widened: &DataType) -> Result<Schema, String> {
        self.writing(widened, &OtherKeys::Each)
    }

    /// This schema, its files writing `record`, the route's own or widened by keys seen, as `other_keys` says.
    fn writing(self, record: &DataType, other_keys: &OtherKeys) -> Result<Schema, String> {
        let written = without_empty_structs(&written_type(record, other_keys)?, other_keys);
        let own = match written {
            // Under `each`, before any key arrives: a record that writes nothing yet, and refuses every row
            // (`writes_nothing`).
            DataType::Struct(fields, _) if !fields.iter().any(|(_, t)| holds_values(t)) => Node {
                ty: DataType::Struct(Vec::new(), false),
                kind: Kind::Struct(Struct {
                    fields: Vec::new(),
                    sources: Vec::new(),
                    others: None,
                    valueless: Vec::new(),
                    open: false,
                    arrow: Fields::empty(),
                }),
                arrow: Arrow::Struct(Fields::empty()),
            },
            written => sourced(node(&written, "")?, &self.root, other_keys),
        };
        let Arrow::Struct(fields) = &own.arrow else {
            unreachable!("Schema::new takes only a struct")
        };
        let named = Arc::new(ArrowSchema::new(fields.clone()));
        let schema = Schema {
            own: Arc::new(own),
            named: named.clone(),
            ..self
        };
        Ok(match *schema.named == *schema.arrow {
            true => schema,
            false => schema.with_written(named),
        })
    }

    /// This schema, its files written with `written`: the record as the destination writes it (`named`), at any
    /// depth renamed or with metadata of its own, such as Iceberg's field ids or Delta's physical names, and a leaf a
    /// table holds narrower of that type (`narrows`). A struct may end with fields the record lacks, such as a
    /// table's columns it does not write, which every row writes null.
    pub(crate) fn with_written(self, written: Arc<ArrowSchema>) -> Schema {
        let to = Arrow::Struct(written.fields().clone());
        assert!(
            narrowed(&self.own, &to).is_some(),
            "a written schema is the record's own, renamed, with metadata added or a leaf narrowed"
        );
        Schema {
            checked: refuses_rows(&Arrow::Struct(self.named.fields().clone()), &to),
            written: Some(written),
            ..self
        }
    }

    /// This schema, a field its record does not write taking `defaults`, one for each of the written schema's root
    /// fields, rather than null.
    pub(crate) fn with_defaults(self, defaults: Vec<WriteDefault>) -> Schema {
        Schema {
            defaults: defaults.into(),
            ..self
        }
    }

    /// This schema, its files' column of each field id in `annotations` written as that Parquet logical type: one
    /// Arrow has none for, such as a geometry, or a variant's group.
    pub(crate) fn with_annotations(self, annotations: Vec<(i32, LogicalType)>) -> Schema {
        Schema {
            annotations: annotations.into(),
            ..self
        }
    }

    /// This schema, each of its files sketching the distinct values of the top-level columns whose field ids are in
    /// `sketched`.
    pub(crate) fn with_sketched(self, sketched: Vec<i32>) -> Schema {
        Schema { sketched, ..self }
    }

    /// This schema, each of its files sorted by `order`. Err when a column's type has no order.
    pub(crate) fn with_sorted(self, order: &SortOrder) -> Result<Schema, String> {
        let sorter = match order.applied() {
            None => None,
            Some(_) => Some(Arc::new(Sorter::new(order, &file_schema(&self))?)),
        };
        Ok(Schema { sorter, ..self })
    }

    /// The table's sort order that its files are in; None when they are in none.
    pub(crate) fn sort_order(&self) -> Option<&SortOrder> {
        self.sorter.as_ref().map(|sorter| sorter.order())
    }

    #[cfg(test)]
    pub(crate) fn is_sorted(&self) -> bool {
        self.sorter.is_some()
    }

    /// This schema, its files holding each of the record's variants as Parquet's variant, each value of its own type
    /// (`parquet_variant`), rather than a string. For a file with no table to name its types: it has no written
    /// schema of its own.
    pub(crate) fn with_native_variants(self) -> Schema {
        let Arrow::Struct(fields) = native(&self.own) else {
            unreachable!("Schema::new takes only a struct")
        };
        Schema {
            native_variants: true,
            ..self.with_written(Arc::new(ArrowSchema::new(fields)))
        }
    }

    /// This schema, its files' variant columns shredded as `shredding` says.
    pub(crate) fn with_shredding(self, shredding: Option<Shredding>) -> Schema {
        Schema { shredding, ..self }
    }

    /// This schema, the row groups of its files ended as `row_groups` says.
    pub fn with_row_groups(self, row_groups: RowGroups) -> Schema {
        Schema { row_groups, ..self }
    }

    /// This schema, its chunks cut without their variants' own bytes, for a route on which no destination holds a
    /// variant with its type.
    pub(crate) fn without_variant_bytes(self) -> Schema {
        Schema { variants: None, ..self }
    }

    /// Whether its chunks carry their variants' own bytes.
    #[cfg(test)]
    pub(crate) fn cuts_variant_bytes(&self) -> bool {
        self.variants.is_some()
    }

    /// This schema, its files written with `computed` after the record's columns.
    pub(crate) fn with_computed(self, computed: Vec<Arc<dyn Computed>>) -> Schema {
        Schema { computed, ..self }
    }

    /// This schema, its record's columns `columns` holding the partition's values, each named by its partition field.
    /// A file of a partition whose value is empty, which a Hive-style table reads as null, has null in that column. The
    /// files have none of these columns when `left_out` says so, unless they would then have no column: such a Parquet
    /// file has no rows.
    pub(crate) fn with_partition_columns(self, columns: Vec<(String, usize)>, left_out: bool) -> Schema {
        Schema {
            leaves_out_partitions: left_out && file_schema(&self).fields().len() > columns.len(),
            partition_columns: columns,
            ..self
        }
    }

    /// Whether its files have its column `at`.
    fn keeps(&self, at: usize) -> bool {
        !self.leaves_out_partitions || self.partition_columns.iter().all(|(_, partition)| *partition != at)
    }

    /// Admits `columns`' row to every computed column: Err is why one can give it no value.
    pub(crate) fn admit(&self, columns: &Columns) -> Result<(), Refused> {
        self.computed.iter().try_for_each(|c| c.admit(columns))
    }

    /// Returns why `columns`' row cannot be written: a value is one the table's narrower column cannot hold, or the row
    /// leaves null a column that holds no null. `None` when it can be written.
    pub(crate) fn unfit(&self, columns: &Columns) -> Option<String> {
        let written = self.written.as_ref().filter(|_| self.checked)?;
        let (root, variants) = &columns.chunk.root;
        let to = Arrow::Struct(written.fields().clone());
        unfit_at(
            root,
            variants.as_ref(),
            &self.own,
            &to,
            &self.defaults,
            columns.row as usize,
            &String::new,
        )
    }

    /// Returns the value that the row `columns` holds in column `column` of its batch, as a variant.
    pub(crate) fn variant(&self, columns: &Columns, column: usize) -> variant::EncodedBuf {
        let Kind::Struct(own) = &self.own.kind else {
            unreachable!("Schema::new takes only a struct")
        };
        let ((name, node), _) = (own.fields.iter().zip(&own.sources))
            .find(|(_, source)| **source == Some(column))
            .expect("a column the destination writes");
        let Columns { chunk, row } = columns;
        let array = chunk.batch.column(column);
        let variants = chunk.variants.as_ref().and_then(|v| v.column_by_name(name));
        let mut out = Vec::new();
        put_arrow(node, array, variants, *row as usize, &mut out);
        variant::EncodedBuf::check(out)
    }

    /// Whether `columns` were cut to this schema, so they can be written by a writer opened on it.
    pub(crate) fn matches(&self, columns: &Columns) -> bool {
        let theirs = columns.chunk.batch.schema_ref();
        Arc::ptr_eq(&self.arrow, theirs) || *self.arrow == **theirs
    }

    /// Whether a file of it holds no column: under `each`, a record with no field before any key arrives.
    pub(crate) fn writes_nothing(&self) -> bool {
        self.named.fields().is_empty()
    }

    /// The Arrow schema rows are cut to.
    #[cfg(test)]
    pub(crate) fn arrow(&self) -> &Arc<ArrowSchema> {
        &self.arrow
    }

    /// Returns, for each column of `named`, its place in a batch cut to this schema: the index of its column, or None
    /// for a key among the other keys (`OtherKeys::Each`).
    pub(crate) fn sources(&self) -> &[Option<usize>] {
        match &self.own.kind {
            Kind::Struct(s) => &s.sources,
            _ => unreachable!("Schema::new takes only a struct"),
        }
    }

    /// The record's columns as the destination writes them (`with_other_keys`), for a format or a table that maps
    /// them to its own by name.
    pub(crate) fn named(&self) -> &Arc<ArrowSchema> {
        &self.named
    }

    /// The schema its files are written with.
    #[cfg(test)]
    pub(crate) fn written(&self) -> &Arc<ArrowSchema> {
        self.written.as_ref().unwrap_or(&self.named)
    }
}

impl Chunk {
    /// The rows `parts` name, each part a view of the batch and the batch rows read through it, ascending, in that
    /// order: a row's place in the chunk is its place in that sequence. A time read with no year takes it from `now`.
    pub fn cut(schema: &Schema, parts: &[(&RecordView<'_>, &[u32])], now: i64, pool: &mut BufferPool) -> Chunk {
        let mut batches = Vec::with_capacity(parts.len());
        let mut variants = Vec::new();
        let mut unfit = Vec::new();
        let mut at = 0;
        for (view, rows) in parts.iter().filter(|(_, rows)| !rows.is_empty()) {
            let mut cut = Cut {
                rows,
                now,
                unfit: Vec::new(),
            };
            batches.push(cut.batch(view, &schema.root, &schema.arrow, pool));
            unfit.extend(cut.unfit.into_iter().map(|(i, said)| (at + i, said)));
            at += rows.len() as u32;
            if let Some((root, arrow)) = &schema.variants {
                // A row is refused by what the JSON cut said of it.
                let mut cut = Cut {
                    rows,
                    now,
                    unfit: Vec::new(),
                };
                variants.push(cut.batch(view, root, arrow, pool));
            }
        }
        let concat = |schema: &Arc<ArrowSchema>, mut batches: Vec<RecordBatch>| match batches.len() {
            1 => batches.pop().expect("one"),
            _ => arrow_select::concat::concat_batches(schema, &batches).expect("batches of one schema"),
        };
        let variants = (schema.variants.as_ref()).map(|(_, arrow)| concat(arrow, variants));
        Chunk::new(concat(&schema.arrow, batches), variants, unfit)
    }

    pub(crate) fn new(batch: RecordBatch, variants: Option<RecordBatch>, unfit: Vec<(u32, String)>) -> Chunk {
        let mut sizes = vec![0; batch.num_rows()];
        for column in batch.columns() {
            add_sizes(column, &mut sizes);
        }
        let bytes = batch.get_array_memory_size() + variants.as_ref().map_or(0, |v| v.get_array_memory_size());
        let array = |b: &RecordBatch| Arc::new(StructArray::from(b.clone())) as ArrayRef;
        Chunk {
            root: (array(&batch), variants.as_ref().map(array)),
            batch,
            variants,
            unfit,
            sizes,
            bytes,
        }
    }

    /// The chunk's columns, for a reader of one row's values.
    pub(crate) fn batch(&self) -> &RecordBatch {
        &self.batch
    }

    /// Why row `row` is refused, if it is.
    pub fn unfit(&self, row: u32) -> Option<&str> {
        let at = self.unfit.binary_search_by_key(&row, |(r, _)| *r).ok()?;
        Some(&self.unfit[at].1)
    }

    /// Row `row`'s own bytes of this chunk.
    pub fn row_bytes(&self, row: u32) -> usize {
        self.sizes[row as usize] as usize
    }

    /// What the whole chunk holds in memory.
    pub fn bytes(&self) -> usize {
        self.bytes
    }
}

impl Columns {
    /// This row in a chunk of its own, so that holding it holds none of its batch's other rows.
    pub fn alone(&self) -> Columns {
        let one = |batch: &RecordBatch| {
            arrow_select::interleave::interleave_record_batch(&[batch], &[(0, self.row as usize)])
                .expect("a row of its own chunk")
        };
        let unfit = self
            .chunk
            .unfit(self.row)
            .map(|said| (0, said.to_string()))
            .into_iter()
            .collect();
        Columns {
            chunk: Arc::new(Chunk::new(
                one(&self.chunk.batch),
                self.chunk.variants.as_ref().map(one),
                unfit,
            )),
            row: 0,
        }
    }
}

/// Whether a table may hold a leaf the record types `record` as `to`, each value converted as its file is written.
pub(crate) fn narrows(record: &DataType, to: &Arrow) -> bool {
    matches!(
        (record, to),
        (DataType::I64, Arrow::Int8 | Arrow::Int16 | Arrow::Int32)
            | (DataType::F64, Arrow::Float32)
            | (DataType::Str, Arrow::FixedSizeBinary(16))
            | (DataType::Bytes, Arrow::FixedSizeBinary(_))
            | (
                DataType::DateTime,
                Arrow::Date32 | Arrow::Timestamp(TimeUnit::Microsecond, None)
            )
    )
}

/// `node`'s type with each leaf `written` holds narrower (`narrows`) of that type. `None` when `written` is not the
/// node's type, renamed, with metadata added, a leaf narrowed or fields ending a struct that the node lacks.
fn narrowed(node: &Node, written: &Arrow) -> Option<Arrow> {
    match (&node.kind, written) {
        (Kind::Struct(s), Arrow::Struct(w)) if w.len() >= s.arrow.len() => {
            let fields = (s.arrow.iter().zip(&s.fields).zip(w))
                .map(|((ours, (_, child)), w)| {
                    Some(ours.as_ref().clone().with_data_type(narrowed(child, w.data_type())?))
                })
                .collect::<Option<Fields>>()?;
            Some(Arrow::Struct(fields))
        }
        (Kind::List(element, field), Arrow::List(w)) => {
            let t = narrowed(element, w.data_type())?;
            Some(Arrow::List(Arc::new(field.as_ref().clone().with_data_type(t))))
        }
        // Each row's object is checked as it is written (`map_unfit`).
        (Kind::Struct(_) | Kind::Variant | Kind::Text, w @ Arrow::Map(..)) => Some(w.clone()),
        (Kind::Struct(_) | Kind::List(..), _) => None,
        (Kind::Variant, w @ Arrow::Struct(fields)) if is_variant_group(fields) => Some(w.clone()),
        (_, w) if *w == node.arrow => Some(node.arrow.clone()),
        (_, w) if narrows(&node.ty, w) => Some(w.clone()),
        _ => None,
    }
}

/// `node`'s type with each variant Parquet's variant group (`variant_group`).
fn native(node: &Node) -> Arrow {
    match &node.kind {
        Kind::Variant => variant_group(),
        Kind::List(element, field) => Arrow::List(Arc::new(field.as_ref().clone().with_data_type(native(element)))),
        Kind::Struct(s) => Arrow::Struct(
            (s.arrow.iter().zip(&s.fields))
                .map(|(f, (_, child))| f.as_ref().clone().with_data_type(native(child)))
                .collect(),
        ),
        _ => node.arrow.clone(),
    }
}

/// Whether `written`, which `narrowed` matches to `ours`, may refuse a row: it holds a leaf narrower than ours, which a
/// value may not fit, or holds no null in a field ours may leave null. A variant held as Parquet's variant group always
/// fits.
fn refuses_rows(ours: &Arrow, written: &Arrow) -> bool {
    match (ours, written) {
        (Arrow::Utf8, Arrow::Struct(fields)) if is_variant_group(fields) => false,
        (Arrow::Struct(o), Arrow::Struct(w)) => (o.iter().zip(w))
            .any(|(o, w)| (o.is_nullable() && !w.is_nullable()) || refuses_rows(o.data_type(), w.data_type())),
        (Arrow::List(o), Arrow::List(w)) => refuses_rows(o.data_type(), w.data_type()),
        (o, w) => o != w,
    }
}

/// Parquet's variant group, unshredded, which a table holds a variant in: its metadata and its value.
pub(crate) fn variant_group() -> Arrow {
    Arrow::Struct(Fields::from(vec![
        Field::new("metadata", Arrow::Binary, false),
        Field::new("value", Arrow::Binary, false),
    ]))
}

/// Whether `fields` are Parquet's variant group's (`variant_group`).
fn is_variant_group(fields: &Fields) -> bool {
    let names: Vec<(&str, &Arrow)> = fields.iter().map(|f| (f.name().as_str(), f.data_type())).collect();
    names == [("metadata", &Arrow::Binary), ("value", &Arrow::Binary)]
}

/// Returns `batch` relabelled as `schema`, which `narrowed` matches to `node`, the record as the destination writes it.
/// Each column comes from its source (`sourced`). A field `node` lacks takes its `defaults`. A variant `node` holds as
/// Parquet's variant takes its bytes from `variants`, the chunks' own. No other value of the batch's is copied.
fn relabel(
    batch: &RecordBatch,
    node: &Node,
    variants: Option<&RecordBatch>,
    schema: &Arc<ArrowSchema>,
    defaults: &[WriteDefault],
) -> RecordBatch {
    let Kind::Struct(s) = &node.kind else {
        unreachable!("Schema::new takes only a struct")
    };
    let variants = variants.map(|v| Arc::new(StructArray::from(v.clone())) as ArrayRef);
    let own = Own {
        columns: batch.columns(),
        node: s,
        variants: variants.as_ref(),
    };
    let columns = relabelled_fields(own, schema.fields(), batch.num_rows(), defaults);
    let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(schema.clone(), columns, &options)
        .expect("a written schema the rows' own but for names, metadata and narrowed leaves")
}

/// One row's other keys: their JSON object read as a variant.
#[derive(Clone)]
struct RowKeys(variant::EncodedBuf);

impl RowKeys {
    /// The object `text` holds, or `None` where it holds none.
    fn parse(text: &str) -> Option<RowKeys> {
        let mut out = Vec::new();
        crate::format::json_scan::Reader::of_str(text).variant(&mut out).ok()?;
        let value = variant::EncodedBuf::check(out);
        variant::is_object(value.get()).then_some(RowKeys(value))
    }

    fn get(&self) -> Encoded<'_> {
        self.0.get()
    }
}

/// The member `key` of `text`, a row's other keys as a JSON object: a one-row column of the string the key's own
/// column holds (`key_column`). None when `text` holds no object, or the object holds no member `key`.
pub(crate) fn other_key(text: &str, key: &str) -> Option<ArrayRef> {
    let keys = RowKeys::parse(text)?;
    Some(json_text([variant::member(keys.get(), key)?], json::write_variant))
}

/// Returns each other key of `columns`' row, by the path of the open struct that holds it (`other_keys::Seen`). The
/// keys are read at each open struct's other keys column (`Struct::others`), through structs and lists. `columns` is
/// cut to `route`, the route's schema (`Schema::route`).
pub(crate) fn keys_of_row(route: &Schema, columns: &Columns) -> Vec<(String, String)> {
    use arrow_array::cast::AsArray;
    fn keys(array: &ArrayRef, node: &Node, i: usize, path: &str, out: &mut Vec<(String, String)>) {
        if array.is_null(i) {
            return;
        }
        match &node.kind {
            Kind::Struct(s) => {
                let parent = array.as_struct();
                for (c, (name, child)) in s.fields.iter().enumerate() {
                    keys(parent.column(c), child, i, &at(path, name), out);
                }
                let text = s.others.map(|c| parent.column(c).as_string::<i32>());
                if let Some(text) = text.filter(|t| t.is_valid(i))
                    && let Some(object) = RowKeys::parse(text.value(i))
                    && let Value::Object(entries) = variant::read(object.get())
                {
                    out.extend(entries.map(|(key, _)| (path.to_string(), key.to_string())));
                }
            }
            Kind::List(elem, _) => {
                let list = array.as_list::<i32>();
                let offsets = list.value_offsets();
                let path = format!("{path}[]");
                for e in offsets[i] as usize..offsets[i + 1] as usize {
                    keys(list.values(), elem, e, &path, out);
                }
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    keys(&columns.chunk.root.0, &route.root, columns.row as usize, "", &mut out);
    out
}

/// The columns of a struct being relabelled, the struct's node, and the struct of its variants' bytes when it holds
/// any.
#[derive(Clone, Copy)]
struct Own<'a> {
    columns: &'a [ArrayRef],
    node: &'a Struct,
    variants: Option<&'a ArrayRef>,
}

impl<'a> Own<'a> {
    /// Each row's other keys, from the struct's `OTHER_KEYS` column: none on a row that holds none.
    fn keys(&self, rows: usize) -> Vec<Option<RowKeys>> {
        use arrow_array::cast::AsArray;
        match self.node.others {
            Some(c) => (self.columns[c].as_string::<i32>().iter())
                .map(|t| t.and_then(RowKeys::parse))
                .collect(),
            None => vec![None; rows],
        }
    }
}

fn relabelled(
    array: &ArrayRef,
    node: &Node,
    variants: Option<&ArrayRef>,
    to: &Arrow,
    default: Option<&WriteDefault>,
) -> ArrayRef {
    use arrow_array::cast::AsArray;
    if array.data_type() == to {
        return array.clone();
    }
    match (&node.kind, to) {
        (_, Arrow::Map(entries, sorted)) => map_array(node, array, variants, entries, *sorted),
        // A variant, which the record writes as a string.
        (_, Arrow::Struct(fields)) if *array.data_type() == Arrow::Utf8 => {
            let variants = variants.expect("a chunk of a record with a variant keeps its bytes");
            parquet_variant(variants.as_binary::<i32>(), fields)
        }
        (Kind::Struct(s), Arrow::Struct(fields)) => {
            let parent = array
                .as_struct_opt()
                .expect("a written schema the rows' own but for names, metadata and narrowed leaves");
            let own = Own {
                columns: parent.columns(),
                node: s,
                variants,
            };
            let children = relabelled_fields(own, fields, parent.len(), fields_of(default));
            Arc::new(StructArray::new(fields.clone(), children, parent.nulls().cloned()))
        }
        (Kind::List(element, _), Arrow::List(field)) => {
            let list = array
                .as_list_opt::<i32>()
                .expect("a written schema the rows' own but for names, metadata and narrowed leaves");
            let default = match default {
                Some(WriteDefault::List(element)) => Some(&**element),
                _ => None,
            };
            let variants = variants.map(|v| v.as_list::<i32>().values());
            let values = relabelled(list.values(), element, variants, field.data_type(), default);
            Arc::new(ListArray::new(
                field.clone(),
                list.offsets().clone(),
                values,
                list.nulls().cloned(),
            ))
        }
        (Kind::Struct(_) | Kind::List(..), _) => {
            unreachable!("`narrowed` matches a struct or a list only to its own kind or a map")
        }
        // `Schema::unfit` refused every row whose value this column cannot hold.
        (_, to) => narrow_leaf(array, to),
    }
}

/// Returns `own`'s columns as `fields`. Each field of `own.node` comes from its source (`sourced`). Each field after
/// those is a column of `rows` of its default, or null.
fn relabelled_fields(own: Own<'_>, fields: &Fields, rows: usize, defaults: &[WriteDefault]) -> Vec<ArrayRef> {
    use arrow_array::cast::AsArray;
    // Each row's other keys, read once, where a field is a key among the other keys.
    let mut keys: Option<Vec<Option<RowKeys>>> = None;
    (fields.iter().enumerate())
        .map(|(i, field)| {
            let default = defaults.get(i);
            let Some(((name, node), source)) = own.node.fields.get(i).zip(own.node.sources.get(i)) else {
                return match default {
                    Some(WriteDefault::Value(value)) if value.is_valid(0) => {
                        let first = arrow_array::UInt32Array::from(vec![0; rows]);
                        arrow_select::take::take(value, &first, None).expect("a default's one row")
                    }
                    _ => new_null_array(field.data_type(), rows),
                };
            };
            let variants = own.variants.and_then(|v| v.as_struct().column_by_name(name)).cloned();
            let (column, variants) = match source {
                Some(c) => (own.columns[*c].clone(), variants),
                None => {
                    let (text, bytes) = key_column(keys.get_or_insert_with(|| own.keys(rows)), name, default);
                    (text, Some(bytes))
                }
            };
            relabelled(&column, node, variants.as_ref(), field.data_type(), default)
        })
        .collect()
}

/// Returns the column of `key`, one of a struct's other keys written as a column of its own (`OtherKeys::Each`), from
/// each row's `keys`. Each value is its JSON text, and its own bytes for a column that holds it as Parquet's variant. A
/// row that lacks the key, or holds null for it, takes the text of the column's `default`.
fn key_column(keys: &[Option<RowKeys>], key: &str, default: Option<&WriteDefault>) -> (ArrayRef, ArrayRef) {
    use arrow_array::cast::AsArray;
    let values: Vec<Option<Encoded<'_>>> = (keys.iter())
        .map(|k| k.as_ref().and_then(|k| variant::member(k.get(), key)))
        .collect();
    let lacked = match default {
        Some(WriteDefault::Value(v)) => v.as_string_opt::<i32>().filter(|v| v.is_valid(0)).map(|v| v.value(0)),
        _ => None,
    };
    let text = json_text(values.iter(), |v, doc| {
        v.is_some_and(|v| json::write_variant(v, doc))
            || lacked.inspect(|d| doc.extend_from_slice(d.as_bytes())).is_some()
    });
    let bytes: BinaryArray = values.iter().map(|v| v.map(|v| v.bytes())).collect();
    (text, Arc::new(bytes))
}

/// The variant in `bytes`, or `None` when it is a null.
fn not_null(bytes: Option<&[u8]>) -> Option<Encoded<'_>> {
    (bytes.map(Encoded::check)).filter(|v| !matches!(variant::read(*v), Value::Null))
}

/// `variants`, each its own bytes, as Parquet's variant group of `fields`: null where a variant is null.
fn parquet_variant(variants: &BinaryArray, fields: &Fields) -> ArrayRef {
    let mut metadata = arrow_array::builder::BinaryBuilder::new();
    let mut value = arrow_array::builder::BinaryBuilder::new();
    let mut valid = Vec::with_capacity(variants.len());
    for v in variants {
        let v = not_null(v);
        // Left empty for a null, because no reader reads it.
        let (m, b) = v.map(parquet_variant::encode).unwrap_or_default();
        metadata.append_value(m);
        value.append_value(b);
        valid.push(v.is_some());
    }
    let children: Vec<ArrayRef> = vec![Arc::new(metadata.finish()), Arc::new(value.finish())];
    Arc::new(StructArray::new(fields.clone(), children, nulls(valid)))
}

/// Returns `own` with each field of its structs, at any depth, pointed at where a batch cut to `batch` holds its value.
/// That is the column of the field's name, or, for the column `other_keys` names, its struct's `OTHER_KEYS` column
/// (`Struct::others`), or else a key among the other keys.
fn sourced(mut own: Node, batch: &Node, other_keys: &OtherKeys) -> Node {
    fn point(own: &mut Node, batch: &Node, other_keys: &OtherKeys) {
        match (&mut own.kind, &batch.kind) {
            (Kind::Struct(own), Kind::Struct(batch)) => {
                own.others = batch.others;
                for ((name, child), source) in own.fields.iter_mut().zip(&mut own.sources) {
                    *source = match batch.others {
                        Some(c) if matches!(other_keys, OtherKeys::Column(k) if **k == **name) => Some(c),
                        _ => batch.fields.iter().position(|(field, _)| field == name),
                    };
                    if let Some((_, from)) = source.and_then(|c| batch.fields.get(c)) {
                        point(child, from, other_keys);
                    }
                }
            }
            (Kind::List(own, _), Kind::List(batch, _)) => point(own, batch, other_keys),
            _ => {}
        }
    }
    point(&mut own, batch, other_keys);
    own
}

/// Returns why value `i` of `array` cannot be written as `to`, naming the value by `path`. `node` is the node of
/// `own` that `array` is cut to, and `to` is `written`'s type for it. `defaults` are what the fields of the nearest
/// struct at or below `to` take when a row does not write them (`WriteDefault`). `path` is called only when the value
/// is unfit.
fn unfit_at(
    array: &ArrayRef,
    variants: Option<&ArrayRef>,
    node: &Node,
    to: &Arrow,
    defaults: &[WriteDefault],
    i: usize,
    path: &dyn Fn() -> String,
) -> Option<String> {
    use arrow_array::cast::AsArray;
    if array.is_null(i) {
        return None;
    }
    let null = |path: &dyn Fn() -> String| Some(format!("{} is null, which the table's column cannot hold", path()));
    match (&node.kind, to) {
        (Kind::Struct(s), Arrow::Struct(fields)) => {
            (s.fields.iter().zip(fields).enumerate()).find_map(|(f, ((name, node), to))| {
                let parent = array.as_struct();
                let path = || at(&path(), name);
                let default = defaults.get(f);
                match (s.sources[f].map(|c| parent.column(c)), to.data_type()) {
                    (Some(child), t) => {
                        let variants = variants.and_then(|v| v.as_struct().column_by_name(name));
                        // A `variant` column is checked by its typed value, because that is what gets written. Some
                        // values, such as an empty object, have no JSON, so their value in the batch is null.
                        let is_null = || match (&node.kind, t, variants) {
                            (Kind::Variant, Arrow::Struct(_), Some(v)) => {
                                not_null(v.is_valid(i).then(|| v.as_binary::<i32>().value(i))).is_none()
                            }
                            _ => child.is_null(i),
                        };
                        if !to.is_nullable() && is_null() {
                            return null(&path);
                        }
                        unfit_at(child, variants, node, t, fields_of(default), i, &path)
                    }
                    // Under `each`, a key's value is held in its struct's other keys until the file is written
                    // (`key_column`), so it is looked up there. A key that holds null takes the column's default, as a
                    // row that lacks it does.
                    (None, t) => {
                        let defaulted = matches!(default, Some(WriteDefault::Value(v)) if v.is_valid(0));
                        if !matches!(t, Arrow::Map(..)) && (to.is_nullable() || defaulted) {
                            return None;
                        }
                        let keys = parent.column(s.others?).as_string::<i32>();
                        let keys = keys.is_valid(i).then(|| keys.value(i)).and_then(RowKeys::parse);
                        let value = keys.as_ref().and_then(|k| variant::member(k.get(), name));
                        let value = value.filter(|v| !matches!(variant::read(*v), Value::Null));
                        match (value, t) {
                            (Some(value), Arrow::Map(entries, _)) => map_unfit(value, entries, &path),
                            (None, _) if !to.is_nullable() && !defaulted => null(&path),
                            _ => None,
                        }
                    }
                }
            })
        }
        (Kind::List(element, _), Arrow::List(to)) => {
            let list = array.as_list::<i32>();
            let (items, offsets) = (list.values(), list.value_offsets());
            let variants = variants.map(|v| v.as_list::<i32>().values());
            let path = || format!("{}[]", path());
            (offsets[i] as usize..offsets[i + 1] as usize)
                .find_map(|e| unfit_at(items, variants, element, to.data_type(), defaults, e, &path))
        }
        // A map takes the other keys only when its values are strings, which hold any text, so no row is refused.
        (Kind::Text, Arrow::Map(..)) => None,
        (_, Arrow::Map(entries, _)) => map_unfit(map_object(node, array, variants, i).get(), entries, path),
        _ if array.data_type() == to => None,
        _ => misfit(array, i, to).map(|why| format!("{} {why}", path())),
    }
}

/// What the fields of the struct `default` is for take, through any lists: none when it is no struct's.
fn fields_of(default: Option<&WriteDefault>) -> &[WriteDefault] {
    match default {
        Some(WriteDefault::Struct(defaults)) => defaults,
        Some(WriteDefault::List(element)) => fields_of(Some(element)),
        _ => &[],
    }
}

/// Why value `i` of `array`, a leaf of the record's, cannot be held by a column a table holds as `to` (`narrows`):
/// `is 300, which an 8-bit integer column cannot hold`. None when it can, and for a time, which every one can.
pub(crate) fn misfit(array: &ArrayRef, i: usize, to: &Arrow) -> Option<String> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Float64Type, Int64Type};
    let int = |fits: bool, width: &str| {
        let v = array.as_primitive::<Int64Type>().value(i);
        (!fits).then(|| format!("is {v}, which {width} integer column cannot hold"))
    };
    match to {
        Arrow::Int8 => int(
            i8::try_from(array.as_primitive::<Int64Type>().value(i)).is_ok(),
            "an 8-bit",
        ),
        Arrow::Int16 => int(
            i16::try_from(array.as_primitive::<Int64Type>().value(i)).is_ok(),
            "a 16-bit",
        ),
        Arrow::Int32 => int(
            i32::try_from(array.as_primitive::<Int64Type>().value(i)).is_ok(),
            "a 32-bit",
        ),
        Arrow::Float32 => {
            let v = array.as_primitive::<Float64Type>().value(i);
            (v.is_finite() && !(v as f32).is_finite())
                .then(|| format!("is {v:?}, beyond a 32-bit float column's range"))
        }
        Arrow::FixedSizeBinary(n) => match fixed_bytes(array, i) {
            None => Some(format!(
                "is {:?}, which a uuid column cannot hold: write a uuid as 8-4-4-4-12 hex digits",
                array.as_string::<i32>().value(i)
            )),
            Some(b) => (b.len() != *n as usize)
                .then(|| format!("is {} bytes, which a {n}-byte fixed column cannot hold", b.len())),
        },
        _ => None,
    }
}

/// Returns value `i` of `array`, a record's string or bytes, as the bytes a uuid or a fixed column holds: a string
/// becomes the 16 bytes of the UUID it spells, and bytes stay as they are, whatever their length, which the caller
/// checks. Returns `None` when the string spells no UUID.
pub(crate) fn fixed_bytes(array: &ArrayRef, i: usize) -> Option<Vec<u8>> {
    use arrow_array::cast::AsArray;
    match array.data_type() {
        Arrow::Utf8 => uuid_bytes(array.as_string::<i32>().value(i)),
        _ => Some(array.as_binary::<i32>().value(i).to_vec()),
    }
}

/// Puts value `i` of `array`, cut to `node`, as a variant: a variant's own bytes, taken from `variants` (the bytes of
/// the variants under `array`), and a struct's other keys as members of that struct. A null member is left out.
fn put_arrow(node: &Node, array: &ArrayRef, variants: Option<&ArrayRef>, i: usize, out: &mut Vec<u8>) {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Float64Type, Int64Type, TimestampMicrosecondType};
    match &node.kind {
        _ if array.is_null(i) => variant::put_null(out),
        Kind::Bool => variant::put_bool(out, array.as_boolean().value(i)),
        Kind::Int => variant::put_i64(out, array.as_primitive::<Int64Type>().value(i)),
        Kind::Float => variant::put_f64(out, array.as_primitive::<Float64Type>().value(i)),
        Kind::Time => variant::put_datetime(out, array.as_primitive::<TimestampMicrosecondType>().value(i)),
        Kind::Text => variant::put_str(out, array.as_string::<i32>().value(i)),
        Kind::Binary => variant::put_bytes(out, array.as_binary::<i32>().value(i)),
        Kind::Variant => {
            let bytes = variants.expect("a table's chunk keeps its variants' bytes (`holds_native_variants`)");
            out.extend_from_slice(bytes.as_binary::<i32>().value(i));
        }
        Kind::VariantBytes => unreachable!("a table's file is cut from the record's own columns"),
        Kind::List(element, _) => {
            let list = array.as_list::<i32>();
            let items = list.value_offsets()[i] as usize..list.value_offsets()[i + 1] as usize;
            let open = variant::begin_array(out);
            let variants = variants.map(|v| v.as_list::<i32>().values());
            for e in items.clone() {
                put_arrow(element, list.values(), variants, e, out);
            }
            variant::end(out, open, items.len());
        }
        Kind::Struct(s) => {
            let open = variant::begin_object(out);
            let mut count = 0;
            let parent = array.as_struct();
            let keys = (s.others.map(|c| parent.column(c).as_string::<i32>()))
                .filter(|keys| keys.is_valid(i))
                .and_then(|keys| RowKeys::parse(keys.value(i)));
            for ((name, child), source) in s.fields.iter().zip(&s.sources) {
                match *source {
                    // The column that keeps the other keys (`OtherKeys::Column`): every key in it is put as a member
                    // of the struct.
                    Some(c) if Some(c) == s.others => {
                        if let Some(Value::Object(entries)) = keys.as_ref().map(|k| variant::read(k.get())) {
                            for (key, v) in entries {
                                variant::put_key(out, key);
                                out.extend_from_slice(v.bytes());
                                count += 1;
                            }
                        }
                    }
                    Some(c) => {
                        let column = parent.column(c);
                        if column.is_valid(i) {
                            variant::put_key(out, name);
                            let variants = variants.and_then(|v| v.as_struct().column_by_name(name));
                            put_arrow(child, column, variants, i, out);
                            count += 1;
                        }
                    }
                    // A key written as a column of its own (`OtherKeys::Each`): its value in the other keys is put
                    // as a member, when the row holds it.
                    None => {
                        if let Some(v) = keys.as_ref().and_then(|k| variant::member(k.get(), name)) {
                            variant::put_key(out, name);
                            out.extend_from_slice(v.bytes());
                            count += 1;
                        }
                    }
                }
            }
            variant::end(out, open, count);
        }
    }
}

/// Returns value `i` of `array`, cut to `node`, as a variant, for a map column to hold its members: a struct's fields
/// and other keys, a variant (`put_arrow`), or the other keys' object.
fn map_object(node: &Node, array: &ArrayRef, variants: Option<&ArrayRef>, i: usize) -> variant::EncodedBuf {
    use arrow_array::cast::AsArray;
    if matches!(node.kind, Kind::Text) {
        let keys = RowKeys::parse(array.as_string::<i32>().value(i));
        return keys.expect("the other keys' column holds an object or null").0;
    }
    let mut out = Vec::new();
    put_arrow(node, array, variants, i, &mut out);
    variant::EncodedBuf::check(out)
}

/// Returns the members of `object`, a map column's row, that hold a value.
fn map_members(object: Encoded<'_>) -> Vec<(&str, Encoded<'_>)> {
    match variant::read(object) {
        Value::Object(entries) => entries
            .filter(|(_, v)| !matches!(variant::read(*v), Value::Null))
            .collect(),
        _ => Vec::new(),
    }
}

/// Returns the value field of a map's `entries`.
fn map_value(entries: &Field) -> &Field {
    let Arrow::Struct(fields) = entries.data_type() else {
        unreachable!("a map's entries are a struct of its key and its value")
    };
    &fields[1]
}

/// Returns why `object`, a row's value as a variant (`map_object`), cannot be held by a map column of `entries`, naming
/// the value by `path`: it is no object, or it has a member the map's values cannot hold. `None` when it can be held.
fn map_unfit(object: Encoded<'_>, entries: &Field, path: &dyn Fn() -> String) -> Option<String> {
    if !variant::is_object(object) {
        let mut doc = Vec::new();
        json::write_variant(object, &mut doc);
        let text = String::from_utf8_lossy(&doc);
        return Some(format!("{} is {text}: a map column takes an object", path()));
    }
    let members = map_members(object);
    let values: Vec<Option<Encoded<'_>>> = members.iter().map(|(_, v)| Some(*v)).collect();
    let (_, unfit) = map_values(&values, map_value(entries));
    let (e, why) = unfit.first()?;
    Some(format!("{}{why}", at(&path(), members[*e as usize].0)))
}

/// Returns `array`, cut to `node`, as a map column of `entries`, with each row's members (`map_object`) as its entries.
/// A member whose value the map's values hold as null is left out. In a string map that is a member with no text, such
/// as an empty object (`json::write_variant`). In any other map it is a member the values cannot hold, on a row
/// `Schema::unfit` did not refuse.
fn map_array(node: &Node, array: &ArrayRef, variants: Option<&ArrayRef>, entries: &FieldRef, sorted: bool) -> ArrayRef {
    let objects: Vec<Option<variant::EncodedBuf>> = (0..array.len())
        .map(|i| array.is_valid(i).then(|| map_object(node, array, variants, i)))
        .collect();
    let rows: Vec<Vec<(&str, Encoded<'_>)>> = (objects.iter())
        .map(|o| o.as_ref().map_or_else(Vec::new, |o| map_members(o.get())))
        .collect();
    let values: Vec<Option<Encoded<'_>>> = rows.iter().flatten().map(|(_, v)| Some(*v)).collect();
    let (values, _) = map_values(&values, map_value(entries));
    let held = BooleanArray::from_iter((0..values.len()).map(|e| Some(values.is_valid(e))));
    let mut kept = held.values().iter();
    let keys: Vec<Vec<&str>> = (rows.iter())
        .map(|members| {
            members
                .iter()
                .filter(|_| kept.next().expect("a value per member"))
                .map(|(key, _)| *key)
                .collect()
        })
        .collect();
    let lengths = keys.iter().map(Vec::len);
    let keys: StringArray = keys.iter().flatten().map(Some).collect();
    let values = arrow_select::filter::filter(&values, &held).expect("a mask of its length");
    let Arrow::Struct(fields) = entries.data_type() else {
        unreachable!("a map's entries are a struct of its key and its value")
    };
    let entries_array = StructArray::new(fields.clone(), vec![Arc::new(keys), values], None);
    let valid = objects.iter().map(Option::is_some).collect();
    Arc::new(MapArray::new(
        entries.clone(),
        OffsetBuffer::from_lengths(lengths),
        entries_array,
        nulls(valid),
        sorted,
    ))
}

/// Returns `members`, a map's values, as its column of `value`, and for each member the column cannot hold its index
/// and why, worded to follow the value's name in a refusal. A string map takes any value's text (`json::as_string`).
/// Any other reads each value the way a declared field of that type reads it (`Cut::members`), narrowed as a table
/// holds it (`narrow_leaf`). A value the column cannot hold is null.
fn map_values(members: &[Option<Encoded<'_>>], value: &Field) -> (ArrayRef, Vec<(u32, String)>) {
    use arrow_schema::extension::{ExtensionType, Uuid};
    let to = value.data_type();
    if *to == Arrow::Utf8 {
        let text = json_text(members, |v, doc| v.is_some_and(|v| json::write_variant(v, doc)));
        return (text, Vec::new());
    }
    // A uuid and a fixed[16] share a Parquet type, so a uuid column takes a string leaf and any other column bytes.
    let bytes = match value.extension_type_name() == Some(Uuid::NAME) {
        true => DataType::Str,
        false => DataType::Bytes,
    };
    let leaf = ([DataType::Bool, DataType::I64, DataType::F64, DataType::DateTime, bytes].into_iter())
        .map(|t| node(&t, "").expect("a leaf's node"))
        .find(|n| n.arrow == *to || narrows(&n.ty, to))
        .expect("a map whose values a table admits (`table::fills_map`)");
    let mut cut = Cut {
        rows: &[],
        now: crate::core::time::DateTime::now().as_micros(),
        unfit: Vec::new(),
    };
    let wide = cut.members(members, &leaf, "", &mut BufferPool::new());
    if wide.data_type() == to {
        return (wide, cut.unfit);
    }
    for e in (0..wide.len()).filter(|&e| wide.is_valid(e)) {
        if let Some(why) = misfit(&wide, e, to) {
            cut.refuse(e, format!(" {why}"));
        }
    }
    (narrow_leaf(&wide, to), cut.unfit)
}

/// `array`'s values as `to`, a type a table holds narrower (`narrows`), a float rounded; a value the column cannot
/// hold (`misfit`) is null.
fn narrow_leaf(array: &ArrayRef, to: &Arrow) -> ArrayRef {
    use crate::ops::civil::MICROS_PER_DAY;
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Float64Type, Int64Type, TimestampMicrosecondType};
    let held = |i: usize| !array.is_null(i) && misfit(array, i, to).is_none();
    let ints = || (0..array.len()).map(|i| held(i).then(|| array.as_primitive::<Int64Type>().value(i)));
    match to {
        Arrow::Int8 => Arc::new(ints().map(|v| v.map(|v| v as i8)).collect::<Int8Array>()),
        Arrow::Int16 => Arc::new(ints().map(|v| v.map(|v| v as i16)).collect::<Int16Array>()),
        Arrow::Int32 => Arc::new(ints().map(|v| v.map(|v| v as i32)).collect::<Int32Array>()),
        // Rounded: what a float column is.
        Arrow::Float32 => Arc::new(
            (0..array.len())
                .map(|i| held(i).then(|| array.as_primitive::<Float64Type>().value(i) as f32))
                .collect::<Float32Array>(),
        ),
        // Every day an i64 of microseconds reaches is an i32.
        Arrow::Date32 => Arc::new(
            (array.as_primitive::<TimestampMicrosecondType>().iter())
                .map(|v| v.map(|v| v.div_euclid(MICROS_PER_DAY) as i32))
                .collect::<Date32Array>(),
        ),
        Arrow::Timestamp(TimeUnit::Microsecond, None) => Arc::new(
            array
                .as_primitive::<TimestampMicrosecondType>()
                .clone()
                .with_timezone_opt(None::<String>),
        ),
        Arrow::FixedSizeBinary(n) => Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                (0..array.len()).map(|i| held(i).then(|| fixed_bytes(array, i)).flatten()),
                *n,
            )
            .expect("each value `misfit` passes is `n` bytes"),
        ),
        to => unreachable!("`with_written` narrows a leaf to no {to}"),
    }
}

/// Adds each row's bytes of `array` to `sizes`: its fixed width, or a string's length and offset, and a list's items.
fn add_sizes(array: &ArrayRef, sizes: &mut [u32]) {
    use arrow_array::cast::AsArray;
    use arrow_schema::DataType as Arrow;
    match array.data_type() {
        Arrow::Struct(_) => {
            for child in array.as_struct().columns() {
                add_sizes(child, sizes);
            }
        }
        Arrow::List(_) => {
            let list = array.as_list::<i32>();
            let mut items = vec![0; list.values().len()];
            add_sizes(list.values(), &mut items);
            for (row, w) in list.offsets().windows(2).enumerate() {
                sizes[row] += 4 + items[w[0] as usize..w[1] as usize].iter().sum::<u32>();
            }
        }
        Arrow::Utf8 | Arrow::Binary => {
            let offsets = match array.data_type() {
                Arrow::Utf8 => array.as_string::<i32>().offsets().clone(),
                _ => array.as_binary::<i32>().offsets().clone(),
            };
            for (row, w) in offsets.windows(2).enumerate() {
                sizes[row] += 4 + (w[1] - w[0]) as u32;
            }
        }
        other => {
            let width = other.primitive_width().unwrap_or(1) as u32;
            sizes.iter_mut().for_each(|s| *s += width);
        }
    }
}

/// Writes one Parquet file a row group at a time, so a file larger than memory streams out as it grows.
pub(crate) struct FileWriter {
    opening: Opening,
    /// `None` until the rows that decide how the file's variants are shredded have arrived, and while the file is
    /// `away`.
    open: Option<Box<Open>>,
    away: Option<Away>,
    /// What the file had when it was last `open`.
    encoded: EncodedBytes,
    /// Rows not yet written: all of them until the file is open, and a sorted file's until its row group ends.
    held: Vec<RecordBatch>,
    held_bytes: usize,
    rows: u64,
    /// The schema the rows were cut to, which each batch is relabelled from (`relabel`) when the batch's schema
    /// differs from `written`. `None` for a table's own rows, which are already in the file's schema.
    schema: Option<Schema>,
    /// The record's columns this file holds null: those of a partition value that is empty.
    nulled: Vec<usize>,
    /// Bytes of the rows in the row group in progress, as Arrow holds them.
    row_bytes: usize,
    /// Sorts the rows of each row group; None when they stay in the order they came in.
    sorter: Option<Arc<Sorter>>,
    sketching: Sketching,
    /// Finds how its rows are spread over the columns of its table's sort order, for its footer; None when the order takes
    /// no curve.
    spreading: Option<Spreading>,
    /// Whether compaction writes it (`Footer`).
    compacted: bool,
}

/// An open file while another thread encodes a block of rows into it ([`FileWriter::write_beside`]). If the writer is
/// dropped meanwhile, as when a merge fails, that thread ends once it has encoded the block.
struct Away {
    thread: std::thread::JoinHandle<Box<Open>>,
    /// The block's size in Arrow.
    bytes: usize,
}

/// The bytes that an open file has encoded, and what its codecs hold.
#[derive(Clone, Copy, Default)]
struct EncodedBytes {
    /// The row group in progress: its pages, compressed, and an estimate of what is not yet in a page.
    row_group: usize,
    /// The row groups before it.
    file: usize,
    codecs: usize,
    /// All the memory that the columns of the row group in progress use. Before its first row, this is what they would
    /// use if each had a dictionary of numbers.
    memory: usize,
}

/// What a file is opened with.
struct Opening {
    /// The file's schema, its variants whole: the written columns, then the computed ones.
    file: Arc<ArrowSchema>,
    props: WriterProperties,
    /// The logical type of each column whose field id is named.
    annotations: Vec<(i32, LogicalType)>,
    /// Whether each variant group is annotated as Parquet's variant (`annotate`).
    variants: bool,
    /// How the file's variants are shredded; whole when `None`.
    shredding: Option<Shredding>,
    row_groups: RowGroups,
}

/// A file whose columns are chosen.
pub(crate) struct Open {
    /// Its columns, the variants shredded.
    schema: Arc<ArrowSchema>,
    writer: SerializedFileWriter<Sink>,
    row_groups: ArrowRowGroupWriterFactory,
    /// The row group in progress: for each column of `schema`, the writers of its Parquet columns. Empty before the row
    /// group's first row.
    columns: Vec<Vec<ArrowColumnWriter>>,
    sink: Sink,
    /// For each variant column it names, the type that column is shredded into (`parquet_variant::shape`).
    shapes: Vec<(usize, Arrow)>,
    /// The memory its columns' codecs and bloom filters use while a row group is in progress. Each row group has its
    /// own.
    codec_bytes: usize,
    /// The memory that one column's codec holds.
    column_codec_bytes: usize,
}

/// A finished file's footer metadata, from which a format derives its statistics, and its columns' sketches.
pub struct Written {
    pub(crate) metadata: ParquetMetaData,
    pub(crate) sketches: Vec<Sketch>,
    /// The table's sort order that the file is in (`Schema::with_sorted`); None when it is in none.
    pub(crate) sort_order: Option<SortOrder>,
}

/// `node` with each node whose field id `annotations` names taking its logical type, and with `variants` each variant
/// group (`variant_group`) annotated as Parquet's variant. `variants` is for a file of the record's own schema
/// (`Schema::with_native_variants`), where only a variant group holds required fields named `metadata` and `value`: a
/// record's fields are all nullable. A table's schema may hold such a struct of its own, so a table names its
/// variants in `annotations`.
fn annotate(node: &TypePtr, annotations: &[(i32, LogicalType)], variants: bool) -> TypePtr {
    let info = node.get_basic_info();
    let named = (info.has_id())
        .then(|| {
            annotations
                .iter()
                .find(|(id, _)| *id == info.id())
                .map(|(_, l)| l.clone())
        })
        .flatten();
    let (logical, converted) =
        match named.or_else(|| (variants && is_variant_type(node)).then(|| LogicalType::variant(Some(1)))) {
            Some(logical) => (Some(logical), parquet::basic::ConvertedType::NONE),
            None => (info.logical_type_ref().cloned(), info.converted_type()),
        };
    let id = info.has_id().then(|| info.id());
    let built = match node.as_ref() {
        ParquetType::GroupType { fields, .. } => {
            let fields = fields.iter().map(|f| annotate(f, annotations, variants)).collect();
            let builder = ParquetType::group_type_builder(info.name())
                .with_fields(fields)
                .with_logical_type(logical)
                .with_converted_type(converted)
                .with_id(id);
            match info.has_repetition() {
                true => builder.with_repetition(info.repetition()).build(),
                false => builder.build(),
            }
        }
        ParquetType::PrimitiveType {
            physical_type,
            type_length,
            scale,
            precision,
            ..
        } => ParquetType::primitive_type_builder(info.name(), *physical_type)
            .with_repetition(info.repetition())
            .with_logical_type(logical)
            .with_converted_type(converted)
            .with_length(*type_length)
            .with_precision(*precision)
            .with_scale(*scale)
            .with_id(id)
            .build(),
    };
    Arc::new(built.expect("the converter's own node, its logical type one Parquet allows there"))
}

/// Whether `node` is the converter's node of a variant group: required binary `metadata` and `value`.
fn is_variant_type(node: &TypePtr) -> bool {
    use parquet::basic::{Repetition, Type as Physical};
    let required_binary = |f: &TypePtr, name: &str| {
        f.name() == name
            && f.is_primitive()
            && f.get_physical_type() == Physical::BYTE_ARRAY
            && f.get_basic_info().repetition() == Repetition::REQUIRED
    };
    !node.is_primitive()
        && matches!(node.get_fields(), [m, v] if required_binary(m, "metadata") && required_binary(v, "value"))
}

/// What the Parquet writer writes into, shared with the `FileWriter` that drains it.
#[derive(Clone, Default)]
struct Sink(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Sink {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Sink {
    fn drain(&self) -> Vec<u8> {
        std::mem::take(&mut *self.0.lock())
    }
}

/// The codec that `name`, the value of a table's property, stands for in any case: at the destination's level when it
/// is the destination's codec, else at its default. The destination's when the property is unset, and None when this
/// writer has no such codec.
pub(crate) fn codec(name: Option<&str>, destination: Compression) -> Option<Compression> {
    let Some(name) = name.map(str::to_ascii_lowercase) else {
        return Some(destination);
    };
    let name = match name.as_str() {
        "uncompressed" => "none",
        "lz4_raw" => "lz4",
        name => name,
    };
    std::iter::once(destination)
        .chain(Compression::ALL)
        .find(|codec| codec.as_property() == name)
}

/// The settings a file compressed with `codec` is written with, to which the caller adds what its table asks. It
/// compresses at `level` where that is in the codec's range, else at the level `codec` holds.
pub(crate) fn properties(codec: Compression, level: Option<i32>) -> WriterPropertiesBuilder {
    use parquet::basic::{GzipLevel, ZstdLevel};
    let compression = match codec {
        Compression::None => Codec::UNCOMPRESSED,
        Compression::Gzip(own) => Codec::GZIP(
            (level.and_then(|l| u32::try_from(l).ok()))
                .and_then(|l| GzipLevel::try_new(l).ok())
                .unwrap_or(GzipLevel::try_new(own.get().into()).expect("a gzip level the loader checked")),
        ),
        Compression::Snappy => Codec::SNAPPY,
        Compression::Lz4(_) => Codec::LZ4_RAW,
        Compression::Zstd(own) => Codec::ZSTD(
            (level.and_then(|l| ZstdLevel::try_new(l).ok()))
                .unwrap_or(ZstdLevel::try_new(own.into()).expect("a zstd level the loader checked")),
        ),
    };
    // Row groups end where `take_row_group` says, not where the writer's own limits fall.
    WriterProperties::builder()
        .set_compression(compression)
        .set_max_row_group_row_count(None)
        .set_max_row_group_bytes(None)
}

impl From<Compression> for WriterProperties {
    fn from(codec: Compression) -> WriterProperties {
        properties(codec, None).build()
    }
}

/// The columns a file of `schema` is written with: the schema's own that it keeps, then the computed ones.
fn file_schema(schema: &Schema) -> Arc<ArrowSchema> {
    let own = schema.written.as_ref().unwrap_or(&schema.arrow);
    if schema.computed.is_empty() && !schema.leaves_out_partitions {
        return own.clone();
    }
    let fields: Vec<Arc<Field>> = (own.fields().iter().enumerate())
        .filter(|(at, _)| schema.keeps(*at))
        .map(|(_, field)| field.clone())
        .chain(schema.computed.iter().map(|c| c.field()))
        .collect();
    Arc::new(ArrowSchema::new_with_metadata(fields, own.metadata().clone()))
}

/// The Parquet columns of `file`, written with `props`.
fn columns_of(file: &ArrowSchema, props: &WriterProperties) -> SchemaDescriptor {
    (ArrowSchemaConverter::new().with_coerce_types(props.coerce_types()))
        .convert(file)
        .expect("a writable schema")
}

/// The memory that a file of `schema` uses for its column codecs and bloom filters while a row group is in progress,
/// and for its sketches while the file is open.
pub(crate) fn codec_bytes(schema: &Schema, props: &WriterProperties) -> usize {
    let file = file_schema(schema);
    let spreading = schema.sort_order().and_then(|order| Spreading::new(order, None));
    let sketches = Sketching::of(&file, &schema.sketched).bytes() + spreading.map_or(0, |spreading| spreading.bytes());
    columns_bytes(&columns_of(&file, props), props) + sketches
}

/// The columns of `file` that hold a table's variants (`variant_group`).
fn variant_columns(file: &ArrowSchema) -> impl Iterator<Item = usize> {
    let group = variant_group();
    (0..file.fields().len()).filter(move |&c| *file.field(c).data_type() == group)
}

/// The memory that the codecs and bloom filters of `file`'s columns, written with `props`, use while a row group is in
/// progress. The writer allocates each filter whole when the row group starts.
fn columns_bytes(file: &SchemaDescriptor, props: &WriterProperties) -> usize {
    let filters = (file.columns().iter())
        .filter_map(|column| props.bloom_filter_properties(column.path()))
        .filter_map(|filter| Sbbf::new_with_ndv_fpp(filter.ndv(), filter.fpp()).ok())
        .map(|filter| filter.num_blocks() * BITSET_MIN_LENGTH);
    columns_codec_bytes(file.num_columns(), props) + filters.sum::<usize>()
}

/// What the codecs of `columns`, written with `props`, hold while a row group is in progress. Each column compresses its
/// pages and its dictionary with a codec of its own, and a zstd codec keeps its context between pages.
pub(crate) fn columns_codec_bytes(columns: usize, props: &WriterProperties) -> usize {
    match props.compression(&ColumnPath::new(Vec::new())) {
        Codec::ZSTD(level) => {
            let page = props.data_page_size_limit().max(props.dictionary_page_size_limit());
            columns * crate::io::files::zstd_bytes(level.compression_level(), Some(page))
        }
        _ => 0,
    }
}

impl Opening {
    /// How many of the file's first rows choose its columns.
    fn sampled(&self) -> u64 {
        self.shredding.map_or(0, |shredding| shredding.rows as u64)
    }

    /// Opens the file, its variants shredded by its first rows, `held`.
    fn open(&self, held: &[RecordBatch]) -> Open {
        let shapes = self.shredding.map_or(Vec::new(), |Shredding { rows, mut columns }| {
            (variant_columns(&self.file))
                .filter_map(|c| {
                    let groups = held.iter().map(|batch| batch.column(c));
                    Some((c, parquet_variant::shape(groups, rows, &mut columns)?))
                })
                .collect()
        });
        let file = shredded(RecordBatch::new_empty(self.file.clone()), &shapes).schema();
        let sink = Sink::default();
        let mut options = ArrowWriterOptions::new();
        let converted = columns_of(&file, &self.props);
        let codec_bytes = columns_bytes(&converted, &self.props);
        if !self.annotations.is_empty() || self.variants {
            let root = annotate(&converted.root_schema_ptr(), &self.annotations, self.variants);
            options = options.with_parquet_schema(SchemaDescriptor::new(root));
        }
        // Writing to memory fails only on a schema Parquet cannot hold, and `Schema::new` refuses those.
        let options = options.with_properties(self.props.clone());
        let writer = ArrowWriter::try_new_with_options(sink.clone(), file.clone(), options);
        let (writer, row_groups) = (writer.and_then(ArrowWriter::into_serialized_writer)).expect("a writable schema");
        Open {
            schema: file,
            writer,
            row_groups,
            columns: Vec::new(),
            sink,
            shapes,
            codec_bytes,
            column_codec_bytes: columns_codec_bytes(1, &self.props),
        }
    }
}

impl Open {
    /// Makes the column writers of a new row group.
    fn start_row_group(&mut self) {
        let at = self.writer.flushed_row_groups().len();
        self.columns.resize_with(self.schema.fields().len(), Vec::new);
        let writers = self.row_groups.create_column_writers(at).expect("a writable schema");
        for (leaf, writer) in writers.into_iter().enumerate() {
            self.columns[self.writer.schema_descr().get_column_root_idx(leaf)].push(writer);
        }
    }

    /// Writes `batches` to the row group in progress. This thread and `more` others each encode one column after
    /// another.
    fn write(&mut self, batches: impl IntoIterator<Item = RecordBatch>, more: usize) {
        let batches: Vec<_> = (batches.into_iter())
            .filter(|batch| batch.num_rows() > 0)
            .map(|batch| shredded(batch, &self.shapes))
            .collect();
        if batches.is_empty() {
            return;
        }
        if self.columns.is_empty() {
            self.start_row_group();
        }
        let mut left: Vec<_> = self.schema.fields().iter().zip(&mut self.columns).enumerate().collect();
        if more > 0 {
            // Taken from the end, so the largest column is encoded first and is less likely to be still running when the
            // others are done.
            left.sort_by_cached_key(|(_, (_, writers))| encoded_bytes(writers));
        }
        let (left, span) = (Mutex::new(left), tracing::Span::current());
        let encode = || {
            while let Some((at, (field, writers))) = { left.lock().pop() } {
                for batch in &batches {
                    let leaves = compute_leaves(field, batch.column(at)).expect("a column of the writer's own schema");
                    for (writer, leaf) in writers.iter_mut().zip(&leaves) {
                        writer.write(leaf).expect("a column of the writer's own schema");
                    }
                }
            }
        };
        std::thread::scope(|threads| {
            for _ in 0..more {
                let thread = std::thread::Builder::new().name(BLOCK_ENCODER.into());
                (thread.spawn_scoped(threads, || span.in_scope(encode))).expect("a thread");
            }
            encode();
        });
    }

    /// Writes `batches` as one row group. Each column is encoded and its dictionary freed before the next column starts,
    /// so only one dictionary grows at a time.
    fn write_row_group(&mut self, batches: Vec<RecordBatch>) {
        if batches.is_empty() {
            return;
        }
        self.start_row_group();
        let mut group = self.writer.next_row_group().expect("writing to memory");
        let mut batches: Vec<_> = (batches.into_iter())
            .map(|batch| batch.columns().to_vec().into_iter())
            .collect();
        for (field, writers) in self.schema.fields().iter().zip(self.columns.drain(..)) {
            let leaves: Vec<_> = (batches.iter_mut().filter_map(Iterator::next))
                .map(|column| compute_leaves(field, &column).expect("a column of the writer's own schema"))
                .collect();
            for (leaf, mut writer) in writers.into_iter().enumerate() {
                for batch in &leaves {
                    writer.write(&batch[leaf]).expect("a column of the writer's own schema");
                }
                let chunk = writer.close().expect("writing to memory");
                chunk.append_to_row_group(&mut group).expect("writing to memory");
            }
        }
        group.close().expect("writing to memory");
    }

    /// Ends the row group in progress, if it has a row.
    fn end_row_group(&mut self) {
        if self.columns.is_empty() {
            return;
        }
        let mut group = self.writer.next_row_group().expect("writing to memory");
        for writer in self.columns.drain(..).flatten() {
            let chunk = writer.close().expect("writing to memory");
            chunk.append_to_row_group(&mut group).expect("writing to memory");
        }
        group.close().expect("writing to memory");
    }

    /// Hands back every byte written so far and not yet taken.
    fn take(&mut self) -> Vec<u8> {
        // The bytes sit in the writer's own buffer until it is flushed.
        self.writer.flush().expect("writing to memory");
        self.sink.drain()
    }

    fn encoded(&self) -> EncodedBytes {
        EncodedBytes {
            row_group: self.columns.iter().map(|writers| encoded_bytes(writers)).sum(),
            // The writer counts every byte it has encoded, taken or still buffered on its way to the sink.
            file: self.writer.bytes_written(),
            codecs: self.codec_bytes,
            memory: match self.columns.is_empty() {
                true => self.codec_bytes + self.writer.schema_descr().num_columns() * DICTIONARY_BYTES,
                // A column counts its own bloom filter.
                false => (self.columns.iter().flatten())
                    .map(|column| column.memory_size() + self.column_codec_bytes)
                    .sum(),
            },
        }
    }
}

/// The memory that a numeric column's dictionary uses from its first row (`parquet`'s `DEFAULT_DEDUP_CAPACITY`).
const DICTIONARY_BYTES: usize = 72 << 10;

/// The most memory that a dictionary uses for each different value.
const DICTIONARY_ENTRY_BYTES: usize = 64;

/// The fewest bytes that a value uses in a dictionary's page.
const LEAST_VALUE_BYTES: usize = 4;

/// The name of a thread that encodes a block of rows.
const BLOCK_ENCODER: &str = "smeltr-block-encoder";

/// The bytes that the writers of a column have encoded, with an estimate of what is not yet in a page.
fn encoded_bytes(writers: &[ArrowColumnWriter]) -> usize {
    writers.iter().map(|writer| writer.get_estimated_total_bytes()).sum()
}

/// The most bytes of rows, as Arrow holds them, that are encoded in one go on other threads. Smaller blocks spend more
/// on starting the threads, and larger ones gain nothing.
const BLOCK_BYTES: usize = 4 << 20;

impl FileWriter {
    /// Returns a writer for rows of chunks cut to `schema`, its bytes written as `props` say: each column whose
    /// field id the schema's annotations name takes its logical type, and with native variants each variant group is
    /// annotated as Parquet's variant (`annotate`).
    pub(crate) fn open(schema: &Schema, props: &WriterProperties) -> FileWriter {
        let opening = Opening {
            file: file_schema(schema),
            props: props.clone(),
            annotations: schema.annotations.to_vec(),
            variants: schema.native_variants,
            shredding: schema.shredding,
            row_groups: schema.row_groups,
        };
        FileWriter::new(Some(schema.clone()), opening)
    }

    /// A writer of a table's own files, of `schema`, each column whose field id `annotations` names taking its logical
    /// type, for rows already in that schema (`write_batch`), its variants shredded as `shredding` says and its
    /// row groups ended as `row_groups` says.
    pub(crate) fn of_table(
        schema: Arc<ArrowSchema>,
        props: &WriterProperties,
        annotations: &[(i32, LogicalType)],
        shredding: Option<Shredding>,
        row_groups: RowGroups,
    ) -> FileWriter {
        let opening = Opening {
            file: schema,
            props: props.clone(),
            annotations: annotations.to_vec(),
            variants: false,
            shredding,
            row_groups,
        };
        FileWriter::new(None, opening)
    }

    /// A writer of the file `opening` describes, for rows cut to `cut`.
    fn new(cut: Option<Schema>, mut opening: Opening) -> FileWriter {
        // A file with no variant waits for no rows.
        opening.shredding = (opening.shredding).filter(|_| variant_columns(&opening.file).next().is_some());
        let sorter = cut.as_ref().and_then(|schema| schema.sorter.clone());
        FileWriter {
            open: None,
            away: None,
            encoded: EncodedBytes::default(),
            held: Vec::new(),
            rows: 0,
            sketching: Sketching::of(&opening.file, cut.as_ref().map_or(&[][..], |schema| &schema.sketched)),
            spreading: sorter.as_ref().and_then(|sorter| Spreading::new(sorter.order(), None)),
            compacted: false,
            sorter,
            schema: cut,
            nulled: Vec::new(),
            held_bytes: 0,
            row_bytes: 0,
            opening,
        }
    }

    /// This writer, its rows sorted by `sorter`.
    pub(crate) fn sorted_by(self, sorter: Arc<Sorter>) -> FileWriter {
        FileWriter {
            sorter: Some(sorter),
            ..self
        }
    }

    /// This writer, for compaction: its file keeps the spread of its rows over the columns of `order`, which its rows are
    /// already sorted by, or are sorted by with [`FileWriter::sorted_by`]. `merge` is the spread of all the rows of the
    /// merge that writes it, when that is known.
    pub(crate) fn spread_over(self, order: &SortOrder, merge: Option<Spread>) -> FileWriter {
        FileWriter {
            spreading: Spreading::new(order, merge),
            compacted: true,
            ..self
        }
    }

    /// A file of the partition whose values are `values`, by field name.
    pub(crate) fn of_partition(schema: &Schema, props: &WriterProperties, values: &[(String, String)]) -> FileWriter {
        let empty = |name: &String| values.iter().any(|(n, v)| n == name && v.is_empty());
        FileWriter {
            nulled: (schema.partition_columns.iter())
                .filter(|(name, _)| empty(name))
                .map(|(_, at)| *at)
                .collect(),
            ..FileWriter::open(schema, props)
        }
    }

    /// Appends `rows` to the row group in progress. Every row's chunk has the writer's schema (the caller checks
    /// `Schema::matches`).
    pub(crate) fn write<'a>(&mut self, rows: impl IntoIterator<Item = &'a Columns>) {
        let mut chunks: Vec<&Arc<Chunk>> = Vec::new();
        let mut at: Vec<(usize, usize)> = Vec::new();
        for c in rows {
            let i = match chunks.iter().rposition(|k| Arc::ptr_eq(k, &c.chunk)) {
                Some(i) => i,
                None => {
                    chunks.push(&c.chunk);
                    chunks.len() - 1
                }
            };
            at.push((i, c.row as usize));
        }
        if at.is_empty() {
            return;
        }
        let batches: Vec<&RecordBatch> = chunks.iter().map(|c| &c.batch).collect();
        let mut batch = arrow_select::interleave::interleave_record_batch(&batches, &at).expect("chunks of one schema");
        let computed: Vec<ArrayRef> = self
            .schema
            .iter()
            .flat_map(|s| &s.computed)
            .map(|c| c.fill(&batch))
            .collect();
        if let Some(
            schema @ Schema {
                written: Some(written), ..
            },
        ) = &self.schema
        {
            let variants: Option<Vec<&RecordBatch>> = chunks.iter().map(|c| c.variants.as_ref()).collect();
            let variants = variants
                .map(|v| arrow_select::interleave::interleave_record_batch(&v, &at).expect("chunks of one schema"));
            batch = relabel(&batch, &schema.own, variants.as_ref(), written, &schema.defaults);
        }
        if let Some(schema) = &self.schema
            && (!self.nulled.is_empty() || !computed.is_empty() || schema.leaves_out_partitions)
        {
            let columns = (batch.columns().iter().enumerate())
                .filter(|(at, _)| schema.keeps(*at))
                .map(|(at, column)| match self.nulled.contains(&at) {
                    true => new_null_array(column.data_type(), batch.num_rows()),
                    false => column.clone(),
                })
                .chain(computed)
                .collect();
            batch = RecordBatch::try_new(self.opening.file.clone(), columns).expect("columns of their fields' types");
        }
        self.write_batch(batch);
    }

    /// Whether the file's rows are sorted. Rows are sorted one row group at a time, so the whole file is sorted only when
    /// it has a single row group.
    pub(crate) fn is_sorted(&self) -> bool {
        self.sorter.is_some()
    }

    /// The table's sort order that the file is in (`Schema::with_sorted`); None when it is in none.
    pub(crate) fn sort_order(&self) -> Option<&SortOrder> {
        self.schema.as_ref().and_then(Schema::sort_order)
    }

    /// Err when the file is shredded and `batch`, of the writer's own schema, has a variant that cannot be
    /// shredded.
    pub(crate) fn check_shreds(&self, batch: &RecordBatch) -> Result<(), String> {
        match self.opening.shredding {
            Some(_) => {
                variant_columns(&self.opening.file).try_for_each(|c| parquet_variant::check_reads(batch.column(c)))
            }
            None => Ok(()),
        }
    }

    /// Appends `batch`, of the writer's own schema, to the row group in progress.
    pub(crate) fn write_batch(&mut self, batch: RecordBatch) {
        self.write_beside(batch, 0);
    }

    /// Appends `batch` as [`FileWriter::write_batch`] does, and encodes on `threads` other threads while the caller
    /// goes on. The rows wait until they make a block, and a block waits for the one before it, so the file keeps at
    /// most [`FileWriter::blocks_bytes`] of rows, plus one batch for each block, in memory for this. A file
    /// that sorts its rows encodes them when its row group ends, on the caller's thread.
    pub(crate) fn write_beside(&mut self, batch: RecordBatch, threads: usize) {
        self.sketching.update(&batch);
        if let Some(spreading) = &mut self.spreading {
            (spreading.add(&batch)).expect("columns of types that sort");
        }
        self.rows += batch.num_rows() as u64;
        self.held_bytes += batch.get_array_memory_size();
        let held = |column: &ArrayRef| column.to_data().get_slice_memory_size().expect("a type Parquet holds");
        self.row_bytes += batch.columns().iter().map(held).sum::<usize>();
        self.held.push(batch);
        if !self.is_open() && self.rows >= self.opening.sampled() {
            self.keep(Box::new(self.opening.open(&self.held)));
        }
        if !self.is_open() || self.is_sorted() {
            return;
        }
        match threads.checked_sub(1) {
            None => {
                self.opened();
            }
            Some(more) if self.held_bytes >= self.blocks_bytes() / 2 => self.encode_beside(more),
            Some(_) => {}
        }
    }

    fn is_open(&self) -> bool {
        self.open.is_some() || self.away.is_some()
    }

    fn keep(&mut self, open: Box<Open>) -> &mut Open {
        self.encoded = open.encoded();
        self.open.insert(open)
    }

    /// Starts to encode the rows in `held` on another thread and `more` beside it.
    fn encode_beside(&mut self, more: usize) {
        let mut open = self.take_open();
        self.encoded = open.encoded();
        let held = std::mem::take(&mut self.held);
        let bytes = std::mem::take(&mut self.held_bytes);
        let thread = crate::sync::spawn_joined(BLOCK_ENCODER, move || {
            open.write(held, more);
            open
        });
        self.away = Some(Away { thread, bytes });
    }

    /// The open file, once no other thread encodes into it. If it is not open yet, the rows in `held` choose its
    /// columns.
    fn take_open(&mut self) -> Box<Open> {
        match self.away.take() {
            Some(away) => crate::sync::joined(away.thread),
            None => (self.open.take()).unwrap_or_else(|| Box::new(self.opening.open(&self.held))),
        }
    }

    /// The most bytes that [`FileWriter::write_beside`] keeps in memory as rows, not counting the one batch by which
    /// each block can pass its half: the block being encoded, and the one that fills meanwhile.
    pub(crate) fn blocks_bytes(&self) -> usize {
        2 * BLOCK_BYTES.min(self.opening.row_groups.bytes / 32)
    }

    /// Whether `full` is true of this file when its rows are counted at their encoded size.
    pub(crate) fn is_full(&mut self, full: impl Fn(&FileWriter) -> bool) -> bool {
        if full(self) && self.is_open() && !self.is_sorted() {
            self.opened();
        }
        full(self)
    }

    /// The open file, with every row in `held` written to it, sorted first if the file is sorted. If it is not open yet,
    /// those rows choose its columns first.
    pub(crate) fn opened(&mut self) -> &mut Open {
        let mut open = self.take_open();
        self.held_bytes = 0;
        let held = std::mem::take(&mut self.held);
        match &self.sorter {
            Some(sorter) => {
                let mut sorted = Vec::new();
                (sorter.sort(&held, |batch| sorted.push(shredded(batch, &open.shapes))))
                    .expect("columns of the types the sorter was made for");
                drop(held);
                open.write_row_group(sorted);
            }
            None => open.write(held, 0),
        }
        self.keep(open)
    }

    /// Bytes of the row group in progress: its pages, compressed, and what is not yet in a page, encoded. Rows still
    /// in `held` count at their size in Arrow.
    pub(crate) fn in_progress_bytes(&self) -> usize {
        self.held_bytes + self.away.as_ref().map_or(0, |away| away.bytes) + self.encoded.row_group
    }

    /// How many more bytes the row group in progress takes before it ends.
    pub(crate) fn row_group_room(&self) -> usize {
        let RowGroups { bytes, uncompressed } = self.opening.row_groups;
        bytes.saturating_sub(match uncompressed {
            true => self.row_bytes,
            false => self.in_progress_bytes(),
        })
    }

    /// The memory this file uses besides the bytes it has encoded: its columns' codecs and bloom filters until the row
    /// group in progress is taken, and its sketches until the file is finished.
    pub fn codec_bytes(&self) -> usize {
        let codecs = if self.in_progress_bytes() > 0 {
            self.encoded.codecs
        } else {
            0
        };
        codecs + self.sketch_bytes()
    }

    fn sketch_bytes(&self) -> usize {
        self.sketching.bytes() + self.spreading.as_ref().map_or(0, Spreading::bytes)
    }

    /// All the memory this file uses. For a file that sorts its rows, it includes the most that sorting and encoding them
    /// takes.
    pub(crate) fn memory_bytes(&self) -> usize {
        self.in_progress_bytes() - self.encoded.row_group
            + self.encoded.memory
            + self.sketch_bytes()
            + self.sorting_bytes()
    }

    /// The memory that sorting and encoding a file's rows takes on top of the rows: a sorted copy, each row's place, and
    /// the dictionary of the column being encoded, counted as if all its values differ. The encoded bytes replace the
    /// copy.
    pub(crate) fn sorting_bytes(&self) -> usize {
        if !self.is_sorted() {
            return 0;
        }
        let rows = usize::try_from(self.rows).expect("rows in memory");
        let entries = rows.min(self.opening.props.dictionary_page_size_limit() / LEAST_VALUE_BYTES);
        self.in_progress_bytes() + rows * crate::io::sort::SORTED_ROW_BYTES + entries * DICTIONARY_ENTRY_BYTES
    }

    /// Chooses the file's columns from the rows it has. Returns what [`FileWriter::codec_bytes`] gives while rows are in
    /// progress.
    pub(crate) fn shaped_codec_bytes(&mut self) -> usize {
        self.opened();
        self.encoded.codecs + self.sketch_bytes()
    }

    /// The memory to plan for this file besides the bytes it encodes: what its codecs, bloom filters, dictionaries and
    /// sketches use when its variants are shredded into the most columns allowed.
    pub(crate) fn planned_bytes(&self) -> usize {
        let Opening { file, props, .. } = &self.opening;
        let shredded = self.opening.shredding.map_or(0, |shredding| shredding.columns);
        let file = columns_of(file, props);
        let dictionaries = (file.num_columns() + shredded) * DICTIONARY_BYTES;
        columns_bytes(&file, props) + columns_codec_bytes(shredded, props) + dictionaries + self.sketch_bytes()
    }

    /// Ends the row group in progress and hands back every byte written so far and not yet taken. Empty if nothing is
    /// in progress and nothing is pending.
    pub(crate) fn take_row_group(&mut self) -> Vec<u8> {
        self.row_bytes = 0;
        let open = self.opened();
        // Only the file's magic is pending before the first row, and it goes out with the first row group.
        if open.columns.is_empty() && open.writer.flushed_row_groups().is_empty() {
            return Vec::new();
        }
        open.end_row_group();
        let bytes = open.take();
        self.encoded = open.encoded();
        bytes
    }

    /// Bytes the finished file will have had so far: taken bytes plus what `take_row_group` would return now
    /// (an estimate for the row group in progress).
    pub(crate) fn bytes_written(&self) -> usize {
        self.encoded.file + self.in_progress_bytes()
    }

    /// Row count written, in progress included.
    pub(crate) fn rows(&self) -> u64 {
        self.rows
    }

    /// Ends the file: the remaining bytes (the last row group and the footer), and what was written.
    pub(crate) fn finish(mut self) -> (Vec<u8>, Written) {
        let sort_order = self.sort_order().cloned();
        let spreading = self.spreading.take();
        let (rows, compacted) = (self.rows, self.compacted);
        let open = self.opened();
        open.end_row_group();
        if let Some(spreading) = spreading {
            open.writer.append_key_value_metadata(spreading.footer(rows, compacted));
        }
        let metadata = open.writer.finish().expect("writing to memory");
        let bytes = open.take();
        let sketches = self.sketching.finish();
        let written = Written {
            metadata,
            sketches,
            sort_order,
        };
        (bytes, written)
    }
}

/// `batch` with each column `shapes` names shredded into its shape.
fn shredded(batch: RecordBatch, shapes: &[(usize, Arrow)]) -> RecordBatch {
    if shapes.is_empty() {
        return batch;
    }
    let mut fields = batch.schema().fields().to_vec();
    let mut columns = batch.columns().to_vec();
    for (c, shape) in shapes {
        columns[*c] = parquet_variant::shredded(&columns[*c], shape);
        fields[*c] = Arc::new((*fields[*c]).clone().with_data_type(columns[*c].data_type().clone()));
    }
    RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).expect("columns of their fields' types")
}

/// One Parquet file of `rows`, each cut to `schema`, one row group, each column chunk compressed with `codec`.
pub fn write<'a>(schema: &Schema, rows: impl IntoIterator<Item = &'a Columns>, codec: Compression) -> Vec<u8> {
    let mut rows = rows.into_iter().peekable();
    if rows.peek().is_none() {
        return Vec::new();
    }
    let mut writer = FileWriter::open(schema, &codec.into());
    writer.write(rows);
    writer.finish().0
}

fn node(ty: &DataType, path: &str) -> Result<Node, String> {
    let (valueless, held): (Vec<_>, Vec<_>) = match ty {
        DataType::Struct(fields, _) => fields.iter().partition(|(_, t)| !holds_values(t)),
        _ => Default::default(),
    };
    // A field that never holds a value is not a column, so a table's column of that name is a column the record
    // lacks.
    let ty = &match ty {
        DataType::Struct(_, open) => DataType::Struct(held.into_iter().cloned().collect(), *open),
        other => other.clone(),
    };
    let (kind, arrow) = match ty {
        DataType::Null => unreachable!("a field that never holds a value reached `node`, which strips them"),
        DataType::Bool => (Kind::Bool, Arrow::Boolean),
        DataType::I64 | DataType::Duration => (Kind::Int, Arrow::Int64),
        DataType::F64 => (Kind::Float, Arrow::Float64),
        DataType::DateTime => (Kind::Time, Arrow::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))),
        DataType::Str => (Kind::Text, Arrow::Utf8),
        DataType::Bytes => (Kind::Binary, Arrow::Binary),
        DataType::Variant => (Kind::Variant, Arrow::Utf8),
        DataType::Array(elem) => {
            let elem = node(elem, &format!("{path}[]"))?;
            let field = Arc::new(Field::new_list_field(elem.arrow.clone(), true));
            (Kind::List(Box::new(elem), field.clone()), Arrow::List(field))
        }
        DataType::Struct(fields, open) => {
            if fields.is_empty() && !open {
                let what = if path.is_empty() { "the record" } else { path };
                return Err(format!("{what} is a struct with no fields, which Parquet cannot write"));
            }
            let fields = fields
                .iter()
                .map(|(name, t)| Ok((name.clone(), node(t, &at(path, name))?)))
                .collect::<Result<Vec<_>, String>>()?;
            let mut arrow: Vec<Field> = fields
                .iter()
                .map(|(name, n)| Field::new(name, n.arrow.clone(), true))
                .collect();
            if *open {
                arrow.push(Field::new(OTHER_KEYS, Arrow::Utf8, true));
            }
            let arrow = Fields::from(arrow);
            (
                Kind::Struct(Struct {
                    sources: (0..fields.len()).map(Some).collect(),
                    others: open.then_some(fields.len()),
                    fields,
                    valueless: valueless.into_iter().map(|(name, _)| name.clone()).collect(),
                    open: *open,
                    arrow: arrow.clone(),
                }),
                Arrow::Struct(arrow),
            )
        }
    };
    Ok(Node {
        ty: ty.clone(),
        kind,
        arrow,
    })
}

/// `record` as a destination that writes `other_keys` writes it: every struct closed, an open one's other keys a
/// `str` field of their JSON text after its fields when they are written in one column. Under `each` the record is
/// the one `other_keys::widened` makes, whose keys are fields already, and an open struct no key has reached yet holds
/// no field.
/// Err where a field of an open struct has the name of the other keys' field, or a struct holds no field once its
/// other keys are dropped.
pub(crate) fn written_type(record: &DataType, other_keys: &OtherKeys) -> Result<DataType, String> {
    fn written(ty: &DataType, other_keys: &OtherKeys, path: &str) -> Result<DataType, String> {
        Ok(match ty {
            DataType::Array(element) => DataType::Array(Box::new(written(element, other_keys, &format!("{path}[]"))?)),
            DataType::Struct(fields, open) => {
                let mut fields = (fields.iter())
                    .map(|(name, t)| Ok((name.clone(), written(t, other_keys, &at(path, name))?)))
                    .collect::<Result<Vec<_>, String>>()?;
                match other_keys {
                    OtherKeys::Column(column) if *open => {
                        if fields.iter().any(|(name, _)| **name == **column) {
                            return Err(format!(
                                "{} is a field of an open struct, whose other keys the column {column} holds",
                                at(path, column)
                            ));
                        }
                        fields.push((column.to_string(), DataType::Str));
                    }
                    // A root with no fields is refused. Below the root, `without_empty_structs` leaves such a struct out.
                    OtherKeys::Drop if *open && fields.is_empty() && path.is_empty() => {
                        return Err(
                            "the record is an open struct with no fields, and with its other keys dropped it writes nothing"
                                .into(),
                        );
                    }
                    _ => {}
                }
                DataType::Struct(fields, false)
            }
            other => other.clone(),
        })
    }
    written(record, other_keys, "")
}

/// The paths of the columns `written_type` adds to `record` for its open structs' other keys, when `other_keys`
/// writes them in one column.
pub(crate) fn other_keys_columns(record: &DataType, other_keys: &OtherKeys) -> Vec<String> {
    fn of(t: &DataType, column: &str, path: &str, out: &mut Vec<String>) {
        match t {
            DataType::Array(element) => of(element, column, &format!("{path}[]"), out),
            DataType::Struct(fields, open) => {
                for (name, t) in fields {
                    of(t, column, &at(path, name), out);
                }
                if *open {
                    out.push(at(path, column));
                }
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    if let OtherKeys::Column(column) = other_keys {
        of(record, column, "", &mut out);
    }
    out
}

/// Returns `ty` with each struct below its root whose fields never hold a value made `Null`, under `OtherKeys::Each` or
/// `OtherKeys::Drop`: such a struct has its other keys not written, or none reached yet, and so writes nothing. Under
/// `OtherKeys::Column`, returns `ty` as it is.
pub(crate) fn without_empty_structs(ty: &DataType, other_keys: &OtherKeys) -> DataType {
    if matches!(other_keys, OtherKeys::Column(_)) {
        return ty.clone();
    }
    fn below(ty: &DataType) -> DataType {
        match ty {
            DataType::Struct(fields, open) => {
                let fields: Vec<_> = fields.iter().map(|(n, t)| (n.clone(), below(t))).collect();
                match fields.iter().any(|(_, t)| holds_values(t)) {
                    true => DataType::Struct(fields, *open),
                    false => DataType::Null,
                }
            }
            DataType::Array(element) => DataType::Array(Box::new(below(element))),
            other => other.clone(),
        }
    }
    match ty {
        DataType::Struct(fields, open) => {
            DataType::Struct(fields.iter().map(|(n, t)| (n.clone(), below(t))).collect(), *open)
        }
        other => below(other),
    }
}

/// A struct's columns as the Parquet writer writes them, for a struct of a type `written_type` made. A field that
/// never holds a value is left out: Parquet writes it untyped, which no table type reads, and a column the record
/// does not write reads as null anyway.
pub(crate) fn columns(fields: &[(String, DataType)]) -> Vec<(String, DataType)> {
    fields.iter().filter(|(_, t)| holds_values(t)).cloned().collect()
}

/// Whether a column of `t` can hold a value: it is not `Null`, nor a list or a closed struct of nothing else.
pub(crate) fn holds_values(t: &DataType) -> bool {
    match t {
        DataType::Null => false,
        DataType::Array(element) => holds_values(element),
        DataType::Struct(fields, open) => *open || fields.iter().any(|(_, t)| holds_values(t)),
        _ => true,
    }
}

/// `name` under `path`, as a refusal spells it.
pub(crate) fn at(path: &str, name: &str) -> String {
    if path.is_empty() {
        name.to_string()
    } else {
        format!("{path}.{name}")
    }
}

/// One part of a chunk being cut: the batch rows it reads, and the rows that did not fit, by their place in `rows`.
struct Cut<'r> {
    rows: &'r [u32],
    now: i64,
    unfit: Vec<(u32, String)>,
}

impl Cut<'_> {
    /// The view's rows as `root`, a struct whose columns `arrow` holds.
    fn batch(
        &mut self,
        view: &RecordView<'_>,
        root: &Node,
        arrow: &Arc<ArrowSchema>,
        pool: &mut BufferPool,
    ) -> RecordBatch {
        let Kind::Struct(s) = &root.kind else {
            unreachable!("Schema::new takes only a struct")
        };
        let inherited = vec![None; self.rows.len()];
        let children = self.object(&view.root, view, &inherited, s, "", pool);
        RecordBatch::try_new_with_options(
            arrow.clone(),
            children,
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(self.rows.len())),
        )
        .expect("the columns are cut to the schema they are checked against")
    }

    fn refuse(&mut self, at: usize, said: String) {
        if let Err(i) = self.unfit.binary_search_by_key(&(at as u32), |(r, _)| *r) {
            self.unfit.insert(i, (at as u32, said));
        }
    }

    /// The columns of `s` from the view's object `o`, the record's own at the root. `inherited` is, row by row, what
    /// the parent's unclaimed fields hold at this object's key.
    fn object(
        &mut self,
        o: &record::Object<'_>,
        view: &RecordView<'_>,
        inherited: &[Option<Encoded>],
        s: &Struct,
        path: &str,
        pool: &mut BufferPool,
    ) -> Vec<ArrayRef> {
        let own: Vec<Option<Encoded>> = self
            .rows
            .iter()
            .zip(inherited)
            .map(|(&row, inherited)| o.unclaimed_at(row as usize, *inherited))
            .collect();
        let own_object: Vec<Option<Encoded>> = own.iter().map(|v| v.filter(|v| variant::is_object(*v))).collect();
        let mut children: Vec<ArrayRef> = Vec::with_capacity(s.fields.len() + 1);
        for (name, node) in &s.fields {
            let path = at(path, name);
            let below = || own_object.iter().map(|v| o.member(*v, name)).collect::<Vec<_>>();
            children.push(match (o.field(name), &node.kind) {
                (Some(record::Field::Leaf(col, _)), _) => self.leaf(col, node, &path, pool),
                (Some(record::Field::Object(child)), Kind::Struct(cs)) => {
                    let columns = self.object(child, view, &below(), cs, &path, pool);
                    cs.array(columns)
                }
                (Some(record::Field::Object(child)), Kind::VariantBytes) => {
                    let values: BinaryArray = (self.rows.iter().zip(below()))
                        .map(|(&row, below)| {
                            object_tag(child, below, row as usize).map(|value| {
                                let mut b = Vec::new();
                                tag::encode(&value, &mut b);
                                b
                            })
                        })
                        .collect();
                    Arc::new(values)
                }
                // An object where the column is a variant is written as any variant is (`json::as_string`).
                (Some(record::Field::Object(child)), _) => {
                    json_text(self.rows.iter().zip(below()), |(&row, below), doc| {
                        json::write_object(child, below, &view.leaves, row as usize, doc)
                    })
                }
                // A field only this record names: what the row's unclaimed fields hold at its key, if anything.
                (None, _) => self.members(&below(), node, &path, pool),
            });
        }
        if s.open {
            children.push(other_keys_column(own_object.iter().copied(), |key| {
                o.claims(key) || s.names(key)
            }));
        }
        // Where nothing is written and the unclaimed fields hold a value that is no object, the JSON writer writes that
        // value in the object's place, and no struct holds it.
        for (i, own) in own.iter().enumerate() {
            if let Some(v) = own.filter(|v| !variant::is_object(*v))
                && !children.iter().any(|c| c.is_valid(i))
            {
                let mut doc = Vec::new();
                if json::write_variant(v, &mut doc) {
                    let what = if path.is_empty() { "the record" } else { path };
                    self.refuse(
                        i,
                        format!("{what} is {}, which is no struct", String::from_utf8_lossy(&doc)),
                    );
                }
            }
        }
        children
    }

    /// `col`'s rows as `node`. A column the record types wider is read into the record's type row by row.
    fn leaf(&mut self, col: &Column, node: &Node, path: &str, pool: &mut BufferPool) -> ArrayRef {
        if fits(&col.data_type(), &node.ty) {
            return direct(col, node, self.rows);
        }
        let variant = tag::to_variant(col, pool);
        let array = self.decoded(&variant, node, path, self.rows, pool);
        variant.reclaim(pool);
        array
    }

    /// `values`, one variant per row of the cut, as `node`.
    fn members(&mut self, values: &[Option<Encoded>], node: &Node, path: &str, pool: &mut BufferPool) -> ArrayRef {
        if values.iter().all(Option::is_none) {
            return new_null_array(&node.arrow, values.len());
        }
        let mut b = StrBuilder::new(pool, VarType::Variant, values.len());
        for v in values {
            match v {
                Some(v) => b.push_encoded(pool, *v),
                None => b.push_null(),
            }
        }
        let variant = b.finish();
        let rows: Vec<u32> = (0..values.len() as u32).collect();
        let array = self.decoded(&variant, node, path, &rows, pool);
        variant.reclaim(pool);
        array
    }

    /// `variant`'s `rows` read into `node`'s type, each one that does not fit refused.
    fn decoded(&mut self, variant: &Column, node: &Node, path: &str, rows: &[u32], pool: &mut BufferPool) -> ArrayRef {
        let (typed, failed) = tag::decode_column(variant, &node.ty, None, self.now, pool);
        for (row, value) in failed {
            if let Ok(i) = rows.binary_search(&(row as u32)) {
                let said = match value {
                    Some(value) => format!("{path} is {value}, which is no {}", node.ty),
                    None => format!("{path} holds no {}", node.ty),
                };
                self.refuse(i, said);
            }
        }
        let array = direct(&typed, node, rows);
        typed.reclaim(pool);
        array
    }
}

/// Whether a column of type `col` is written as the type `record` as it is, which holds when the types are the same,
/// leaving aside whether each object is open or closed. Where `record` is open and the column closed, `direct` writes
/// null for the record's other keys.
fn fits(col: &DataType, record: &DataType) -> bool {
    match (col, record) {
        (DataType::Struct(a, _), DataType::Struct(b, _)) => {
            a.len() == b.len() && a.iter().zip(b).all(|((m, x), (n, y))| m == n && fits(x, y))
        }
        (DataType::Array(a), DataType::Array(b)) => fits(a, b),
        _ => col == record,
    }
}

/// `rows` of `col`, a column that `fits` `node`.
fn direct(col: &Column, node: &Node, rows: &[u32]) -> ArrayRef {
    if col.is_unbound() {
        return new_null_array(&node.arrow, rows.len());
    }
    if let Some(value) = col.constant_value() {
        return match (&node.kind, value) {
            (Kind::VariantBytes, Scalar::Variant(v)) => Arc::new(BinaryArray::from(vec![v.get().bytes(); rows.len()])),
            _ => repeated(value, rows.len()),
        };
    }
    let valid = |r: &u32| col.is_valid(*r as usize);
    match &node.kind {
        Kind::Bool => {
            let b = col.bool().expect("a bool column");
            Arc::new(
                rows.iter()
                    .map(|r| valid(r).then(|| bits::get_row(b.values, *r as usize)))
                    .collect::<BooleanArray>(),
            )
        }
        Kind::Int | Kind::Time => {
            let f = match col.data_type() {
                DataType::Duration => col.duration(),
                DataType::DateTime => col.datetime(),
                _ => col.i64(),
            }
            .expect("an 8-byte integer column");
            let values = rows.iter().map(|r| valid(r).then(|| f.values[*r as usize]));
            match node.kind {
                Kind::Time => Arc::new(values.collect::<TimestampMicrosecondArray>().with_timezone("UTC")),
                _ => Arc::new(values.collect::<Int64Array>()),
            }
        }
        Kind::Float => {
            let f = col.f64().expect("an f64 column");
            Arc::new(
                rows.iter()
                    .map(|r| Some(f.values[*r as usize]).filter(|v| valid(r) && v.is_finite()))
                    .collect::<Float64Array>(),
            )
        }
        Kind::Text => {
            let v = col.var().expect("a text column");
            Arc::new(
                rows.iter()
                    .map(|r| valid(r).then(|| String::from_utf8_lossy(v.get(*r as usize))))
                    .collect::<StringArray>(),
            )
        }
        Kind::Binary => {
            let v = col.var().expect("a bytes column");
            Arc::new(
                rows.iter()
                    .map(|r| valid(r).then(|| v.get(*r as usize)))
                    .collect::<BinaryArray>(),
            )
        }
        Kind::Variant => {
            let v = col.variant().expect("a variant column");
            json_text(rows, |r, doc| valid(r) && json::write_variant(v.get(*r as usize), doc))
        }
        Kind::VariantBytes => {
            let v = col.variant().expect("a variant column");
            Arc::new(
                rows.iter()
                    .map(|r| valid(r).then(|| v.get(*r as usize).bytes()))
                    .collect::<BinaryArray>(),
            )
        }
        Kind::List(elem, field) => {
            let l = col.list().expect("a list column");
            let mut items = Vec::new();
            let mut lens = Vec::with_capacity(rows.len());
            for r in rows {
                let (lo, hi) = match valid(r) {
                    true => (l.offsets[*r as usize], l.offsets[*r as usize + 1]),
                    false => (0, 0),
                };
                items.extend(lo..hi);
                lens.push((hi - lo) as usize);
            }
            Arc::new(ListArray::new(
                field.clone(),
                OffsetBuffer::from_lengths(lens),
                direct(l.child, elem, &items),
                nulls(rows.iter().map(valid).collect()),
            ))
        }
        Kind::Struct(s) => {
            let mut children: Vec<ArrayRef> = s
                .fields
                .iter()
                .map(|(name, node)| match col.field(name) {
                    Some(c) => direct(c, node, rows),
                    None => new_null_array(&node.arrow, rows.len()),
                })
                .collect();
            if s.open {
                let unclaimed = col.unclaimed_fields().and_then(|u| u.variant().ok());
                let own = rows.iter().map(|r| {
                    let u = unclaimed.as_ref().filter(|u| u.validity.is_valid(*r as usize))?;
                    Some(u.get(*r as usize))
                });
                children.push(other_keys_column(own, |key| s.names(key)));
            }
            s.array(children)
        }
    }
}

/// `node`'s variants as their own bytes: its tree down to each variant, which is `Binary`, and nothing else. None
/// where it holds no variant. An open struct's other keys are JSON text however they are written, so they are left out too.
fn variant_bytes(node: &Node) -> Option<Node> {
    let (kind, arrow) = match &node.kind {
        Kind::Variant => (Kind::VariantBytes, Arrow::Binary),
        Kind::List(element, _) => {
            let element = variant_bytes(element)?;
            let field = Arc::new(Field::new_list_field(element.arrow.clone(), true));
            (Kind::List(Box::new(element), field.clone()), Arrow::List(field))
        }
        Kind::Struct(s) => {
            let fields: Vec<(String, Node)> = (s.fields.iter())
                .filter_map(|(name, child)| Some((name.clone(), variant_bytes(child)?)))
                .collect();
            if fields.is_empty() {
                return None;
            }
            let arrow: Fields = fields
                .iter()
                .map(|(name, n)| Field::new(name, n.arrow.clone(), true))
                .collect();
            let s = Struct {
                sources: (0..fields.len()).map(Some).collect(),
                others: None,
                fields,
                valueless: Vec::new(),
                open: false,
                arrow: arrow.clone(),
            };
            (Kind::Struct(s), Arrow::Struct(arrow))
        }
        _ => return None,
    };
    Some(Node {
        ty: node.ty.clone(),
        kind,
        arrow,
    })
}

/// What `o` holds on `row`, as one value: what `json::write_object` writes of it, each value of its own type. None
/// where that writes nothing.
fn object_tag<'v>(o: &'v record::Object<'_>, inherited: Option<Encoded<'v>>, row: usize) -> Option<tag::Tag<'v>> {
    use std::borrow::Cow;
    let own = o.unclaimed_at(row, inherited);
    let own_object = own.filter(|v| variant::is_object(*v));
    let mut fields: Vec<(Cow<'v, str>, tag::Tag<'v>)> = Vec::new();
    for (key, field) in &o.fields {
        let value = match field {
            record::Field::Leaf(col, _) => tag::row_tag(col, row),
            record::Field::Object(child) => object_tag(child, o.member(own_object, &key.raw), row),
        };
        fields.extend(value.map(|v| (Cow::Borrowed(key.raw.as_str()), v)));
    }
    if let Some(Value::Object(entries)) = own_object.map(variant::read) {
        let unclaimed = entries.filter(|(key, _)| !o.claims(key));
        fields.extend(unclaimed.filter_map(|(key, v)| Some((Cow::Borrowed(key), tag::decode(v)?))));
    }
    if fields.is_empty() {
        return own.filter(|v| !variant::is_object(*v)).and_then(tag::decode);
    }
    Some(tag::Tag::Object(fields))
}

/// One string row per item: the string (`json::as_string`) of the JSON `write` writes for it, null where it writes
/// nothing.
fn json_text<T>(items: impl IntoIterator<Item = T>, mut write: impl FnMut(T, &mut Vec<u8>) -> bool) -> ArrayRef {
    let mut text = StringBuilder::new();
    let mut doc = Vec::new();
    for item in items {
        doc.clear();
        match write(item, &mut doc) {
            true => text.append_value(json::as_string(&doc)),
            false => text.append_null(),
        }
    }
    Arc::new(text.finish())
}

/// An open struct's `OTHER_KEYS` column: each row's unclaimed object minus the keys `claimed` names.
fn other_keys_column<'v>(
    own: impl IntoIterator<Item = Option<Encoded<'v>>>,
    claimed: impl Fn(&str) -> bool,
) -> ArrayRef {
    json_text(own, |own, doc| match own.map(variant::read) {
        Some(Value::Object(entries)) => json::write_members_object(entries, &claimed, doc),
        _ => false,
    })
}

/// `value` on each of `n` rows.
fn repeated(value: &Scalar, n: usize) -> ArrayRef {
    match value {
        Scalar::Bool(v) => Arc::new(BooleanArray::from(vec![*v; n])),
        Scalar::I64(v) | Scalar::Duration(v) => Arc::new(Int64Array::from(vec![*v; n])),
        Scalar::DateTime(v) => Arc::new(TimestampMicrosecondArray::from(vec![*v; n]).with_timezone("UTC")),
        Scalar::F64(v) => Arc::new(Float64Array::from(vec![Some(*v).filter(|v| v.is_finite()); n])),
        Scalar::Str(v) => Arc::new(StringArray::from(vec![v.as_str(); n])),
        Scalar::Bytes(v) => Arc::new(BinaryArray::from(vec![v.as_slice(); n])),
        Scalar::Variant(v) => json_text(0..n, |_, doc| json::write_variant(v.get(), doc)),
    }
}

fn nulls(valid: Vec<bool>) -> Option<NullBuffer> {
    valid.contains(&false).then(|| NullBuffer::from(valid))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use parquet::file::properties::DEFAULT_STATISTICS_TRUNCATE_LENGTH;

    fn st(fields: &[(&str, DataType)], open: bool) -> DataType {
        DataType::Struct(fields.iter().map(|(n, t)| (n.to_string(), t.clone())).collect(), open)
    }

    /// A variant in a text column is written as a string: a string as itself, and any other value as its JSON.
    #[test]
    fn a_variant_is_written_as_a_string() {
        use crate::format::tag::{self, Tag};
        use arrow_array::cast::AsArray;
        let schema = Schema::new(&st(&[("v", DataType::Variant)], false)).unwrap();
        let mut pool = BufferPool::default();
        let values = [
            Some(Tag::Str("us".into())),
            Some(Tag::Str("".into())),
            Some(Tag::I64(5)),
            None,
        ];
        let v = tag::encode_column(&values, &mut pool);
        let view = RecordView::from_named([("v", &v)]);
        let chunk = Arc::new(Chunk::cut(&schema, &[(&view, &[0, 1, 2, 3])], 0, &mut pool));
        drop(view);
        v.reclaim(&mut pool);
        let written: Vec<Option<String>> = (0..4)
            .map(|row| {
                let batch = written_file(
                    &schema,
                    &Columns {
                        chunk: chunk.clone(),
                        row,
                    },
                );
                let column = batch.column(0).as_string::<i32>();
                column.is_valid(0).then(|| column.value(0).to_string())
            })
            .collect();
        assert_eq!(
            written,
            [Some("us".into()), Some(String::new()), Some("5".into()), None]
        );
        // A key's own column takes the same text.
        let key = other_key(r#"{"k":"us"}"#, "k").unwrap();
        assert_eq!(key.as_string::<i32>().value(0), "us");
        // The same where the view has an object `o` whose fields are all null and the unclaimed fields hold a string
        // for `o`: the file holds that string.
        let schema = Schema::new(&st(&[("o", DataType::Variant)], false)).unwrap();
        let k = tag::encode_column(&[None], &mut pool);
        let unclaimed = tag::encode_column(
            &[Some(Tag::Object(vec![("o".into(), Tag::Str("us".into()))]))],
            &mut pool,
        );
        let view = RecordView::from_places([
            (crate::plan::tree::Place::Leaf("o.k".into()), &k),
            (crate::plan::tree::Place::Unclaimed(String::new()), &unclaimed),
        ]);
        let chunk = Arc::new(Chunk::cut(&schema, &[(&view, &[0])], 0, &mut pool));
        drop(view);
        k.reclaim(&mut pool);
        unclaimed.reclaim(&mut pool);
        let batch = written_file(&schema, &Columns { chunk, row: 0 });
        assert_eq!(batch.column(0).as_string::<i32>().value(0), "us");
    }

    #[test]
    fn a_record_parquet_cannot_hold_is_refused() {
        let clash = st(&[("o", st(&[("rest", DataType::Str)], true))], false);
        for (ty, said) in [
            (DataType::I64, "the record is of type i64, and Parquet writes a struct"),
            (
                clash,
                "o.rest is a field of an open struct, whose other keys the column rest holds",
            ),
            (
                st(&[], false),
                "the record is a struct with no fields, which Parquet cannot write",
            ),
        ] {
            assert_eq!(Schema::new(&ty).unwrap_err(), said);
        }
        // A closed struct may name a field `rest`: nothing else claims the name.
        Schema::new(&st(&[("rest", DataType::Str)], false)).unwrap();
    }

    fn raw_schema() -> Schema {
        Schema::new(&st(&[("_raw", DataType::Str)], false)).unwrap()
    }

    fn rows(schema: &Schema, texts: &[&str]) -> Vec<Columns> {
        let mut pool = BufferPool::new();
        let raw = crate::io::columns::str_column(&mut pool, texts.iter().map(|t| Some(t.as_bytes())));
        let view = RecordView::from_named([("_raw", &raw)]);
        let at: Vec<u32> = (0..texts.len() as u32).collect();
        let chunk = Arc::new(Chunk::cut(schema, &[(&view, &at)], 0, &mut pool));
        drop(view);
        raw.reclaim(&mut pool);
        (0..texts.len() as u32)
            .map(|row| Columns {
                chunk: chunk.clone(),
                row,
            })
            .collect()
    }

    /// The file's row groups and the `_raw` text of every row, read back through Parquet's reader.
    fn read_back(name: &str, file: &[u8]) -> (usize, Vec<String>) {
        use arrow_array::cast::AsArray;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let path = std::env::temp_dir().join(format!("smeltr-parquet-{}-{name}.parquet", std::process::id()));
        std::fs::write(&path, file).unwrap();
        let builder = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap()).unwrap();
        let groups = builder.metadata().num_row_groups();
        let mut texts = Vec::new();
        for batch in builder.build().unwrap() {
            let batch = batch.unwrap();
            let col = batch.column_by_name("_raw").unwrap().as_string::<i32>();
            texts.extend(col.iter().map(|v| v.unwrap().to_string()));
        }
        std::fs::remove_file(&path).unwrap();
        (groups, texts)
    }

    #[test]
    fn a_file_sketches_the_distinct_values_of_the_columns_asked() {
        let id = |n: &str| {
            std::collections::HashMap::from([(parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(), n.to_string())])
        };
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("host", Arrow::Utf8, true).with_metadata(id("1")),
            Field::new("n", Arrow::Int64, true).with_metadata(id("2")),
        ]));
        let record = st(&[("host", DataType::Str), ("n", DataType::I64)], false);
        let sketching = (Schema::new(&record).unwrap().with_written(schema.clone())).with_sketched(vec![1]);
        let mut writer = FileWriter::open(&sketching, &Compression::None.into());
        assert_eq!(writer.codec_bytes(), crate::io::sketch::SKETCH_BYTES);
        for hosts in [["a", "b"], ["b", "c"]] {
            let columns: Vec<ArrayRef> = vec![
                Arc::new(arrow_array::StringArray::from(hosts.to_vec())),
                Arc::new(arrow_array::Int64Array::from(vec![1, 2])),
            ];
            writer.write_batch(RecordBatch::try_new(schema.clone(), columns).unwrap());
        }
        let (_, Written { sketches, .. }) = writer.finish();
        let counted: Vec<(i32, f64)> = sketches.iter().map(|s| (s.field_id, s.theta.estimate())).collect();
        assert_eq!(counted, vec![(1, 3.0)]);
    }

    #[test]
    fn a_file_carries_the_codec_and_the_bloom_filters_asked() {
        let schema = raw_schema();
        let gzip = Compression::Gzip(crate::io::settings::GzipLevel::Zlib(6));
        let options = properties(gzip, Some(9))
            .set_column_bloom_filter_enabled("_raw".into(), true)
            .set_column_bloom_filter_enabled("nowhere".into(), true)
            .build();
        let mut w = FileWriter::open(&schema, &options);
        w.write(&rows(&schema, &["a", "b"]));
        let (_, Written { metadata, .. }) = w.finish();
        let column = metadata.row_group(0).column(0);
        assert!(matches!(column.compression(), parquet::basic::Compression::GZIP(_)));
        assert!(column.bloom_filter_offset().is_some(), "a bloom filter for _raw");
        let mut plain = FileWriter::open(
            &schema,
            &Compression::Gzip(crate::io::settings::GzipLevel::Zlib(6)).into(),
        );
        plain.write(&rows(&schema, &["a", "b"]));
        assert_eq!(
            plain.finish().1.metadata.row_group(0).column(0).bloom_filter_offset(),
            None
        );
    }

    #[test]
    fn a_bloom_filter_is_sized_for_the_values_asked() {
        let schema = raw_schema();
        let texts: Vec<String> = (0..10_000).map(|n| n.to_string()).collect();
        let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
        let filter_bytes = |ndv| {
            let options = properties(Compression::None, None)
                .set_column_bloom_filter_enabled("_raw".into(), true)
                .set_column_bloom_filter_fpp("_raw".into(), 0.01)
                .set_column_bloom_filter_max_ndv("_raw".into(), ndv)
                .build();
            let mut w = FileWriter::open(&schema, &options);
            w.write(&rows(&schema, &texts));
            let (bytes, Written { metadata, .. }) = w.finish();
            let file = tokio_util::bytes::Bytes::from(bytes);
            let filter = parquet::bloom_filter::Sbbf::read_from_column_chunk(metadata.row_group(0).column(0), &file);
            filter.unwrap().expect("a bloom filter for _raw").num_blocks() * 32
        };
        // Sized for 10 values the filter is Parquet's smallest, 32 bytes; sized for 1,000,000 it is at least 8 KiB,
        // which 10,000 values written to it need.
        assert_eq!(filter_bytes(10), 32);
        assert!(filter_bytes(1_000_000) >= 8192);
    }

    #[test]
    fn a_files_statistics_keep_as_much_of_a_string_as_asked() {
        let schema = raw_schema();
        let long = "x".repeat(100);
        let min = |statistics_length| {
            let options = properties(Compression::None, None)
                .set_statistics_truncate_length(statistics_length)
                .build();
            let mut w = FileWriter::open(&schema, &options);
            w.write(&rows(&schema, &[&long]));
            let (_, Written { metadata, .. }) = w.finish();
            let statistics = metadata.row_group(0).column(0).statistics().cloned().unwrap();
            statistics.min_bytes_opt().unwrap().len()
        };
        assert_eq!(min(DEFAULT_STATISTICS_TRUNCATE_LENGTH), 64);
        assert_eq!(min(Some(80)), 80);
        assert_eq!(min(None), 100);
    }

    /// A zstd file's columns each keep a context while a row group is in progress, and give it up when it is taken.
    #[test]
    fn a_row_groups_zstd_contexts_count_until_it_is_taken() {
        let schema = raw_schema();
        let mut w = FileWriter::open(&schema, &Compression::Zstd(19).into());
        assert_eq!(w.codec_bytes(), 0, "no row group in progress");
        w.write(&rows(&schema, &["a", "b"]));
        let page = WriterProperties::default().data_page_size_limit();
        let of = |page_bytes, dictionary_bytes| {
            let props = properties(Compression::Zstd(19), None)
                .set_data_page_size_limit(page_bytes)
                .set_dictionary_page_size_limit(dictionary_bytes)
                .build();
            codec_bytes(&schema, &props)
        };
        assert!(
            of(8192, 2 * page) > of(8192, 8192),
            "a dictionary past the page size counts"
        );
        assert_eq!(of(8192, 2 * page), of(2 * page, 8192));
        let columns = ArrowSchemaConverter::new()
            .convert(&w.opening.file)
            .unwrap()
            .num_columns();
        assert_eq!(w.codec_bytes(), columns * crate::io::files::zstd_bytes(19, Some(page)));
        w.take_row_group();
        assert_eq!(w.codec_bytes(), 0);
        let mut gzip = FileWriter::open(
            &schema,
            &Compression::Gzip(crate::io::settings::GzipLevel::Zlib(6)).into(),
        );
        gzip.write(&rows(&schema, &["a"]));
        assert_eq!(gzip.codec_bytes(), 0, "gzip keeps nothing between pages");
    }

    /// Each bloom filter is held whole while a row group is in progress, and given up when it is taken.
    #[test]
    fn a_row_groups_bloom_filters_count_until_it_is_taken() {
        let schema = raw_schema();
        let column = ArrowSchemaConverter::new().convert(&file_schema(&schema)).unwrap();
        let options = properties(Compression::None, None)
            .set_column_bloom_filter_enabled(column.column(0).path().clone(), true)
            .set_column_bloom_filter_fpp(column.column(0).path().clone(), 0.01)
            .set_column_bloom_filter_max_ndv(column.column(0).path().clone(), 800_000)
            .build();
        let mut w = FileWriter::open(&schema, &options);
        w.write(&rows(&schema, &["a"]));
        let filter = 1 << 20;
        assert_eq!(w.codec_bytes(), filter);
        assert_eq!(w.planned_bytes(), filter + column.num_columns() * DICTIONARY_BYTES);
        assert_eq!(codec_bytes(&schema, &options), filter, "counted before a file opens");
        let held: usize = (w.open.as_ref().unwrap().columns.iter().flatten())
            .map(|column| column.memory_size())
            .sum();
        assert!(held >= filter, "the writer holds {held}");
        assert!(w.in_progress_bytes() < filter, "and leaves it out of the encoded size");
        assert_eq!(w.memory_bytes(), held, "it counts once");
        w.take_row_group();
        assert_eq!(w.codec_bytes(), 0);
    }

    #[test]
    fn a_file_streams_out_a_row_group_at_a_time() {
        let schema = raw_schema();
        let mut w = FileWriter::open(&schema, &Compression::Zstd(3).into());
        assert!(w.take_row_group().is_empty());

        let first = rows(&schema, &["a", "b"]);
        w.write(&first);
        assert_eq!(w.rows(), 2);
        assert!(w.in_progress_bytes() > 0);
        let estimate = w.bytes_written();
        let mut file = w.take_row_group();
        assert!(!file.is_empty());
        assert_eq!(w.in_progress_bytes(), 0);
        assert_eq!(w.bytes_written(), file.len());
        assert!(estimate > 0);
        assert!(w.take_row_group().is_empty());

        let second = rows(&schema, &["c"]);
        w.write(second.iter().chain(&first));
        assert_eq!(w.rows(), 5);
        let (rest, Written { metadata, .. }) = w.finish();
        file.extend(rest);
        assert_eq!(metadata.num_row_groups(), 2);
        assert_eq!(metadata.file_metadata().num_rows(), 5);
        assert_eq!(
            read_back("two-groups", &file),
            (2, ["a", "b", "c", "a", "b"].map(String::from).to_vec())
        );
    }

    #[test]
    fn a_sorted_file_holds_its_rows_until_its_row_group_ends() {
        let schema = raw_schema()
            .with_sorted(&crate::io::sort::tests::ascending(1, &["_raw"]))
            .unwrap();
        let mut w = FileWriter::open(&schema, &Compression::Zstd(3).into());
        assert!(w.is_sorted());
        w.write(&rows(&schema, &["d", "b"]));
        let one = w.in_progress_bytes();
        assert!(one > 0 && w.bytes_written() >= one);
        assert!(w.codec_bytes() > 0, "its codecs count from its first row");
        w.write(&rows(&schema, &["a", "c"]));
        assert!(w.in_progress_bytes() > one);
        assert_eq!(w.rows(), 4);
        let mut file = w.take_row_group();
        assert_eq!((w.in_progress_bytes(), w.bytes_written()), (0, file.len()));
        file.extend(w.finish().0);
        assert_eq!(
            read_back("sorted", &file),
            (1, ["a", "b", "c", "d"].map(String::from).to_vec())
        );

        // One that is never taken is sorted when it ends.
        let mut w = FileWriter::open(&schema, &Compression::Snappy.into());
        w.write(&rows(&schema, &["b", "a"]));
        let (file, Written { metadata, .. }) = w.finish();
        assert_eq!(metadata.file_metadata().num_rows(), 2);
        assert_eq!(read_back("sorted-at-end", &file).1, ["a", "b"]);
    }

    #[test]
    fn a_row_group_ends_at_its_bytes_compressed_or_uncompressed_as_asked() {
        let text = "a".repeat(1000);
        for uncompressed in [false, true] {
            let row_groups = RowGroups {
                bytes: 10_000,
                uncompressed,
            };
            let schema = raw_schema().with_row_groups(row_groups);
            let mut w = FileWriter::open(&schema, &Compression::Zstd(3).into());
            assert_eq!(w.row_group_room(), 10_000);
            w.write(&rows(&schema, &[text.as_str(); 5]));
            let half = w.row_group_room();
            w.write(&rows(&schema, &[text.as_str(); 5]));
            match uncompressed {
                true => assert!((4_000..5_000).contains(&half) && w.row_group_room() == 0),
                // A dictionary holds the one text.
                false => assert!(w.row_group_room() > 8_000, "{} left", w.row_group_room()),
            }
            w.take_row_group();
            assert_eq!(w.row_group_room(), 10_000);
        }
    }

    #[test]
    fn write_makes_one_file_of_one_row_group() {
        let schema = raw_schema();
        let a = rows(&schema, &["x", "y"]);
        let b = rows(&schema, &["z"]);
        let file = write(&schema, b.iter().chain(&a), Compression::Snappy);
        assert_eq!(
            read_back("one-group", &file),
            (1, ["z", "x", "y"].map(String::from).to_vec())
        );
        assert!(write(&schema, std::iter::empty(), Compression::None).is_empty());
    }

    /// A column a table holds narrower takes each value converted as the file is written, at any depth, and a row
    /// whose value it cannot hold is unfit.
    #[test]
    fn a_column_a_table_holds_narrower_is_written_as_its_type() {
        use crate::core::column::Column;
        use arrow_array::cast::AsArray;
        use arrow_array::types::{Date32Type, Float32Type, Int8Type, Int16Type};
        let mut pool = BufferPool::new();
        let mut n = Column::alloc(&mut pool, &DataType::I64, 3);
        n.i64_mut().unwrap().values.copy_from_slice(&[1, 40_000, 0]);
        n.i64_mut().unwrap().validity.set_valid(2, false);
        let mut f = Column::alloc(&mut pool, &DataType::F64, 3);
        f.f64_mut().unwrap().values.copy_from_slice(&[1.1, 2.0, 1e300]);
        let mut t = Column::alloc(&mut pool, &DataType::DateTime, 3);
        t.datetime_mut()
            .unwrap()
            .values
            .copy_from_slice(&[86_400_000_000 + 1, -1, 0]);
        let mut m = Column::alloc(&mut pool, &DataType::I64, 3);
        m.i64_mut().unwrap().values.copy_from_slice(&[-128, 127, 5]);
        let record = st(
            &[
                ("n", DataType::I64),
                ("f", DataType::F64),
                ("t", DataType::DateTime),
                ("ctx", st(&[("m", DataType::I64)], false)),
            ],
            false,
        );
        let schema = Schema::new(&record).unwrap();
        let ctx = Fields::from(vec![Field::new("m", Arrow::Int8, true)]);
        let written = Arc::new(ArrowSchema::new(vec![
            Field::new("n", Arrow::Int16, true),
            Field::new("f", Arrow::Float32, true),
            Field::new("t", Arrow::Date32, true),
            Field::new("ctx", Arrow::Struct(ctx), true),
        ]));
        let narrow = schema.clone().with_written(written.clone());
        let view = RecordView::from_named([("n", &n), ("f", &f), ("t", &t), ("ctx.m", &m)]);
        let chunk = Arc::new(Chunk::cut(&schema, &[(&view, &[0, 1, 2])], 0, &mut pool));
        for c in [n, f, t, m] {
            c.reclaim(&mut pool);
        }
        let rows: Vec<Columns> = (0..3)
            .map(|row| Columns {
                chunk: chunk.clone(),
                row,
            })
            .collect();

        assert!(narrow.matches(&rows[0]), "rows are cut to the record's own types");
        assert_eq!(narrow.unfit(&rows[0]), None);
        assert_eq!(
            narrow.unfit(&rows[1]).as_deref(),
            Some("n is 40000, which a 16-bit integer column cannot hold")
        );
        assert_eq!(
            narrow.unfit(&rows[2]).as_deref(),
            Some("f is 1e300, beyond a 32-bit float column's range")
        );
        assert_eq!(
            schema.unfit(&rows[1]),
            None,
            "a schema that narrows nothing checks nothing"
        );

        let mut w = FileWriter::open(&narrow, &Compression::None.into());
        w.write([&rows[0]]);
        let (file, _) = w.finish();
        let batch = ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            tokio_util::bytes::Bytes::from(file),
        )
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
        assert_eq!(batch.schema().fields(), written.fields());
        assert_eq!(batch.column(0).as_primitive::<Int16Type>().value(0), 1);
        assert_eq!(
            batch.column(1).as_primitive::<Float32Type>().value(0),
            1.1f32,
            "rounded"
        );
        assert_eq!(batch.column(2).as_primitive::<Date32Type>().value(0), 1, "its UTC day");
        let m = batch
            .column(3)
            .as_struct()
            .column(0)
            .as_primitive::<Int8Type>()
            .value(0);
        assert_eq!(m, -128);
    }

    /// A record's string a uuid column holds as the 16 bytes it spells, and its bytes a fixed column holds as they are:
    /// a row is unfit when they do not fit.
    #[test]
    fn a_uuid_or_a_fixed_column_holds_a_records_string_or_bytes() {
        use crate::core::column::Column;
        use arrow_array::cast::AsArray;
        let mut pool = BufferPool::new();
        let column = |pool: &mut BufferPool, var: VarType, values: [&[u8]; 3]| -> Column {
            let mut b = StrBuilder::new(pool, var, 3);
            b.reserve(pool, values.iter().map(|v| v.len()).sum());
            for v in values {
                b.push(v);
            }
            b.finish()
        };
        let id = "f79c3e09-677c-4bbd-a479-3f349cb785e7";
        let u = column(&mut pool, VarType::Str, [id.as_bytes(), id.as_bytes(), b"not a uuid"]);
        let f = column(&mut pool, VarType::Bytes, [&[1, 2], &[1, 2, 3], &[3, 4]]);
        let record = st(&[("u", DataType::Str), ("f", DataType::Bytes)], false);
        let schema = Schema::new(&record).unwrap();
        let written = Arc::new(ArrowSchema::new(vec![
            Field::new("u", Arrow::FixedSizeBinary(16), true),
            Field::new("f", Arrow::FixedSizeBinary(2), true),
        ]));
        let narrow = schema.clone().with_written(written.clone());
        let view = RecordView::from_named([("u", &u), ("f", &f)]);
        let chunk = Arc::new(Chunk::cut(&schema, &[(&view, &[0, 1, 2])], 0, &mut pool));
        for c in [u, f] {
            c.reclaim(&mut pool);
        }
        let row = |row| Columns {
            chunk: chunk.clone(),
            row,
        };
        assert_eq!(narrow.unfit(&row(0)), None);
        assert_eq!(
            narrow.unfit(&row(1)).as_deref(),
            Some("f is 3 bytes, which a 2-byte fixed column cannot hold")
        );
        assert_eq!(
            narrow.unfit(&row(2)).as_deref(),
            Some("u is \"not a uuid\", which a uuid column cannot hold: write a uuid as 8-4-4-4-12 hex digits")
        );

        let mut w = FileWriter::open(&narrow, &Compression::None.into());
        w.write([&row(0)]);
        let (file, _) = w.finish();
        let batch = ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            tokio_util::bytes::Bytes::from(file),
        )
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
        assert_eq!(batch.schema().fields(), written.fields());
        let u = batch.column(0).as_fixed_size_binary().value(0);
        assert_eq!(crate::io::table::uuid_text(u), id);
        assert_eq!(batch.column(1).as_fixed_size_binary().value(0), [1, 2]);
    }

    /// A list's items a table holds narrower: a row is unfit for any one the column cannot hold, and written each one
    /// converted.
    #[test]
    fn a_list_a_table_holds_narrower_is_checked_and_written_item_by_item() {
        use arrow_array::cast::AsArray;
        use arrow_array::types::{Int32Type, Int64Type};
        let lists = ListArray::from_iter_primitive::<Int64Type, _, _>([
            Some(vec![Some(1), None, Some(2)]),
            Some(vec![Some(3), Some(1 << 40)]),
            None,
        ]);
        let lists: ArrayRef = Arc::new(lists);
        let to = Arrow::List(Arc::new(Field::new_list_field(Arrow::Int32, true)));
        let own = node(&DataType::Array(Box::new(DataType::I64)), "").unwrap();
        assert_eq!(unfit_at(&lists, None, &own, &to, &[], 0, &|| "n".into()), None);
        assert_eq!(
            unfit_at(&lists, None, &own, &to, &[], 1, &|| "n".into()).as_deref(),
            Some("n[] is 1099511627776, which a 32-bit integer column cannot hold")
        );
        assert_eq!(
            unfit_at(&lists, None, &own, &to, &[], 2, &|| "n".into()),
            None,
            "a null list holds nothing"
        );
        let written = relabelled(&lists.slice(0, 1), &own, None, &to, None);
        let items = written.as_list::<i32>().value(0);
        let items = items.as_primitive::<Int32Type>();
        assert_eq!(items.iter().collect::<Vec<_>>(), vec![Some(1), None, Some(2)]);
    }

    /// A written schema may narrow only a leaf the record types wider.
    #[test]
    #[should_panic(expected = "a leaf narrowed")]
    fn a_written_schema_narrows_no_leaf_the_record_types_otherwise() {
        let schema = Schema::new(&st(&[("s", DataType::Str)], false)).unwrap();
        let _ = schema.with_written(Arc::new(ArrowSchema::new(vec![Field::new("s", Arrow::Int32, true)])));
    }

    /// A map column of `value`s, its keys strings.
    fn map_of(value: Field) -> Arrow {
        let entries = Fields::from(vec![Field::new("key", Arrow::Utf8, false), value]);
        Arrow::Map(Arc::new(Field::new("key_value", Arrow::Struct(entries), false)), false)
    }

    /// The bytes of the variants among the top-level `columns` of `schema`, each read from its JSON text, as a chunk
    /// keeps the bytes beside the text.
    fn variant_bytes(schema: &Schema, columns: &[ArrayRef]) -> RecordBatch {
        use arrow_array::cast::AsArray;
        let (_, arrow) = schema
            .variants
            .as_ref()
            .expect("a schema that keeps its variants' bytes");
        let bytes = arrow.fields().iter().map(|f| {
            let (i, _) = schema
                .arrow()
                .column_with_name(f.name())
                .expect("a variant of the record");
            let json = |t: &str| {
                let mut out = Vec::new();
                crate::format::json_scan::Reader::of_str(t).variant(&mut out).unwrap();
                out
            };
            Arc::new(BinaryArray::from_iter(
                columns[i].as_string::<i32>().iter().map(|t| t.map(json)),
            )) as ArrayRef
        });
        RecordBatch::try_new(arrow.clone(), bytes.collect()).unwrap()
    }

    /// The entries of row `row` of the map column `column`, each value as `value` reads it.
    fn entries(column: &ArrayRef, row: usize, value: impl Fn(&ArrayRef, usize) -> String) -> Vec<(String, String)> {
        use arrow_array::cast::AsArray;
        let map = column.as_map();
        let keys = map.keys().as_string::<i32>();
        (map.value_offsets()[row] as usize..map.value_offsets()[row + 1] as usize)
            .map(|e| (keys.value(e).to_string(), value(map.values(), e)))
            .collect()
    }

    /// Under `each`, a key's value is in its struct's other keys until the file is written, and a map column for that
    /// key checks it there: a row whose key is no object is unfit, a row that lacks the key or holds null for it is
    /// not, and an object is written as the map's entries.
    #[test]
    fn a_map_column_checks_a_key_in_the_other_keys() {
        use arrow_array::cast::AsArray;
        let record = st(&[("a", DataType::Str)], true);
        let widened = st(&[("a", DataType::Str), ("m", DataType::Variant)], true);
        let schema = Schema::new(&record).unwrap();
        let keys = StringArray::from(vec![r#"{"m":7}"#, r#"{"m":{"k":"v"}}"#, "{}", r#"{"m":null}"#]);
        let batch = RecordBatch::try_new(
            schema.arrow().clone(),
            vec![Arc::new(StringArray::from(vec!["x"; 4])), Arc::new(keys)],
        )
        .unwrap();
        let chunk = Arc::new(Chunk::new(batch, None, Vec::new()));
        let row = |row| Columns {
            chunk: chunk.clone(),
            row,
        };
        let value = Field::new("value", Arrow::Utf8, true);
        let written = Arc::new(ArrowSchema::new(vec![
            Field::new("a", Arrow::Utf8, true),
            Field::new("m", map_of(value), true),
        ]));
        let each = schema.with_keys(&widened).unwrap().with_written(written);
        assert_eq!(
            each.unfit(&row(0)).as_deref(),
            Some("m is 7: a map column takes an object")
        );
        assert_eq!(each.unfit(&row(1)), None);
        assert_eq!(each.unfit(&row(2)), None);
        assert_eq!(each.unfit(&row(3)), None);
        let batch = written_file(&each, &row(1));
        let text = |v: &ArrayRef, e: usize| v.as_string::<i32>().value(e).to_string();
        assert_eq!(entries(batch.column(1), 0, text), [("k".to_string(), "v".to_string())]);
    }

    /// A map reads a variant from its own bytes, so a string whose text reads as JSON stays a string: the string
    /// `null` is an entry, and a string that spells an object is no object.
    #[test]
    fn a_map_reads_a_variant_string_as_a_string() {
        use crate::format::tag::{self, Tag};
        use arrow_array::cast::AsArray;
        let record = st(
            &[
                ("s", st(&[("note", DataType::Variant)], false)),
                ("v", DataType::Variant),
            ],
            false,
        );
        let schema = Schema::new(&record).unwrap();
        let mut pool = BufferPool::default();
        let note = tag::encode_column(&[Some(Tag::Str("null".into()))], &mut pool);
        let v = tag::encode_column(&[Some(Tag::Str(r#"{"a":1}"#.into()))], &mut pool);
        let view = RecordView::from_named([("s.note", &note), ("v", &v)]);
        let row = Columns {
            chunk: Arc::new(Chunk::cut(&schema, &[(&view, &[0])], 0, &mut pool)),
            row: 0,
        };
        drop(view);
        note.reclaim(&mut pool);
        v.reclaim(&mut pool);
        let value = Field::new("value", Arrow::Utf8, true);
        let written = Arc::new(ArrowSchema::new(vec![
            Field::new("s", map_of(value.clone()), true),
            Field::new("v", map_of(value), true),
        ]));
        let narrow = schema.with_written(written);
        assert_eq!(
            narrow.unfit(&row).as_deref(),
            Some(r#"v is "{\"a\":1}": a map column takes an object"#)
        );
        let batch = written_file(&narrow, &row);
        let text = |v: &ArrayRef, e: usize| v.as_string::<i32>().value(e).to_string();
        assert_eq!(
            entries(batch.column(0), 0, text),
            [("note".to_string(), "null".to_string())]
        );
    }

    /// A duration is held as its microseconds, so a map of longs takes it as a long column does.
    #[test]
    fn a_map_of_longs_takes_a_duration() {
        use arrow_array::cast::AsArray;
        use arrow_array::types::Int64Type;
        let record = st(&[("d", st(&[("t", DataType::Duration)], false))], false);
        let schema = Schema::new(&record).unwrap();
        let Arrow::Struct(d) = schema.arrow().field(0).data_type().clone() else {
            panic!("d is a struct")
        };
        let column: ArrayRef = Arc::new(StructArray::new(d, vec![Arc::new(Int64Array::from(vec![90]))], None));
        let batch = RecordBatch::try_new(schema.arrow().clone(), vec![column]).unwrap();
        let row = Columns {
            chunk: Arc::new(Chunk::new(batch, None, Vec::new())),
            row: 0,
        };
        let value = Field::new("value", Arrow::Int64, true);
        let narrow = schema.with_written(Arc::new(ArrowSchema::new(vec![Field::new("d", map_of(value), true)])));
        assert_eq!(narrow.unfit(&row), None);
        let batch = written_file(&narrow, &row);
        let long = |v: &ArrayRef, e: usize| v.as_primitive::<Int64Type>().value(e).to_string();
        assert_eq!(entries(batch.column(0), 0, long), [("t".to_string(), "90".to_string())]);
    }

    /// A struct, an open struct with its other keys, or a variant fills a map column: each member that holds a value
    /// an entry. A string map takes each value's text and leaves out a member with none; any other map takes each
    /// value that fits, and a row with one that does not, or a variant that is no object, is unfit.
    #[test]
    fn a_map_column_holds_a_structs_or_a_variants_members() {
        use arrow_array::cast::AsArray;
        use arrow_array::types::{Float64Type, Int32Type};
        use arrow_schema::extension::Uuid;
        let record = st(
            &[
                ("m", st(&[("a", DataType::I64), ("b", DataType::I64)], true)),
                ("s", st(&[("x", DataType::Str), ("t", DataType::DateTime)], false)),
                ("v", DataType::Variant),
                ("w", DataType::Variant),
                ("u", DataType::Variant),
            ],
            false,
        );
        let schema = Schema::new(&record).unwrap();
        let Arrow::Struct(m) = schema.arrow().field(0).data_type().clone() else {
            panic!("m is a struct")
        };
        let Arrow::Struct(s) = schema.arrow().field(1).data_type().clone() else {
            panic!("s is a struct")
        };
        let id = "f79c3e09-677c-4bbd-a479-3f349cb785e7";
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StructArray::new(
                m,
                vec![
                    Arc::new(Int64Array::from(vec![1, 1 << 40, 1, 1])),
                    Arc::new(Int64Array::from(vec![None; 4])),
                    Arc::new(StringArray::from(vec![r#"{"c":2}"#, "{}", r#"{"c":"y"}"#, "{}"])),
                ],
                None,
            )),
            Arc::new(StructArray::new(
                s,
                vec![
                    Arc::new(StringArray::from(vec!["hi"; 4])),
                    Arc::new(TimestampMicrosecondArray::from(vec![0; 4]).with_timezone("UTC")),
                ],
                None,
            )),
            Arc::new(StringArray::from(vec![r#"{"p":1.5,"q":2}"#, "{}", "{}", "7"])),
            Arc::new(StringArray::from(vec![r#"{"k":"text","e":{},"n":[1,"a"]}"#; 4])),
            Arc::new(StringArray::from(vec![format!(r#"{{"id":"{id}"}}"#); 4])),
        ];
        let variants = variant_bytes(&schema, &columns);
        let batch = RecordBatch::try_new(schema.arrow().clone(), columns).unwrap();
        let chunk = Arc::new(Chunk::new(batch, Some(variants), Vec::new()));
        let row = |row| Columns {
            chunk: chunk.clone(),
            row,
        };
        let value = |t: Arrow| Field::new("value", t, true);
        let written = Arc::new(ArrowSchema::new(vec![
            Field::new("m", map_of(value(Arrow::Int32)), true),
            Field::new("s", map_of(value(Arrow::Utf8)), true),
            Field::new("v", map_of(value(Arrow::Float64)), true),
            Field::new("w", map_of(value(Arrow::Utf8)), true),
            Field::new(
                "u",
                map_of(value(Arrow::FixedSizeBinary(16)).with_extension_type(Uuid)),
                true,
            ),
        ]));
        let narrow = schema.with_written(written);
        assert_eq!(narrow.unfit(&row(0)), None);
        assert_eq!(
            narrow.unfit(&row(1)).as_deref(),
            Some("m.a is 1099511627776, which a 32-bit integer column cannot hold")
        );
        assert_eq!(narrow.unfit(&row(2)).as_deref(), Some(r#"m.c is "y", which is no i64"#));
        assert_eq!(
            narrow.unfit(&row(3)).as_deref(),
            Some("v is 7: a map column takes an object")
        );

        let batch = written_file(&narrow, &row(0));
        let text = |values: &ArrayRef, e: usize| values.as_string::<i32>().value(e).to_string();
        assert_eq!(
            entries(batch.column(0), 0, |v, e| v
                .as_primitive::<Int32Type>()
                .value(e)
                .to_string()),
            [("a".into(), "1".into()), ("c".into(), "2".into())]
        );
        assert_eq!(
            entries(batch.column(1), 0, text),
            [
                ("x".into(), "hi".into()),
                ("t".into(), "1970-01-01T00:00:00.000000Z".into())
            ]
        );
        assert_eq!(
            entries(batch.column(2), 0, |v, e| v
                .as_primitive::<Float64Type>()
                .value(e)
                .to_string()),
            [("p".into(), "1.5".into()), ("q".into(), "2".into())]
        );
        assert_eq!(
            entries(batch.column(3), 0, text),
            [("k".into(), "text".into()), ("n".into(), r#"[1,"a"]"#.into())]
        );
        assert_eq!(
            entries(batch.column(4), 0, |v, e| crate::io::table::uuid_text(
                v.as_fixed_size_binary().value(e)
            )),
            [("id".into(), id.into())]
        );
    }

    #[test]
    fn a_file_of_a_partition_whose_value_is_empty_holds_its_column_null() {
        use arrow_array::cast::AsArray;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let schema = raw_schema().with_partition_columns(vec![("p".into(), 0)], false);
        let own = rows(&schema, &["", ""]);
        let read = |values: &[(String, String)]| {
            let mut w = FileWriter::of_partition(&schema, &Compression::None.into(), values);
            w.write(&own);
            let (file, _) = w.finish();
            let reader = ParquetRecordBatchReaderBuilder::try_new(tokio_util::bytes::Bytes::from(file))
                .unwrap()
                .build()
                .unwrap();
            (reader.map(Result::unwrap))
                .flat_map(|b| {
                    b.column(0)
                        .as_string::<i32>()
                        .iter()
                        .map(|v| v.map(str::to_string))
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(read(&[("p".into(), String::new())]), [None, None]);
        assert_eq!(
            read(&[("q".into(), String::new())]),
            [Some(String::new()), Some(String::new())]
        );
        assert_eq!(read(&[]), [Some(String::new()), Some(String::new())]);
    }

    #[test]
    fn a_file_written_with_field_ids_carries_them() {
        use parquet::file::reader::{FileReader, SerializedFileReader};
        let schema = raw_schema();
        let mut field = schema.arrow().field(0).clone();
        field.set_metadata([(parquet::arrow::PARQUET_FIELD_ID_META_KEY, "7")]);
        let labelled = schema.clone().with_written(Arc::new(ArrowSchema::new(vec![field])));
        let own = rows(&schema, &["a", "b"]);
        assert!(labelled.matches(&own[0]));
        let mut w = FileWriter::open(&labelled, &Compression::None.into());
        w.write(&own);
        let (file, _) = w.finish();
        let path = std::env::temp_dir().join(format!("smeltr-parquet-{}-ids.parquet", std::process::id()));
        std::fs::write(&path, &file).unwrap();
        let reader = SerializedFileReader::new(std::fs::File::open(&path).unwrap()).unwrap();
        let column = reader.metadata().file_metadata().schema_descr().column(0);
        assert_eq!(column.self_type().get_basic_info().id(), 7);
        std::fs::remove_file(&path).unwrap();
        assert_eq!(
            read_back("field-ids", &file),
            (1, ["a", "b"].map(String::from).to_vec())
        );
    }

    /// A row of `{a: 1, o: {k, j: 3}, x: 1}` cut to `record`, `{a: i64, o: {k: i64, ...}, ...}`, its other keys in
    /// each open struct's `OTHER_KEYS` column.
    pub(crate) fn row_with_other_keys(schema: &Schema, k: i64, o_keys: &str) -> Columns {
        let Arrow::Struct(o) = schema.arrow().field(1).data_type().clone() else {
            panic!("o is a struct")
        };
        let o: ArrayRef = Arc::new(StructArray::new(
            o,
            vec![
                Arc::new(Int64Array::from(vec![k])),
                Arc::new(StringArray::from(vec![o_keys])),
            ],
            None,
        ));
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![1])),
            o,
            Arc::new(StringArray::from(vec![r#"{"x":1}"#])),
        ];
        let batch = RecordBatch::try_new(schema.arrow().clone(), columns).unwrap();
        Columns {
            chunk: Arc::new(Chunk::new(batch, None, Vec::new())),
            row: 0,
        }
    }

    pub(crate) fn record_with_other_keys() -> DataType {
        st(&[("a", DataType::I64), ("o", st(&[("k", DataType::I64)], true))], true)
    }

    /// The file `schema` writes of `row`, read back.
    fn written_file(schema: &Schema, row: &Columns) -> RecordBatch {
        let mut w = FileWriter::open(schema, &Compression::None.into());
        w.write([row]);
        let (file, _) = w.finish();
        ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(tokio_util::bytes::Bytes::from(file))
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
    }

    /// Each open struct's other keys are written in a column of the name the setting gives, or left out, at any depth.
    #[test]
    fn other_keys_are_written_as_their_setting_says() {
        use arrow_array::cast::AsArray;
        let record = record_with_other_keys();
        let route = Schema::route(&record).unwrap();
        let row = row_with_other_keys(&route, 2, r#"{"j":3}"#);
        let names = |batch: &RecordBatch| -> Vec<String> {
            let mut names = Vec::new();
            for f in batch.schema().fields() {
                names.push(f.name().clone());
                if let Arrow::Struct(children) = f.data_type() {
                    names.extend(children.iter().map(|c| format!("{}.{}", f.name(), c.name())));
                }
            }
            names
        };
        for (other_keys, expected) in [
            (OtherKeys::default(), vec!["a", "o", "o.k", "o.rest", "rest"]),
            (
                OtherKeys::Column("extra".into()),
                vec!["a", "o", "o.k", "o.extra", "extra"],
            ),
            (OtherKeys::Drop, vec!["a", "o", "o.k"]),
        ] {
            let schema = route.clone().with_other_keys(&other_keys).unwrap();
            assert!(schema.matches(&row), "a destination's schema takes the route's rows");
            let batch = written_file(&schema, &row);
            assert_eq!(names(&batch), expected, "{other_keys:?}");
            assert_eq!(
                batch.column(0).as_primitive::<arrow_array::types::Int64Type>().value(0),
                1
            );
            if let OtherKeys::Column(_) = other_keys {
                assert_eq!(batch.column(2).as_string::<i32>().value(0), r#"{"x":1}"#);
                assert_eq!(
                    batch.column(1).as_struct().column(1).as_string::<i32>().value(0),
                    r#"{"j":3}"#
                );
            }
        }
    }

    /// Under `each`, a row's keys are found at their open structs, and each is written in the column of its own that
    /// the widened schema gives it, a variant written as a string; a row without the key writes null where the column
    /// has no default.
    #[test]
    fn each_key_is_written_in_a_column_of_its_own() {
        use arrow_array::cast::AsArray;
        let record = record_with_other_keys();
        let route = Schema::route(&record).unwrap();
        let row = row_with_other_keys(&route, 2, r#"{"j":3}"#);
        assert_eq!(
            keys_of_row(&route, &row),
            [("o".to_string(), "j".to_string()), (String::new(), "x".to_string())]
        );
        let widened = st(
            &[
                ("a", DataType::I64),
                (
                    "o",
                    st(
                        &[("k", DataType::I64), ("j", DataType::Variant), ("q", DataType::Variant)],
                        true,
                    ),
                ),
                ("x", DataType::Variant),
            ],
            true,
        );
        let schema = route.with_keys(&widened).unwrap();
        assert!(schema.matches(&row), "a widened schema takes the route's rows");
        let batch = written_file(&schema, &row);
        let names: Vec<&str> = batch.schema_ref().fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, ["a", "o", "x"]);
        let o = batch.column(1).as_struct();
        let inner: Vec<&str> = o.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(inner, ["k", "j", "q"]);
        assert_eq!(o.column(1).as_string::<i32>().value(0), "3");
        assert!(o.column(2).is_null(0), "a key the row does not hold");
        assert_eq!(batch.column(2).as_string::<i32>().value(0), "1");
    }

    /// Under `each`, a `__` key below the record is written in a column of its own, and a key named `__other_keys` is
    /// not, so it cannot clash with the column that holds the other keys.
    #[test]
    fn under_each_a_nested_internal_looking_key_is_written_and_one_named_other_keys_is_not() {
        use arrow_array::cast::AsArray;
        let record = record_with_other_keys();
        let route = Schema::route(&record).unwrap();
        let row = row_with_other_keys(&route, 2, &format!(r#"{{"__trace":3,"{OTHER_KEYS}":4}}"#));
        let mut seen = crate::io::other_keys::Seen::default();
        let added: Vec<bool> = (keys_of_row(&route, &row).iter())
            .map(|(path, key)| seen.add(path, key))
            .collect();
        assert_eq!(
            added,
            [true, false, true],
            "o's `__trace` is new, o's `__other_keys` is never written, the record's `x` is new"
        );
        let widened = crate::io::other_keys::widened(&record, &seen);
        let schema = route.with_keys(&widened).unwrap();
        let batch = written_file(&schema, &row);
        let o = batch.column(1).as_struct();
        let inner: Vec<&str> = o.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(inner, ["k", "__trace"]);
        assert_eq!(o.column(1).as_string::<i32>().value(0), "3");
    }

    /// Under `each`, a row that lacks a key, or whose key holds null, writes its column's default, at any depth.
    #[test]
    fn under_each_a_row_without_a_key_writes_its_columns_default() {
        use arrow_array::cast::AsArray;
        let record = record_with_other_keys();
        let route = Schema::route(&record).unwrap();
        let Arrow::Struct(o) = route.arrow().field(1).data_type().clone() else {
            panic!("o is a struct")
        };
        let o: ArrayRef = Arc::new(StructArray::new(
            o,
            vec![
                Arc::new(Int64Array::from(vec![2])),
                Arc::new(StringArray::from(vec![None::<&str>])),
            ],
            None,
        ));
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![1])),
            o,
            Arc::new(StringArray::from(vec![r#"{"y":null}"#])),
        ];
        let batch = RecordBatch::try_new(route.arrow().clone(), columns).unwrap();
        let row = Columns {
            chunk: Arc::new(Chunk::new(batch, None, Vec::new())),
            row: 0,
        };
        let o = st(&[("k", DataType::I64), ("j", DataType::Variant)], true);
        let widened = st(
            &[
                ("a", DataType::I64),
                ("o", o),
                ("x", DataType::Variant),
                ("y", DataType::Variant),
            ],
            true,
        );
        let schema = route.with_keys(&widened).unwrap();
        let default = |v: &str| WriteDefault::Value(Arc::new(StringArray::from(vec![v])));
        let o = WriteDefault::Struct(vec![WriteDefault::Written, default("dj")]);
        let defaults = vec![WriteDefault::Written, o, default("dx"), default("dy")];
        let named = schema.named().clone();
        let file = written_file(&schema.with_written(named).with_defaults(defaults), &row);
        assert_eq!(file.column(1).as_struct().column(1).as_string::<i32>().value(0), "dj");
        assert_eq!(file.column(2).as_string::<i32>().value(0), "dx");
        assert_eq!(
            file.column(3).as_string::<i32>().value(0),
            "dy",
            "a key that holds null"
        );
    }

    /// A row that leaves null a column the table holds no null in is unfit, at any depth, except a field of a struct
    /// the row leaves null; the file holds the column as required.
    #[test]
    fn a_row_that_leaves_a_required_column_null_is_unfit() {
        use arrow_array::cast::AsArray;
        use arrow_array::types::Int64Type;
        let record = st(
            &[("n", DataType::I64), ("ctx", st(&[("m", DataType::I64)], false))],
            false,
        );
        let schema = Schema::new(&record).unwrap();
        let Arrow::Struct(ctx) = schema.arrow().field(1).data_type().clone() else {
            panic!("ctx is a struct")
        };
        let m = Int64Array::from(vec![Some(5), Some(6), None, None]);
        let ctx: ArrayRef = Arc::new(StructArray::new(
            ctx,
            vec![Arc::new(m)],
            Some(NullBuffer::from(vec![true, true, true, false])),
        ));
        let n: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None, Some(2), Some(3)]));
        let batch = RecordBatch::try_new(schema.arrow().clone(), vec![n, ctx]).unwrap();
        let chunk = Arc::new(Chunk::new(batch, None, Vec::new()));
        let row = |row| Columns {
            chunk: chunk.clone(),
            row,
        };
        let required = Fields::from(vec![Field::new("m", Arrow::Int64, false)]);
        let written = Arc::new(ArrowSchema::new(vec![
            Field::new("n", Arrow::Int64, false),
            Field::new("ctx", Arrow::Struct(required), true),
        ]));
        let table = schema.clone().with_written(written.clone());

        assert_eq!(table.unfit(&row(0)), None);
        assert_eq!(
            table.unfit(&row(1)).as_deref(),
            Some("n is null, which the table's column cannot hold")
        );
        assert_eq!(
            table.unfit(&row(2)).as_deref(),
            Some("ctx.m is null, which the table's column cannot hold")
        );
        assert_eq!(table.unfit(&row(3)), None, "a null struct holds none of its fields");
        assert_eq!(
            schema.unfit(&row(1)),
            None,
            "a schema that holds every column nullable checks nothing"
        );

        let mut w = FileWriter::open(&table, &Compression::None.into());
        w.write([&row(0), &row(3)]);
        let (file, _) = w.finish();
        let batch = ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            tokio_util::bytes::Bytes::from(file),
        )
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
        assert_eq!(
            batch.schema().fields(),
            written.fields(),
            "the file holds n and ctx.m as required"
        );
        assert_eq!(batch.column(0).as_primitive::<Int64Type>().values(), &[1, 3]);
        assert!(batch.column(1).is_null(1));
    }

    /// Returns which of four rows are unfit for `written`, a record whose one column, `doc`, is a variant that allows no
    /// null. The rows have an empty object, a NaN, a number and a null.
    pub(crate) fn unfit_for_required_variant(written: Arc<ArrowSchema>) -> [bool; 4] {
        use crate::format::tag::{self, Tag};
        assert!(!written.field(0).is_nullable());
        let encoded = |tag: Tag| tag::encoded(&tag).get().bytes().to_vec();
        let mut null = Vec::new();
        variant::put_null(&mut null);
        let docs = [
            encoded(Tag::Object(Vec::new())),
            encoded(Tag::F64(f64::NAN)),
            encoded(Tag::I64(1)),
            null,
        ];
        let text = json_text(docs.iter().map(|doc| Encoded::check(doc)), json::write_variant);
        let schema = Schema::new(&st(&[("doc", DataType::Variant)], false)).unwrap();
        let (_, bytes) = schema.variants.as_ref().expect("a schema of a variant");
        let bytes = RecordBatch::try_new(bytes.clone(), vec![Arc::new(BinaryArray::from_iter_values(&docs))]);
        let batch = RecordBatch::try_new(schema.arrow().clone(), vec![text]).unwrap();
        let chunk = Arc::new(Chunk::new(batch, Some(bytes.unwrap()), Vec::new()));
        let table = schema.with_written(written);
        [0, 1, 2, 3].map(|row| {
            let chunk = chunk.clone();
            table.unfit(&Columns { chunk, row }).is_some()
        })
    }

    /// An empty object and a NaN have no JSON, so a string column would have null for them, but a variant column keeps
    /// them.
    #[test]
    fn a_required_string_column_takes_no_variant_without_json_and_a_required_variant_column_does() {
        let written = |to| Arc::new(ArrowSchema::new(vec![Field::new("doc", to, false)]));
        assert_eq!(
            unfit_for_required_variant(written(Arrow::Utf8)),
            [true, true, false, true]
        );
        assert_eq!(
            unfit_for_required_variant(written(variant_group())),
            [false, false, false, true]
        );
    }

    /// A table whose column for the other keys holds no null takes a row that has other keys, at any depth.
    #[test]
    fn a_required_other_keys_column_takes_a_row_with_other_keys() {
        let route = Schema::route(&record_with_other_keys()).unwrap();
        let row = row_with_other_keys(&route, 2, r#"{"j":1}"#);
        let schema = route.with_other_keys(&OtherKeys::Column("rest".into())).unwrap();
        fn required(fields: &Fields) -> Fields {
            (fields.iter())
                .map(|f| match f.data_type() {
                    Arrow::Struct(inner) => f.as_ref().clone().with_data_type(Arrow::Struct(required(inner))),
                    _ => f.as_ref().clone(),
                })
                .map(|f| f.with_nullable(false))
                .collect()
        }
        let written = Arc::new(ArrowSchema::new(required(schema.named().fields())));
        assert_eq!(schema.with_written(written).unfit(&row), None);
    }

    /// A closed struct's field that is named like the other keys' column is an ordinary field, checked like any other.
    #[test]
    fn a_closed_struct_s_field_named_for_the_other_keys_column_is_checked() {
        let route = Schema::route(&st(&[("rest", DataType::I64)], false)).unwrap();
        let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![None::<i64>]))];
        let row = Columns {
            chunk: Arc::new(Chunk::new(
                RecordBatch::try_new(route.arrow().clone(), columns).unwrap(),
                None,
                Vec::new(),
            )),
            row: 0,
        };
        let schema = route.with_other_keys(&OtherKeys::Column("rest".into())).unwrap();
        let written = Arc::new(ArrowSchema::new(vec![Field::new("rest", Arrow::Int64, false)]));
        assert_eq!(
            schema.with_written(written).unfit(&row).as_deref(),
            Some("rest is null, which the table's column cannot hold")
        );
    }

    /// Under `each`, a row that lacks a key, or whose key holds null, is unfit when the key's column holds no null and
    /// has no default.
    #[test]
    fn under_each_a_row_without_a_key_a_required_column_has_no_default_for_is_unfit() {
        use arrow_array::cast::AsArray;
        let record = record_with_other_keys();
        let route = Schema::route(&record).unwrap();
        let row = row_with_other_keys(&route, 2, r#"{"j":null}"#);
        let widened = st(
            &[
                ("a", DataType::I64),
                ("o", st(&[("k", DataType::I64), ("j", DataType::Variant)], true)),
                ("x", DataType::Variant),
                ("y", DataType::Variant),
            ],
            true,
        );
        let schema = route.with_keys(&widened).unwrap();
        fn required(fields: &Fields) -> Fields {
            (fields.iter())
                .map(|f| match f.data_type() {
                    Arrow::Struct(inner) => f.as_ref().clone().with_data_type(Arrow::Struct(required(inner))),
                    _ => f.as_ref().clone(),
                })
                .map(|f| f.with_nullable(false))
                .collect()
        }
        let written = Arc::new(ArrowSchema::new(required(schema.named().fields())));
        let default = |v: &str| WriteDefault::Value(Arc::new(StringArray::from(vec![v])));
        let defaults = |j: WriteDefault, y: WriteDefault| {
            let o = WriteDefault::Struct(vec![WriteDefault::Written, j]);
            vec![WriteDefault::Written, o, WriteDefault::Written, y]
        };

        let table = schema.clone().with_written(written.clone());
        let no_default = table
            .clone()
            .with_defaults(defaults(default("dj"), WriteDefault::Written));
        assert_eq!(
            no_default.unfit(&row).as_deref(),
            Some("y is null, which the table's column cannot hold"),
            "a row that lacks the key"
        );
        let no_default = table
            .clone()
            .with_defaults(defaults(WriteDefault::Written, default("dy")));
        assert_eq!(
            no_default.unfit(&row).as_deref(),
            Some("o.j is null, which the table's column cannot hold"),
            "a key that holds null"
        );
        let defaulted = table.with_defaults(defaults(default("dj"), default("dy")));
        assert_eq!(defaulted.unfit(&row), None);
        let file = written_file(&defaulted, &row);
        assert_eq!(file.column(1).as_struct().column(1).as_string::<i32>().value(0), "dj");
        assert_eq!(file.column(3).as_string::<i32>().value(0), "dy");
    }

    /// Under `each`, a table's partition reads a key as the file writes the key's column: the key's member of the other
    /// keys of its struct, as a string. A key the row does not hold reads as None.
    #[test]
    fn under_each_a_partition_reads_a_key_as_its_column_holds_it() {
        use crate::io::table::{column_at, in_chunk};
        use arrow_array::cast::AsArray;
        let record = record_with_other_keys();
        let route = Schema::route(&record).unwrap();
        let row = row_with_other_keys(&route, 2, r#"{"j":3}"#);
        let o = st(&[("k", DataType::I64), ("j", DataType::Variant)], true);
        let widened = st(&[("a", DataType::I64), ("o", o), ("x", DataType::Variant)], true);
        let file = written_file(&route.with_keys(&widened).unwrap(), &row);
        let read = |path: &[&str]| {
            let names = in_chunk(
                &record,
                &OtherKeys::Each,
                &path.iter().map(|n| n.to_string()).collect::<Vec<_>>(),
            );
            let column = column_at(row.chunk.batch(), &names, 0).unwrap();
            column.map(|(c, at)| c.as_string::<i32>().value(at).to_string())
        };
        assert_eq!(
            read(&["x"]).as_deref(),
            Some(file.column(2).as_string::<i32>().value(0))
        );
        let j = file.column(1).as_struct().column(1).as_string::<i32>().value(0);
        assert_eq!(read(&["o", "j"]).as_deref(), Some(j));
        assert_eq!(read(&["o", "q"]), None, "a key the row does not hold");
        assert_eq!(read(&["o", "j", "sub"]), None, "a path below a key");
    }

    /// Under `each`, an open struct no key has reached writes nothing; a record of nothing else refuses its rows.
    #[test]
    fn under_each_an_open_struct_no_key_has_reached_writes_nothing() {
        let record = record_with_other_keys();
        let schema = Schema::route(&record)
            .unwrap()
            .with_other_keys(&OtherKeys::Each)
            .unwrap();
        let names: Vec<&str> = schema.named().fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, ["a", "o"]);
        assert!(!schema.writes_nothing());
        let empty = st(&[], true);
        assert!(
            Schema::route(&empty)
                .unwrap()
                .with_other_keys(&OtherKeys::Each)
                .unwrap()
                .writes_nothing()
        );
    }

    #[test]
    fn a_field_that_takes_the_other_keys_column_name_or_a_struct_left_with_none_is_refused() {
        let named = st(&[("extra", DataType::Str), ("o", st(&[], true))], true);
        let route = Schema::route(&named).unwrap();
        assert_eq!(
            route
                .clone()
                .with_other_keys(&OtherKeys::Column("extra".into()))
                .unwrap_err(),
            "extra is a field of an open struct, whose other keys the column extra holds"
        );
        // With the column named `rest`, no field has that name and `o` writes its other keys there, so the record
        // is written.
        route.clone().with_other_keys(&OtherKeys::default()).unwrap();
        // Under `drop`, `o` writes nothing and is left out.
        let dropped = route.with_other_keys(&OtherKeys::Drop).unwrap();
        let names: Vec<_> = dropped.named.fields().iter().map(|f| f.name().clone()).collect();
        assert_eq!(names, ["extra"]);
        assert_eq!(
            Schema::route(&st(&[], true))
                .unwrap()
                .with_other_keys(&OtherKeys::Drop)
                .unwrap_err(),
            "the record is an open struct with no fields, and with its other keys dropped it writes nothing"
        );
    }

    /// Under `drop`, and under `each` before a key arrives, an open struct whose fields never hold a value writes
    /// nothing, so the columns after it are checked and written unchanged.
    #[test]
    fn without_its_other_keys_an_open_struct_of_fields_that_never_hold_a_value_is_no_column() {
        use arrow_array::cast::AsArray;
        let o = st(
            &[("x", DataType::Null), ("p", st(&[("y", DataType::Null)], true))],
            true,
        );
        let record = st(&[("a", DataType::Str), ("o", o), ("k", DataType::I64)], false);
        let route = Schema::route(&record).unwrap();
        let row = |k: i64| {
            let mut pool = BufferPool::new();
            let a = crate::io::columns::str_column(&mut pool, [Some(b"x".as_slice())].into_iter());
            let mut ks = crate::core::column::Column::alloc(&mut pool, &DataType::I64, 1);
            ks.i64_mut().unwrap().values[0] = k;
            let view = RecordView::from_named([("a", &a), ("k", &ks)]);
            let chunk = Arc::new(Chunk::cut(&route, &[(&view, &[0])], 0, &mut pool));
            drop(view);
            a.reclaim(&mut pool);
            ks.reclaim(&mut pool);
            Columns { chunk, row: 0 }
        };
        let written = Arc::new(ArrowSchema::new(vec![
            Field::new("a", Arrow::Utf8, true),
            Field::new("k", Arrow::Int8, true),
        ]));
        for other_keys in [OtherKeys::Drop, OtherKeys::Each] {
            let narrow = route
                .clone()
                .with_other_keys(&other_keys)
                .unwrap()
                .with_written(written.clone());
            assert_eq!(
                narrow.unfit(&row(300)).as_deref(),
                Some("k is 300, which an 8-bit integer column cannot hold"),
                "{other_keys:?}"
            );
            let batch = written_file(&narrow, &row(2));
            assert_eq!(batch.num_columns(), 2, "{other_keys:?}");
            assert_eq!(batch.column(0).as_string::<i32>().value(0), "x");
            assert_eq!(
                batch.column(1).as_primitive::<arrow_array::types::Int8Type>().value(0),
                2
            );
        }
    }

    /// A struct a table holds as a map takes each member from its field's column. Under `drop`, a struct that writes
    /// nothing and comes before a field is not written as a member, and neither are any other keys.
    #[test]
    fn a_map_column_takes_each_member_from_its_fields_column() {
        use arrow_array::cast::AsArray;
        use arrow_array::types::Int64Type;
        let s = st(&[("e", st(&[("x", DataType::Null)], true)), ("b", DataType::I64)], true);
        let route = Schema::route(&st(&[("s", s)], false)).unwrap();
        let Arrow::Struct(s) = route.arrow().field(0).data_type().clone() else {
            panic!("s is a struct")
        };
        let Arrow::Struct(e) = s[0].data_type().clone() else {
            panic!("e is a struct")
        };
        let e = StructArray::new(e, vec![Arc::new(StringArray::from(vec![r#"{"y":1}"#]))], None);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(e),
            Arc::new(Int64Array::from(vec![2])),
            Arc::new(StringArray::from(vec![r#"{"z":3}"#])),
        ];
        let s: ArrayRef = Arc::new(StructArray::new(s, columns, None));
        let batch = RecordBatch::try_new(route.arrow().clone(), vec![s]).unwrap();
        let row = Columns {
            chunk: Arc::new(Chunk::new(batch, None, Vec::new())),
            row: 0,
        };
        let written = Arc::new(ArrowSchema::new(vec![Field::new(
            "s",
            map_of(Field::new("value", Arrow::Int64, true)),
            true,
        )]));
        let schema = route.with_other_keys(&OtherKeys::Drop).unwrap().with_written(written);
        assert_eq!(schema.unfit(&row), None);
        let batch = written_file(&schema, &row);
        let long = |v: &ArrayRef, e: usize| v.as_primitive::<Int64Type>().value(e).to_string();
        assert_eq!(entries(batch.column(0), 0, long), [("b".into(), "2".into())]);
    }

    /// Under `each`, a struct in a list writes its field narrowed, and its key as Parquet's variant. The key's value is
    /// read from the element's other keys, and is null on an element that lacks it.
    #[test]
    fn under_each_a_list_element_writes_its_narrowed_field_and_its_key_as_a_variant() {
        use crate::io::parquet_variant::tests::read;
        use arrow_array::cast::AsArray;
        use arrow_array::types::Int8Type;
        let element = |fields: &[(&str, DataType)]| DataType::Array(Box::new(st(fields, true)));
        let route = Schema::route(&st(&[("l", element(&[("k", DataType::I64)]))], false)).unwrap();
        let Arrow::List(field) = route.arrow().field(0).data_type().clone() else {
            panic!("l is a list")
        };
        let Arrow::Struct(fields) = field.data_type().clone() else {
            panic!("l's element is a struct")
        };
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![2, 3])),
            Arc::new(StringArray::from(vec![r#"{"j":"x"}"#, "{}"])),
        ];
        let values: ArrayRef = Arc::new(StructArray::new(fields, columns, None));
        let l: ArrayRef = Arc::new(ListArray::new(field, OffsetBuffer::from_lengths([2]), values, None));
        let row = Columns {
            chunk: Arc::new(Chunk::new(
                RecordBatch::try_new(route.arrow().clone(), vec![l]).unwrap(),
                None,
                Vec::new(),
            )),
            row: 0,
        };
        let widened = st(
            &[("l", element(&[("k", DataType::I64), ("j", DataType::Variant)]))],
            false,
        );
        let narrow = Fields::from(vec![
            Field::new("k", Arrow::Int8, true),
            Field::new("j", variant_group(), true),
        ]);
        let written = Arc::new(ArrowSchema::new(vec![Field::new(
            "l",
            Arrow::List(Arc::new(Field::new_list_field(Arrow::Struct(narrow), true))),
            true,
        )]));
        let schema = route.with_keys(&widened).unwrap().with_written(written);
        assert_eq!(schema.unfit(&row), None);
        let batch = written_file(&schema, &row);
        let elements = batch.column(0).as_list::<i32>().value(0);
        let elements = elements.as_struct();
        assert_eq!(elements.column(0).as_primitive::<Int8Type>().values(), &[2, 3]);
        let j = elements.column(1).as_struct();
        let (metadata, value) = (j.column(0).as_binary::<i32>(), j.column(1).as_binary::<i32>());
        assert_eq!(read(metadata.value(0), value.value(0)), r#""x""#);
        assert!(j.is_null(1), "an element that lacks the key");
    }

    /// A record whose open struct `o` declares a field named like the other keys' column, with `keys` declared
    /// after it.
    pub(crate) fn record_with_a_field_named_other_keys(keys: &[(&str, DataType)]) -> DataType {
        let mut fields = vec![(OTHER_KEYS, DataType::I64)];
        fields.extend(keys.iter().cloned());
        st(&[("o", st(&fields, true))], false)
    }

    /// A row of `record_with_a_field_named_other_keys(&[])` cut to `route`: `o`'s declared field holds 5, and its other
    /// keys hold `j`.
    pub(crate) fn row_with_a_field_named_other_keys(route: &Schema) -> Columns {
        let Arrow::Struct(fields) = route.arrow().field(0).data_type().clone() else {
            panic!("o is a struct")
        };
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![5])),
            Arc::new(StringArray::from(vec![r#"{"j":1}"#])),
        ];
        let o_array: ArrayRef = Arc::new(StructArray::new(fields, columns, None));
        Columns {
            chunk: Arc::new(Chunk::new(
                RecordBatch::try_new(route.arrow().clone(), vec![o_array]).unwrap(),
                None,
                Vec::new(),
            )),
            row: 0,
        }
    }

    /// A field the record names like the other keys' column is written as its own column. The other keys are still
    /// read from the struct's `OTHER_KEYS` column, whether one column keeps them or each key is a column of its own,
    /// and the row's keys are found there.
    #[test]
    fn a_field_named_like_the_other_keys_column_is_its_own_column() {
        use arrow_array::cast::AsArray;
        use arrow_array::types::Int64Type;
        let o = record_with_a_field_named_other_keys;
        let route = Schema::route(&o(&[])).unwrap();
        let row = row_with_a_field_named_other_keys(&route);
        assert_eq!(keys_of_row(&route, &row), [("o".to_string(), "j".to_string())]);
        let kept = route
            .clone()
            .with_other_keys(&OtherKeys::Column("rest".into()))
            .unwrap();
        let each = route.with_keys(&o(&[("j", DataType::Variant)])).unwrap();
        for (schema, keys) in [(kept, r#"{"j":1}"#), (each, "1")] {
            let batch = written_file(&schema, &row);
            let o = batch.column(0).as_struct();
            assert_eq!(o.column(0).as_primitive::<Int64Type>().value(0), 5);
            assert_eq!(o.column(1).as_string::<i32>().value(0), keys);
        }
    }

    /// A table that holds a leaf narrower checks it beside dropped other keys, and writes the leaf as its type.
    #[test]
    fn dropped_other_keys_leave_a_narrowed_leaf_checked_and_written() {
        use arrow_array::cast::AsArray;
        let record = record_with_other_keys();
        let schema = Schema::route(&record)
            .unwrap()
            .with_other_keys(&OtherKeys::Drop)
            .unwrap();
        let o = Fields::from(vec![Field::new("k", Arrow::Int8, true)]);
        let written = Arc::new(ArrowSchema::new(vec![
            Field::new("a", Arrow::Int16, true),
            Field::new("o", Arrow::Struct(o), true),
            Field::new("t", Arrow::Utf8, true),
        ]));
        let narrow = schema.with_written(written);
        let route = Schema::route(&record).unwrap();
        assert_eq!(
            narrow.unfit(&row_with_other_keys(&route, 300, r#"{"j":3}"#)).as_deref(),
            Some("o.k is 300, which an 8-bit integer column cannot hold")
        );
        let row = row_with_other_keys(&route, 2, r#"{"j":3}"#);
        assert_eq!(narrow.unfit(&row), None);
        let batch = written_file(&narrow, &row);
        assert_eq!(
            batch.column(0).as_primitive::<arrow_array::types::Int16Type>().value(0),
            1
        );
        let o = batch.column(1).as_struct();
        assert_eq!(o.column(0).as_primitive::<arrow_array::types::Int8Type>().value(0), 2);
        assert!(batch.column(2).is_null(0), "a table's column the record lacks is null");
    }

    #[test]
    fn nested_columns_and_list_elements_carry_their_field_ids() {
        use crate::io::iceberg::schema::{table_schema, with_field_ids};
        use parquet::file::reader::{FileReader, SerializedFileReader};
        let record = st(
            &[
                ("o", st(&[("a", DataType::I64)], false)),
                ("l", DataType::Array(Box::new(DataType::Str))),
            ],
            false,
        );
        let schema = Schema::new(&record).unwrap();
        let table = table_schema(&record, &OtherKeys::default(), None, 0, 2).unwrap().schema;
        let labelled = schema
            .clone()
            .with_written(with_field_ids(schema.named(), &table).unwrap().0);

        let Arrow::Struct(o) = schema.arrow().field(0).data_type().clone() else {
            panic!("o is a struct")
        };
        let Arrow::List(item) = schema.arrow().field(1).data_type().clone() else {
            panic!("l is a list")
        };
        let o: ArrayRef = Arc::new(StructArray::new(o, vec![Arc::new(Int64Array::from(vec![1]))], None));
        let l: ArrayRef = Arc::new(ListArray::new(
            item,
            OffsetBuffer::from_lengths([2]),
            Arc::new(StringArray::from(vec!["x", "y"])),
            None,
        ));
        let batch = RecordBatch::try_new(schema.arrow().clone(), vec![o, l]).unwrap();
        let row = Columns {
            chunk: Arc::new(Chunk::new(batch, None, Vec::new())),
            row: 0,
        };
        assert!(labelled.matches(&row));
        let mut w = FileWriter::open(&labelled, &Compression::None.into());
        w.write([&row]);
        let (file, _) = w.finish();

        let path = std::env::temp_dir().join(format!("smeltr-parquet-{}-nested-ids.parquet", std::process::id()));
        std::fs::write(&path, &file).unwrap();
        let reader = SerializedFileReader::new(std::fs::File::open(&path).unwrap()).unwrap();
        let descr = reader.metadata().file_metadata().schema_descr();
        let top: Vec<i32> = descr
            .root_schema()
            .get_fields()
            .iter()
            .map(|f| f.get_basic_info().id())
            .collect();
        // o is 1, l is 2; o.a is 3, l's element 4.
        assert_eq!(top, [1, 2]);
        let leaves: Vec<i32> = (0..descr.num_columns())
            .map(|i| descr.column(i).self_type().get_basic_info().id())
            .collect();
        assert_eq!(leaves, [3, 4]);
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn a_table_column_the_record_lacks_is_written_null_at_every_depth() {
        use crate::io::iceberg::metadata::{ListType, NestedField, Primitive, StructType, Type};
        use crate::io::iceberg::schema::{table_schema, with_field_ids};
        use arrow_array::cast::AsArray;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use parquet::basic::LogicalType;

        let record = st(&[("o", st(&[("a", DataType::I64)], false))], false);
        let schema = Schema::new(&record).unwrap();
        let mut table = table_schema(&record, &OtherKeys::default(), None, 0, 2).unwrap().schema;
        let field = |id: i32, name: &str, field_type: Type| NestedField {
            id,
            name: name.into(),
            required: false,
            field_type,
            doc: None,
            other: Default::default(),
        };
        let other = |name: &str| Type::Primitive(Primitive::parse(name));
        let Type::Struct(o) = &mut table.fields[0].field_type else {
            panic!("o is a struct")
        };
        o.fields.push(field(3, "b", Type::Primitive(Primitive::String)));
        table.fields.extend([
            field(4, "d", other("decimal(10, 2)")),
            field(5, "u", other("uuid")),
            field(6, "f", other("fixed[4]")),
            field(7, "t", other("time")),
            field(
                8,
                "l",
                Type::List(ListType {
                    element_id: 9,
                    element_required: false,
                    element: Box::new(Type::Primitive(Primitive::Int)),
                }),
            ),
            field(
                10,
                "m",
                Type::Map(
                    serde_json::json!({"type": "map", "key-id": 11, "key": "string", "value-id": 12,
                    "value": "long", "value-required": false}),
                ),
            ),
            field(
                13,
                "s",
                Type::Struct(StructType {
                    fields: vec![field(14, "x", Type::Primitive(Primitive::Timestamptz))],
                }),
            ),
        ]);
        let labelled = schema
            .clone()
            .with_written(with_field_ids(schema.named(), &table).unwrap().0);

        let Arrow::Struct(fields) = schema.arrow().field(0).data_type().clone() else {
            panic!("o is a struct")
        };
        let o: ArrayRef = Arc::new(StructArray::new(
            fields,
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
            None,
        ));
        let batch = RecordBatch::try_new(schema.arrow().clone(), vec![o]).unwrap();
        let chunk = Arc::new(Chunk::new(batch, None, Vec::new()));
        let rows: Vec<Columns> = (0..2)
            .map(|row| Columns {
                chunk: chunk.clone(),
                row,
            })
            .collect();
        assert!(labelled.matches(&rows[0]));
        let mut w = FileWriter::open(&labelled, &Compression::None.into());
        w.write(&rows);
        let (file, _) = w.finish();

        let path = std::env::temp_dir().join(format!("smeltr-parquet-{}-all-columns.parquet", std::process::id()));
        std::fs::write(&path, &file).unwrap();
        let builder = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap()).unwrap();
        let descr = builder.metadata().file_metadata().schema_descr();
        let leaves: Vec<(i32, Option<LogicalType>)> = (0..descr.num_columns())
            .map(|i| {
                let column = descr.column(i);
                (
                    column.self_type().get_basic_info().id(),
                    column.logical_type_ref().cloned(),
                )
            })
            .collect();
        let ids: Vec<i32> = leaves.iter().map(|(id, _)| *id).collect();
        assert_eq!(ids, [2, 3, 4, 5, 6, 7, 9, 11, 12, 14]);
        assert_eq!(leaves[2].1, Some(LogicalType::decimal(2, 10)));
        assert_eq!(leaves[3].1, Some(LogicalType::Uuid));
        assert_eq!(
            leaves[5].1,
            Some(LogicalType::time(false, parquet::basic::TimeUnit::MICROS))
        );

        let read: Vec<RecordBatch> = builder.build().unwrap().map(Result::unwrap).collect();
        std::fs::remove_file(&path).unwrap();
        let batch = &read[0];
        let names: Vec<&str> = batch.schema_ref().fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, ["o", "d", "u", "f", "t", "l", "m", "s"]);
        let o = batch.column(0).as_struct();
        assert_eq!(o.column(0).null_count(), 0);
        assert_eq!(o.column(1).null_count(), 2, "o.b");
        for (column, name) in batch.columns().iter().zip(names).skip(1) {
            assert_eq!(column.null_count(), 2, "{name}");
        }
    }

    #[test]
    fn a_table_column_of_a_version_3_type_is_written_as_the_spec_has_parquet_hold_it() {
        use crate::io::iceberg::metadata::{ListType, NestedField, Primitive, StructType, Type};
        use crate::io::iceberg::schema::{parquet_annotations, table_schema, with_field_ids};
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use parquet::basic::{EdgeInterpolationAlgorithm, LogicalType, TimeUnit as Unit};

        let record = st(&[("a", DataType::I64)], false);
        let schema = Schema::new(&record).unwrap();
        let mut table = table_schema(&record, &OtherKeys::default(), None, 0, 2).unwrap().schema;
        let field = |id: i32, name: &str, ty: &str| NestedField {
            id,
            name: name.into(),
            required: false,
            field_type: Type::Primitive(Primitive::Other(ty.into())),
            doc: None,
            other: Default::default(),
        };
        table.fields.extend([
            field(2, "ns", "timestamp_ns"),
            field(3, "nstz", "timestamptz_ns"),
            field(4, "geom", "geometry(srid:4326)"),
            field(5, "geog", "geography(OGC:CRS84, karney)"),
            field(6, "plain", "geometry"),
            field(7, "v", "variant"),
            field(8, "gone", "unknown"),
            NestedField {
                field_type: Type::Struct(StructType {
                    fields: vec![field(13, "gone", "unknown")],
                }),
                ..field(12, "empty", "")
            },
            NestedField {
                field_type: Type::List(ListType {
                    element_id: 15,
                    element_required: false,
                    element: Box::new(Type::Struct(StructType {
                        fields: vec![field(16, "gone", "unknown")],
                    })),
                }),
                other: [("write-default".into(), serde_json::json!([{}]))].into(),
                ..field(14, "listed", "")
            },
            NestedField {
                field_type: Type::List(ListType {
                    element_id: 18,
                    element_required: false,
                    element: Box::new(Type::Primitive(Primitive::Other("unknown".into()))),
                }),
                ..field(17, "unknowns", "")
            },
            NestedField {
                field_type: Type::Struct(StructType {
                    fields: vec![field(10, "gone", "unknown"), field(11, "v", "variant")],
                }),
                ..field(9, "s", "")
            },
        ]);
        let (written, defaults) = with_field_ids(schema.named(), &table).unwrap();
        let labelled = (schema.clone().with_written(written).with_defaults(defaults))
            .with_annotations(parquet_annotations(&table));

        let batch = RecordBatch::try_new(schema.arrow().clone(), vec![Arc::new(Int64Array::from(vec![1, 2]))]).unwrap();
        let chunk = Arc::new(Chunk::new(batch, None, Vec::new()));
        let rows: Vec<Columns> = (0..2)
            .map(|row| Columns {
                chunk: chunk.clone(),
                row,
            })
            .collect();
        let mut w = FileWriter::open(&labelled, &Compression::None.into());
        w.write(&rows);
        let (file, _) = w.finish();

        let builder = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(file)).unwrap();
        let root = builder.metadata().file_metadata().schema_descr().root_schema();
        let fields: Vec<(&str, Option<LogicalType>)> = (root.get_fields().iter())
            .map(|f| (f.name(), f.get_basic_info().logical_type_ref().cloned()))
            .collect();
        assert_eq!(
            fields,
            [
                ("a", None),
                ("ns", Some(LogicalType::timestamp(false, Unit::NANOS))),
                ("nstz", Some(LogicalType::timestamp(true, Unit::NANOS))),
                ("geom", Some(LogicalType::geometry(Some("srid:4326".into())))),
                (
                    "geog",
                    Some(LogicalType::geography(
                        Some("OGC:CRS84".into()),
                        Some(EdgeInterpolationAlgorithm::KARNEY)
                    ))
                ),
                ("plain", Some(LogicalType::geometry(None))),
                ("v", Some(LogicalType::variant(Some(1)))),
                ("s", None),
            ],
            "an unknown column is not stored"
        );
        let v = &root.get_fields()[6];
        let parts: Vec<(&str, bool)> = (v.get_fields().iter())
            .map(|f| (f.name(), f.get_basic_info().has_id()))
            .collect();
        assert_eq!(parts, [("metadata", false), ("value", false)]);
        let s = &root.get_fields()[7];
        assert_eq!(s.get_fields().len(), 1);
        assert_eq!(
            s.get_fields()[0].get_basic_info().logical_type_ref(),
            Some(&LogicalType::variant(Some(1)))
        );

        let read: Vec<RecordBatch> = builder.build().unwrap().map(Result::unwrap).collect();
        for column in read[0].columns().iter().skip(1) {
            assert_eq!(column.null_count(), 2);
        }
    }

    /// A field that never holds a value, at any depth, is not a column of the rows, as it is not a column of a table's
    /// (`columns`). A row's value at the field's name is still not one of the other keys.
    #[test]
    fn a_field_that_never_holds_a_value_is_no_column_and_none_of_the_other_keys() {
        use crate::format::tag::{self, Tag};
        use crate::plan::tree::Place;
        use arrow_array::cast::AsArray;
        use std::borrow::Cow;
        let null = || DataType::Null;
        let e = st(&[("k", DataType::I64), ("m", null())], false);
        let record = st(
            &[
                ("a", DataType::Str),
                ("n", null()),
                ("l", DataType::Array(Box::new(null()))),
                ("s", st(&[("x", null())], false)),
                ("e", DataType::Array(Box::new(e))),
            ],
            true,
        );
        let schema = Schema::route(&record).unwrap();
        let names = |fields: &Fields| fields.iter().map(|f| f.name().clone()).collect::<Vec<_>>();
        assert_eq!(names(schema.arrow().fields()), ["a", "e", OTHER_KEYS]);
        let Arrow::List(e) = schema.arrow().field(1).data_type() else {
            panic!("e is a list")
        };
        let Arrow::Struct(e) = e.data_type() else {
            panic!("of structs")
        };
        assert_eq!(names(e), ["k"]);

        let mut pool = BufferPool::new();
        let a = crate::io::columns::str_column(&mut pool, [Some(b"x".as_slice())].into_iter());
        let own = Tag::Object(vec![
            (Cow::Borrowed("n"), Tag::I64(5)),
            (Cow::Borrowed("q"), Tag::I64(1)),
        ]);
        let unclaimed = tag::encode_column(&[Some(own)], &mut pool);
        let view = RecordView::from_places([
            (Place::Leaf("a".into()), &a),
            (Place::Unclaimed(String::new()), &unclaimed),
        ]);
        let chunk = Chunk::cut(&schema, &[(&view, &[0])], 0, &mut pool);
        drop(view);
        a.reclaim(&mut pool);
        unclaimed.reclaim(&mut pool);
        let others = chunk.batch.column_by_name(OTHER_KEYS).unwrap().as_string::<i32>();
        assert_eq!(others.value(0), r#"{"q":1}"#);
    }

    #[test]
    fn a_variant_a_table_holds_as_one_is_written_as_parquets_variant_each_value_of_its_own_type() {
        use crate::format::tag::{self, Tag};
        use crate::io::iceberg::schema::{parquet_annotations, table_schema, with_field_ids};
        use crate::io::parquet_variant::tests::read;
        use crate::plan::tree::Place;
        use arrow_array::cast::AsArray;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use std::borrow::Cow;

        let record = st(
            &[
                ("v", DataType::Variant),
                ("o", DataType::Variant),
                ("s", st(&[("w", DataType::Variant), ("n", DataType::I64)], false)),
                ("l", DataType::Array(Box::new(DataType::Variant))),
            ],
            false,
        );
        let schema = Schema::new(&record).unwrap();
        let table = table_schema(&record, &OtherKeys::default(), None, 0, 3).unwrap().schema;
        let (written, defaults) = with_field_ids(schema.named(), &table).unwrap();
        let labelled = (schema.clone().with_written(written).with_defaults(defaults))
            .with_annotations(parquet_annotations(&table));

        let mut pool = BufferPool::default();
        let obj = |fields: Vec<(&'static str, Tag<'static>)>| {
            Tag::Object(fields.into_iter().map(|(k, v)| (Cow::Borrowed(k), v)).collect())
        };
        let v = tag::encode_column(
            &[
                Some(obj(vec![
                    ("t", Tag::DateTime(5)),
                    ("b", Tag::Bytes(Cow::Borrowed(&[1, 2]))),
                    ("d", Tag::Duration(7)),
                    (
                        "a",
                        Tag::Array(vec![
                            Some(Tag::I64(1)),
                            Some(Tag::F64(2.5)),
                            Some(Tag::Bool(true)),
                            None,
                        ]),
                    ),
                ])),
                None,
            ],
            &mut pool,
        );
        // `o` is an object of the view's, under which the unclaimed fields hold more, or a value that is no object.
        fn decoded(values: &[Option<Tag<'_>>], ty: &DataType, pool: &mut BufferPool) -> Column {
            let variant = tag::encode_column(values, pool);
            let column = tag::decode_column(&variant, ty, None, 0, pool).0;
            variant.reclaim(pool);
            column
        }
        let k = decoded(&[Some(Tag::Str("hi".into())), None], &DataType::Str, &mut pool);
        let unclaimed = tag::encode_column(
            &[
                Some(obj(vec![("o", obj(vec![("z", Tag::I64(1))]))])),
                Some(obj(vec![("o", Tag::I64(5))])),
            ],
            &mut pool,
        );
        // A text column where the record holds a variant.
        let w = decoded(&[Some(Tag::Str("s".into())), None], &DataType::Str, &mut pool);
        let l = decoded(
            &[
                Some(Tag::Array(vec![
                    Some(Tag::Str("x".into())),
                    Some(obj(vec![("q", Tag::I64(1))])),
                ])),
                None,
            ],
            &DataType::Array(Box::new(DataType::Variant)),
            &mut pool,
        );
        let leaf = |name: &str| Place::Leaf(name.to_string());
        let view = RecordView::from_places([
            (leaf("v"), &v),
            (leaf("o.k"), &k),
            (Place::Unclaimed(String::new()), &unclaimed),
            (leaf("s.w"), &w),
            (leaf("l"), &l),
        ]);
        let chunk = Arc::new(Chunk::cut(&schema, &[(&view, &[0, 1])], 0, &mut pool));
        drop(view);
        for column in [v, k, unclaimed, w, l] {
            column.reclaim(&mut pool);
        }
        assert_eq!(chunk.unfit(0), None);
        let rows: Vec<Columns> = (0..2)
            .map(|row| Columns {
                chunk: chunk.clone(),
                row,
            })
            .collect();
        let mut writer = FileWriter::open(&labelled, &Compression::None.into());
        // Each row alone, as a chunk of its own, and both together, as one.
        writer.write(&[rows[0].alone(), rows[1].alone()]);
        writer.write(&rows);
        let (file, _) = writer.finish();

        let read_back: Vec<RecordBatch> = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(file))
            .unwrap()
            .build()
            .unwrap()
            .map(Result::unwrap)
            .collect();
        let batch = arrow_select::concat::concat_batches(&read_back[0].schema(), &read_back).unwrap();
        let text = |v: &StructArray, i: usize| {
            v.is_valid(i).then(|| {
                let (m, b) = (v.column(0).as_binary::<i32>(), v.column(1).as_binary::<i32>());
                read(m.value(i), b.value(i))
            })
        };
        let list = batch.column(3).as_list::<i32>();
        for row in [0, 2] {
            assert_eq!(
                text(batch.column(0).as_struct(), row).as_deref(),
                Some("{a:[1,2.5,true,null],b:bin:[1, 2],d:7,t:ts:5}")
            );
            assert_eq!(
                text(batch.column(1).as_struct(), row).as_deref(),
                Some("{k:\"hi\",z:1}")
            );
            let s = batch.column(2).as_struct();
            assert_eq!(text(s.column(0).as_struct(), row).as_deref(), Some("\"s\""));
            let items = list.value(row);
            let items = items.as_struct();
            assert_eq!(text(items, 0).as_deref(), Some("\"x\""));
            assert_eq!(text(items, 1).as_deref(), Some("{q:1}"));
        }
        for row in [1, 3] {
            assert_eq!(text(batch.column(0).as_struct(), row), None);
            assert_eq!(text(batch.column(1).as_struct(), row).as_deref(), Some("5"));
            assert_eq!(text(batch.column(2).as_struct().column(0).as_struct(), row), None);
            assert!(list.is_null(row));
        }
    }

    #[test]
    fn a_table_column_the_record_lacks_takes_its_write_default_at_every_depth() {
        use crate::io::iceberg::metadata::{ListType, NestedField, Primitive, StructType, Type};
        use crate::io::iceberg::schema::{table_schema, with_field_ids};
        use arrow_array::cast::AsArray;
        use arrow_array::types::{
            Date32Type, Decimal128Type, Int32Type, Int64Type, Time64MicrosecondType, TimestampMicrosecondType,
        };
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use serde_json::json;

        let record = st(&[("o", st(&[("a", DataType::I64)], false))], false);
        let schema = Schema::new(&record).unwrap();
        let mut table = table_schema(&record, &OtherKeys::default(), None, 0, 2).unwrap().schema;
        let field = |id: i32, name: &str, field_type: Type, default: serde_json::Value| NestedField {
            id,
            name: name.into(),
            required: false,
            field_type,
            doc: None,
            other: [("write-default".to_string(), default)].into(),
        };
        let other = |name: &str| Type::Primitive(Primitive::parse(name));
        let Type::Struct(o) = &mut table.fields[0].field_type else {
            panic!("o is a struct")
        };
        o.fields
            .push(field(3, "b", Type::Primitive(Primitive::String), json!("dflt")));
        let mut required = field(16, "r", Type::Primitive(Primitive::Long), json!(7));
        required.required = true;
        table.fields.extend([
            field(4, "d", other("decimal(10, 2)"), json!("-14.2")),
            field(5, "u", other("uuid"), json!("f79c3e09-677c-4bbd-a479-3f349cb785e7")),
            field(6, "f", other("fixed[2]"), json!("0a0B")),
            field(7, "t", other("time"), json!("22:31:08.000123")),
            field(
                8,
                "l",
                Type::List(ListType {
                    element_id: 9,
                    element_required: false,
                    element: Box::new(Type::Primitive(Primitive::Int)),
                }),
                json!([1, 2]),
            ),
            field(
                10,
                "m",
                Type::Map(json!({"type": "map", "key-id": 11, "key": "string", "value-id": 12,
                    "value": "long", "value-required": false})),
                json!({"keys": ["k"], "values": [5]}),
            ),
            field(
                13,
                "s",
                Type::Struct(StructType {
                    fields: vec![field(
                        14,
                        "x",
                        Type::Primitive(Primitive::Timestamptz),
                        json!("1970-01-01T00:00:01+00:00"),
                    )],
                }),
                json!({}),
            ),
            field(15, "n", Type::Primitive(Primitive::Date), json!("1970-01-03")),
            required,
            field(17, "z", Type::Primitive(Primitive::Boolean), serde_json::Value::Null),
        ]);
        let (written, defaults) = with_field_ids(schema.named(), &table).unwrap();
        let labelled = schema.clone().with_written(written).with_defaults(defaults);

        let Arrow::Struct(fields) = schema.arrow().field(0).data_type().clone() else {
            panic!("o is a struct")
        };
        // The second row's o is null, and so is the o.b it holds.
        let o: ArrayRef = Arc::new(StructArray::new(
            fields,
            vec![Arc::new(Int64Array::from(vec![Some(1), None]))],
            Some(NullBuffer::from(vec![true, false])),
        ));
        let batch = RecordBatch::try_new(schema.arrow().clone(), vec![o]).unwrap();
        let chunk = Arc::new(Chunk::new(batch, None, Vec::new()));
        let rows: Vec<Columns> = (0..2)
            .map(|row| Columns {
                chunk: chunk.clone(),
                row,
            })
            .collect();
        let mut w = FileWriter::open(&labelled, &Compression::None.into());
        w.write(&rows);
        let (file, _) = w.finish();

        let read: Vec<RecordBatch> = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(file))
            .unwrap()
            .build()
            .unwrap()
            .map(Result::unwrap)
            .collect();
        let batch = &read[0];
        let column = |name: &str| batch.column_by_name(name).unwrap().clone();
        let o = column("o");
        let b = o.as_struct().column(1).as_string::<i32>();
        assert_eq!((b.value(0), o.is_null(1)), ("dflt", true));
        for row in 0..2 {
            assert_eq!(column("d").as_primitive::<Decimal128Type>().value(row), -1420);
            assert_eq!(
                column("u").as_fixed_size_binary().value(row),
                [
                    0xf7, 0x9c, 0x3e, 0x09, 0x67, 0x7c, 0x4b, 0xbd, 0xa4, 0x79, 0x3f, 0x34, 0x9c, 0xb7, 0x85, 0xe7
                ]
            );
            assert_eq!(column("f").as_fixed_size_binary().value(row), [10, 11]);
            assert_eq!(
                column("t").as_primitive::<Time64MicrosecondType>().value(row),
                ((22 * 60 + 31) * 60 + 8) * 1_000_000 + 123
            );
            let l = column("l");
            assert_eq!(
                l.as_list::<i32>().value(row).as_primitive::<Int32Type>().values(),
                &[1, 2]
            );
            let m = column("m");
            let entries = m.as_map().value(row);
            assert_eq!(entries.column(0).as_string::<i32>().value(0), "k");
            assert_eq!(entries.column(1).as_primitive::<Int64Type>().value(0), 5);
            let x = column("s").as_struct().column(0).clone();
            assert_eq!(x.as_primitive::<TimestampMicrosecondType>().value(row), 1_000_000);
            assert_eq!(column("n").as_primitive::<Date32Type>().value(row), 2);
            assert_eq!(column("r").as_primitive::<Int64Type>().value(row), 7);
        }
        assert_eq!(column("z").null_count(), 2);
    }

    #[test]
    fn a_write_default_that_is_no_value_of_its_column_is_refused() {
        use crate::io::iceberg::metadata::{NestedField, Primitive, StructType, Type};
        use crate::io::iceberg::schema::{table_schema, with_field_ids};
        use serde_json::json;

        let record = st(&[("a", DataType::I64)], false);
        let schema = Schema::new(&record).unwrap();
        let field = |name: &str, field_type: Type, default: serde_json::Value| NestedField {
            id: 9,
            name: name.into(),
            required: false,
            field_type,
            doc: None,
            other: [("write-default".to_string(), default)].into(),
        };
        let other = |name: &str| Type::Primitive(Primitive::parse(name));
        let refused = |column: NestedField| {
            let mut table = table_schema(&record, &OtherKeys::default(), None, 0, 2).unwrap().schema;
            table.fields.push(column);
            with_field_ids(schema.named(), &table).unwrap_err()
        };
        assert_eq!(
            refused(field("i", Type::Primitive(Primitive::Int), json!(3_000_000_000_i64))),
            "the table's column i has the write default 3000000000, which is not of type int"
        );
        for (ty, default) in [
            (other("decimal(3, 1)"), json!("100.0")),
            (other("decimal(3, 1)"), json!("1.25")),
            (other("uuid"), json!("f79c3e09677c4bbda4793f349cb785e7")),
            (other("fixed[2]"), json!("0a")),
            (Type::Primitive(Primitive::Timestamptz), json!("1970-01-01T00:00:00")),
            (Type::Primitive(Primitive::Date), json!(2)),
        ] {
            assert!(
                refused(field("v", ty, default.clone())).contains("which is not of type"),
                "{default}"
            );
        }
        let mut x = field("x", Type::Primitive(Primitive::Long), serde_json::Value::Null);
        x.required = true;
        let s = field("s", Type::Struct(StructType { fields: vec![x] }), json!({}));
        assert_eq!(
            refused(s),
            "the table's column s.x is required, and has no write default for a row that lacks it"
        );
    }

    #[test]
    fn columns_match_the_schema_they_were_cut_to() {
        let schema = raw_schema();
        let own = rows(&schema, &["a"]);
        assert!(schema.matches(&own[0]));
        // The same record, a second schema: equal, not shared.
        assert!(raw_schema().matches(&own[0]));
        let other = Schema::new(&st(&[("text", DataType::Str)], false)).unwrap();
        assert!(!other.matches(&own[0]));
        assert!(!schema.matches(&rows(&other, &["b"])[0]));
    }

    #[test]
    fn a_file_written_under_physical_names_carries_them_at_every_depth() {
        use crate::io::delta::schema::{Mapping, Variants, physical, table_schema};
        use arrow_array::cast::AsArray;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let record = st(
            &[
                ("o", st(&[("a", DataType::I64)], false)),
                ("l", DataType::Array(Box::new(st(&[("b", DataType::Str)], false)))),
            ],
            false,
        );
        let schema = Schema::new(&record).unwrap();
        let table = table_schema(
            &record,
            &OtherKeys::default(),
            None,
            Mapping::name(0),
            None,
            Variants::Json,
        )
        .unwrap()
        .schema;
        let written = physical(schema.named(), &table);
        let labelled = schema.clone().with_written(written.clone());

        let Arrow::Struct(o) = schema.arrow().field(0).data_type().clone() else {
            panic!("o is a struct")
        };
        let Arrow::List(item) = schema.arrow().field(1).data_type().clone() else {
            panic!("l is a list")
        };
        let Arrow::Struct(element) = item.data_type().clone() else {
            panic!("l holds structs")
        };
        let o: ArrayRef = Arc::new(StructArray::new(o, vec![Arc::new(Int64Array::from(vec![7]))], None));
        let elements = StructArray::new(element, vec![Arc::new(StringArray::from(vec!["x", "y"]))], None);
        let l: ArrayRef = Arc::new(ListArray::new(
            item,
            OffsetBuffer::from_lengths([2]),
            Arc::new(elements),
            None,
        ));
        let batch = RecordBatch::try_new(schema.arrow().clone(), vec![o, l]).unwrap();
        let row = Columns {
            chunk: Arc::new(Chunk::new(batch, None, Vec::new())),
            row: 0,
        };
        assert!(labelled.matches(&row));
        let mut w = FileWriter::open(&labelled, &Compression::None.into());
        w.write([&row]);
        let (file, _) = w.finish();

        let reader = ParquetRecordBatchReaderBuilder::try_new(tokio_util::bytes::Bytes::from(file)).unwrap();
        let read = reader.build().unwrap().next().unwrap().unwrap();
        // The file's schema is the physical one, field ids aside, which the reader carries as metadata.
        let names = |s: &ArrowSchema| {
            format!(
                "{:?}",
                s.fields().iter().map(|f| f.data_type().to_string()).collect::<Vec<_>>()
            )
        };
        assert_eq!(names(read.schema().as_ref()), names(written.as_ref()));
        let physical_o = table.fields[0].physical_name();
        assert_ne!(physical_o, "o");
        let o = read.column_by_name(physical_o).unwrap().as_struct();
        assert_eq!(o.column(0).as_primitive::<arrow_array::types::Int64Type>().value(0), 7);
        let l = read
            .column_by_name(table.fields[1].physical_name())
            .unwrap()
            .as_list::<i32>();
        let texts = l.value(0);
        assert_eq!(
            texts
                .as_struct()
                .column(0)
                .as_string::<i32>()
                .iter()
                .flatten()
                .collect::<Vec<_>>(),
            ["x", "y"]
        );
    }

    #[test]
    fn a_file_has_the_bytes_that_arrows_writer_gives_it_whatever_threads_encode_it() {
        const ROWS: usize = 1_000;
        let number = Field::new("n", Arrow::Int64, true);
        let pair = Fields::from(vec![number.clone(), Field::new("text", Arrow::Utf8, true)]);
        let schema = Arc::new(ArrowSchema::new(vec![
            number,
            Field::new("text", Arrow::Utf8, true),
            Field::new("pair", Arrow::Struct(pair.clone()), true),
            Field::new("doc", variant_group(), true),
        ]));
        let mut rng = crate::fuzz::Rng::seeded(1);
        let batches: Vec<RecordBatch> = (0..40)
            .map(|_| {
                let numbers: ArrayRef = Arc::new((0..ROWS).map(|_| rng.below(1 << 40) as i64).collect::<Int64Array>());
                let texts = (0..ROWS).map(|_| (!rng.chance(5)).then(|| format!("text {}", rng.below(5_000))));
                let texts: ArrayRef = Arc::new(texts.collect::<StringArray>());
                let both = StructArray::new(pair.clone(), vec![numbers.clone(), texts.clone()], None);
                let docs: Vec<String> = (0..ROWS)
                    .map(|i| format!(r#"{{"at": {i}, "name": "{}"}}"#, rng.below(9)))
                    .collect();
                let docs =
                    crate::io::parquet_variant::tests::docs(&docs.iter().map(String::as_str).collect::<Vec<_>>());
                let docs = crate::io::parquet_variant::whole(&docs).unwrap();
                RecordBatch::try_new(schema.clone(), vec![numbers, texts, Arc::new(both), docs]).unwrap()
            })
            .collect();
        let properties = properties(Compression::Zstd(1), None)
            .set_bloom_filter_enabled(true)
            .build();
        // The file, with how many threads each batch had to encode on. Then how many batches came while a block was being
        // encoded, the batches that ended a row group, and how the variant is shredded.
        let written = |threads: &dyn Fn(usize) -> usize| {
            let row_groups = RowGroups {
                bytes: 300_000,
                uncompressed: false,
            };
            let shredding = Shredding { rows: 100, columns: 10 };
            let mut writer = FileWriter::of_table(schema.clone(), &properties, &[], Some(shredding), row_groups);
            let (mut bytes, mut away, mut ends) = (Vec::new(), 0, Vec::new());
            for (at, batch) in batches.iter().enumerate() {
                let batch_bytes = batch.get_array_memory_size();
                writer.write_beside(batch.clone(), threads(at));
                if let Some(block) = &writer.away {
                    away += 1;
                    assert!(writer.held_bytes + block.bytes <= writer.blocks_bytes() + 2 * batch_bytes);
                }
                if writer.is_full(|writer| writer.row_group_room() == 0) {
                    bytes.extend(writer.take_row_group());
                    ends.push(at);
                }
            }
            let shapes = writer.opened().shapes.clone();
            bytes.extend(writer.finish().0);
            (bytes, away, ends, shapes)
        };
        let (alone, away, ends, shapes) = written(&|_| 0);
        assert!(ends.len() > 2, "{ends:?}");
        assert_eq!(away, 0);

        let first = shredded(batches[0].clone(), &shapes);
        let options = ArrowWriterOptions::new().with_properties(properties.clone());
        let mut arrow = ArrowWriter::try_new_with_options(Vec::new(), first.schema(), options).unwrap();
        for (at, batch) in batches.iter().enumerate() {
            arrow.write(&shredded(batch.clone(), &shapes)).unwrap();
            if ends.contains(&at) {
                arrow.flush().unwrap();
            }
        }
        assert!(
            arrow.into_inner().unwrap() == alone,
            "Arrow's own writer makes another file"
        );

        for threads in [&|_| 1, &|_| 3, &|at| at % 3] as [&dyn Fn(usize) -> usize; 3] {
            let (beside, away, ..) = written(threads);
            assert!(away > 0, "no block was encoded on another thread");
            assert!(
                beside == alone,
                "{} bytes, and {} on its own thread",
                beside.len(),
                alone.len()
            );
        }
    }

    #[test]
    fn a_panic_on_an_encoding_thread_goes_on_in_the_thread_that_writes_the_file() {
        let schema = Arc::new(ArrowSchema::new(vec![Field::new("n", Arrow::Int64, true)]));
        let row_groups = RowGroups {
            bytes: 1 << 10,
            uncompressed: false,
        };
        for threads in [1, 2] {
            let mut writer = FileWriter::of_table(schema.clone(), &Compression::None.into(), &[], None, row_groups);
            let text: ArrayRef = Arc::new(StringArray::from(vec!["not a number"; 1_000]));
            writer.write_beside(RecordBatch::try_from_iter([("n", text)]).unwrap(), threads);
            assert!(writer.away.is_some());
            let finish = std::panic::AssertUnwindSafe(|| writer.finish());
            assert!(std::panic::catch_unwind(finish).is_err());
        }
    }

    /// A writer of a table's files whose one column is a variant, shredded by its first `rows` rows.
    fn shredding_writer(rows: usize) -> FileWriter {
        let schema = Arc::new(ArrowSchema::new(vec![Field::new("doc", variant_group(), true)]));
        let shredding = Shredding { rows, columns: 10 };
        FileWriter::of_table(
            schema,
            &Compression::Zstd(3).into(),
            &[],
            Some(shredding),
            crate::io::table::ROW_GROUPS,
        )
    }

    fn docs(writer: &FileWriter, docs: &[&str]) -> RecordBatch {
        let whole = crate::io::parquet_variant::tests::docs(docs);
        let whole = crate::io::parquet_variant::whole(&whole).unwrap();
        RecordBatch::try_new(writer.opening.file.clone(), vec![whole]).unwrap()
    }

    fn leaves(metadata: &ParquetMetaData) -> Vec<String> {
        let columns = metadata.file_metadata().schema_descr().columns().iter();
        columns.map(|c| c.path().string()).collect()
    }

    #[test]
    fn a_files_memory_counts_its_columns_dictionaries() {
        const COLUMNS: usize = 20;
        let fields: Vec<Field> = (0..COLUMNS)
            .map(|c| Field::new(format!("c{c}"), Arrow::Int64, false))
            .collect();
        let schema = Arc::new(ArrowSchema::new(fields));
        let codec = Compression::Zstd(3).into();
        let mut writer = FileWriter::of_table(schema.clone(), &codec, &[], None, crate::io::table::ROW_GROUPS);
        assert_eq!(writer.memory_bytes(), 0, "not open yet");
        let least = COLUMNS * DICTIONARY_BYTES + columns_codec_bytes(COLUMNS, &codec);
        assert_eq!(writer.planned_bytes(), least);
        let batch = |rows: i64| {
            let column = Arc::new(arrow_array::Int64Array::from_iter_values(0..rows)) as ArrayRef;
            RecordBatch::try_new(schema.clone(), vec![column; COLUMNS]).unwrap()
        };

        writer.write_batch(batch(1));
        let first = writer.memory_bytes();
        assert!((least..least + least / 10).contains(&first), "{first}, planned {least}");
        writer.write_batch(batch(10_000));
        let grown = writer.memory_bytes() - first;
        assert!(grown > COLUMNS * DICTIONARY_BYTES, "the dictionaries grew: {grown}");
        writer.take_row_group();
        assert_eq!(writer.memory_bytes(), least, "the next row group has its own");
    }

    #[test]
    fn a_sorted_files_count_covers_the_memory_that_finishing_it_takes() {
        use crate::core::buffer::allocated_bytes;
        use std::sync::atomic::{AtomicBool, Ordering};
        // Many columns, one column, and texts, every value of them different.
        for (columns, rows, ty) in [
            (100, 24_000, DataType::I64),
            (1, 800_000, DataType::I64),
            (10, 80_000, DataType::Str),
        ] {
            let names: Vec<String> = (0..columns).map(|c| format!("c{c}")).collect();
            let fields: Vec<(&str, DataType)> = names.iter().map(|name| (name.as_str(), ty.clone())).collect();
            let schema = (Schema::new(&st(&fields, false)).unwrap())
                .with_sorted(&crate::io::sort::tests::ascending(1, &["c0"]))
                .unwrap();
            let file = file_schema(&schema);
            let mut writer = FileWriter::open(&schema, &Compression::Snappy.into());
            let mut rng = crate::fuzz::Rng::seeded(1);
            for _ in 0..rows / 8_000 {
                let mut column = |field: &FieldRef| {
                    let values: arrow_array::Int64Array = (0..8_000).map(|_| Some(rng.next_u64() as i64)).collect();
                    arrow_cast::cast(&values, field.data_type()).unwrap()
                };
                let batch = file.fields().iter().map(&mut column).collect();
                writer.write_batch(RecordBatch::try_new(file.clone(), batch).unwrap());
            }
            let (held, counted) = (writer.held_bytes, writer.memory_bytes());
            let (before, done) = (allocated_bytes(), AtomicBool::new(false));
            let peak = std::thread::scope(|threads| {
                let watching = threads.spawn(|| {
                    let mut peak = 0;
                    while !done.load(Ordering::Relaxed) {
                        peak = peak.max(allocated_bytes());
                        std::thread::yield_now();
                    }
                    peak
                });
                writer.finish();
                done.store(true, Ordering::Relaxed);
                watching.join().unwrap()
            });
            let used = held + peak.saturating_sub(before);
            assert!(
                (used..2 * used).contains(&counted),
                "{columns} columns: counted {counted}, used {used}"
            );
        }
    }

    #[test]
    fn a_file_is_shredded_by_its_first_rows() {
        let mut writer = shredding_writer(3);
        let first = docs(&writer, &[r#"{"a":1}"#, r#"{"a":2}"#]);
        writer.write_batch(first.clone());
        assert_eq!(
            writer.in_progress_bytes(),
            first.get_array_memory_size(),
            "rows held are counted"
        );
        assert_eq!(writer.rows(), 2);
        // `b` is past the first three rows, and no key of theirs.
        writer.write_batch(docs(&writer, &[r#"{"a":3}"#, r#"{"b":1}"#, r#"{"b":2}"#]));
        let codecs = columns_codec_bytes(4, &Compression::Zstd(3).into());
        assert_eq!(writer.codec_bytes(), codecs, "each column added has a codec");
        writer.write_batch(docs(&writer, &[r#"{"a":"x"}"#]));
        assert_eq!(writer.rows(), 6);
        let (_, Written { metadata, .. }) = writer.finish();
        assert_eq!(metadata.file_metadata().num_rows(), 6);
        assert_eq!(
            leaves(&metadata),
            [
                "doc.metadata",
                "doc.value",
                "doc.typed_value.a.value",
                "doc.typed_value.a.typed_value"
            ]
        );
    }

    #[test]
    fn a_sorted_file_is_shredded_by_its_first_rows_and_its_values_move_with_their_rows() {
        let record = st(&[("k", DataType::I64), ("doc", DataType::Variant)], false);
        let schema = (Schema::new(&record).unwrap())
            .with_native_variants()
            .with_shredding(Some(Shredding { rows: 2, columns: 10 }))
            .with_sorted(&crate::io::sort::tests::ascending(1, &["k"]))
            .unwrap();
        let mut writer = FileWriter::open(&schema, &Compression::Zstd(3).into());
        let batch = |keys: &[i64], texts: &[&str]| {
            let keys = Arc::new(arrow_array::Int64Array::from(keys.to_vec())) as ArrayRef;
            let whole = crate::io::parquet_variant::whole(&crate::io::parquet_variant::tests::docs(texts)).unwrap();
            RecordBatch::try_new(file_schema(&schema), vec![keys, whole]).unwrap()
        };
        writer.write_batch(batch(&[3], &[r#"{"a":"three"}"#]));
        assert_eq!(writer.codec_bytes(), 0, "its columns are not chosen yet");
        let most = columns_codec_bytes(3 + 10, &Compression::Zstd(3).into());
        assert_eq!(writer.planned_bytes(), most + (3 + 10) * DICTIONARY_BYTES);
        writer.write_batch(batch(&[1], &[r#"{"a":"one"}"#]));
        let codecs = columns_codec_bytes(5, &Compression::Zstd(3).into());
        assert_eq!(
            writer.codec_bytes(),
            codecs,
            "its columns are chosen, and its rows held"
        );
        writer.write_batch(batch(&[2], &[r#"{"b":"two"}"#]));
        assert_eq!(writer.held.len(), 3);
        let (file, Written { metadata, .. }) = writer.finish();
        assert_eq!(
            leaves(&metadata),
            [
                "k",
                "doc.metadata",
                "doc.value",
                "doc.typed_value.a.value",
                "doc.typed_value.a.typed_value"
            ]
        );

        let read = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            tokio_util::bytes::Bytes::from(file),
        )
        .unwrap();
        let read: Vec<RecordBatch> = read.build().unwrap().collect::<Result<_, _>>().unwrap();
        let read = arrow_select::concat::concat_batches(&read[0].schema(), &read).unwrap();
        let keys: &arrow_array::Int64Array = read.column(0).as_any().downcast_ref().unwrap();
        assert_eq!(keys.values(), &[1, 2, 3]);
        let docs = crate::io::parquet_variant::whole(read.column(1)).unwrap();
        let expected = batch(&[1, 2, 3], &[r#"{"a":"one"}"#, r#"{"b":"two"}"#, r#"{"a":"three"}"#]);
        assert_eq!(&docs, expected.column(1));
    }

    #[test]
    fn a_file_or_row_group_of_fewer_rows_is_shredded_by_those_it_has() {
        let mut writer = shredding_writer(100);
        writer.write_batch(docs(&writer, &[r#"{"a":1}"#]));
        let (_, Written { metadata, .. }) = writer.finish();
        assert_eq!(leaves(&metadata).len(), 4);

        let mut writer = shredding_writer(100);
        writer.write_batch(docs(&writer, &[r#"{"a":1}"#]));
        assert!(!writer.take_row_group().is_empty());
        writer.write_batch(docs(&writer, &[r#"{"b":1}"#]));
        assert!(writer.held.is_empty(), "an open file holds no rows");
        let (_, Written { metadata, .. }) = writer.finish();
        assert_eq!((leaves(&metadata).len(), metadata.num_row_groups()), (4, 2));

        let (_, Written { metadata, .. }) = shredding_writer(100).finish();
        assert_eq!((leaves(&metadata).len(), metadata.file_metadata().num_rows()), (2, 0));
    }
}
