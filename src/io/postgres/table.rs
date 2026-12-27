//! The PostgreSQL table destination: the route's record written into a table that already exists, each field to the
//! column of its name, by binary COPY. It never changes the table's schema.
//!
//! ```text
//!   prepare: the table's columns ──► shape check ──► Shape (written schema, COPY statement)
//!
//!   send: rows ──► refused if unfit ──► a sender ──► BEGIN ──► COPY ──► COMMIT
//!                                                               │ a row's error (22, 23)
//!                                                               └──► the rows in halves, each under a savepoint
//! ```
//!
//! One delivery unit is one transaction, acknowledged once it commits. A retried unit can repeat its rows.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{Array, ArrayRef};
use arrow_schema::{DataType as Arrow, Fields, Schema as ArrowSchema, TimeUnit};
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::private::BytesMut;
use tokio_postgres::types::{IsNull, Kind, ToSql, Type, to_sql_checked};
use tokio_postgres::{Client, Transaction};
use tokio_util::bytes::Bytes;

use super::{At, BoxError, encode, failed, message, readable, suggested, text_like};
use crate::core::column::DataType;
use crate::format::tag::json_text;
use crate::io::parquet::{self, Columns};
use crate::io::pipelined::{Delivered, Pool, Sender};
use crate::io::secrets::HeldSecrets;
use crate::io::settings::{DestinationConfig, PostgresDestinationConfig, Records};
use crate::io::sql::{Dialect, quote};
use crate::io::sql_connection::{Failure, Shell};
use crate::io::values::Value;
use crate::io::{
    BatchCompletion, BatchId, Destination, IoError, OwnedRecord, Rejection, RejectionKind, Undelivered, Unsent,
};
use crate::plan::config::OtherKeys;
use crate::sync::{Mutex, RwLock};

/// The table's columns: each by its name, with its PostgreSQL type. A column that is `NOT NULL` and has no
/// default, identity or generated value must be written by every row. No row may write a generated column.
const COLUMNS: &str = "SELECT a.attname::text, a.attnotnull AND NOT (a.atthasdef OR a.attidentity <> '' OR a.attgenerated <> ''), \
     a.attgenerated <> '' \
     FROM pg_catalog.pg_attribute a WHERE a.attrelid = $1::text::regclass AND a.attnum > 0 AND NOT a.attisdropped \
     ORDER BY a.attnum";

/// The table's name as PostgreSQL quotes it, found as the connection's search path finds `$1`.
const QUOTED: &str = "SELECT $1::text::regclass::text";

/// One column of the table.
#[derive(Clone, Debug)]
struct Column {
    name: String,
    ty: Type,
    /// Every row must write it: it is `NOT NULL`, with no default.
    required: bool,
    /// No row may write it: the database computes it.
    generated: bool,
}

/// The table as the record writes it.
struct Shape {
    /// The record's columns, with the table's type when it is narrower and the table's nullability: what `unfit`
    /// checks.
    schema: parquet::Schema,
    /// The table's name, quoted.
    table: String,
    /// `COPY table (columns) FROM STDIN (FORMAT binary)`, the columns in the record's order.
    copy: String,
    /// Each column the COPY writes: its place in the row's columns, its name, the record's type and the table's.
    columns: Vec<(usize, String, DataType, Type)>,
}

/// The table as last read, or why the record cannot be written to it: `None` until read, and again once a send finds
/// the table changed or refuses a batch because the record does not fit. The destination and each of its senders share
/// it.
type Known = Arc<RwLock<Option<Result<Arc<Shape>, String>>>>;

/// The PostgreSQL table destination. Its senders each hold a connection of their own.
pub(crate) struct PostgresTable {
    table: String,
    record: Option<DataType>,
    other_keys: OtherKeys,
    /// Reads the table's columns.
    catalog: Mutex<Shell<Client>>,
    shape: Known,
    pool: Pool<Writer>,
    /// Batches with nothing to send, answered at the next poll.
    ready: Mutex<Vec<BatchCompletion>>,
}

/// The destination `config` sets up, writing `records`, whose routes compile gives one record. Its senders' connections
/// are charged to `account`.
pub(crate) fn destination(
    config: &PostgresDestinationConfig,
    d: &DestinationConfig,
    account: &Arc<crate::memory_bank::MemoryAccount>,
    records: Option<&Records>,
    secrets: &HeldSecrets,
) -> Result<PostgresTable, IoError> {
    let opening = super::opening(
        &config.connection,
        d.tls.as_ref(),
        secrets,
        "the PostgreSQL destination",
    )?;
    let shape = Arc::new(RwLock::new(None));
    let make = {
        let (opening, shape) = (opening.clone(), shape.clone());
        move || Writer {
            shell: Shell::new(opening.clone()),
            shape: shape.clone(),
        }
    };
    Ok(PostgresTable {
        table: config.table.clone(),
        record: records
            .and_then(|r| r.values().next())
            .map(|written| written.record.clone()),
        other_keys: config.other_keys.clone(),
        catalog: Mutex::new(Shell::new(opening)),
        shape,
        pool: Pool::made(crate::io::settings::MAX_SENDERS, make, config.in_flight)
            .charging(account.clone(), crate::worker::SENDER_BYTES),
        ready: Mutex::new(Vec::new()),
    })
}

impl PostgresTable {
    /// Reads the table's columns, and the record's shape against them.
    fn read(&self, record: &DataType) -> Result<Result<Shape, String>, IoError> {
        let mut catalog = self.catalog.lock();
        let table = self.table.as_str();
        let read = catalog.call(|client| {
            let table = table.to_string();
            Box::pin(async move {
                let look = async {
                    let quoted: String = client.query_one(QUOTED, &[&table]).await?.get(0);
                    let flags = client.query(COLUMNS, &[&table]).await?;
                    let statement = client.prepare(&typed(&quoted)).await?;
                    let columns = (statement.columns().iter().zip(flags))
                        .map(|(c, row)| Column {
                            name: row.get(0),
                            ty: c.type_().clone(),
                            required: row.get(1),
                            generated: row.get(2),
                        })
                        .collect::<Vec<Column>>();
                    Ok::<_, tokio_postgres::Error>((quoted, columns))
                };
                match look.await {
                    Ok(read) => Ok(Ok(read)),
                    // A table that is missing, or that the user may not see, is no shape: a rejection, not a failed
                    // send.
                    Err(e) if class(&e) == Some("42") => Ok(Err(message(&e))),
                    Err(e) => Err(failed(e)),
                }
            })
        });
        match read {
            Ok(Ok((quoted, columns))) => Ok(shape(&quoted, record, &self.other_keys, &columns)),
            Ok(Err(why)) => Ok(Err(why)),
            Err(why) => Err(IoError::transient(format!("PostgreSQL table {table}: {why}"))),
        }
    }
}

/// The shape of the table `quoted`, of `columns`, as `record` writes it, its other keys as `other_keys` says. Err says
/// what the table lacks: a column for a field, a column that takes the field's type, or a field for a column every
/// row must write.
fn shape(quoted: &str, record: &DataType, other_keys: &OtherKeys, columns: &[Column]) -> Result<Shape, String> {
    let schema = parquet::Schema::route(record)?.with_other_keys(other_keys)?;
    let DataType::Struct(fields, _) = record else {
        unreachable!("`Schema::route` takes only a struct")
    };
    let rest = parquet::other_keys_columns(record, other_keys);
    let named = schema.named().clone();
    let (mut written, mut copied, mut missing) = (Vec::new(), Vec::new(), Vec::new());
    for (field, source) in named.fields().iter().zip(schema.sources()) {
        let (name, i) = (field.name(), source.expect("`each` is refused at load"));
        // A field beyond the record's own holds its other keys' JSON text.
        let t = (fields.iter().find(|(n, _)| n == name)).map_or(DataType::Str, |(_, t)| t.clone());
        let Some(column) = columns.iter().find(|c| c.name == *name) else {
            missing.push(name.clone());
            continue;
        };
        if column.generated {
            return Err(format!(
                "the table's column {name} is generated, so no row can write it; rename or remove the field {name} in the pipeline"
            ));
        }
        let to = takes(&t, &column.ty, field.data_type(), rest.contains(name))
            .ok_or_else(|| crate::io::table::mismatch(name, column.ty.name(), &t, &written_as(&t)))?;
        written.push(
            field
                .as_ref()
                .clone()
                .with_data_type(to)
                .with_nullable(!column.required),
        );
        copied.push((i, name.clone(), t, column.ty.clone()));
    }
    if !missing.is_empty() {
        return Err(crate::io::table::not_evolved(&missing));
    }
    if let Some(column) = columns
        .iter()
        .find(|c| c.required && !copied.iter().any(|(_, n, ..)| *n == c.name))
    {
        return Err(format!(
            "the table's column {} is NOT NULL with no default, and the record has no field for it; add the field in \
             the pipeline, or give the column a default",
            column.name
        ));
    }
    let names: Vec<String> = copied.iter().map(|(_, n, ..)| quote(Dialect::Postgres, n)).collect();
    Ok(Shape {
        table: quoted.to_string(),
        schema: schema.with_written(Arc::new(ArrowSchema::new(Fields::from(written)))),
        copy: format!("COPY {quoted} ({}) FROM STDIN (FORMAT binary)", names.join(", ")),
        columns: copied,
    })
}

/// The type a column of `ty` is written as for the record's field of type `t`, whose rows are `arrow`; `None` when
/// the column does not take it. A JSON column takes a struct, an array or a variant, and `rest`, a column of an open
/// struct's other keys, which a text column also takes. Any other column takes what the PostgreSQL source reads it as.
fn takes(t: &DataType, ty: &Type, arrow: &Arrow, rest: bool) -> Option<Arrow> {
    match (ty.kind(), t, arrow) {
        (Kind::Domain(base), ..) => takes(t, base, arrow, rest),
        _ if is_json(ty) => {
            (rest || matches!(t, DataType::Struct(..) | DataType::Array(_) | DataType::Variant)).then(|| arrow.clone())
        }
        // The other keys are a JSON object's text, which only a text column holds as it is.
        _ if rest => text_like(ty).then(|| arrow.clone()),
        // An element is bound as a value, which JSON is not.
        (Kind::Array(member), DataType::Array(element), Arrow::List(field)) if !is_json(member) => {
            let to = takes(element, member, field.data_type(), false)?;
            Some(Arrow::List(Arc::new(field.as_ref().clone().with_data_type(to))))
        }
        _ if readable(ty) && !matches!(ty.kind(), Kind::Array(_)) && suggested(ty).as_ref() == Some(t) => Some(
            narrowed(ty)
                .filter(|to| parquet::narrows(t, to))
                .unwrap_or_else(|| arrow.clone()),
        ),
        _ => None,
    }
}

/// Returns the type a column of `ty` holds, when it is narrower than the record's. A row that does not fit it is
/// refused before it is sent. None otherwise.
fn narrowed(ty: &Type) -> Option<Arrow> {
    Some(match *ty {
        Type::INT2 => Arrow::Int16,
        Type::INT4 => Arrow::Int32,
        Type::FLOAT4 => Arrow::Float32,
        Type::DATE => Arrow::Date32,
        Type::TIMESTAMP => Arrow::Timestamp(TimeUnit::Microsecond, None),
        Type::UUID => Arrow::FixedSizeBinary(16),
        _ => return None,
    })
}

fn is_json(ty: &Type) -> bool {
    [Type::JSON, Type::JSONB].contains(ty)
}

/// The PostgreSQL type the record's type is written as by default, for a message.
fn written_as(t: &DataType) -> String {
    match t {
        DataType::Struct(..) | DataType::Variant => "jsonb".to_string(),
        DataType::Array(element) => format!("{}[]", written_as(element)),
        t => suggested_name(t).to_string(),
    }
}

fn suggested_name(t: &DataType) -> &'static str {
    match t {
        DataType::Bool => "boolean",
        DataType::I64 => "bigint",
        DataType::F64 => "double precision",
        DataType::DateTime => "timestamptz",
        DataType::Duration => "interval",
        DataType::Bytes => "bytea",
        _ => "text",
    }
}

impl Destination for PostgresTable {
    /// Refuses the rows the table cannot hold, and hands the rest to a sender as one delivery unit.
    fn send(&self, batch: BatchId, rows: &[OwnedRecord]) -> Result<Vec<Rejection>, Unsent> {
        // The kept refusal is forgotten once it has refused a batch, so a table the admin fixes is written to without a
        // restart.
        let unfit = self.shape.write().take_if(|shape| shape.is_err());
        let shape = unfit.or_else(|| self.shape.read().clone()).ok_or(Unsent::Waits)?;
        let mut refused = Vec::new();
        let mut sent = Vec::new();
        for (i, row) in rows.iter().enumerate() {
            let fits = match (&shape, &row.columns) {
                (Err(why), _) => Err(why.clone()),
                (_, None) => Err(crate::io::files::UNKNOWN_RECORD.to_string()),
                (Ok(shape), Some(columns)) => fits(shape, columns).map(|()| columns.clone()),
            };
            match fits {
                Ok(columns) => sent.push((i, columns)),
                Err(why) => refused.push(Rejection::of(rows, i, why)),
            }
        }
        match (shape, sent.is_empty()) {
            (Ok(shape), false) => self.pool.submit(
                batch,
                vec![Job {
                    shape,
                    rows: sent.into(),
                }],
            ),
            _ => self.ready.lock().push(BatchCompletion::answered(batch, Vec::new())),
        }
        Ok(refused)
    }

    /// Reads the table: the first time, after a send found it changed, and before each batch while the record does not
    /// fit it.
    fn prepare(&self, _records: &[OwnedRecord]) -> Result<(), IoError> {
        // Several batches may wait for one read.
        if matches!(*self.shape.read(), Some(Ok(_))) {
            return Ok(());
        }
        let shape = match &self.record {
            None => Err(crate::io::files::UNKNOWN_RECORD.to_string()),
            Some(record) => self.read(record)?,
        };
        *self.shape.write() = Some(shape.map(Arc::new));
        Ok(())
    }

    fn poll_completions(&self) -> Result<Vec<BatchCompletion>, IoError> {
        let mut done = std::mem::take(&mut *self.ready.lock());
        done.extend(self.pool.poll()?);
        Ok(done)
    }

    fn senders_held(&self) -> usize {
        self.pool.senders_held()
    }

    fn concurrency(&self) -> Option<usize> {
        Some(self.pool.outstanding())
    }
}

/// Returns why the row at `columns` cannot be written, judged by the shape read. Ok when it can be written.
fn fits(shape: &Shape, columns: &Columns) -> Result<(), String> {
    if !shape.schema.matches(columns) {
        return Err("the row's columns are not the record the table was read for".to_string());
    }
    if let Some(why) = shape.schema.unfit(columns) {
        return Err(why);
    }
    match columns.chunk.unfit(columns.row) {
        Some(why) => Err(why.to_string()),
        None => Ok(()),
    }
}

/// One delivery unit: its rows by their place in the batch, and the shape they were checked against.
struct Job {
    shape: Arc<Shape>,
    rows: Arc<[(usize, Columns)]>,
}

/// One sender: a connection of its own, and the shape it drops when the table has changed under it.
struct Writer {
    shell: Shell<Client>,
    shape: Known,
}

impl Sender for Writer {
    type Job = Job;

    fn send_one(&mut self, job: Job) -> Delivered {
        let answer = (self.shell).call(|client| Box::pin(deliver(client, job.shape.clone(), job.rows.clone())));
        let failed = |why: String| Delivered {
            rejections: Vec::new(),
            throttled: false,
            undelivered: Some(Undelivered {
                error: IoError::transient(format!("PostgreSQL: {why}")),
                rows: job.rows.iter().map(|(doc, _)| *doc).collect(),
            }),
        };
        match answer {
            Ok(Answer::Committed(refused)) => Delivered {
                rejections: (refused.into_iter())
                    .map(|(doc, reason)| Rejection {
                        doc,
                        reason,
                        kind: RejectionKind::Refused,
                        record: None,
                    })
                    .collect(),
                throttled: false,
                undelivered: None,
            },
            Ok(Answer::Changed(why)) => {
                // Read again before the next send, so the shape check judges it.
                *self.shape.write() = None;
                failed(why)
            }
            Err(why) => failed(why),
        }
    }
}

/// What the database answered a delivery unit.
enum Answer {
    /// It committed every row but these, each by its place in the batch with why it was refused.
    Committed(BTreeMap<usize, String>),
    /// It committed nothing: the table is not what the shape says, as its columns or an error of class 42 tell.
    Changed(String),
}

/// Writes `rows` to the table in one transaction. A row the database refuses, with an error of class 22 or 23, is
/// found by writing the rows again in halves, each under a savepoint, so k refused rows of n cost at most about
/// 2k·log n COPYs.
async fn deliver(client: &mut Client, shape: Arc<Shape>, rows: Arc<[(usize, Columns)]>) -> Result<Answer, Failure> {
    let tx = client.transaction().await.map_err(failed)?;
    let answer = write(&tx, &shape, &rows).await;
    match &answer {
        Ok(Answer::Committed(_)) => tx.commit().await.map_err(failed)?,
        // Ended now: a transaction left to its drop stays open, holding the table's lock, until the connection is next
        // used. A rollback that fails has lost the connection, which ends the transaction with it.
        _ => drop(tx.rollback().await),
    }
    answer
}

/// The rows of one delivery unit written in `tx`, which the caller commits or rolls back.
async fn write(tx: &Transaction<'_>, shape: &Shape, rows: &[(usize, Columns)]) -> Result<Answer, Failure> {
    // The lock an INSERT takes, held to the commit, keeps an ALTER TABLE from running between this look and the COPY,
    // which would otherwise write a column changed to another type as bytes of the old one. `SET CONSTRAINTS ALL
    // IMMEDIATE` checks a deferred constraint at each COPY instead of at the commit, so the rows that break it are found
    // and refused like any others.
    let look = async {
        (tx.batch_execute(&format!("LOCK TABLE {} IN ROW EXCLUSIVE MODE", shape.table))).await?;
        tx.batch_execute("SET CONSTRAINTS ALL IMMEDIATE").await?;
        tx.prepare(&typed(&shape.table)).await
    };
    match look.await {
        Ok(now) => {
            if let Some(why) = changed(shape, now.columns()) {
                return Ok(Answer::Changed(why));
            }
        }
        Err(e) if class(&e) == Some("42") => return Ok(Answer::Changed(message(&e))),
        Err(e) => return Err(failed(e)),
    }
    let mut refused = BTreeMap::new();
    let mut left = vec![rows];
    while let Some(part) = left.pop() {
        tx.batch_execute("SAVEPOINT unit").await.map_err(failed)?;
        let Err(e) = copy(tx, shape, part, &mut refused).await else {
            tx.batch_execute("RELEASE SAVEPOINT unit").await.map_err(failed)?;
            continue;
        };
        match class(&e) {
            Some("42") => return Ok(Answer::Changed(message(&e))),
            // The table fills a column the COPY does not write, so a null it refuses there is the table's change, not a
            // bad row: the send fails and the table is read again.
            Some("23") if refused_unwritten(shape, &e) => return Ok(Answer::Changed(message(&e))),
            Some("22" | "23") => {}
            _ => return Err(failed(e)),
        }
        tx.batch_execute("ROLLBACK TO SAVEPOINT unit; RELEASE SAVEPOINT unit")
            .await
            .map_err(failed)?;
        match part {
            [(doc, _)] => {
                refused.insert(*doc, message(&e));
            }
            _ => {
                let (first, second) = part.split_at(part.len() / 2);
                left.extend([second, first]);
            }
        }
    }
    Ok(Answer::Committed(refused))
}

/// A statement whose columns carry the table's types, a domain's, an enum's and an array's resolved.
fn typed(quoted: &str) -> String {
    format!("SELECT * FROM {quoted} LIMIT 0")
}

/// The class of `e`'s SQLSTATE: 42 for a table that is not as the statement says, 22 and 23 for a row it refuses.
fn class(e: &tokio_postgres::Error) -> Option<&str> {
    e.code().map(|c| &c.code()[..2])
}

/// Returns whether `e` is the database refusing a null in a column the COPY does not write.
fn refused_unwritten(shape: &Shape, e: &tokio_postgres::Error) -> bool {
    let column = e
        .as_db_error()
        .filter(|d| *d.code() == SqlState::NOT_NULL_VIOLATION)
        .and_then(|d| d.column());
    column.is_some_and(|c| shape.columns.iter().all(|(_, name, ..)| name != c))
}

/// Why the table, whose columns are now `now`, is no longer `shape`'s: a column the COPY writes is gone or has
/// another type.
fn changed(shape: &Shape, now: &[tokio_postgres::Column]) -> Option<String> {
    shape
        .columns
        .iter()
        .find_map(|(_, name, _, ty)| match now.iter().find(|c| c.name() == name) {
            Some(c) if c.type_() == ty => None,
            Some(c) => Some(format!("the table's column {name} is now {}", c.type_().name())),
            None => Some(format!("the table's column {name} is gone")),
        })
}

/// Writes `rows` by one COPY, one row at a time. A row whose value its column cannot take goes into `refused` and is
/// not sent.
async fn copy(
    tx: &Transaction<'_>,
    shape: &Shape,
    rows: &[(usize, Columns)],
    refused: &mut BTreeMap<usize, String>,
) -> Result<(), tokio_postgres::Error> {
    let sink = tx.copy_in::<_, Bytes>(shape.copy.as_str()).await?;
    let types: Vec<Type> = shape.columns.iter().map(|(.., ty)| ty.clone()).collect();
    let writer = BinaryCopyInWriter::new(sink, &types);
    futures_util::pin_mut!(writer);
    for (doc, columns) in rows {
        if refused.contains_key(doc) {
            continue;
        }
        match row(shape, columns) {
            Ok(cells) => writer.as_mut().write_raw(cells.iter()).await?,
            Err(why) => {
                refused.insert(*doc, why);
            }
        }
    }
    writer.finish().await?;
    Ok(())
}

/// The row at `columns`, each of its cells in its column's binary form.
fn row(shape: &Shape, columns: &Columns) -> Result<Vec<Raw>, String> {
    (shape.columns.iter())
        .map(|written| cell(shape, columns, written).map(Raw))
        .collect()
}

/// The cell of the row at `columns` for one of `shape`'s columns, in its column's binary form: `None` for null.
fn cell(
    shape: &Shape,
    columns: &Columns,
    (i, name, t, ty): &(usize, String, DataType, Type),
) -> Result<Option<Vec<u8>>, String> {
    let column = columns.chunk.batch().column(*i);
    let at = columns.row as usize;
    if column.is_null(at) {
        return Ok(None);
    }
    let base = match ty.kind() {
        Kind::Domain(base) => base,
        _ => ty,
    };
    if !is_json(base) {
        let bytes = encode(At::Column(name), ty, &value(column, at, t)).map_err(|e| e.to_string())?;
        return Ok(Some(bytes));
    }
    // jsonb's binary form is a version byte, 1, then the text.
    let mut out = match *base == Type::JSONB {
        true => vec![1],
        false => Vec::new(),
    };
    match t {
        // The other keys are JSON text already.
        DataType::Str => out.extend_from_slice(column.as_string::<i32>().value(at).as_bytes()),
        _ => out.extend_from_slice(json_text(shape.schema.variant(columns, *i).get()).as_bytes()),
    }
    Ok(Some(out))
}

/// Row `at` of `column`, a leaf or an array of the record's type `t`, as a value to bind. Never a struct or a variant,
/// which only a JSON column takes.
fn value(column: &ArrayRef, at: usize, t: &DataType) -> Value {
    if column.is_null(at) {
        return Value::Null;
    }
    match t {
        DataType::Bool => Value::Bool(column.as_boolean().value(at)),
        DataType::I64 => Value::Int(column.as_primitive::<Int64Type>().value(at)),
        DataType::Duration => Value::Duration(column.as_primitive::<Int64Type>().value(at)),
        DataType::F64 => Value::Float(column.as_primitive::<Float64Type>().value(at)),
        DataType::DateTime => Value::Time(column.as_primitive::<TimestampMicrosecondType>().value(at)),
        DataType::Str => Value::Str(column.as_string::<i32>().value(at).to_string()),
        DataType::Bytes => Value::Bytes(column.as_binary::<i32>().value(at).to_vec()),
        DataType::Array(element) => {
            let items = column.as_list::<i32>().value(at);
            Value::Array((0..items.len()).map(|i| value(&items, i, element)).collect())
        }
        DataType::Null | DataType::Struct(..) | DataType::Variant => {
            unreachable!("only a JSON column takes a {t}")
        }
    }
}

/// A cell already in its column's binary form, for COPY: `None` is null.
#[derive(Debug)]
struct Raw(Option<Vec<u8>>);

impl ToSql for Raw {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, BoxError> {
        match &self.0 {
            None => Ok(IsNull::Yes),
            Some(bytes) => {
                out.extend_from_slice(bytes);
                Ok(IsNull::No)
            }
        }
    }

    /// Every type: the cell was encoded for its column's.
    fn accepts(_: &Type) -> bool {
        true
    }

    to_sql_checked!();
}

#[cfg(test)]
mod fuzz;

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::Field;

    fn column(name: &str, ty: Type, required: bool) -> Column {
        Column {
            name: name.to_string(),
            ty,
            required,
            generated: false,
        }
    }

    fn record(fields: &[(&str, DataType)], open: bool) -> DataType {
        DataType::Struct(fields.iter().map(|(n, t)| (n.to_string(), t.clone())).collect(), open)
    }

    fn written(shape: &Shape) -> Vec<(String, Arrow, bool)> {
        let schema = shape.schema.written();
        (schema.fields().iter())
            .map(|f| (f.name().clone(), f.data_type().clone(), f.is_nullable()))
            .collect()
    }

    /// Each field is written as its column's type where the column is narrower, and a column that is NOT NULL holds
    /// no null.
    #[test]
    fn a_field_is_written_as_its_columns_narrower_type_and_not_null_is_required() {
        let record = record(
            &[
                ("small", DataType::I64),
                ("id", DataType::I64),
                ("code", DataType::Str),
                ("day", DataType::DateTime),
                ("counts", DataType::Array(Box::new(DataType::I64))),
                ("obj", DataType::Struct(vec![("a".into(), DataType::I64)], false)),
            ],
            false,
        );
        let columns = [
            column("small", Type::INT2, false),
            column("id", Type::INT8, true),
            column("code", Type::UUID, false),
            column("day", Type::DATE, false),
            column("counts", Type::INT4_ARRAY, false),
            column("obj", Type::JSONB, false),
            column("unwritten", Type::TEXT, false),
        ];
        let shape = shape("public.t", &record, &OtherKeys::Drop, &columns).unwrap();
        let list = |t: Arrow| Arrow::List(Arc::new(Field::new_list_field(t, true)));
        let obj = Arrow::Struct(Fields::from(vec![Field::new("a", Arrow::Int64, true)]));
        assert_eq!(
            written(&shape),
            [
                ("small".to_string(), Arrow::Int16, true),
                ("id".to_string(), Arrow::Int64, false),
                ("code".to_string(), Arrow::FixedSizeBinary(16), true),
                ("day".to_string(), Arrow::Date32, true),
                ("counts".to_string(), list(Arrow::Int32), true),
                ("obj".to_string(), obj, true),
            ]
        );
        assert_eq!(
            shape.copy,
            r#"COPY public.t ("small", "id", "code", "day", "counts", "obj") FROM STDIN (FORMAT binary)"#
        );
    }

    /// A struct that writes nothing under `drop` is not written, and each column after it is still read from its own
    /// place in the batch.
    #[test]
    fn a_column_after_a_struct_that_writes_nothing_is_read_from_its_place_in_the_batch() {
        let record = record(&[("o", record(&[], true)), ("b", DataType::I64)], false);
        let shape = shape("t", &record, &OtherKeys::Drop, &[column("b", Type::INT8, false)]).unwrap();
        let (i, name, ..) = &shape.columns[0];
        assert_eq!((name.as_str(), *i), ("b", shape.schema.arrow().index_of("b").unwrap()));
    }

    /// A table that lacks a column for a field, holds a field in a column that does not take its type, or in a
    /// generated column, or has a NOT NULL column with no default that no field writes, is no shape.
    #[test]
    fn a_table_that_cannot_hold_the_record_says_what_it_lacks() {
        let record = record(&[("id", DataType::I64), ("name", DataType::Str)], false);
        let fails = |columns: &[Column]| shape("t", &record, &OtherKeys::Drop, columns).err().unwrap();
        let why = fails(&[column("id", Type::INT8, false)]);
        assert!(why.contains("no columns for: name"), "{why}");
        let why = fails(&[column("id", Type::INT8, false), column("name", Type::JSONB, false)]);
        assert!(
            why.starts_with("name is jsonb in the table, and the record writes"),
            "{why}"
        );
        let why = fails(&[
            column("id", Type::INT8, false),
            column("name", Type::TEXT, false),
            column("must", Type::TEXT, true),
        ]);
        assert!(why.contains("must is NOT NULL with no default"), "{why}");
        let generated = Column {
            generated: true,
            ..column("name", Type::TEXT, false)
        };
        let why = fails(&[column("id", Type::INT8, false), generated]);
        assert!(why.contains("name is generated"), "{why}");
        // A domain takes what its base type takes.
        let domain = Type::new("label".into(), 90_000, Kind::Domain(Type::VARCHAR), "public".into());
        assert!(
            shape(
                "t",
                &record,
                &OtherKeys::Drop,
                &[column("id", Type::INT8, false), column("name", domain, false)]
            )
            .is_ok()
        );
    }

    /// An open record's other keys are a column of their JSON text, which a JSON or a text column takes.
    #[test]
    fn the_other_keys_column_takes_json_or_text() {
        let record = record(&[("id", DataType::I64)], true);
        let other_keys = OtherKeys::default();
        for ty in [Type::JSONB, Type::JSON, Type::TEXT] {
            let columns = [
                column("id", Type::INT8, false),
                column(OtherKeys::COLUMN, ty.clone(), false),
            ];
            assert!(shape("t", &record, &other_keys, &columns).is_ok(), "{ty}");
        }
        let columns = [
            column("id", Type::INT8, false),
            column(OtherKeys::COLUMN, Type::INT8, false),
        ];
        assert!(shape("t", &record, &other_keys, &columns).is_err());
    }
}
