use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::core::batch::{Batch, SLOT_RAW};
use crate::core::bits;
use crate::core::buffer::BufferPool;
use crate::core::column::{Column, DataType};
use crate::core::ctx::Ctx;
use crate::core::error::{ErrorSink, ExceptionKind, Read};
use crate::core::id::DestId;
use crate::core::time::DateTime;
use crate::format::json::Writer;
use crate::format::record::RecordView;
use crate::io::parquet::{self, Chunk, Columns};
use crate::io::{RecordOf, RowSchemas, SourceRecord};
use crate::metrics::MetricsHandle;
use crate::plan::compile::Plan;
use crate::plan::config::{Answer, Payload};
use crate::plan::exec;
use crate::plan::fields::{Placement, SourceMeta};
use crate::plan::output::{RaisedIn, answer_rows, tag_column, tag_or_not};
use crate::topology::{CompiledRoute, CompiledTopology};

use super::DECLINED_MESSAGE;
use super::capture_copy::{copy_for_captures, read_text};
use crate::io::DecodedBatch;
use crate::plan::fields::SOURCE_BYTES;

/// One route's output: its rows, and the distinct destination sets they go to. A row names its set by index, so the
/// common route -- one rule, one destination -- costs every row a copy of one integer and the table one entry.
pub(crate) struct Encoded {
    pub(crate) rows: Vec<EncodedRecord>,
    /// Each sorted and deduplicated, possibly empty.
    pub(crate) sets: Vec<Vec<DestId>>,
    /// Set when the route answered a row with block: nothing was encoded and the source blocks.
    pub(crate) blocking: Option<Blocked>,
    /// Rows the route answered with drop and let go. Counted by the caller once the batch is handed
    /// off: an attempt that fails is run again, and would count the same rows again.
    pub(crate) dropped: u64,
    /// Rows no condition took, which met the route's `Unmatched` answer, and of those the ones it dropped. Counted
    /// by the caller, as `dropped` is.
    pub(crate) no_rule: u64,
    pub(crate) no_rule_dropped: u64,
    /// Each row's answer, by its row in the run: the route preview reports what was decided rather than deciding again.
    pub(crate) answers: Vec<Answer>,
    /// The `ErrorSink` entries the answers were made from: the pipeline's, not what a condition adds.
    pub(crate) raised: std::ops::Range<usize>,
    /// What each of `Egress::taps` keeps of this run, in that order: each row under its columns.
    pub(crate) captured: Vec<Vec<(Vec<crate::heartbeat::CaptureColumn>, crate::heartbeat::CapturedRow)>>,
}

impl Encoded {
    /// A run that blocked its source: nothing of it is sent.
    fn blocked(blocked: Blocked, answers: Vec<Answer>, raised: std::ops::Range<usize>) -> Encoded {
        Encoded {
            rows: Vec::new(),
            sets: Vec::new(),
            blocking: Some(blocked),
            dropped: 0,
            no_rule: 0,
            no_rule_dropped: 0,
            answers,
            raised,
            captured: Vec::new(),
        }
    }
}

/// What a block on a route's rows says about them.
pub(crate) struct Blocked {
    pub(crate) rows: usize,
    pub(crate) cause: Cause,
    /// Each record that blocked, by its index in the run's records, with why.
    pub(crate) records: Vec<(usize, String)>,
}

/// Why a route's rows blocked its source.
pub(crate) enum Cause {
    /// The pipeline marked them with a kind the route's exceptions block. `pipeline` is `Plan::name`, and `first` the
    /// first marked row's exception, as the end of a clause: "at step parse: <what went wrong>". A record's own reason
    /// is worded as `first`.
    Marked { pipeline: String, first: String },
    /// No condition of route `route`, its name, took them, and its `Unmatched` answer is block.
    Declined { route: String },
}

pub(crate) struct EncodedRecord {
    /// The row's JSON document, where a destination it is bound for, or a DLQ down a chain from one, writes it.
    pub(crate) bytes: Vec<u8>,
    /// Each of `Columnar::fields` on this row, where a destination it is bound for, or a DLQ down a chain from one,
    /// writes text. `None` is a field the row does not have.
    pub(crate) texts: Vec<Option<String>>,
    /// Index into `Encoded::sets`.
    pub(crate) set: u32,
    /// The row's value of each `Placement`, in `Placement::ALL` order.
    pub(crate) placements: [Option<String>; Placement::ALL.len()],
    /// The pipeline's `__destination.id`, if set.
    pub(crate) doc_id: Option<String>,
    /// Each interested destination that names its own `id_field`, and that field's value on this row. Per destination
    /// because the field name is per-destination config.
    pub(crate) doc_id_by_dest: Vec<(DestId, Option<String>)>,
    /// The record it was made from, by its index in the batch: an `Unroll` makes several rows of one.
    pub(crate) origin: u32,
    /// The row as columns, where a destination it is bound for, or a DLQ down a chain from one, writes them.
    pub(crate) columns: Option<Columns>,
    /// The row encoded in each format with its own fields that a destination it is bound for writes, or a DLQ down a
    /// chain from one, or why that format cannot hold it.
    pub(crate) fields: Vec<(Payload, Result<Vec<u8>, String>)>,
}

impl EncodedRecord {
    /// The row encoded as `payload`, a format with its own fields, or why that format cannot hold it.
    pub(crate) fn fields_as(&self, payload: &Payload) -> Option<&Result<Vec<u8>, String>> {
        self.fields
            .iter()
            .find(|(p, _)| p == payload)
            .map(|(_, encoded)| encoded)
    }

    /// The identity `dest` files this row under: the value of its own `id_field` where it names one, the pipeline's
    /// `__destination.id` where it does not.
    pub(crate) fn doc_id_for(&self, dest: DestId) -> Option<&str> {
        match self.doc_id_by_dest.iter().find(|(d, _)| *d == dest) {
            Some((_, value)) => value.as_deref(),
            None => self.doc_id.as_deref(),
        }
    }
}

/// One batch as it arrived: its records, what their source says they carry, and the instant it is processed at.
pub(crate) struct Ingest<'a> {
    pub(crate) meta: &'a SourceMeta,
    /// The records' columns, as routing read them.
    pub(crate) decoded: &'a mut DecodedBatch,
    /// Whether nothing reads `decoded` after this route, so it takes its columns: no later route, and no row left
    /// unmatched.
    pub(crate) last: bool,
    /// By the record's field, whether a destination writes it as bytes: it stays in `decoded`, which it is read from.
    pub(crate) kept: &'a [bool],
    /// What `now()` reads for every row and every route of these records. See [`Ctx::now`].
    pub(crate) now: DateTime,
    /// Where each Parser tallies the fields it produces, for the one batch an interval describes to the leader
    /// (`runtime::streams::Streams::due`). `None` for every other batch.
    pub(crate) tally: Option<&'a mut crate::core::tally::FieldTally>,
    /// Where the rows the route delivers count their senders, and in which fields. `None` where nobody counts.
    pub(crate) senders: Option<Senders<'a>>,
}

/// One route's sender count: the batch's tally, the fields to count, and where the attempt's records begin in the
/// batch, since a record is counted once by its place there.
pub(crate) struct Senders<'a> {
    pub(crate) tally: &'a mut crate::runtime::streams::SenderTally,
    pub(crate) fields: &'a [crate::runtime::streams::Counted],
    pub(crate) first: usize,
}

/// Records as they arrived, and the batch decoding made of them: what a row no pipeline made is written from, in each
/// destination's form. `decoded` is `None` for records not decoded; they have only their `__source.bytes` to write.
pub(crate) struct Arrived<'a> {
    pub(crate) meta: &'a SourceMeta,
    pub(crate) records: &'a [SourceRecord],
    pub(crate) decoded: Option<&'a DecodedBatch>,
}

impl Arrived<'_> {
    /// Where in `records` row `row`'s payload is. Undecoded, each row is its own.
    pub(crate) fn payload_of(&self, row: usize) -> usize {
        self.decoded.map_or(row, |decoded| decoded.payload[row] as usize)
    }

    /// Row `row` in the form `payload` names: the record as it arrived, the document a pipeline with no steps would
    /// write for it, one of that document's fields, or the record in a format with its own fields. `schemas` is the
    /// route's `RowSchemas`, which Avro and CSV write with. `Err` says why there is none: a field the record does not
    /// have, or a record its format cannot hold.
    pub(crate) fn form(&self, payload: &Payload, row: usize, schemas: Option<&RowSchemas>) -> Result<Vec<u8>, String> {
        let form = match (payload, self.decoded) {
            (Payload::Bytes { field }, _) => self.bytes(row, field),
            (_, None) => None,
            (Payload::Record, Some(decoded)) => Some(decoded.record_json(self.meta, row)),
            (Payload::Text { field }, Some(decoded)) => decoded.record_text(self.meta, row, field),
            (
                Payload::Otlp { .. } | Payload::RemoteWrite | Payload::Avro { .. } | Payload::Csv { .. },
                Some(decoded),
            ) => {
                return decoded.record_fields(self.meta, row, payload, schemas);
            }
        };
        form.ok_or_else(|| crate::io::no_form(payload))
    }

    /// What a destination writing `field`'s bytes takes of row `row`: its `__source.bytes`, read off its record as
    /// the source read it, or a `bytes` field of its record.
    pub(crate) fn bytes(&self, row: usize, field: &str) -> Option<Vec<u8>> {
        if field == SOURCE_BYTES {
            return self
                .meta
                .read_bytes(&self.records[self.payload_of(row)])
                .map(<[u8]>::to_vec);
        }
        self.decoded?.record_bytes(self.meta, row, field)
    }
}

/// Where a route's output goes: the route itself, and the destination config its rules can reach.
pub(crate) struct Egress<'a> {
    pub(crate) route: &'a CompiledRoute,
    /// `(destination, field name)` for every destination that reads the document identity off a field of the row.
    pub(crate) id_fields: &'a [(DestId, String)],
    /// `CompiledTopology::dlq_of`: a row's identity is read for the DLQs its destination salvages to as well.
    pub(crate) dlq_of: &'a HashMap<DestId, Vec<DestId>>,
    /// How this route's rows reach the destinations that write columns. `None` writes every row as JSON and cuts no
    /// columns: the preview, which shows each row's document.
    pub(crate) columns: Option<RouteColumns<'a>>,
    /// The captures at a destination this route's rows are copied for, as the pipeline finished them.
    pub(crate) taps: &'a [RouteTap],
}

/// A capture at a destination's filter, compiled against one route's output (`topology::output_condition`).
pub(crate) struct OutputFilter {
    pub(crate) ir: crate::expr::ir::Ir,
    pub(crate) patterns: crate::core::id::ById<crate::core::id::PatternId, crate::core::ctx::CompiledPattern>,
}

/// A capture at a destination's filter, as one route delivering there makes of it.
pub(crate) enum RouteFilter {
    /// `None` keeps every row bound there.
    Keeps(Option<Arc<OutputFilter>>),
    /// It does not compile against the route's output: the route copies nothing for it.
    Skips,
}

/// One capture at a destination, as one route run copies rows for it.
pub(crate) struct RouteTap {
    /// Index into the captures the attempt was served.
    pub(crate) at: usize,
    pub(crate) dest: DestId,
    /// `DestinationTarget::placement`.
    pub(crate) placement: Option<Placement>,
    /// `None` keeps every row bound there.
    pub(crate) filter: Option<Arc<OutputFilter>>,
    /// The most rows the capture still takes.
    pub(crate) wanted: usize,
    /// The most bytes of rows it still takes.
    pub(crate) room: usize,
}

/// What each destination writes of a row, and each record type (`CompiledTopology::records`): as columns for those
/// that write Parquet, and as row schemas (`RowSchemas`) for those that write Avro or CSV, which are row formats.
#[derive(Default)]
pub(crate) struct Columnar {
    /// The destinations that write columns.
    dests: HashSet<DestId>,
    /// By whose record type it is.
    schemas: HashMap<RecordOf, parquet::Schema>,
    /// By whose record type it is, for those that reach a destination writing Avro or CSV.
    rows: HashMap<RecordOf, Arc<RowSchemas>>,
}

/// `Columnar` for one record type.
#[derive(Clone, Copy)]
pub(crate) struct RouteColumns<'a> {
    dests: &'a HashSet<DestId>,
    /// `None` where no record was made for the route: no destination it reaches writes columns.
    pub(crate) schema: Option<&'a parquet::Schema>,
    /// The route's row schemas, where a destination it reaches writes Avro or CSV.
    pub(crate) rows: Option<&'a Arc<RowSchemas>>,
    /// What each destination writes.
    topology: &'a CompiledTopology,
    /// `CompiledTopology::text_fields`: what a row's `texts` hold, in this order.
    fields: &'a [String],
}

impl Columnar {
    pub(crate) fn of(topology: &CompiledTopology) -> Columnar {
        let mut schemas = HashMap::new();
        let mut records = HashMap::new();
        let writes_rows = |dest: &DestId| matches!(topology.payload(*dest), Payload::Avro { .. } | Payload::Csv { .. });
        // By whose record type it is, the record type and each row format a destination writes it in.
        let mut row_formats: HashMap<RecordOf, (&DataType, Vec<Payload>)> = HashMap::new();
        for (dest, routes) in topology.records.iter().filter(|(dest, _)| writes_rows(dest)) {
            let payload = topology.payload(*dest);
            for (&of, record) in routes {
                let (_, payloads) = row_formats.entry(of).or_insert((record, Vec::new()));
                if !payloads.contains(&payload) {
                    payloads.push(payload.clone());
                }
            }
        }
        // A record Avro or CSV cannot write fails the bundle's compile. One built by hand is refused row by row.
        let rows = (row_formats.into_iter())
            .map(|(of, (record, payloads))| (of, Arc::new(RowSchemas::of(record, &payloads))))
            .collect();
        for (&of, record) in (topology.records.iter())
            .filter(|(dest, _)| !writes_rows(dest))
            .flat_map(|(_, routes)| routes)
        {
            // A route has one record type, the pipeline's, and a source one, its own: every destination takes the chunk
            // cut to it. A table destination checks each row against a schema built from its own record (`io::files`),
            // which holds only if that record and the chunk's are the same.
            debug_assert!(
                records.insert(of, record).is_none_or(|first| first == record),
                "{of:?} has two record types"
            );
            // A record Parquet cannot hold fails the bundle's compile. One built by hand cuts no columns, and its rows
            // are refused where they are delivered.
            if let Ok(schema) = parquet::Schema::route(record) {
                schemas.entry(of).or_insert(schema);
            }
        }
        // A chunk carries its variants' own bytes only for a record type a destination may read them in.
        let native: HashSet<RecordOf> = (topology.records.iter())
            .filter(|(dest, _)| topology.native_variants.contains(dest))
            .flat_map(|(_, records)| records.keys().copied())
            .collect();
        let schemas = (schemas.into_iter())
            .map(|(of, s)| {
                (
                    of,
                    if native.contains(&of) {
                        s
                    } else {
                        s.without_variant_bytes()
                    },
                )
            })
            .collect();
        Columnar {
            dests: topology.records.keys().filter(|d| !writes_rows(d)).copied().collect(),
            schemas,
            rows,
        }
    }

    /// `Columnar` for the record type `of`, given what `topology` says each destination writes and `fields`, the
    /// `text_fields`.
    pub(crate) fn route<'a>(
        &'a self,
        of: RecordOf,
        topology: &'a CompiledTopology,
        fields: &'a [String],
    ) -> RouteColumns<'a> {
        RouteColumns {
            dests: &self.dests,
            schema: self.schemas.get(&of),
            rows: self.rows.get(&of),
            topology,
            fields,
        }
    }
}

/// What a row bound for a set of destinations is read as there, or at a DLQ down a chain from there.
#[derive(Clone)]
pub(crate) struct Reads {
    json: bool,
    pub(crate) columns: bool,
    /// One of `Columnar::fields`.
    text: bool,
    /// Each payload of a format with its own fields, once.
    fields: Vec<Payload>,
    /// The route's row schemas, which `Payload::Avro` and `Payload::Csv` are written with.
    pub(crate) rows: Option<Arc<RowSchemas>>,
}

impl RouteColumns<'_> {
    pub(crate) fn reads(&self, set: &[DestId], dlq_of: &HashMap<DestId, Vec<DestId>>) -> Reads {
        let chains = set.iter().flat_map(|d| dlq_of.get(d).into_iter().flatten());
        let (mut json, mut columns, mut text, mut fields) = (false, false, false, Vec::new());
        for d in set.iter().chain(chains) {
            match self.topology.payload(*d) {
                _ if self.dests.contains(d) => columns = self.schema.is_some(),
                Payload::Record => json = true,
                Payload::Text { .. } => text = true,
                Payload::Bytes { .. } => {}
                p @ (Payload::Otlp { .. } | Payload::RemoteWrite | Payload::Avro { .. } | Payload::Csv { .. }) => {
                    if !fields.contains(&p) {
                        fields.push(p);
                    }
                }
            }
        }
        let writes_rows = fields
            .iter()
            .any(|p| matches!(p, Payload::Avro { .. } | Payload::Csv { .. }));
        Reads {
            json,
            columns,
            text,
            rows: writes_rows.then(|| self.rows.cloned()).flatten(),
            fields,
        }
    }
}

/// Run `plan` over the rows `mask` selects, then encode every row still live, pairing each with the destination mask
/// the route's `deliver` rules chose and its placements and `__destination.id`.
///
/// A row that picked up exceptions during this call takes the route's answer to them (`answer_rows`): ignored, it
/// goes on as it is; tagged, it goes on with its tag field set and is placed by the delivery rules like any other row;
/// dropped, it is gone before the rules run; delivered, it goes to the answer's targets instead of the rules'; blocked,
/// nothing is encoded and `Encoded::blocking` says why. Only exceptions from this call count, not an earlier
/// route's.
pub(crate) fn run_and_encode(
    plan: &Plan,
    mut ingest: Ingest<'_>,
    mask: Column,
    pool: &mut BufferPool,
    errors: &mut ErrorSink,
    metrics: &MetricsHandle,
    egress: Egress<'_>,
) -> Encoded {
    let route = egress.route;
    let now = ingest.now;
    let on_exception = &route.on_exception;
    let err_start = errors.len();
    let mut batch = run_plan(plan, &mut ingest, mask, pool, errors, metrics, &egress);
    // `Op::Unroll` may have replaced the batch with a larger one.
    let rows = batch.rows();
    let slot_names = plan.slot_names();
    let entries = &errors.entries()[err_start..];
    // A row the pipeline itself dropped is not this setting's to answer for.
    let (answers, marked) = {
        let live = batch.peek(plan.live_slot).bool().unwrap();
        answer_rows(entries, on_exception, &live, rows, &slot_names, &plan.step_ids)
    };
    let raised = err_start..errors.len();
    let rows_answered = |want: fn(&Answer) -> bool| answers.iter().filter(move |a| want(a)).count();

    let blocked = rows_answered(|a| *a == Answer::Block);
    if blocked > 0 {
        let blocked = marked_block(
            plan,
            &batch,
            &ingest.decoded.payload,
            entries,
            &answers,
            on_exception,
            blocked,
        );
        batch.reclaim(pool);
        return Encoded::blocked(blocked, answers, raised);
    }
    let tag_slot = plan.tag_slot();
    let at = RaisedIn {
        route: Some((&route.id, &route.name)),
        pipeline: &plan.name,
    };
    batch.put(tag_slot, tag_column(&marked, at, rows, pool), pool);

    // One vectorized evaluation per rule, over the finished batch.
    let rule_masks: Vec<Option<Column>> = (route.deliver.iter())
        .map(|rule| {
            rule.when.as_ref().map(|ir| {
                let mut ctx = Ctx::at(pool, errors, now);
                ctx.patterns = &rule.compiled_patterns;
                crate::expr::eval::eval(ir, &batch, &mut ctx)
            })
        })
        .collect();
    // Rules are additive; a null condition does not match.
    let rules_take = |row: usize, into: &mut Vec<DestId>| {
        for (rule, matched) in route.deliver.iter().zip(&rule_masks) {
            let hit = match matched {
                Some(m) => match m.bool() {
                    Ok(b) => b.validity.is_valid(row) && bits::get_row(b.values, row),
                    Err(_) => false,
                },
                None => true,
            };
            if hit {
                into.extend_from_slice(&rule.to);
            }
        }
    };
    let live = batch.peek(plan.live_slot).bool().unwrap();
    let is_live = |row: usize| live.validity.is_valid(row) && bits::get_row(live.values, row);
    let origin = batch.peek(plan.origin_slot()).i64().unwrap().values;
    // A row no rule takes meets the route's `Unmatched` answer. Under block nothing of the run is sent, so that is
    // decided before any row is written.
    let unmatched = on_exception.answer(&ExceptionKind::Unmatched);
    if *unmatched == Answer::Block {
        let mut taken = Vec::new();
        let declined: Vec<usize> = (0..rows)
            .filter(|&row| is_live(row) && matches!(answers[row], Answer::Ignore | Answer::Tag))
            .filter(|&row| {
                taken.clear();
                rules_take(row, &mut taken);
                taken.is_empty()
            })
            .collect();
        if !declined.is_empty() {
            // By record, as a marked row's block is.
            let payload = &ingest.decoded.payload;
            let records: std::collections::BTreeSet<usize> = declined
                .iter()
                .map(|&row| payload[origin[row] as usize] as usize)
                .collect();
            let blocked = Blocked {
                rows: declined.len(),
                cause: Cause::Declined {
                    route: route.name.clone(),
                },
                records: (records.into_iter())
                    .map(|r| (r, DECLINED_MESSAGE.to_string()))
                    .collect(),
            };
            for m in rule_masks.into_iter().flatten() {
                m.reclaim(pool);
            }
            batch.reclaim(pool);
            return Encoded::blocked(blocked, answers, raised);
        }
    }

    // On a row with exceptions, the tag first, as the record's own field at its level: its name claims its key there.
    // Every other row is written as the pipeline left it.
    let tagged =
        RecordView::new(&plan.tree, |slot| batch.peek(slot)).with_field(&on_exception.tag_field, batch.peek(tag_slot));
    let plain = RecordView::new(&plan.tree, |slot| batch.peek(slot));

    let fields = egress.columns.map_or(&[][..], |c| c.fields);
    let (watched, counted) = (!egress.taps.is_empty(), ingest.senders.is_some());
    let mut placed = Placed::default();
    let mut dests: Vec<DestId> = Vec::new();
    let (mut no_rule, mut no_rule_dropped) = (0u64, 0u64);
    // Every payload is written here first, then copied out at its own length. The buffer keeps its capacity across
    // the batch, so the growth series is paid once. The copies live on in `Encoded`, so each is sized to the row
    // it holds; a buffer sized from a neighbor would make every row carry the largest row's size.
    let mut doc: Vec<u8> = Vec::new();
    let mut plain_writer = Writer::new(&plain, rows);
    let mut tagged_writer = None;
    for row in 0..rows {
        if !is_live(row) || answers[row] == Answer::Drop {
            continue;
        }
        dests.clear();
        // A delivered row goes where its answer says, and to none of the rules'.
        let by_rules = !matches!(answers[row], Answer::Deliver(_));
        if let Answer::Deliver(targets) = &answers[row] {
            dests.extend_from_slice(targets);
            dests.sort_unstable();
        } else {
            rules_take(row, &mut dests);
            if dests.is_empty() {
                no_rule += 1;
                // Block returned above, and `Unmatched` is never ignored or tagged (`config_file::load`).
                let Answer::Deliver(targets) = unmatched else {
                    no_rule_dropped += 1;
                    continue;
                };
                dests.extend_from_slice(targets);
            }
            dests.sort_unstable();
            dests.dedup();
        }
        let set = placed.set(&dests, &egress);
        let encoder = tag_or_not(&tagged, &plain, &marked, row);
        let Reached { reads, id_fields } = &placed.reached[set as usize];
        let mut out = EncodedRecord {
            bytes: Vec::new(),
            texts: Vec::new(),
            set,
            placements: Default::default(),
            doc_id: None,
            doc_id_by_dest: Vec::new(),
            origin: origin[row] as u32,
            columns: None,
            fields: Vec::new(),
        };
        if by_rules {
            out.placements = plan
                .placement_slots
                .map(|slot| slot.and_then(|slot| read_text(&batch, slot, row)));
            out.doc_id = plan.id_out_slot.and_then(|slot| read_text(&batch, slot, row));
            out.doc_id_by_dest = (id_fields.iter())
                .map(|(dest, name)| (*dest, encoder.text(name, row)))
                .collect();
        }
        if reads.json {
            match marked.contains_key(&(row as u32)) {
                true => tagged_writer.get_or_insert_with(|| Writer::new(&tagged, rows)),
                false => &mut plain_writer,
            }
            .write_row(row, &mut doc);
            out.bytes = doc.as_slice().to_vec();
        }
        if reads.text {
            out.texts = fields.iter().map(|f| encoder.text(f, row)).collect();
        }
        out.fields = (reads.fields.iter())
            .map(|p| {
                let encoded =
                    crate::io::encode_fields(p, encoder.row_value(row), reads.rows.as_deref(), now.as_micros());
                (p.clone(), encoded.expect("a format with its own fields"))
            })
            .collect();
        placed.push(out, row, reads.columns, watched, counted);
    }
    if let Some(Senders { tally, fields, first }) = ingest.senders {
        let payload = &ingest.decoded.payload;
        let record = |row: usize| first + payload[origin[row] as usize] as usize;
        for field in fields {
            match field.slot {
                Some(slot) => tally.count_column(&field.name, batch.peek(slot), &placed.delivered, record),
                None => tally.count_rows(
                    &field.name,
                    (placed.delivered.iter()).map(|&row| (record(row), plain.text(&field.name, row))),
                ),
            }
        }
    }
    if let Some(schema) = egress.columns.and_then(|c| c.schema)
        && !placed.cut.is_empty()
    {
        // The tagged rows first, then the rest, each part read through its own view.
        let (on_tagged, on_plain): (Vec<_>, Vec<_>) =
            (placed.cut.iter()).partition(|(_, row)| marked.contains_key(&(*row as u32)));
        let tagged_rows: Vec<u32> = on_tagged.iter().map(|&&(_, row)| row as u32).collect();
        let plain_rows: Vec<u32> = on_plain.iter().map(|&&(_, row)| row as u32).collect();
        let chunk = Arc::new(Chunk::cut(
            schema,
            &[(&tagged, &tagged_rows), (&plain, &plain_rows)],
            now.as_micros(),
            pool,
        ));
        for (place, &(at, _)) in on_tagged.into_iter().chain(on_plain).enumerate() {
            placed.out[at].columns = Some(Columns {
                chunk: chunk.clone(),
                row: place as u32,
            });
        }
    }

    let captured = copy_for_captures(
        plan,
        route,
        egress.taps,
        &batch,
        &placed,
        |row, doc| tag_or_not(&tagged, &plain, &marked, row).write_row(row, doc),
        now,
    );

    for m in rule_masks.into_iter().flatten() {
        m.reclaim(pool);
    }
    batch.reclaim(pool);
    Encoded {
        rows: placed.out,
        sets: placed.sets,
        blocking: None,
        dropped: rows_answered(|a| *a == Answer::Drop) as u64,
        no_rule,
        no_rule_dropped,
        answers,
        raised,
        captured,
    }
}

/// The batch `plan` makes of `ingest`'s records. It holds the source fields that the plan, a destination's id field
/// or a capture reads, and the plan has run over the rows `mask` selects.
fn run_plan(
    plan: &Plan,
    ingest: &mut Ingest<'_>,
    mask: Column,
    pool: &mut BufferPool,
    errors: &mut ErrorSink,
    metrics: &MetricsHandle,
    egress: &Egress<'_>,
) -> Batch {
    let meta = ingest.meta;
    let rows = ingest.decoded.rows();
    let mut batch = Batch::new(&plan.delivery_layout(), rows, 0);
    let mut origin = Column::alloc(pool, &DataType::I64, rows);
    for (row, at) in origin.i64_mut().unwrap().values.iter_mut().enumerate() {
        *at = row as i64;
    }
    batch.put(plan.origin_slot(), origin, pool);
    // `reads_meta` covers the pipeline and its route's delivery rules. A destination's `id_field` reads the same batch
    // and is configured on the worker, not in the plan, so it is unioned in here.
    let fields = meta.source_fields();
    // A capture shows every `__source` field, and its filter, compiled after the plan, may read any of them: neither
    // is in `reads_meta`, so while one is open here every field is filled.
    let watched = !egress.taps.is_empty();
    let wanted =
        |i: usize| watched || plan.reads_meta[i] || egress.id_fields.iter().any(|(_, field)| field == fields[i].0);
    let noted = ingest
        .decoded
        .give(&mut batch, meta, wanted, ingest.last, ingest.kept, pool);

    let mut ctx = Ctx::at(pool, errors, ingest.now);
    ctx.fields = ingest.tally.take();
    // Ingest's repairs, inside this route's window so a repaired row is marked wherever it goes and an `Unroll`
    // remaps it with the rest.
    for (row, kind) in &ingest.decoded.repairs {
        let raw = ctx.errors.raise(*row as usize, None, Some(SLOT_RAW), kind.clone());
        raw.read = vec![Read::new(Some((SLOT_RAW, String::new())), None)];
    }
    for (row, slot, kind, value) in noted {
        let at = ctx.errors.raise(row as usize, None, Some(slot), kind);
        if value.is_some() {
            at.read = vec![Read::new(Some((slot, String::new())), value)];
        }
    }
    exec::run_scoped(plan, &mut batch, mask, &mut ctx, Some(metrics));
    batch
}

/// The rows of `batch` whose answer is block, as a block: each record's payload, by `payload`, with its first
/// exception. `blocked` is how many there are.
fn marked_block(
    plan: &Plan,
    batch: &Batch,
    payload: &[u32],
    entries: &[crate::core::error::Exception],
    answers: &[Answer],
    on_exception: &crate::plan::config::OnException,
    blocked: usize,
) -> Blocked {
    let slot_names = plan.slot_names();
    let exception = |a: &crate::core::error::Exception| {
        let what = a.message(&slot_names);
        match a.function.and_then(|f| plan.step_ids.get(f)) {
            Some(step) => format!("at step {step}: {what}"),
            None => format!("with: {what}"),
        }
    };
    let blocking = entries.iter().filter(|a| {
        answers.get(a.row as usize) == Some(&Answer::Block) && *on_exception.answer(&a.kind) == Answer::Block
    });
    let first = blocking.clone().next().map(exception).unwrap_or_default();
    // By payload, not row: an `Unroll` may have made several rows of one record, and decode several records of one
    // payload, and a block holds payloads.
    let origin = batch.peek(plan.origin_slot()).i64().unwrap().values;
    let mut by_record: std::collections::BTreeMap<usize, String> = std::collections::BTreeMap::new();
    for a in blocking {
        by_record
            .entry(payload[origin[a.row as usize] as usize] as usize)
            .or_insert_with(|| exception(a));
    }
    Blocked {
        rows: blocked,
        cause: Cause::Marked {
            pipeline: plan.name.clone(),
            first,
        },
        records: by_record.into_iter().collect(),
    }
}

/// What a set of destinations reaches, counting the DLQs down a chain from each.
struct Reached {
    /// The forms a row bound for the set is read in: JSON, columns, text.
    reads: Reads,
    /// Each of `Egress::id_fields` whose destination the set reaches. A chosen destination's DLQ counts:
    /// `offer_salvage` sends there after the columns are gone, so a row's identity is read while it is placed.
    id_fields: Vec<(DestId, String)>,
}

/// A route run's rows, as `run_and_encode` places them.
#[derive(Default)]
pub(crate) struct Placed {
    pub(crate) out: Vec<EncodedRecord>,
    /// Interned: rows of one route share a handful of sets, usually one.
    pub(crate) sets: Vec<Vec<DestId>>,
    /// What each of `sets` reaches, worked out once when the set is first seen.
    reached: Vec<Reached>,
    /// Each row bound for columns, by its place in `out`: cut into one chunk once every row is placed.
    cut: Vec<(usize, usize)>,
    /// Each of `out`'s row in the batch, while a capture is copying them.
    pub(crate) batch_row: Vec<usize>,
    /// Each row delivered, while senders are counted.
    delivered: Vec<usize>,
}

impl Placed {
    /// The index of `dests` in `sets`. The last set is tried first because consecutive rows almost always match the
    /// same rules.
    fn set(&mut self, dests: &[DestId], egress: &Egress<'_>) -> u32 {
        let i = self.sets.iter().rposition(|s| *s == dests).unwrap_or_else(|| {
            let reaches = |dest: &DestId| {
                dests.contains(dest) || (dests.iter()).any(|c| egress.dlq_of.get(c).is_some_and(|d| d.contains(dest)))
            };
            self.reached.push(Reached {
                reads: match egress.columns {
                    Some(c) => c.reads(dests, egress.dlq_of),
                    None => Reads {
                        json: true,
                        columns: false,
                        text: false,
                        fields: Vec::new(),
                        rows: None,
                    },
                },
                // A destination whose `id_field` names nothing this pipeline produces is not an error: the same
                // destination may be fed by several routes.
                id_fields: (egress.id_fields.iter())
                    .filter(|(dest, _)| reaches(dest))
                    .cloned()
                    .collect(),
            });
            self.sets.push(dests.to_vec());
            self.sets.len() - 1
        });
        u32::try_from(i).expect("distinct destination sets in one route run fit a u32")
    }

    /// Adds `out`, made of batch row `row`, and notes `row` for each later pass that wants it: the column cut, a
    /// capture's copy and the sender count.
    fn push(&mut self, out: EncodedRecord, row: usize, columns: bool, watched: bool, counted: bool) {
        if columns {
            self.cut.push((self.out.len(), row));
        }
        self.out.push(out);
        if watched {
            self.batch_row.push(row);
        }
        if counted {
            self.delivered.push(row);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::config_file;

    /// A chunk carries its variants' own bytes only on a route that reaches a destination that may hold a variant as
    /// Parquet's variant.
    #[test]
    fn only_a_route_to_a_native_variant_destination_cuts_variant_bytes() {
        let columnar = |destination: &str| {
            let json = format!(
                r#"{{
                  "version": 1,
                  "sources": [{{ "id": "s", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g" }}],
                  "destinations": [{destination}],
                  "pipelines": [{{ "id": "p", "name": "p", "steps": [
                    {{ "id": "c", "type": "code", "body": "v: variant; n: i64; Object.assign($, json(_raw));" }}
                  ] }}],
                  "routes": [{{ "id": "r", "source": "s", "pipeline": "p", "deliver": [{{ "to": ["out"] }}] }}]
                }}"#
            );
            let system = config_file::load_str(&json).unwrap_or_else(|e| panic!("load: {e}"));
            let compiled = system.compile_topology().unwrap_or_else(|e| panic!("compile: {e:?}"));
            let columnar = Columnar::of(&compiled);
            let schemas: Vec<bool> = columnar.schemas.values().map(|s| s.cuts_variant_bytes()).collect();
            schemas
        };
        let iceberg = r#"{ "id": "out", "type": "iceberg", "catalog": "https://catalog.example/api",
                           "namespace": "logs", "table": "t" }"#;
        let objects = r#"{ "id": "out", "type": "s3", "bucket": "logs", "format": "parquet" }"#;
        assert_eq!(columnar(iceberg), [true]);
        let delta = r#"{ "id": "out", "type": "delta", "location": "s3://lake/t" }"#;
        assert_eq!(columnar(delta), [true]);
        assert_eq!(columnar(objects), [false]);
        let native = r#"{ "id": "out", "type": "s3", "bucket": "logs", "format": "parquet", "variant": "native" }"#;
        assert_eq!(columnar(native), [true]);
    }
}
