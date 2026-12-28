//! The config file: JSON in, a runnable topology out.
//!
//! `plan::config`, `io::settings` and `topology` key everything by small integer ids, which is what the compiler and the per-row
//! destination bitmask need and what a file must not use: an integer id shifts when a source is inserted mid-list.
//! `dto` is the file's own shape, keyed by string ids the GUI assigns and keeps stable; `load` converts it to the
//! compiler's shape, allocating integer ids deterministically. That direction is the only one: a save edits the DTOs
//! it read and writes them back, so the file's shape is never reconstructed from the compiler's.
//!
//! Every source, destination, pipeline, route and step has a string `id`, unique within its scope. Array order is
//! cosmetic for sources, destinations and pipelines; it is semantic within one pipeline's `steps` and one source's
//! `routes`.
//!
//! `"version"` is required and must be `1`.
//!
//! Every write path calls [`validate`] and reports what it finds. The GUI save calls it through `validation_errors`. The
//! bundle upload and standalone seeding call it through the bundle loaders. A worker does not: it runs what it can of a
//! configuration with errors, through [`LoadedSystem::compile_runnable`].

mod bundle;
pub mod bytes;
mod dto;
mod export;
#[cfg(test)]
mod fuzz_delta;
#[cfg(test)]
mod fuzz_event_hubs;
#[cfg(test)]
mod fuzz_hec_receiver;
#[cfg(test)]
mod fuzz_iceberg;
#[cfg(test)]
mod fuzz_loader;
#[cfg(test)]
mod fuzz_table_source;
mod impact;
mod import;
mod links;
mod load;
mod merge;
mod moving;
mod sample;
mod test;
mod upgrade;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use crate::core::error::ExceptionKind;
use crate::core::id::{DestId, FunctionId};
use crate::io::elastic_mapping::Mapped;
use crate::io::settings::{DestinationConfig, DestinationKind, Mappings, RecordOf, Records, WrittenRecord};
use crate::plan::compile::column_misfit;
use crate::plan::config::{Answer, CompileError, PipelineConfig};
use crate::plan::fields::{ColumnList, Placement};
use crate::topology::{CompiledTopology, TopologyConfig};

pub use bundle::{
    BundleError, DirFileSet, FileSet, GROK_PATTERNS_FILE, GROUPS_DIR, LOOKUPS_DIR, PIPELINES_DIR, RawBundle,
    SCHEMAS_DIR, SHARED_DIR, bundle_files, group_subtree, is_safe_group_id, is_safe_group_name, load_bundle_dir,
    load_group_dir, load_group_from, manifest_bytes, read_raw_from, slugged_pipelines, slugged_schemas, slugify,
    unsafe_group_name,
};
pub(crate) use bundle::{LOOKUP_TABLES_FILE, is_safe_secret_name, unsafe_secret_name};
pub use dto::{
    AnswerDto, AssignmentDto, DeliverRuleDto, DestinationDto, DestinationKindDto, ElasticsearchDestinationDto,
    FileConfig, GrokPatternDto, KafkaDestinationDto, KafkaSourceDto, LeaderSecretDto, LogsSourceDto, LookupPath,
    LookupSourceDto, LookupTableDto, MatchKindDto, MetricsSourceDto, NoUnknownKeys, OnExceptionDto, ParserKindDto,
    PipelineDto, RouteDto, S3ListSourceDto, SchemaDto, SecretRefDto, SourceDto, SourceKindDto, SqlKind, SqlSourceDto,
    StartPositionDto, StepDto,
};
pub(crate) use dto::{
    CompoundTypeDto, DataTypeDto, EventHubsSourceDto, FieldDto, Requirement, SchemaFieldDto, SftpAccessDto,
};
pub use export::{Export, export};
pub use impact::{Impact, Reached, Reason, pipeline_answers_differ, pipelines_touched};
pub use import::{Credential, Keep, Listed, Objects, Part, PartId, Standing, describe, retain_file};
pub use links::{Connections, Kind, Links, Object};
pub use load::{
    BundleAt, DeclaredAt, ItemRef, LoadError, Resolved, ValidationError, check_shared_group_starts,
    fill_default_group_ids, load_str, load_str_at, resolve, sql_connection, to_byte, validated_at, validation_errors,
    validation_errors_at,
};
pub(crate) use load::{
    RESERVED_KAFKA_PROPS, TLS_KAFKA_PROPS, from_file_config_at, line_breaker_refusal, plain_off_this_host, source_kind,
    web_url,
};
pub(crate) use merge::{SectionMerge, Side, is_object_file, is_section_file, merge_section};
pub use moving::{MoveRow, Moving};
pub(crate) use sample::{MAX_SAMPLE_BYTES, put_path};
pub use sample::{
    MAX_SAMPLE_RECORDS, SAMPLES_DIR, SampleDto, SampleSummary, list_samples, read_sample, refuse_sample_size,
    sample_bytes, sample_path, sample_table,
};
pub(crate) use test::kept_under;
pub use test::{
    Difference, Lock, Locked, Made, Outcome, RowsIn, Run, Sent, Shown, TESTS_DIR, TestDto, TestSummary, Verdict,
    compare, kept, list_tests, read_test, test_bytes, test_path,
};

/// The `"version"` this build writes and reads. A change to the format bumps it and adds a converter from the
/// version before it, so a file nobody has saved since still loads (`docs/architecture/upgrades.md`).
pub const CURRENT_VERSION: u32 = 6;

/// Structural resolution, then compilation. The one check every write path runs. `declared_at` says where each lookup
/// table was declared, which is what a relative lookup path resolves against.
pub(crate) fn validate(file: FileConfig, declared_at: &load::DeclaredAt) -> Result<LoadedSystem, LoadError> {
    validate_over(file, declared_at, &Resolved::default())
}

/// [`validate`] of `file` merged over a bundle whose schemas and grok patterns `known` already resolved.
pub(crate) fn validate_over(
    file: FileConfig,
    declared_at: &load::DeclaredAt,
    known: &Resolved,
) -> Result<LoadedSystem, LoadError> {
    load::from_file_config_at(file, declared_at, known)?.validated()
}

/// A pipeline's rows breaking a schema it produces, or a destination it delivers to accepting none it does; or, where
/// it does not break, recommended fields of a schema the rows lack.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaFinding {
    /// The pipeline's id.
    pub pipeline: String,
    /// The step that wrote the field, by its id. `None` for a field no step writes, and for a destination's.
    pub step: Option<String>,
    pub message: String,
    /// Whether the rows break a schema by it. One that does not is told and not counted.
    pub breaks: bool,
    /// For recommended fields the rows lack, those fields (`schema::Told`).
    pub recommended: Option<crate::schema::Recommended>,
}

/// The compiler's inputs, with every string id resolved to an integer id. Not yet compiled: `load_str` stops here so
/// the preview endpoint can list pipelines whose expressions do not compile.
#[derive(Debug, Default)]
pub struct LoadedSystem {
    pub topology: TopologyConfig,
    pub pipelines: Vec<PipelineConfig>,
    /// `PipelineConfig::id` (a compiler-local index) back to the DTO's string id, so a `CompileError::pipeline`
    /// can be reported the way the file that declared it names it.
    pub(crate) pipeline_ids: Vec<String>,
    /// The schemas each pipeline produces, by `PipelineConfig::id`.
    produces: Vec<Vec<Arc<crate::schema::Schema>>>,
    /// What loading found wrong. Each source and destination these affect is refused (`SourceConfig::refused`,
    /// `DestinationConfig::refused`).
    errors: Vec<ValidationError>,
    /// What `validate` compiled; `None` for a system loaded without validating it.
    pub compiled: Option<CompiledTopology>,
}

/// A route as `LoadedSystem::checked_routes` walks it.
struct CheckedRoute<'a> {
    route: &'a crate::topology::CompiledRoute,
    pipeline: String,
    produces: &'a [Arc<crate::schema::Schema>],
    misfits: Option<(&'a crate::plan::compile::Plan, Vec<crate::schema::Finding>)>,
}

impl LoadedSystem {
    /// This system compiled, or every compile error.
    pub(crate) fn validated(self) -> Result<Self, LoadError> {
        let mut system = self.without_errors()?;
        let compiled = system
            .compile_topology()
            .map_err(|errs| LoadError::Validation(errs.into_iter().map(|e| system.to_validation_error(e)).collect()))?;
        system.compiled = Some(compiled);
        Ok(system)
    }

    /// This system, or every error loading it found.
    pub(crate) fn without_errors(self) -> Result<Self, LoadError> {
        match self.errors.is_empty() {
            true => Ok(self),
            false => Err(LoadError::Validation(self.errors)),
        }
    }

    /// Compile every route and the pipelines they name. Expression errors surface here, as a `CompileError` naming
    /// the function.
    pub fn compile_topology(&self) -> Result<CompiledTopology, Vec<CompileError>> {
        let (compiled, refused) = self.compile_routes()?;
        if refused.is_empty() { Ok(compiled) } else { Err(refused) }
    }

    /// Compiles what a worker can run. A source whose route or pipeline has an error is refused whole and loses its
    /// routes: its other pipelines would commit records the broken one never took. A destination that cannot write its
    /// records is refused alone. A pipeline no route names is left out, so what is wrong with it breaks nothing.
    pub(crate) fn compile_runnable(&mut self) -> CompiledTopology {
        loop {
            let (compiled, errors) = match self.compile_routes() {
                Ok((compiled, errors)) => (Some(compiled), errors),
                Err(errors) => (None, errors),
            };
            for e in errors {
                let why = self.describe(e.clone());
                self.refuse(&self.to_validation_error(e), &why);
            }
            if let Some(compiled) = compiled {
                return compiled;
            }
            let routes = self.topology.routes.len();
            self.drop_refused_routes();
            assert!(
                self.topology.routes.len() < routes,
                "a compile error names its route or pipeline"
            );
        }
    }

    /// Refuses, because of `why`, each source and destination that `e` affects: the one it is about, or the sources
    /// that feed its route or pipeline.
    fn refuse(&mut self, e: &ValidationError, why: &str) {
        let topology = &mut self.topology;
        let feeds = |s: &crate::io::settings::SourceConfig| {
            (topology.routes.iter().filter(|r| r.source == s.id))
                .any(|r| e.is_about("routes", &r.id) || e.is_in_pipeline(&self.pipeline_ids[r.pipeline]))
        };
        for s in (topology.sources.iter_mut()).filter(|s| e.is_about("sources", &s.name) || feeds(s)) {
            s.refused.insert(why.to_string());
        }
        for d in (topology.destinations.iter_mut()).filter(|d| e.is_about("destinations", &d.name)) {
            d.refused.insert(why.to_string());
        }
    }

    /// Drops the routes of every refused source, so each route left names a pipeline that loaded.
    fn drop_refused_routes(&mut self) {
        let TopologyConfig { sources, routes, .. } = &mut self.topology;
        routes.retain(|r| (sources.iter()).any(|s| s.id == r.source && s.refused.is_empty()));
    }

    /// Every route and the pipelines they name compiled, with what the destinations cannot write of their records.
    fn compile_routes(&self) -> Result<(CompiledTopology, Vec<CompileError>), Vec<CompileError>> {
        let metas = self.topology.sources.iter().map(|s| (s.id, s.meta())).collect();
        let mut compiled = crate::topology::compile_topology_with(
            &self.topology.routes,
            &self.pipelines,
            self.topology.on_exception.clone(),
            &metas,
        )?;
        let named: std::collections::HashMap<DestId, Vec<DestId>> = self
            .topology
            .destinations
            .iter()
            .filter(|d| !d.on_reject.targets().is_empty())
            .map(|d| (d.id, d.on_reject.targets().to_vec()))
            .collect();
        compiled.dlq_of = named
            .keys()
            .map(|&d| (d, crate::io::settings::dlq_chain(&named, d)))
            .collect();
        let mut errors = self.check_bytes_fields(&compiled);
        let mut records = self.written_records(&compiled);
        let refused = self.check_parquet_records(&compiled, &records);
        let (mappings, unfit) = self.elastic_mappings(&compiled, &records);
        // Transform makes the chunks of each destination listed here from its record types.
        records.retain(|d, _| !mappings.contains_key(d));
        compiled.records = records;
        compiled.mappings = mappings;
        errors.extend(unfit);
        compiled.native_variants = (self.topology.destinations.iter())
            .filter(|d| d.kind.holds_native_variants())
            .map(|d| d.id)
            .collect();
        compiled.payloads = self
            .topology
            .destinations
            .iter()
            .map(|d| (d.id, d.kind.payload()))
            .collect();
        compiled.id_fields = self
            .topology
            .destinations
            .iter()
            .filter_map(|d| d.kind.id_field().map(|f| (d.id, f.to_string())))
            .collect();
        errors.extend(refused);
        Ok((compiled, errors))
    }

    /// A `CompileError`'s `pipeline` and `function` are the compiler's indices; this is what a caller reports, keyed
    /// by the ids the file itself uses.
    pub(crate) fn to_validation_error(&self, e: CompileError) -> load::ValidationError {
        // A route's error is about its condition, or about one of its rules' `when`.
        let route = e.route.and_then(|i| self.topology.routes.get(i));
        let name = || route.map_or_else(String::new, |r| r.name.clone());
        // The message names its route, as every item's does: the error bar shows it alone. The screen shows no
        // route's id: a route is the line from its source to its pipeline, and a rule the condition on the line
        // on to its destinations, unnumbered. So the message names them by those.
        let message = match (route, e.rule.and_then(|k| route?.deliver.get(k as usize))) {
            (Some(_), Some(rule)) => {
                let to: Vec<&str> = rule.to.iter().map(|&d| self.destination_name(d)).collect();
                match to.as_slice() {
                    [] => format!("the condition for no destination of route {}: {}", name(), e.message),
                    to => format!("the condition for {} of route {}: {}", to.join(", "), name(), e.message),
                }
            }
            (Some(_), None) => format!("the condition of route {}: {}", name(), e.message),
            (None, _) => e.message,
        };
        load::ValidationError {
            pipeline: e.pipeline.and_then(|id| self.pipeline_ids.get(id).cloned()),
            step: self.step_id_for(e.pipeline, e.function),
            function: e.function,
            assignment_index: e.assignment_index,
            item: (route.map(|r| ("routes", r.id.clone())))
                .or_else(|| Some(("destinations", self.destination_name(e.destination?).to_string())))
                .map(|(section, id)| load::ItemRef { section, id }),
            field: match route {
                Some(_) if e.rule.is_some() => Some("deliver.when"),
                Some(_) => Some("condition"),
                None => e.field,
            },
            rule: route.and(e.rule),
            span: e.span,
            ..load::ValidationError::from(message)
        }
    }

    /// `e` as one line for a log or a refusal that carries no fields: a step's error after its pipeline's name and its
    /// step.
    pub(crate) fn describe(&self, e: CompileError) -> String {
        let pipeline = e
            .pipeline
            .and_then(|at| Some(&self.pipelines.iter().find(|p| p.id == at)?.name));
        let e = self.to_validation_error(e);
        match (pipeline, e.step) {
            (Some(p), Some(s)) => format!("pipeline {p}, step {s}: {}", e.message),
            (Some(p), None) => format!("pipeline {p}: {}", e.message),
            _ => e.message,
        }
    }

    /// Every route's name, in the order they run.
    pub(crate) fn route_names(&self) -> Vec<String> {
        self.topology.routes.iter().map(|r| r.name.clone()).collect()
    }

    /// The author's id for `id`, a destination the loaded system has.
    fn destination_name(&self, id: DestId) -> &str {
        &self
            .topology
            .destinations
            .iter()
            .find(|d| d.id == id)
            .expect("a loaded system names destinations it has")
            .name
    }

    /// `answer` as the file says it, with each destination by its author's id.
    pub(crate) fn answer_by_name(&self, answer: &Answer) -> AnswerDto {
        match answer {
            Answer::Ignore => AnswerDto::Ignore,
            Answer::Tag => AnswerDto::Tag,
            Answer::Drop => AnswerDto::Drop,
            Answer::Block => AnswerDto::Block,
            Answer::Deliver(targets) => AnswerDto::Deliver {
                to: targets
                    .iter()
                    .map(|&to| self.destination_name(to).to_string())
                    .collect(),
            },
        }
    }

    /// The pipeline the file names `id`.
    pub(crate) fn pipeline(&self, id: &str) -> Option<&PipelineConfig> {
        let index = self.pipeline_ids.iter().position(|p| p == id)?;
        self.pipelines.iter().find(|p| p.id == index)
    }

    /// The schemas the pipeline `PipelineConfig::id` names produces.
    pub(crate) fn produced_by(&self, pipeline: usize) -> &[Arc<crate::schema::Schema>] {
        self.produces.get(pipeline).map_or(&[], Vec::as_slice)
    }

    /// The step a `CompileError`'s `pipeline`/`function` indices name, by its own string id. `function` is a
    /// position local to one pipeline and, once a `call` step has inlined another pipeline's steps into it, no
    /// longer lines up with document order the way it did before expansion; the id does not move. `None` when
    /// either index is absent or does not resolve -- an unattributed error, or an index out of range.
    pub fn step_id_for(&self, pipeline: Option<usize>, function: Option<FunctionId>) -> Option<String> {
        let pipeline_id = pipeline?;
        let function_id = function?;
        self.pipelines
            .iter()
            .find(|p| p.id == pipeline_id)?
            .step_ids
            .get(function_id)
            .cloned()
    }

    /// Where a pipeline's rows break the schemas it produces, over every route `compiled` runs it on; and the
    /// recommended fields its rows lack, which break nothing. A finding never refuses the system.
    pub(crate) fn schema_findings(&self, compiled: &CompiledTopology) -> Vec<SchemaFinding> {
        self.schema_findings_beyond(compiled, &[])
    }

    /// Each field of a pipeline's rows that breaks a schema it produces, by the pipeline's id.
    pub fn schema_misfits(&self, compiled: &CompiledTopology) -> Vec<(String, crate::schema::Finding)> {
        let mut out: Vec<(String, crate::schema::Finding)> = Vec::new();
        for checked in self.checked_routes(compiled) {
            for f in checked.misfits.into_iter().flat_map(|(_, misfits)| misfits) {
                if !out.iter().any(|(p, o)| *p == checked.pipeline && *o == f) {
                    out.push((checked.pipeline.clone(), f));
                }
            }
        }
        out
    }

    /// Each route `compiled` runs, with its pipeline's id and, where the pipeline produces a schema, the plan its
    /// rows come from and where they break what it produces. The one walk `schema_misfits` and
    /// `schema_findings_beyond` share.
    fn checked_routes<'a>(&'a self, compiled: &'a CompiledTopology) -> impl Iterator<Item = CheckedRoute<'a>> {
        compiled.routes.iter().map(move |route| {
            let produces = self.produced_by(route.pipeline);
            let misfits = (compiled.plan_for(route.source, route.pipeline))
                .filter(|_| !produces.is_empty())
                .map(|plan| {
                    let record = crate::plan::dictionary::record_type(plan, &route.on_exception.tag_field);
                    (plan, crate::schema::check(produces, &record))
                });
            CheckedRoute {
                route,
                pipeline: self.pipeline_ids.get(route.pipeline).cloned().unwrap_or_default(),
                produces,
                misfits,
            }
        })
    }

    /// `schema_findings`, leaving out the misfits `known` holds (`schema_misfits`), so a finding that names several
    /// fields names only the others.
    pub fn schema_findings_beyond(
        &self,
        compiled: &CompiledTopology,
        known: &[(String, crate::schema::Finding)],
    ) -> Vec<SchemaFinding> {
        let mut out: Vec<SchemaFinding> = Vec::new();
        let mut push = |f: SchemaFinding| {
            if !out.contains(&f) {
                out.push(f);
            }
        };
        for CheckedRoute {
            route,
            pipeline,
            produces,
            misfits,
        } in self.checked_routes(compiled)
        {
            if let Some((plan, mut findings)) = misfits {
                // A field the source gave is the first step's to fix, which the record enters through.
                let first = (self.pipelines.iter().find(|p| p.id == route.pipeline))
                    .and_then(|p| p.body.first())
                    .map(|step| match step {
                        crate::plan::config::Step::Function(f) => f.id,
                        crate::plan::config::Step::If { id, .. } => *id,
                    });
                findings.retain(|f| !known.iter().any(|(p, k)| *p == pipeline && k == f));
                for told in crate::schema::told(produces, &findings) {
                    let at = (told.keys).and_then(|keys| crate::plan::dictionary::writer(plan, &keys).or(first));
                    push(SchemaFinding {
                        pipeline: pipeline.clone(),
                        step: self.step_id_for(Some(route.pipeline), at),
                        message: told.message,
                        breaks: told.breaks,
                        recommended: told.recommended,
                    });
                }
            }
        }
        out
    }

    /// The record types each destination that needs them writes, route by route and source by source.
    fn written_records(&self, compiled: &CompiledTopology) -> HashMap<DestId, Records> {
        let mut records: HashMap<DestId, Records> = HashMap::new();
        let typed: HashSet<DestId> = (self.topology.destinations.iter())
            .filter(|d| d.kind.other_keys().is_some() || d.kind.creates_data_streams())
            .map(|d| d.id)
            .collect();
        let mut write = |dests: Vec<DestId>, of: RecordOf, written: WrittenRecord| {
            for dest in dests.into_iter().filter(|d| typed.contains(d)) {
                records.entry(dest).or_default().insert(of, written.clone());
            }
        };
        for (r, route) in compiled.routes.iter().enumerate() {
            let Some(plan) = compiled.plan_for(route.source, route.pipeline) else {
                continue; // `compile_topology` already reported this
            };
            let record = crate::plan::dictionary::record_type(plan, &route.on_exception.tag_field);
            // The pipeline's own descriptions come first, so they win over those of the schemas it produces.
            let own = (plan.column_descriptions.iter()).map(|(path, (_, text))| (path, text));
            let mut schemas = vec![Arc::new(crate::schema::Schema::of_descriptions(own))];
            schemas.extend_from_slice(self.produced_by(route.pipeline));
            let written = WrittenRecord {
                record,
                schemas: schemas.into(),
            };
            write(compiled.written_by(route), RecordOf::Route(r as u32), written);
        }
        // The group's answers deliver a record no pipeline ran on with its source's record type
        // (`runtime::encode::Arrived::form`).
        let unrouted: Vec<DestId> = [ExceptionKind::Unmatched, ExceptionKind::Unprocessable]
            .iter()
            .flat_map(|k| compiled.on_exception.answer(k).targets())
            .copied()
            .collect();
        for source in &self.topology.sources {
            let record = crate::plan::dictionary::source_record_type(&source.meta());
            write(
                compiled.with_dlqs(unrouted.clone()),
                RecordOf::Source(source.id),
                record.into(),
            );
        }
        records
    }

    /// An error for each record type that a destination writing it cannot store. A destination writing Parquet, Iceberg or
    /// Delta stores it as columns; one writing Avro or CSV writes each row against it (`io::avro`, `io::csv`).
    fn check_parquet_records(
        &self,
        compiled: &CompiledTopology,
        records: &HashMap<DestId, Records>,
    ) -> Vec<CompileError> {
        let parquet: Vec<_> = (self.topology.destinations.iter())
            .filter(|d| d.kind.other_keys().is_some())
            .collect();
        // The routes whose rows go to the table they name rather than the default one. `Placement::Table as usize`
        // indexes `placement_slots` because `Placement::ALL` lists the placements in declaration order.
        let sets_table: HashSet<RecordOf> = (compiled.routes.iter().enumerate())
            .filter(|(_, route)| {
                (compiled.plan_for(route.source, route.pipeline))
                    .is_some_and(|plan| plan.placement_slots[Placement::Table as usize].is_some())
            })
            .map(|(r, _)| RecordOf::Route(r as u32))
            .collect();
        let mut errors = parquet
            .iter()
            .flat_map(|d| {
                records
                    .get(&d.id)
                    .into_iter()
                    .flat_map(|r| r.values())
                    .map(move |written| (d, &written.record))
            })
            .filter_map(|(d, record)| {
                let format = match &d.kind {
                    DestinationKind::Kafka(_) => "Avro",
                    DestinationKind::Objects(o) => o.format.column_format().unwrap_or("Parquet"),
                    _ => "Parquet",
                };
                let other_keys = d
                    .kind
                    .other_keys()
                    .expect("only a destination that writes the record type");
                let why = match crate::io::parquet::Schema::route(record).and_then(|s| s.with_other_keys(other_keys)) {
                    Ok(schema) if format == "Avro" => crate::io::avro::schema_of(schema.named()).err()?,
                    Ok(_) => return None,
                    Err(why) => why,
                };
                Some(
                    CompileError::new(
                        None,
                        format!("destination `{}` cannot write its rows as {format}: {why}", d.name),
                    )
                    .on_destination(d.id, None),
                )
            })
            .collect::<Vec<_>>();
        for d in &parquet {
            let refusal = (records.get(&d.id)).and_then(|r| d.kind.table_refusal(r, &sets_table));
            let refusal = refusal.or_else(|| Some((Some("sortOrder"), sort_refusal(compiled, d)?)));
            if let Some((field, why)) = refusal {
                errors.push(
                    CompileError::new(None, format!("destination `{}`: {why}", d.name)).on_destination(d.id, field),
                );
            }
        }
        errors
    }

    /// What each Elasticsearch destination that creates data streams maps its records to, and an error for each record
    /// type no data stream takes. A field takes its mapping from the schemas its pipeline produces.
    fn elastic_mappings(
        &self,
        compiled: &CompiledTopology,
        records: &HashMap<DestId, Records>,
    ) -> (HashMap<DestId, Arc<Mappings>>, Vec<CompileError>) {
        let mut mappings = HashMap::new();
        let mut errors = Vec::new();
        for d in self
            .topology
            .destinations
            .iter()
            .filter(|d| d.kind.creates_data_streams())
        {
            let mut of = Mappings::default();
            for (&from, written) in records.get(&d.id).into_iter().flatten() {
                let (mapped, writer) = match from {
                    RecordOf::Route(r) => {
                        let pipeline = compiled.routes[r as usize].pipeline;
                        let mapped = crate::schema::mapped(self.produced_by(pipeline).iter().map(|s| &**s));
                        let name = self.pipelines.iter().find(|p| p.id == pipeline).map_or("", |p| &p.name);
                        (mapped, format!("pipeline `{name}`"))
                    }
                    RecordOf::Source(id) => {
                        let source = self.topology.sources.iter().find(|s| s.id == id);
                        let name = source.map_or("", |s| s.name.as_str());
                        (
                            Mapped::new(),
                            format!("source `{name}`, whose unmatched or unprocessable records go there,"),
                        )
                    }
                };
                match crate::io::elastic_mapping::data_stream(&written.record, &mapped) {
                    Ok(properties) => {
                        of.insert(from, properties);
                    }
                    Err(why) => errors.push(
                        CompileError::new(
                            None,
                            format!("destination `{}`: {why}, and {writer} gives none", d.name),
                        )
                        .on_destination(d.id, Some("autoCreate")),
                    ),
                }
            }
            mappings.insert(d.id, Arc::new(of));
        }
        (mappings, errors)
    }

    /// Every destination writing a field's bytes, and every DLQ down its chain, takes that field from each source
    /// that reaches it, so each such source declares it, as `bytes`.
    fn check_bytes_fields(&self, compiled: &CompiledTopology) -> Vec<CompileError> {
        let mut errors = Vec::new();
        for source in &self.topology.sources {
            let meta = source.meta();
            for to in compiled.destinations_reachable_from(source.id) {
                let Some(dest) = self.topology.destinations.iter().find(|d| d.id == to) else {
                    continue;
                };
                let crate::plan::config::Payload::Bytes { field, .. } = dest.kind.payload() else {
                    continue;
                };
                let (name, dest_name) = (&source.name, &dest.name);
                let why = match meta.field_type(&field) {
                    Some(crate::core::column::DataType::Bytes) => continue,
                    Some(ty) => format!("which `{name}` declares as {ty}, not bytes"),
                    None => format!("a field `{name}` does not declare"),
                };
                errors.push(CompileError::new(
                    None,
                    format!(
                        "source `{name}` reaches destination `{dest_name}`, which writes the bytes of `{field}`, {why}"
                    ),
                )
                .on_destination(dest.id, None));
            }
        }
        errors
    }
}

/// Why the `sortOrder` of the table destination `d` does not fit the record of a pipeline that writes to `d` and names
/// no sort order. `None` when it fits every such record.
fn sort_refusal(compiled: &CompiledTopology, d: &DestinationConfig) -> Option<String> {
    (compiled.routes.iter())
        .filter(|route| compiled.written_by(route).contains(&d.id))
        .filter_map(|route| compiled.plan_for(route.source, route.pipeline))
        .filter(|plan| plan.column_list_slots[ColumnList::SortOrder as usize].is_none())
        .find_map(|plan| {
            let why = (d.kind.sort_order().iter()).find_map(|name| column_misfit(plan, ColumnList::SortOrder, name))?;
            Some(format!(
                "`sort order` {why}; correct it, or set `{}` in pipeline `{}`",
                ColumnList::SortOrder.field(),
                plan.name
            ))
        })
}

/// Route `at` as every screen and message names it: its `source`, then its `pipeline`, and `(n)` when another route
/// runs from that source to that pipeline too, `n` counting those routes in the order they run. `ends` holds each
/// route's source and pipeline, in that order. A route's id is minted, so it is never the name. The GUI names routes
/// the same way (`routeName` in `routeFlow.ts`).
fn route_name<E: PartialEq>(ends: &[E], at: usize, source: &str, pipeline: &str) -> String {
    let twin = |o: &&E| **o == ends[at];
    match ends.iter().filter(twin).count() {
        1 => format!("{source} \u{2192} {pipeline}"),
        _ => format!(
            "{source} \u{2192} {pipeline} ({})",
            ends[..at].iter().filter(twin).count() + 1
        ),
    }
}

impl FileConfig {
    /// What a reader calls pipeline `id`: its name, or its id when it has none.
    pub fn pipeline_name<'a>(&'a self, id: &'a str) -> &'a str {
        self.pipelines
            .iter()
            .find(|p| p.id == id)
            .map_or(id, PipelineDto::shown)
    }

    /// Each pipeline's name by its id.
    pub fn pipeline_names(&self) -> BTreeMap<String, String> {
        (self.pipelines.iter())
            .map(|p| (p.id.clone(), p.shown().to_string()))
            .collect()
    }

    /// Each route's [`route_name`] by its id.
    pub fn route_names(&self) -> BTreeMap<String, String> {
        let ends: Vec<_> = self.routes.iter().map(|r| (&r.source, &r.pipeline)).collect();
        (self.routes.iter().enumerate())
            .map(|(at, r)| {
                (
                    r.id.clone(),
                    route_name(&ends, at, &r.source, self.pipeline_name(&r.pipeline)),
                )
            })
            .collect()
    }
}

#[cfg(test)]
pub(crate) mod test_fixtures {
    /// One of everything: both source kinds, two destinations, a two-pipeline topology with a conditional route and a
    /// DLQ policy, and every step kind including a nested `if`.
    pub(crate) fn example_json() -> &'static str {
        include_str!("../../tests/fixtures/pipeline.json")
    }
}

#[cfg(test)]
mod tests {
    use super::test_fixtures::example_json;
    use super::*;

    #[test]
    fn a_file_names_its_pipelines_and_routes_as_a_reader_sees_them() {
        let file: FileConfig = serde_json::from_value(serde_json::json!({"version": 1,
            "pipelines": [{"id": "pipeline-0w383wed", "name": "checkout-parse"}, {"id": "bare", "name": ""}],
            "routes": [{"id": "route-a", "source": "in", "pipeline": "pipeline-0w383wed"},
                       {"id": "route-b", "source": "in", "pipeline": "pipeline-0w383wed"},
                       {"id": "route-c", "source": "in", "pipeline": "bare"}]}))
        .unwrap();
        let pipelines = file.pipeline_names();
        assert_eq!(
            (pipelines["pipeline-0w383wed"].as_str(), pipelines["bare"].as_str()),
            ("checkout-parse", "bare")
        );
        let routes = file.route_names();
        assert_eq!(
            [&routes["route-a"], &routes["route-b"], &routes["route-c"]],
            [
                "in \u{2192} checkout-parse (1)",
                "in \u{2192} checkout-parse (2)",
                "in \u{2192} bare"
            ]
        );
    }

    /// A log's line for a pipeline that does not compile gives its name, never its id.
    #[test]
    fn a_compile_error_is_described_by_its_pipelines_name() {
        let system = load_str(
            r#"{"version": 1,
                "sources": [{"id": "k", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g"}],
                "destinations": [{"id": "out", "type": "kafka", "brokers": "b:9092", "defaultTopic": "t"}],
                "pipelines": [{"id": "pipeline-0w383wed", "name": "Parse logins", "steps": [
                    {"type": "if", "id": "keep", "condition": "nope(1)"}]}],
                "routes": [{"id": "r", "source": "k", "pipeline": "pipeline-0w383wed", "deliver": [{"to": ["out"]}]}]}"#,
        )
        .unwrap();
        let errors = system.compile_topology().err().unwrap();
        let said: Vec<String> = errors.into_iter().map(|e| system.describe(e)).collect();
        assert!(said[0].starts_with("pipeline Parse logins, step keep: "), "{said:?}");
    }

    #[test]
    fn an_unsupported_version_is_rejected() {
        let json = example_json().replacen("\"version\": 1", "\"version\": 99", 1);
        let err = load_str(&json).unwrap_err();
        assert!(matches!(err, LoadError::UnsupportedVersion(99)));
    }

    #[test]
    fn malformed_json_reports_a_position() {
        let err = load_str("{ not json").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("line"), "{msg}");
    }

    // -- validation errors: pipeline/function attribution -------------------

    /// Two functions per pipeline, the second an unparseable expression -- what a save compiles, since it validates
    /// every pipeline together.
    fn two_pipeline_json(second_expr: &str) -> String {
        format!(
            r#"{{
              "version": 1,
              "sources": [{{ "id": "k", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g" }}],
              "routes": [{{ "id": "r1", "source": "k", "pipeline": "main" }}, {{ "id": "r2", "source": "k", "pipeline": "second" }}],
              "pipelines": [
                {{
                  "id": "main", "name": "main",
                  "steps": [
                    {{ "id": "c1", "type": "comment", "text": "noop" }},
                    {{ "id": "e1", "type": "eval", "assignments": [{{ "target": "x", "expr": "1" }}] }}
                  ]
                }},
                {{
                  "id": "second", "name": "second",
                  "steps": [
                    {{ "id": "c2", "type": "comment", "text": "noop" }},
                    {{ "id": "e2", "type": "eval", "assignments": [{{ "target": "x", "expr": {second_expr:?} }}] }}
                  ]
                }}
              ]
            }}"#
        )
    }

    fn validation_of(json: &str) -> Vec<ValidationError> {
        let file: FileConfig = serde_json::from_str(json).unwrap();
        let LoadError::Validation(errors) = validate(file, &load::DeclaredAt::new()).unwrap_err() else {
            panic!("expected a Validation error");
        };
        errors
    }

    /// One route from `k` through `p` to `out`, its condition `condition` and its one rule's `when` `when`.
    fn route_json(condition: &str, when: &str) -> String {
        format!(
            r#"{{
              "version": 1,
              "sources": [{{ "id": "k", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g" }}],
              "destinations": [{{ "id": "out", "type": "kafka", "brokers": "b:9092", "defaultTopic": "t" }}],
              "pipelines": [{{ "id": "p", "name": "p", "steps": [] }}],
              "routes": [{{ "id": "r", "source": "k", "condition": {condition:?}, "pipeline": "p",
                          "deliver": [{{ "to": [] }}, {{ "when": {when:?}, "to": ["out"] }}] }}]
            }}"#
        )
    }

    /// Each error of each refused source and destination, paired with the id it refuses.
    fn refused(system: &LoadedSystem) -> Vec<String> {
        let sources = (system.topology.sources.iter()).map(|s| (&s.name, &s.refused));
        let destinations = (system.topology.destinations.iter()).map(|d| (&d.name, &d.refused));
        (sources.chain(destinations))
            .flat_map(|(name, why)| why.iter().map(move |why| format!("{name}: {why}")))
            .collect()
    }

    /// A worker runs everything but what each error affects, and a save still refuses the file.
    #[test]
    fn an_error_in_loading_refuses_only_what_it_affects() {
        let sound = serde_json::json!({
          "version": CURRENT_VERSION,
          "sources": [{ "id": "a", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g" },
                      { "id": "b", "type": "kafka", "brokers": "b:9092", "topics": ["u"], "groupId": "g" },
                      { "id": "files", "type": "s3List", "bucket": "logs", "region": "us-east-1", "framing": "lines" }],
          "destinations": [{ "id": "x", "type": "kafka", "brokers": "b:9092", "defaultTopic": "t" },
                           { "id": "y", "type": "http", "url": "https://y.example.com" }],
          "pipelines": [{ "id": "p", "name": "P", "steps": [{ "id": "s", "type": "eval",
                                                              "assignments": [{ "target": "n", "expr": "1" }] }] },
                        { "id": "q", "name": "Q", "steps": [] },
                        { "id": "unrouted", "name": "U", "steps": [] }],
          "routes": [{ "id": "r1", "source": "a", "pipeline": "p", "deliver": [{ "to": ["x"] }] },
                     { "id": "r2", "source": "b", "pipeline": "q", "deliver": [{ "to": ["x", "y"] }] },
                     { "id": "r3", "source": "files", "pipeline": "q", "deliver": [{ "to": ["x"] }] }]
        });
        let load = |file: &serde_json::Value| {
            let file = serde_json::from_value(file.clone()).unwrap();
            load::from_file_config_at(file, &load::DeclaredAt::new(), &Resolved::default())
        };
        assert_eq!(refused(&load(&sound).unwrap()), [""; 0]);
        load(&sound).unwrap().validated().unwrap();

        let answers = |to: &str| serde_json::json!({ "kinds": { "Refused": { "deliver": [to] } } });
        // For each error: where the test writes it, what it writes, and what it refuses.
        let one_owner: [(&str, serde_json::Value, &[&str]); 14] = [
            ("/sources/0/brokers", "".into(), &["a"]),
            ("/sources/2/framing", "fixed".into(), &["files"]),
            ("/destinations/1/url", "nope".into(), &["y"]),
            ("/destinations/1/exceptions", answers("gone"), &["y"]),
            ("/destinations/1/exceptions", answers("y"), &["y"]),
            ("/routes/0/pipeline", "gone".into(), &["a"]),
            ("/routes/1/deliver/0/to", serde_json::json!(["gone"]), &["b"]),
            ("/pipelines/0/steps/0/assignments/0/target", "".into(), &["a"]),
            ("/pipelines/1/produces", serde_json::json!(["gone"]), &["b", "files"]),
            (
                "/pipelines/1/steps",
                serde_json::json!([{ "id": "c", "type": "call", "pipeline": "gone" }]),
                &["b", "files"],
            ),
            (
                "/pipelines/2/steps",
                serde_json::json!([{ "id": "c", "type": "call", "pipeline": "gone" }]),
                &[],
            ),
            (
                "/pipelines",
                serde_json::json!([{ "id": "p", "name": "P", "steps": [] },
                                   { "id": "q", "name": "Q", "steps": [{ "id": "c", "type": "call", "pipeline": "called" }] },
                                   { "id": "called", "name": "C", "steps": [
                                       { "id": "s", "type": "eval", "assignments": [{ "target": "", "expr": "1" }] }] }]),
                &["b", "files"],
            ),
            (
                "/pipelines",
                serde_json::json!([{ "id": "p", "name": "P", "steps": [] },
                                   { "id": "q", "name": "Q", "steps": [
                                       { "id": "c", "type": "call", "pipeline": "called", "disabled": true }] },
                                   { "id": "called", "name": "C", "steps": [
                                       { "id": "s", "type": "eval", "assignments": [{ "target": "", "expr": "1" }] }] }]),
                &[],
            ),
            (
                "/schemas",
                serde_json::json!([{ "id": "s", "title": "S", "fields": [{ "field": "", "type": "nope" }] }]),
                &[],
            ),
        ];
        let with = |at: &str, value: &serde_json::Value| {
            let mut file = sound.clone();
            let (parent, key) = at.rsplit_once('/').unwrap();
            let parent = file.pointer_mut(parent).unwrap();
            match key.parse::<usize>() {
                Ok(index) => parent[index] = value.clone(),
                Err(_) => parent[key] = value.clone(),
            }
            file
        };
        for (at, value, affected) in one_owner {
            let file = with(at, &value);
            let mut system = load(&file).unwrap_or_else(|e| panic!("{at}: {e}"));
            assert!(load(&file).unwrap().validated().is_err(), "a save reports {at}");
            let compiled = system.compile_runnable();
            let said = refused(&system);
            let mut names: Vec<_> = said.iter().map(|why| why.split_once(": ").unwrap().0).collect();
            names.dedup();
            assert_eq!(names, affected, "{at}: {said:?}");
            assert!(said.iter().all(|why| !why.ends_with(": ")), "{at}: {said:?}");
            let running: Vec<_> = compiled.routes.iter().map(|r| r.id.as_str()).collect();
            let expected: Vec<_> = (file["routes"].as_array().unwrap().iter())
                .filter(|r| !affected.contains(&r["source"].as_str().unwrap()))
                .map(|r| r["id"].as_str().unwrap())
                .collect();
            assert_eq!(running, expected, "{at}");
        }

        // The schema is there, so the reason must not say only that it does not exist.
        let mut file = with("/pipelines/1/produces", &serde_json::json!(["s"]));
        file["schemas"] = serde_json::json!([{ "id": "s", "title": "S", "fields": [{ "field": "", "type": "nope" }] }]);
        let why = r#"pipeline "q" produces schema "s", which does not exist or has an error"#;
        assert_eq!(
            refused(&load(&file).unwrap()),
            [format!("b: {why}"), format!("files: {why}")]
        );

        for (at, value) in [
            ("/sources/1/id", "a".into()),
            ("/routes/1/id", "r1".into()),
            ("/routes/0/source", "gone".into()),
            ("/exceptions", answers("gone")),
            ("/grokPatterns", serde_json::json!([{ "id": "WORD", "pattern": "x" }])),
        ] {
            assert!(load(&with(at, &value)).is_err(), "{at} affects the whole worker group");
        }
    }

    /// A refused OTLP receiver keeps its port, so its senders are told to retry, unless another kind of receiver has
    /// it.
    #[test]
    fn a_refused_otlp_receiver_keeps_only_a_port_it_may_share() {
        let listens = |first: &str| {
            let json = format!(
                r#"{{ "version": {CURRENT_VERSION},
                     "sources": [{first},
                                 {{ "id": "traces", "type": "otlpReceiver", "signal": "traces", "port": 4318,
                                    "tokens": {{ "t": "" }} }}],
                     "destinations": [], "pipelines": [], "routes": [] }}"#
            );
            let file = serde_json::from_str(&json).unwrap();
            let system = load::from_file_config_at(file, &load::DeclaredAt::new(), &Resolved::default()).unwrap();
            let traces = &system.topology.sources[1];
            assert!(!traces.refused.is_empty(), "{traces:?}");
            traces.kind.listens().is_some()
        };
        let token = r#""tokens": { "t": "TOKEN" }"#;
        assert!(listens(&format!(
            r#"{{ "id": "logs", "type": "otlpReceiver", "port": 4318, {token} }}"#
        )));
        assert!(!listens(&format!(
            r#"{{ "id": "http", "type": "httpReceiver", "framing": "lines", "port": 4318, {token} }}"#
        )));
    }

    /// Two sources through one pipeline each, `a` through one that contains an error and `b` through one that compiles. `a` also
    /// feeds `b`'s, and an unrouted pipeline does not compile either.
    #[test]
    fn a_source_with_an_error_is_broken_and_the_rest_compile() {
        let json = r#"{
          "version": 1,
          "sources": [{ "id": "a", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g" },
                      { "id": "b", "type": "kafka", "brokers": "b:9092", "topics": ["u"], "groupId": "g" }],
          "destinations": [{ "id": "out", "type": "kafka", "brokers": "b:9092", "defaultTopic": "t" }],
          "pipelines": [{ "id": "unrouted", "name": "Unrouted", "steps": [{ "id": "s", "type": "code", "body": "x = nope;" }] },
                        { "id": "bad", "name": "Bad", "steps": [{ "id": "s", "type": "code", "body": "x = nope;" }] },
                        { "id": "good", "name": "Good", "steps": [] }],
          "routes": [{ "id": "r1", "source": "a", "pipeline": "bad", "deliver": [{ "to": ["out"] }] },
                     { "id": "r2", "source": "a", "pipeline": "good", "deliver": [{ "to": ["out"] }] },
                     { "id": "r3", "source": "b", "pipeline": "good", "deliver": [{ "to": ["out"] }] }]
        }"#;
        let mut system = load_str(json).unwrap();
        let compiled = system.compile_runnable();
        let refused = refused(&system);
        assert!(
            refused.len() == 1 && refused[0].starts_with("a: pipeline Bad, step s: "),
            "{refused:?}"
        );
        let routes: Vec<_> = compiled.routes.iter().map(|r| r.id.as_str()).collect();
        assert_eq!(routes, ["r3"], "a's other pipeline does not run without its broken one");
    }

    /// A route's condition and a rule's `when` are its source's to answer for, both at once.
    #[test]
    fn a_route_that_does_not_compile_breaks_its_source() {
        for json in [route_json("nope(", "true"), route_json("true", "nope(")] {
            let mut system = load_str(&json).unwrap();
            let compiled = system.compile_runnable();
            assert_eq!(refused(&system).len(), 1, "{:?}", refused(&system));
            assert!(compiled.routes.is_empty());
        }
    }

    /// What a destination cannot write is why that destination does not open, and its sources are read.
    #[test]
    fn a_destination_that_cannot_write_its_records_is_broken_alone() {
        let json = r#"{
          "version": 1,
          "sources": [{ "id": "k", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g" }],
          "destinations": [{ "id": "table", "type": "delta", "location": "s3://bucket/access", "partitionBy": ["nope"] },
                           { "id": "out", "type": "kafka", "brokers": "b:9092", "defaultTopic": "t" }],
          "pipelines": [{ "id": "p", "name": "p", "steps": [] }],
          "routes": [{ "id": "r", "source": "k", "pipeline": "p", "deliver": [{ "to": ["table", "out"] }] }]
        }"#;
        let mut system = load_str(json).unwrap();
        assert!(system.compile_topology().is_err(), "a save reports it");
        let compiled = system.compile_runnable();
        let refused = refused(&system);
        assert!(refused.len() == 1 && refused[0].starts_with("table: "), "{refused:?}");
        assert_eq!(compiled.routes.len(), 1);
    }

    #[test]
    fn a_pipelines_schema_findings_are_at_its_steps() {
        let json = r#"{
          "version": 1,
          "sources": [{ "id": "k", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g" }],
          "schemas": [
            { "id": "stamped", "title": "Stamped", "fields": [{ "field": "@timestamp", "type": "datetime" },
                                                               { "field": "message", "type": "str",
                                                                 "requirement": "recommended" }] }
          ],
          "destinations": [{ "id": "out", "type": "kafka", "brokers": "b:9092", "defaultTopic": "t" }],
          "pipelines": [{ "id": "p", "name": "p", "produces": ["stamped"],
                          "steps": [{ "id": "s", "type": "code", "body": "$[\"@timestamp\"] = \"now\";" }] }],
          "routes": [{ "id": "r", "source": "k", "pipeline": "p", "deliver": [{ "to": ["out"] }] }]
        }"#;
        let system = load_str(json).unwrap();
        let compiled = system.compile_topology().unwrap();
        let found: Vec<_> = (system.schema_findings(&compiled).into_iter())
            .map(|f| (f.pipeline, f.step, f.message, f.breaks))
            .collect();
        assert_eq!(
            found,
            [
                (
                    "p".to_string(),
                    Some("s".to_string()),
                    "`@timestamp` is str, but Stamped has it as datetime.".to_string(),
                    true
                ),
                (
                    "p".to_string(),
                    None,
                    "Stamped recommends `message`; the rows lack it.".to_string(),
                    false
                ),
            ]
        );
    }

    /// A table has one schema: a save is refused when the routes writing one write different records, and
    /// accepted when they write the same one.
    #[test]
    fn routes_writing_one_table_write_one_record() {
        let tables = [
            r#"{ "id": "table", "type": "iceberg", "catalog": "https://catalog.example/api", "namespace": "logs",
                 "table": "access" }"#,
            r#"{ "id": "table", "type": "delta", "location": "s3://bucket/access" }"#,
        ];
        for table in tables {
            let system = |second: &str| {
                load_str(&format!(
                    r#"{{
                      "version": 1,
                      "sources": [{{ "id": "k", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g" }}],
                      "destinations": [{table}],
                      "pipelines": [{{ "id": "str", "name": "str",
                                       "steps": [{{ "id": "s", "type": "code", "body": "$.a = \"x\";" }}] }},
                                    {{ "id": "i64", "name": "i64",
                                       "steps": [{{ "id": "s", "type": "code", "body": "$.a = 1;" }}] }}],
                      "routes": [{{ "id": "r1", "source": "k", "pipeline": "str", "deliver": [{{ "to": ["table"] }}] }},
                                 {{ "id": "r2", "source": "k", "pipeline": "{second}", "deliver": [{{ "to": ["table"] }}] }}]
                    }}"#
                ))
                .unwrap()
            };
            assert!(system("str").compile_topology().is_ok(), "{table}");
            let errors = system("i64").compile_topology().expect_err(table);
            assert!(
                (errors.iter())
                    .any(|e| e.message == format!("destination `table`: {}", crate::io::table::MIXED_RECORDS)),
                "{errors:?}"
            );
        }
    }

    /// A route whose pipeline sets `__destination.table` writes the table its rows name, so only the routes writing the
    /// default table must write one record. A destination that reads no `__destination.table` writes every route to
    /// its one table.
    #[test]
    fn routes_naming_their_tables_may_write_different_records() {
        let iceberg = r#"{ "id": "table", "type": "iceberg", "catalog": "https://catalog.example/api",
                           "namespace": "logs", "table": "access" }"#;
        let delta = r#"{ "id": "table", "type": "delta", "location": "s3://bucket/access" }"#;
        let system = |table: &str, named: [&str; 2]| {
            load_str(&format!(
                r#"{{
                  "version": 1,
                  "sources": [{{ "id": "k", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g" }}],
                  "destinations": [{table}],
                  "pipelines": [{{ "id": "str", "name": "str",
                                   "steps": [{{ "id": "s", "type": "code", "body": "$.a = \"x\"; {}" }}] }},
                                {{ "id": "i64", "name": "i64",
                                   "steps": [{{ "id": "s", "type": "code", "body": "$.a = 1; {}" }}] }}],
                  "routes": [{{ "id": "r1", "source": "k", "pipeline": "str", "deliver": [{{ "to": ["table"] }}] }},
                             {{ "id": "r2", "source": "k", "pipeline": "i64", "deliver": [{{ "to": ["table"] }}] }}]
                }}"#,
                named[0], named[1]
            ))
            .unwrap()
            .compile_topology()
        };
        let names = |table: &str| format!(r#"__destination.table = \"{table}\";"#);
        assert!(system(iceberg, [&names("str"), &names("i64")]).is_ok());
        assert!(
            system(iceberg, [&names("str"), ""]).is_ok(),
            "only `i64` writes the default table"
        );
        let mixed = format!("destination `table`: {}", crate::io::table::MIXED_RECORDS);
        for refused in [system(iceberg, ["", ""]), system(delta, [&names("str"), &names("i64")])] {
            let errors = refused.expect_err("two records on one table");
            assert!(errors.iter().any(|e| e.message == mixed), "{errors:?}");
        }
    }

    /// A table is created partitioned by `partitionBy`, so a save is refused when a term of it is one the record
    /// cannot take: a field it lacks, or a transform that does not fit the field's type.
    #[test]
    fn a_table_is_partitioned_by_what_its_record_holds() {
        let iceberg =
            r#""type": "iceberg", "catalog": "https://catalog.example/api", "namespace": "logs", "table": "t""#;
        let delta = r#""type": "delta", "location": "s3://bucket/t""#;
        let cases = [
            (iceberg, r#"["a"]"#, None),
            (
                iceberg,
                r#"["missing"]"#,
                Some("`partition by` names missing, which the record lacks"),
            ),
            (iceberg, r#"["day(a)"]"#, Some("`partition by` term \"day(a)\"")),
            (delta, r#"["a"]"#, None),
            (
                delta,
                r#"["missing"]"#,
                Some("the table is partitioned by missing, which is no column of its schema"),
            ),
        ];
        for (table, partition_by, refused) in cases {
            let system = load_str(&format!(
                r#"{{
                  "version": 1,
                  "sources": [{{ "id": "k", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g" }}],
                  "destinations": [{{ "id": "table", {table}, "partitionBy": {partition_by} }}],
                  "pipelines": [{{ "id": "p", "name": "p", "steps": [{{ "id": "s", "type": "code", "body": "$.a = \"x\";" }}] }}],
                  "routes": [{{ "id": "r", "source": "k", "pipeline": "p", "deliver": [{{ "to": ["table"] }}] }}]
                }}"#
            ))
            .unwrap();
            match (system.compile_topology(), refused) {
                (Ok(_), None) => {}
                (Err(errors), Some(why)) => assert!(
                    (errors.iter()).any(|e| e.message.starts_with("destination `table`: ") && e.message.contains(why)),
                    "{errors:?}"
                ),
                (got, _) => panic!("{table} {partition_by}: {:?}", got.err()),
            }
        }
    }

    /// Every table a destination writes is sorted by its `sortOrder` unless the pipeline names another, so a column that
    /// a record naming none lacks is an error of the destination.
    #[test]
    fn a_table_is_sorted_by_what_its_record_holds_unless_its_pipeline_names_the_order() {
        let destinations = [
            r#""type": "iceberg", "catalog": "https://catalog.example/api", "namespace": "logs", "table": "t""#,
            r#""type": "delta", "location": "s3://bucket/t""#,
        ];
        let own = r#"__destination.table = \"audit\"; __destination.sortOrder = [\"b\"];"#;
        let other = r#"__destination.table = \"audit\";"#;
        let cases = [
            (r#"["a", "o.n"]"#, own, None),
            (r#"["o"]"#, own, Some(("which is not text", "main"))),
            (r#"["a", "o.x"]"#, own, Some(("which is not a field", "main"))),
            (r#"["b"]"#, own, Some(("which is not a field", "main"))),
            (r#"["a"]"#, other, Some(("which is not a field", "audit"))),
            // Neither pipeline's record has it, and the first route's is named.
            (r#"["z"]"#, other, Some(("which is not a field", "main"))),
            ("[]", other, None),
        ];
        for destination in destinations {
            for (sort_order, audit, refused) in cases {
                // Delta reads no `__destination.table`, so its one table takes one record.
                if destination.contains("delta") && audit == other {
                    continue;
                }
                let audit_to = if destination.contains("delta") {
                    ""
                } else {
                    r#""table""#
                };
                let compiled = load_str(&format!(
                    r#"{{
                      "version": 1,
                      "sources": [{{ "id": "k", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g" }}],
                      "destinations": [{{ "id": "table", {destination}, "sortOrder": {sort_order} }}],
                      "pipelines": [{{ "id": "main", "name": "main",
                                       "steps": [{{ "id": "s", "type": "code", "body": "$.a = \"x\"; $.o.n = 1;" }}] }},
                                    {{ "id": "audit", "name": "audit",
                                       "steps": [{{ "id": "s", "type": "code", "body": "$.b = \"x\"; {audit}" }}] }}],
                      "routes": [{{ "id": "r", "source": "k", "pipeline": "main", "deliver": [{{ "to": ["table"] }}] }},
                                 {{ "id": "q", "source": "k", "pipeline": "audit", "deliver": [{{ "to": [{audit_to}] }}] }}]
                    }}"#
                ))
                .unwrap()
                .compile_topology();
                match (compiled, refused) {
                    (Ok(_), None) => {}
                    (Err(errors), Some((why, pipeline))) => assert!(
                        (errors.iter()).any(|e| e.message.starts_with("destination `table`: `sort order` names")
                            && e.message.contains(why)
                            && e.message.ends_with(&format!("in pipeline `{pipeline}`"))),
                        "{errors:?}"
                    ),
                    (got, _) => panic!("{destination} {sort_order} {audit}: {:?}", got.err()),
                }
            }
        }
    }

    #[test]
    fn a_route_is_named_by_its_source_and_pipeline_and_numbered_among_its_twins() {
        let json = r#"{
          "version": 1,
          "sources": [{ "id": "k", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g" },
                      { "id": "j", "type": "kafka", "brokers": "b:9092", "topics": ["u"], "groupId": "g" }],
          "pipelines": [{ "id": "p", "name": "p", "steps": [] }, { "id": "q-1f", "name": "Enrich", "steps": [] }],
          "routes": [{ "id": "a", "source": "k", "pipeline": "p", "condition": "true" },
                     { "id": "b", "source": "k", "pipeline": "q-1f" },
                     { "id": "c", "source": "j", "pipeline": "p" },
                     { "id": "d", "source": "k", "pipeline": "p" }]
        }"#;
        let system = load_str(json).unwrap();
        let names = system.route_names();
        assert_eq!(
            names,
            [
                "k \u{2192} p (1)",
                "k \u{2192} Enrich",
                "j \u{2192} p",
                "k \u{2192} p (2)"
            ]
        );
    }

    #[test]
    fn a_route_compile_error_names_its_route_and_its_condition_or_rule() {
        let route = Some(ItemRef {
            section: "routes",
            id: "r".into(),
        });
        let errors = validation_of(&route_json("_raw", "true"));
        assert!(
            errors.iter().any(|e| e.item == route
                && e.field == Some("condition")
                && e.rule.is_none()
                && e.message.starts_with("the condition of route k \u{2192} p: ")),
            "{errors:?}"
        );
        let errors = validation_of(&route_json("true", "_raw"));
        assert!(
            errors.iter().any(|e| e.item == route
                && e.field == Some("deliver.when")
                && e.rule == Some(1)
                && e.message.starts_with("the condition for out of route k \u{2192} p: ")),
            "{errors:?}"
        );
    }

    #[test]
    fn a_pipeline_compile_error_names_its_pipeline_function_and_step() {
        let errors = validation_of(&two_pipeline_json("1 +"));
        assert!(
            errors.iter().any(|e| e.pipeline.as_deref() == Some("second")
                && e.function == Some(FunctionId::new(1))
                && e.step.as_deref() == Some("e2")
                && e.field == Some("expr")
                && e.span.is_some()),
            "{errors:?}"
        );
    }

    #[test]
    fn an_error_in_one_pipeline_is_not_attributed_to_another() {
        // Both pipelines assign FunctionId 1 to their second step -- a bare function id would be
        // ambiguous between them without the pipeline it came from.
        let errors = validation_of(&two_pipeline_json("1 +"));
        assert!(
            errors.iter().all(|e| e.pipeline.as_deref() != Some("main")),
            "an error from `second` landed on `main`: {errors:?}"
        );
    }

    /// `main` calls `callee`, whose second step is the broken one. `expand_calls` splices `callee`'s steps into
    /// `main` before numbering, so the broken step's `FunctionId` (2: comment, then `callee`'s two steps) is a
    /// position in `main`'s expanded body, not in `callee` alone -- and it is not the position of any step `main`
    /// itself declared. Only the string id survives that expansion able to name the step correctly.
    fn call_expansion_json() -> &'static str {
        r#"{
          "version": 1,
          "sources": [{ "id": "k", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g" }],
          "routes": [{ "id": "r", "source": "k", "pipeline": "main" }],
          "pipelines": [
            {
              "id": "main", "name": "main",
              "steps": [
                { "id": "before", "type": "comment", "text": "noop" },
                { "id": "call1", "type": "call", "pipeline": "callee" },
                { "id": "after", "type": "eval", "assignments": [{ "target": "z", "expr": "1" }] }
              ]
            },
            {
              "id": "callee", "name": "callee",
              "steps": [
                { "id": "c-good", "type": "eval", "assignments": [{ "target": "a", "expr": "1" }] },
                { "id": "c-bad", "type": "eval", "assignments": [{ "target": "b", "expr": "1 +" }] }
              ]
            }
          ]
        }"#
    }

    #[test]
    fn a_compile_error_inside_an_inlined_call_names_the_callees_own_step_id() {
        let errors = validation_of(call_expansion_json());
        assert!(
            errors.iter().any(|e| e.pipeline.as_deref() == Some("main")
                && e.function == Some(FunctionId::new(2))
                && e.step.as_deref() == Some("c-bad")),
            "{errors:?}"
        );
        // Never the caller's own call step, or any other step near it -- the old positional index, read against
        // the GUI's one-id-per-`call` numbering, would have named whatever sits at position 2 there instead.
        assert!(
            errors
                .iter()
                .all(|e| e.step.as_deref() != Some("call1") && e.step.as_deref() != Some("after")),
            "{errors:?}"
        );
    }

    /// `main`: a step, then an `if` by the id `if_id` whose condition does not compile, holding one step of its own.
    fn broken_if_json(if_id: &str) -> String {
        format!(
            r#"{{
              "version": 1,
              "sources": [{{ "id": "k", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g" }}],
              "routes": [{{ "id": "r", "source": "k", "pipeline": "main" }}],
              "pipelines": [
                {{
                  "id": "main", "name": "main",
                  "steps": [
                    {{ "id": "first", "type": "eval", "assignments": [{{ "target": "a", "expr": "1" }}] }},
                    {{ "id": "{if_id}", "type": "if", "condition": "1 +",
                      "then": [{{ "id": "inner", "type": "eval", "assignments": [{{ "target": "b", "expr": "2" }}] }}] }}
                  ]
                }}
              ]
            }}"#
        )
    }

    /// A condition that does not parse, and one that parses but does not type.
    const BROKEN_CONDITIONS: [&str; 2] = ["1 +", "nosuch(a) > 1"];

    #[test]
    fn a_condition_that_does_not_compile_names_its_if() {
        for broken in BROKEN_CONDITIONS {
            let errors = validation_of(&broken_if_json("check").replace("1 +", broken));
            assert!(
                errors.iter().any(|e| e.step.as_deref() == Some("check")),
                "{broken}: {errors:?}"
            );
            assert!(
                errors.iter().all(|e| e.step.as_deref() != Some("first")),
                "{broken}: {errors:?}"
            );
        }
    }

    #[test]
    fn an_if_without_an_id_is_refused() {
        let json = broken_if_json("check")
            .replace("1 +", "a > 0")
            .replace(r#""id": "check", "#, "");
        let err = load_str(&json).unwrap_err().to_string();
        assert!(err.contains("missing field `id`"), "{err}");
    }

    /// `call_expansion_json` with every step compiling, and the call by the id `call_id` carrying `members`.
    fn call_json(call_id: &str, members: &str) -> String {
        call_expansion_json()
            .replace(
                r#""id": "call1", "type": "call","#,
                &format!(r#""id": "{call_id}", "type": "call", {members}"#),
            )
            .replace(r#""expr": "1 +""#, r#""expr": "1""#)
    }

    /// A call's filter is the call's own: an error in it names the call.
    #[test]
    fn a_filter_on_a_call_that_does_not_compile_names_the_call() {
        for broken in BROKEN_CONDITIONS {
            let errors = validation_of(&call_json("call1", &format!(r#""filter": "{broken}","#)));
            assert!(
                errors.iter().any(|e| e.step.as_deref() == Some("call1")),
                "{broken}: {errors:?}"
            );
            assert!(
                errors.iter().all(|e| e.step.as_deref() != Some("before")),
                "{broken}: {errors:?}"
            );
        }
    }

    #[test]
    fn a_call_whose_id_a_callee_step_holds_is_refused_filtered_or_not() {
        for members in ["", r#""filter": "true","#] {
            let err = load_str(&call_json("c-good", members)).unwrap_err().to_string();
            assert!(err.contains(r#"duplicate step id "c-good""#), "{members}: {err}");
        }
    }

    /// A disabled call leaves no step, and its id is a step id all the same, filtered or not.
    #[test]
    fn a_disabled_call_whose_id_another_step_holds_is_refused() {
        for members in [r#""disabled": true,"#, r#""disabled": true, "filter": "true","#] {
            let err = load_str(&call_json("after", members)).unwrap_err().to_string();
            assert!(err.contains(r#"duplicate step id "after""#), "{members}: {err}");
        }
    }

    /// Two calls are two steps: one id between them is refused, though neither leaves a step to hold it.
    #[test]
    fn two_calls_with_one_id_are_refused() {
        let json = r#"{
          "version": 1,
          "pipelines": [
            {
              "id": "main", "name": "main",
              "steps": [
                { "id": "call1", "type": "call", "pipeline": "left" },
                { "id": "call1", "type": "call", "pipeline": "right" }
              ]
            },
            {
              "id": "left", "name": "left",
              "steps": [{ "id": "l", "type": "eval", "assignments": [{ "target": "a", "expr": "1" }] }]
            },
            {
              "id": "right", "name": "right",
              "steps": [{ "id": "r", "type": "eval", "assignments": [{ "target": "b", "expr": "1" }] }]
            }
          ]
        }"#;
        let err = load_str(json).unwrap_err().to_string();
        assert!(err.contains(r#"duplicate step id "call1""#), "{err}");
    }

    /// Pipelines calling the next twice over double at every level. The repeated step ids are refused before the
    /// copies are made, so thirty levels cost thirty refusal checks and not a billion steps.
    #[test]
    fn a_doubling_call_chain_is_refused_before_it_is_copied() {
        let last = 30;
        let pipelines: Vec<String> = (0..=last)
            .map(|n| {
                let steps = if n == last {
                    r#"[{ "id": "leaf", "type": "eval", "assignments": [{ "target": "a", "expr": "1" }] }]"#.to_string()
                } else {
                    format!(
                        r#"[{{ "id": "c{n}a", "type": "call", "pipeline": "p{next}" }},
                            {{ "id": "c{n}b", "type": "call", "pipeline": "p{next}" }}]"#,
                        next = n + 1
                    )
                };
                format!(r#"{{ "id": "p{n}", "name": "p{n}", "steps": {steps} }}"#)
            })
            .collect();
        let json = format!(r#"{{ "version": 1, "pipelines": [{}] }}"#, pipelines.join(","));
        let started = std::time::Instant::now();
        let err = load_str(&json).unwrap_err().to_string();
        assert!(err.contains("duplicate step id"), "{err}");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "took {:?}",
            started.elapsed()
        );
    }

    /// A filtered call's guard is the call's own step: it takes the call's id in document order, before the callee's
    /// steps. An unfiltered call leaves no step, so its id takes no place.
    #[test]
    fn a_filtered_calls_guard_takes_the_calls_place_among_the_step_ids() {
        let filtered = load_str(&call_json("call1", r#""filter": "true","#)).unwrap();
        assert_eq!(
            filtered.pipelines[0].step_ids.as_slice(),
            ["before", "call1", "c-good", "c-bad", "after"]
        );
        let plain = load_str(&call_json("call1", "")).unwrap();
        assert_eq!(
            plain.pipelines[0].step_ids.as_slice(),
            ["before", "c-good", "c-bad", "after"]
        );
    }

    /// An `if`'s id is a step id like any other: it takes its place in document order, before its branches, and
    /// must not repeat one.
    #[test]
    fn an_if_id_is_a_step_id() {
        let good = broken_if_json("check").replace("1 +", "a > 0");
        let system = load_str(&good).unwrap();
        assert_eq!(system.pipelines[0].step_ids.as_slice(), ["first", "check", "inner"]);

        let repeated = broken_if_json("first").replace("1 +", "a > 0");
        let err = load_str(&repeated).unwrap_err().to_string();
        assert!(err.contains("duplicate step id"), "{err}");
    }

    #[test]
    fn step_id_for_resolves_none_rather_than_panicking_out_of_range() {
        let system = load_str(example_json()).unwrap();
        assert_eq!(system.step_id_for(None, Some(FunctionId::new(0))), None);
        assert_eq!(system.step_id_for(Some(0), None), None);
        assert_eq!(system.step_id_for(Some(0), Some(FunctionId::new(u32::MAX))), None);
        assert_eq!(system.step_id_for(Some(usize::MAX), Some(FunctionId::new(0))), None);
    }

    /// A blank assignment is a structural error -- caught before compilation, unlike the call-inlining case above --
    /// but it names a real step directly, so it is attributed too. Not every structural problem can be: a duplicate
    /// id or an unknown reference has no single step to point at, and those still carry none.
    #[test]
    fn a_blank_assignment_is_attributed_though_it_is_a_structural_error() {
        let json = r#"{
          "version": 1,
          "pipelines": [{
            "id": "p", "name": "p",
            "steps": [
              { "id": "e", "type": "eval", "assignments": [{ "target": "", "expr": "1" }] }
            ]
          }]
        }"#;
        let file: FileConfig = serde_json::from_str(json).unwrap();
        let errors = validation_errors(file);
        assert!(
            errors.iter().any(|e| e.pipeline.as_deref() == Some("p")
                && e.function.is_none()
                && e.step.as_deref() == Some("e")
                && e.contains("no target field")),
            "{errors:?}"
        );
    }

    #[test]
    fn a_buffer_its_codecs_outgrow_saves_and_loads() {
        let json = serde_json::json!({
            "version": CURRENT_VERSION,
            "sources": [{"id": "s", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g"}],
            "destinations": [{"id": "lake", "type": "s3", "bucket": "logs", "region": "us-east-1",
                              "format": "ndjson", "compression": "zstd", "compressionLevel": 22}],
            "pipelines": [{"id": "p", "name": "p", "steps": []}],
            "routes": [{"id": "r", "source": "s", "pipeline": "p", "deliver": [{"to": ["lake"]}]}],
        });
        let file: FileConfig = serde_json::from_value(json).unwrap();
        assert_eq!(validation_errors(file.clone()), []);
        assert!(validate(file, &load::DeclaredAt::new()).is_ok());
    }

    /// A bundle saved before the worker sized every buffer and fetch loads without them; one of this version that
    /// names either is refused, as any unknown field is.
    #[test]
    fn only_a_version_4_bundle_may_name_buffer_or_fetch_bytes() {
        let bundle = |version: u32| {
            serde_json::json!({
                "version": version,
                "sources": [{"id": "s", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g",
                             "fetchBytes": "128 MiB"}],
                "destinations": [{"id": "es", "type": "elasticsearch", "url": "http://es:9200", "defaultIndex": "i",
                                  "bufferBytes": "1 GiB"}],
                "pipelines": [{"id": "p", "name": "p", "steps": []}],
                "routes": [{"id": "r", "source": "s", "pipeline": "p", "deliver": [{"to": ["es"]}]}],
            })
            .to_string()
        };
        let system = load_str(&bundle(4)).expect("a version 4 bundle loads");
        let crate::io::settings::SourceKind::Kafka(k) = &system.topology.sources[0].kind else {
            panic!("a Kafka source")
        };
        assert_eq!(k.fetch_bytes, crate::io::settings::DEFAULT_FETCH_BYTES);
        let refused = load_str(&bundle(CURRENT_VERSION)).expect_err("this version names neither");
        assert!(refused.to_string().contains("unknown field"), "{refused}");
    }

    /// A bundle whose two pipelines set `fields` and write the `es` destination with `extra` settings.
    fn creating(extra: &str, first: &str, second: &str) -> String {
        format!(
            r#"{{
              "version": 1,
              "sources": [{{ "id": "k", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g" }}],
              "schemas": [{{ "id": "net", "title": "Net", "fields": [
                {{ "field": "client", "type": "str", "elasticsearch": {{ "type": "ip" }} }},
                {{ "field": "host.ip", "type": "str", "elasticsearch": {{ "type": "ip" }} }}] }}],
              "destinations": [{{ "id": "es", "type": "elasticsearch", "url": "http://es:9200", "defaultIndex": "i"{extra} }}],
              "pipelines": [
                {{ "id": "p", "name": "p", "produces": ["net"], "steps": [{{ "id": "s", "type": "code", "body": {first:?} }}] }},
                {{ "id": "q", "name": "q", "steps": [{{ "id": "s", "type": "code", "body": {second:?} }}] }}],
              "routes": [
                {{ "id": "r", "source": "k", "pipeline": "p", "deliver": [{{ "to": ["es"] }}] }},
                {{ "id": "t", "source": "k", "pipeline": "q", "deliver": [{{ "to": ["es"] }}] }}]
            }}"#
        )
    }

    /// A table's columns take the descriptions its route's pipeline gives, then those in the schemas it produces, in the
    /// order it lists them.
    #[test]
    fn a_table_destinations_records_carry_the_schemas_of_their_pipeline() {
        let field = |description: &str| serde_json::json!({ "field": "a", "type": "str", "description": description });
        let own = "$.a = \"1\"; __destination.columnDescriptions = { a: \"its own\" };";
        let json = serde_json::json!({
            "version": CURRENT_VERSION,
            "sources": [{"id": "s", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g"}],
            "schemas": [{"id": "x", "title": "X", "fields": [field("of x")]},
                        {"id": "y", "title": "Y", "fields": [field("of y")]}],
            "destinations": [{"id": "lake", "type": "iceberg", "catalog": "http://c:8181", "namespace": "db", "table": "t"}],
            "pipelines": [
                {"id": "p", "name": "p", "produces": ["y", "x"], "steps": [{"id": "e", "type": "code", "body": "$.a = \"1\";"}]},
                {"id": "q", "name": "q", "steps": [{"id": "e", "type": "code", "body": "$.a = \"1\";"}]},
                {"id": "o", "name": "o", "produces": ["x"], "steps": [{"id": "e", "type": "code", "body": own}]}],
            "routes": [{"id": "u", "source": "s", "pipeline": "o", "deliver": [{"to": ["lake"]}]},
                       {"id": "r", "source": "s", "pipeline": "p", "deliver": [{"to": ["lake"]}]},
                       {"id": "t", "source": "s", "pipeline": "q", "deliver": [{"to": ["lake"]}]}],
        });
        let compiled = load_str(&json.to_string()).unwrap().compile_topology().unwrap();
        let records = compiled.records.values().next().expect("the one destination's");
        let of = |route| crate::io::table::comment(&records[&RecordOf::Route(route)].schemas, "a");
        assert_eq!(
            [of(0), of(1), of(2)],
            [Some("its own".into()), Some("of y".into()), None]
        );
    }

    const TIMED: &str = r#"$["@timestamp"] = now();"#;

    #[test]
    fn a_destination_that_creates_data_streams_maps_each_pipelines_records() {
        let first = format!(r#"{TIMED} $.client = "10.0.0.1"; $["host.ip"] = "10.0.0.2";"#);
        let second = format!("{TIMED} $.took = 1;");
        let compiled = load_str(&creating(r#", "autoCreate": true"#, &first, &second))
            .unwrap()
            .compile_topology()
            .unwrap();
        let mappings = compiled.mappings.values().next().expect("the one destination's");
        let [of_first, of_second] = [0, 1].map(|route| &mappings[&RecordOf::Route(route)]);
        assert_eq!(of_first["client"]["type"], "ip", "the type its schema gives");
        let host = &of_first["host"]["properties"];
        assert_eq!(
            host["ip"]["type"], "ip",
            "also where the record has `host.ip` as one key"
        );
        assert!(of_second.contains_key("took") && !of_first.contains_key("took"));

        let off = load_str(&creating("", &first, &second))
            .unwrap()
            .compile_topology()
            .unwrap();
        assert!(off.mappings.is_empty());
    }

    #[test]
    fn a_save_refuses_a_pipeline_with_no_time_where_data_streams_are_created() {
        let compiled = |extra: &str| {
            load_str(&creating(extra, TIMED, "$.took = 1;"))
                .unwrap()
                .compile_topology()
        };
        assert!(compiled("").is_ok(), "an index needs no time");
        let errors = compiled(r#", "autoCreate": true"#).unwrap_err();
        assert!(
            errors.len() == 1
                && errors[0].message.contains("`@timestamp`, and pipeline `q` gives none")
                && errors[0].field == Some("autoCreate"),
            "{errors:?}"
        );
    }

    /// The group's answers send on records no pipeline ran on, with the fields their source gives.
    #[test]
    fn data_streams_are_mapped_for_the_records_no_pipeline_ran_on() {
        let answers = r#""exceptions": {"kinds": {"Unmatched": {"deliver": ["es"]}}}, "version": 1"#;
        let compiled = |first: &str, extra: &str| {
            let bundle = creating(extra, first, TIMED).replacen(r#""version": 1"#, answers, 1);
            load_str(&bundle).unwrap().compile_topology()
        };
        assert!(compiled(TIMED, "").is_ok(), "an index needs no time");
        let errors = compiled(TIMED, r#", "autoCreate": true"#).unwrap_err();
        assert!(
            errors.len() == 1 && errors[0].message.contains("`@timestamp`, and source `k`"),
            "{errors:?}"
        );
    }
}
