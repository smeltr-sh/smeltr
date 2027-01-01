//! What a change to one object of a branch reaches, in every group that runs it: the blast radius an editor
//! shows before anything changes (user story A5). Answered from the bundles alone, so an object mid-edit that does
//! not compile still answers.
//!
//! A group runs its own objects merged with `shared/`'s, so an object is linked within that merge
//! ([`super::map::merged_file`]). An object `shared/` declares runs in every group, and is answered across all of
//! them; each object it links to is named with the area that declares it, since two groups may each
//! declare their own object under one id.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use serde::Serialize;

use crate::config_file::{self, DestinationKindDto, FileConfig, Kind, Links, Object};
use crate::heartbeat::CaptureColumn;
use crate::io::iceberg::{metadata::Transform, transform::partition_term};
use crate::worker::capture::rows;

use super::map::{GroupBundle, merged_file};

/// One object linked to the one asked about.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, schemars::JsonSchema)]
struct Connected {
    kind: Kind,
    id: String,
    /// The group that declares it, or `shared`.
    area: String,
}

/// What a change to one object reaches, and the groups that run it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ObjectConnections {
    /// What it holds a contract with on fields, though upstream ([`config_file::Connections::upstream`]).
    upstream: Vec<Connected>,
    downstream: Vec<Connected>,
    /// The groups that run it: its own, or every one for an object `shared/` declares, since each group runs all of
    /// `shared/` merged with its own.
    pub groups: Vec<String>,
    /// Of `groups`, those whose map draws it: every one for a source or destination, and for a pipeline those where
    /// a route runs it directly ([`super::map`]'s module doc).
    pub drawn_in: Vec<String>,
    /// Whether any destination in `downstream` is an Iceberg one.
    iceberg: bool,
    /// Whether any destination in `downstream` is a Delta one.
    delta: bool,
    /// Whether any Iceberg or Delta destination in `downstream` has no default sort order.
    unsorted_table: bool,
    /// The Iceberg and Delta destinations in `downstream`, by each column that partitions the tables they create by its
    /// own value (`partition_columns`).
    partitioned_by: BTreeMap<String, BTreeSet<String>>,
    /// Whether any destination in `downstream` creates Elasticsearch data streams.
    data_streams: bool,
    /// Whether any destination in `downstream` writes each field as a column, so a null field keeps its column.
    writes_columns: bool,
    /// The columns that a capture of each source in `upstream` has. Sources that give the same columns share one entry.
    #[serde(skip)]
    pub(crate) source_columns: Vec<Vec<CaptureColumn>>,
}

/// `object` as `groups` run it. `groups` holds the declaring group alone for a group's own object, and every group the
/// caller may see for one `shared/` declares; each group's bundle is its own, unmerged.
pub fn of(shared: &config_file::RawBundle, groups: &[GroupBundle], object: &Object) -> ObjectConnections {
    let (mut upstream, mut downstream) = (BTreeSet::new(), BTreeSet::new());
    let mut answer = ObjectConnections::default();
    for group in groups {
        let file = merged_file(shared, &group.raw, &group.id);
        let links = Links::of(&file);
        let found = links.connections(object);
        let named = |o: Object| Connected {
            area: if declares(&shared.file, o.kind).contains(o.id.as_str()) {
                config_file::SHARED_DIR.to_string()
            } else {
                group.id.clone()
            },
            kind: o.kind,
            id: o.id,
        };
        for d in &file.destinations {
            if found.downstream.contains(&Object::new(Kind::Destination, &d.id)) {
                answer.iceberg |= matches!(d.kind, DestinationKindDto::Iceberg(_));
                answer.delta |= matches!(d.kind, DestinationKindDto::Delta(_));
                answer.unsorted_table |= match &d.kind {
                    DestinationKindDto::Iceberg(table) => table.sort_order.is_empty(),
                    DestinationKindDto::Delta(table) => table.sort_order.is_empty(),
                    _ => false,
                };
                for column in partition_columns(&d.kind) {
                    answer.partitioned_by.entry(column).or_default().insert(d.id.clone());
                }
                answer.data_streams |= matches!(&d.kind, DestinationKindDto::Elasticsearch(e) if e.auto_create);
                answer.writes_columns |= d.kind.writes_columns();
            }
        }
        for s in &file.sources {
            let columns = rows::source_columns(&s.kind.meta());
            if found.upstream.contains(&Object::new(Kind::Source, &s.id)) && !answer.source_columns.contains(&columns) {
                answer.source_columns.push(columns);
            }
        }
        upstream.extend(found.upstream.into_iter().map(named));
        downstream.extend(found.downstream.into_iter().map(named));
        answer.groups.push(group.id.clone());
        let drawn = match object.kind {
            Kind::Source | Kind::Destination => true,
            Kind::Pipeline => links.routes.iter().any(|r| r.pipeline == object.id),
            _ => false,
        };
        if drawn {
            answer.drawn_in.push(group.id.clone());
        }
    }
    answer.upstream = upstream.into_iter().collect();
    answer.downstream = downstream.into_iter().collect();
    answer
}

/// The columns whose own values partition a table that a destination of `kind` creates. An Iceberg term with a
/// transform, such as `day(ts)`, names none, because one of its partitions can have many values of its column.
fn partition_columns(kind: &DestinationKindDto) -> Vec<String> {
    match kind {
        DestinationKindDto::Iceberg(i) if i.settings.auto_create => (i.partition_by.iter())
            .filter_map(|term| match partition_term(term) {
                Ok((Transform::Identity, path)) => Some(path.join(".")),
                _ => None,
            })
            .collect(),
        DestinationKindDto::Delta(d) if d.settings.auto_create => d.partition_by.clone(),
        _ => Vec::new(),
    }
}

/// The ids `file` declares of `kind`.
fn declares(file: &FileConfig, kind: Kind) -> HashSet<&str> {
    match kind {
        Kind::Source => file.sources.iter().map(|o| o.id.as_str()).collect(),
        Kind::Route => file.routes.iter().map(|o| o.id.as_str()).collect(),
        Kind::Pipeline => file.pipelines.iter().map(|o| o.id.as_str()).collect(),
        Kind::Destination => file.destinations.iter().map(|o| o.id.as_str()).collect(),
        Kind::LookupTable => file.lookup_tables.iter().map(|o| o.id.as_str()).collect(),
        Kind::GrokPattern => file.grok_patterns.iter().map(|o| o.id.as_str()).collect(),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::config_file::{BundleAt, RawBundle};

    fn raw(file: serde_json::Value) -> RawBundle {
        RawBundle::current(serde_json::from_value(file).unwrap())
    }

    fn group(id: &str, file: serde_json::Value) -> GroupBundle {
        GroupBundle {
            id: id.to_string(),
            raw: raw(file),
            at: BundleAt::Dir(std::env::temp_dir()),
        }
    }

    fn kafka_dest(id: &str) -> serde_json::Value {
        json!({"id": id, "type": "kafka", "brokers": "b:9092", "defaultTopic": id})
    }

    /// `shared/` declares one pipeline; `edge` runs it to its own destination, `core` runs nothing of it.
    fn fleet() -> (RawBundle, Vec<GroupBundle>) {
        let shared = raw(
            json!({"version": 1, "pipelines": [{"id": "normalize", "name": "n", "steps": []}],
                                "destinations": [kafka_dest("lake")]}),
        );
        let edge = group(
            "edge",
            json!({"version": 1,
            "sources": [{"id": "fw", "type": "kafka", "brokers": "b:9092", "topics": ["fw"], "groupId": "g"}],
            "routes": [{"id": "r", "source": "fw", "pipeline": "normalize", "deliver": [{"to": ["lake"]}]}]}),
        );
        let core = group("core", json!({"version": 1, "destinations": [kafka_dest("es")]}));
        (shared, vec![edge, core])
    }

    fn connected(kind: Kind, id: &str, area: &str) -> Connected {
        Connected {
            kind,
            id: id.to_string(),
            area: area.to_string(),
        }
    }

    #[test]
    fn a_shared_object_runs_in_every_group_and_is_drawn_where_routed() {
        let (shared, groups) = fleet();
        let found = of(&shared, &groups, &Object::new(Kind::Pipeline, "normalize"));
        assert_eq!(found.groups, vec!["edge", "core"]);
        assert_eq!(found.drawn_in, vec!["edge"]);
        assert_eq!(found.upstream, vec![connected(Kind::Source, "fw", "edge")]);
        assert_eq!(
            found.downstream,
            vec![
                connected(Kind::Route, "r", "edge"),
                connected(Kind::Destination, "lake", "shared")
            ]
        );
    }

    #[test]
    fn a_groups_own_object_is_answered_in_its_group_even_unlinked() {
        let (shared, groups) = fleet();
        let core: Vec<_> = groups.into_iter().filter(|g| g.id == "core").collect();
        let found = of(&shared, &core, &Object::new(Kind::Destination, "es"));
        assert_eq!(
            found,
            ObjectConnections {
                groups: vec!["core".into()],
                drawn_in: vec!["core".into()],
                ..Default::default()
            }
        );
    }

    #[test]
    fn a_pipeline_reaches_iceberg_or_delta_where_any_group_routes_it_there() {
        let normalize = Object::new(Kind::Pipeline, "normalize");
        let iceberg = json!({"id": "tables", "type": "iceberg", "catalog": "https://catalog.example/api",
            "namespace": "logs", "table": "events"});
        let delta = json!({"id": "tables", "type": "delta", "location": "s3://lake/events", "region": "us-east-1"});
        for (tables, reached) in [(iceberg, (true, false)), (delta, (false, true))] {
            let (shared, mut groups) = fleet();
            let reaches = |groups: &[_]| {
                let found = of(&shared, groups, &normalize);
                (found.iceberg, found.delta)
            };
            assert_eq!(reaches(&groups), (false, false));
            groups.push(group("idle", json!({"version": 1, "destinations": [tables]})));
            assert_eq!(reaches(&groups), (false, false));
            groups.push(group(
                "lab",
                json!({"version": 1, "destinations": [tables],
                "sources": [{"id": "fw", "type": "kafka", "brokers": "b:9092", "topics": ["fw"], "groupId": "g"}],
                "routes": [{"id": "r", "source": "fw", "pipeline": "normalize", "deliver": [{"to": ["tables"]}]}]}),
            ));
            assert_eq!(reaches(&groups), reached);
        }
    }

    #[test]
    fn a_pipeline_reaches_an_unsorted_table_where_a_table_destination_has_no_default_sort_order() {
        let normalize = Object::new(Kind::Pipeline, "normalize");
        let iceberg = |id: &str, order: serde_json::Value| {
            json!({"id": id, "type": "iceberg", "catalog": "https://catalog.example/api", "namespace": "logs",
                "table": id, "sortOrder": order})
        };
        let delta = |id: &str, order: serde_json::Value| {
            json!({"id": id, "type": "delta", "location": format!("s3://lake/{id}"), "region": "us-east-1",
                "sortOrder": order})
        };
        for (destinations, unsorted) in [
            ([iceberg("a", json!([])), iceberg("b", json!(["host"]))], true),
            ([iceberg("a", json!(["host"])), delta("b", json!([]))], true),
            ([iceberg("a", json!(["host"])), delta("b", json!(["host"]))], false),
            ([kafka_dest("a"), delta("b", json!(["host"]))], false),
        ] {
            let (shared, mut groups) = fleet();
            groups.push(group(
                "lab",
                json!({"version": 1, "destinations": destinations,
                "sources": [{"id": "fw", "type": "kafka", "brokers": "b:9092", "topics": ["fw"], "groupId": "g"}],
                "routes": [{"id": "r", "source": "fw", "pipeline": "normalize", "deliver": [{"to": ["a", "b"]}]}]}),
            ));
            let found = of(&shared, &groups, &normalize);
            assert_eq!(found.unsorted_table, unsorted, "{destinations:?}");
        }
    }

    #[test]
    fn a_pipeline_reaches_a_destination_that_writes_columns_by_its_type_and_format() {
        let normalize = Object::new(Kind::Pipeline, "normalize");
        let s3 =
            |format: &str| json!({"id": "a", "type": "s3", "bucket": "b", "region": "us-east-1", "format": format});
        let sftp = |format: &str| json!({"id": "a", "type": "sftp", "host": "h", "hostKey": "ssh-ed25519 AAAA", "username": "u", "format": format});
        let mut avro_topic = kafka_dest("a");
        avro_topic["format"] = json!("avro");
        for (destination, columns) in [
            (s3("parquet"), true),
            (s3("avro"), true),
            (sftp("csv"), true),
            (avro_topic, true),
            (
                json!({"id": "a", "type": "delta", "location": "s3://lake/a", "region": "us-east-1"}),
                true,
            ),
            (s3("ndjson"), false),
            (sftp("json"), false),
            (s3("text"), false),
            (kafka_dest("a"), false),
        ] {
            let (shared, mut groups) = fleet();
            groups.push(group(
                "lab",
                json!({"version": 1, "destinations": [destination, kafka_dest("b")],
                "sources": [{"id": "fw", "type": "kafka", "brokers": "b:9092", "topics": ["fw"], "groupId": "g"}],
                "routes": [{"id": "r", "source": "fw", "pipeline": "normalize", "deliver": [{"to": ["a", "b"]}]}]}),
            ));
            let found = of(&shared, &groups, &normalize);
            assert_eq!(found.writes_columns, columns, "{destination}");
        }
    }

    #[test]
    fn a_pipeline_reaches_the_columns_whose_values_partition_its_tables() {
        let (shared, mut groups) = fleet();
        let iceberg = json!({"id": "ice", "type": "iceberg", "catalog": "https://catalog.example/api",
            "namespace": "logs", "table": "events",
            "partitionBy": ["host", " http.host ", "day(ts)", "bucket(16, id)", "truncate(4, name)"]});
        let delta = json!({"id": "lake", "type": "delta", "location": "s3://lake/events", "region": "us-east-1",
            "partitionBy": ["host", "day"]});
        let mut creates_none = [&iceberg, &delta].map(|d| d.clone());
        for (destination, id) in creates_none.iter_mut().zip(["ice-made", "lake-made"]) {
            destination["id"] = json!(id);
            destination["autoCreate"] = json!(false);
        }
        let [ice_made, lake_made] = creates_none;
        let unreached = json!({"id": "other", "type": "delta", "location": "s3://lake/other", "region": "us-east-1",
            "partitionBy": ["user"]});
        groups.push(group(
            "lab",
            json!({"version": 1, "destinations": [iceberg, delta, ice_made, lake_made, unreached],
            "sources": [{"id": "fw", "type": "kafka", "brokers": "b:9092", "topics": ["fw"], "groupId": "g"}],
            "routes": [{"id": "r", "source": "fw", "pipeline": "normalize",
                "deliver": [{"to": ["ice", "lake", "ice-made", "lake-made"]}]}]}),
        ));
        let found = of(&shared, &groups, &Object::new(Kind::Pipeline, "normalize"));
        assert_eq!(
            json!(found.partitioned_by),
            json!({"host": ["ice", "lake"], "http.host": ["ice"], "day": ["lake"]})
        );
    }

    #[test]
    fn a_pipeline_reaches_data_streams_where_its_destination_creates_them() {
        let normalize = Object::new(Kind::Pipeline, "normalize");
        for creates in [false, true] {
            let (shared, mut groups) = fleet();
            groups.push(group(
                "lab",
                json!({"version": 1, "destinations": [{"id": "es", "type": "elasticsearch", "url": "https://es:9200",
                    "defaultIndex": "logs", "autoCreate": creates}],
                "sources": [{"id": "fw", "type": "kafka", "brokers": "b:9092", "topics": ["fw"], "groupId": "g"}],
                "routes": [{"id": "r", "source": "fw", "pipeline": "normalize", "deliver": [{"to": ["es"]}]}]}),
            ));
            assert_eq!(of(&shared, &groups, &normalize).data_streams, creates);
        }
    }
}
