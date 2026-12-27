//! A schema is a contract on a pipeline's rows: a table of fields, each a path from the record's root, the type it
//! must hold, how much a row is asked to hold it (`Requirement`), and what it means. A bundle declares its schemas as such tables
//! (`SchemaDto`), and `json_schema` reads one from JSON Schema and writes one as it. A pipeline names the schemas it
//! produces, and `check` holds the type of its record (`plan::dictionary`) to them.
//!
//! A field's path spells its keys with dots, as a parser declares a nested field and as `io::avro::fields_of` names
//! one, so a key holding a dot is no schema's to name. A type is spelled as a declaration spells one, so a schema, a
//! parser and a declaration read the same.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use crate::config_file::{Requirement, SchemaDto, SchemaFieldDto};
use crate::core::column::DataType;

pub(crate) mod csv;
pub(crate) mod ecs;
pub(crate) mod json_schema;
pub mod ocsf;
pub(crate) mod otlp;
pub(crate) mod standard;

/// The type a common name for one means, as a schema spells it: what a database, a spreadsheet or a standard calls a
/// type, matched without regard to case. Each reader takes what is its own first, then this.
fn named(name: &str) -> Option<&'static str> {
    Some(match name.trim().to_ascii_lowercase().as_str() {
        "str" | "string" | "text" | "varchar" | "char" | "keyword" => "str",
        "i64" | "int" | "integer" | "long" | "bigint" | "smallint" | "tinyint" | "short" | "byte" | "unsigned_long" => {
            "i64"
        }
        "f64" | "float" | "double" | "number" | "decimal" | "real" | "half_float" | "scaled_float" => "f64",
        "bool" | "boolean" => "bool",
        "datetime" | "date" | "timestamp" | "date_nanos" => "datetime",
        "duration" => "duration",
        "bytes" | "binary" => "bytes",
        "object" | "json" | "map" | "struct" => "{...}",
        "variant" | "any" => "variant",
        _ => return None,
    })
}

/// `value` as a field's example: a string as it is, any other value as its JSON.
fn example_of(value: Option<&serde_json::Value>) -> String {
    match value {
        None | Some(serde_json::Value::Null) => String::new(),
        Some(serde_json::Value::String(s)) => s.clone(),
        Some(other) => other.to_string(),
    }
}

/// The most bytes the fields a reader makes from a file may hold on the leader. A file names one object from many
/// places, and each place copies its fields, so a short file can make more than the leader has room for.
pub(crate) const MOST_SCHEMA_BYTES: usize = 1 << 30;

/// The fields a reader makes from a file, and how many more bytes they may hold.
struct Fields {
    fields: Vec<SchemaFieldDto>,
    left: usize,
    refusal: String,
}

impl Fields {
    /// No fields yet. A push past `most` bytes is refused with `refusal`.
    fn new(most: usize, refusal: String) -> Self {
        Fields {
            fields: Vec::new(),
            left: most,
            refusal,
        }
    }

    fn push(&mut self, row: SchemaFieldDto) -> Result<(), String> {
        let bytes =
            size_of::<SchemaFieldDto>() + row.field.len() + row.ty.len() + row.description.len() + row.example.len();
        self.left = self.left.checked_sub(bytes).ok_or_else(|| self.refusal.clone())?;
        self.fields.push(row);
        Ok(())
    }
}

/// One contract, by its id in the bundle.
#[derive(Debug)]
pub struct Schema {
    pub(crate) id: String,
    pub(crate) title: String,
    description: String,
    /// In the table's order.
    pub fields: Vec<Field>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Field {
    /// Its keys from the record's root, dotted.
    pub(crate) path: String,
    /// What the field must hold. An object type holds any object: its fields are rows of their own, under its path.
    ty: DataType,
    requirement: Requirement,
    description: String,
    /// A value it may hold, as text.
    example: String,
    /// How it maps in an Elasticsearch index, over the mapping its type has (`io::elastic_mapping`).
    pub(crate) elasticsearch: Option<serde_json::Map<String, serde_json::Value>>,
}

impl Field {
    /// The field's keys from the record's root.
    pub(crate) fn keys(&self) -> Vec<String> {
        self.path.split('.').map(str::to_string).collect()
    }
}

impl Schema {
    /// The descriptions a pipeline gives its own fields, by path. It requires nothing of the record.
    pub(crate) fn of_descriptions<'d>(descriptions: impl Iterator<Item = (&'d String, &'d String)>) -> Schema {
        let fields = descriptions.map(|(path, description)| Field {
            path: path.clone(),
            ty: DataType::Variant,
            requirement: Requirement::Optional,
            description: description.clone(),
            example: String::new(),
            elasticsearch: None,
        });
        Schema {
            id: String::new(),
            title: String::new(),
            description: String::new(),
            fields: fields.collect(),
        }
    }
}

/// The schema `dto` declares. A path listed twice, a type that does not read, and a field under one that holds no
/// object are refused.
pub(crate) fn read(dto: &SchemaDto) -> Result<Schema, String> {
    let mut fields: Vec<Field> = Vec::with_capacity(dto.fields.len());
    // By path, so a schema of thousands of rows reads in one pass rather than a search of every row for each.
    let mut by_path: std::collections::HashMap<&str, usize> =
        std::collections::HashMap::with_capacity(dto.fields.len());
    for row in &dto.fields {
        if row.field.is_empty() || row.field.split('.').any(str::is_empty) {
            return Err(format!("`{}` is no field path: keys, dotted", row.field));
        }
        if by_path.insert(&row.field, fields.len()).is_some() {
            return Err(format!("`{}` is listed twice", row.field));
        }
        let ty = crate::expr::parse::parse_type(&row.ty)
            .map_err(|e| format!("`{}`: `{}` is no type: {}", row.field, row.ty, e.message))?;
        if let Some(refusal) =
            (row.elasticsearch.as_ref()).and_then(|said| crate::io::elastic_mapping::refusal(&ty, said))
        {
            return Err(format!("`{}`: {refusal}", row.field));
        }
        fields.push(Field {
            path: row.field.clone(),
            ty,
            requirement: row.requirement,
            description: row.description.clone(),
            example: row.example.clone(),
            elasticsearch: row.elasticsearch.clone(),
        });
    }
    for f in &fields {
        let mut keys = f.keys();
        while keys.pop().is_some() && !keys.is_empty() {
            let above = keys.join(".");
            if let Some(parent) = by_path.get(above.as_str()).map(|&i| &fields[i])
                && !holds_an_object(&parent.ty)
            {
                return Err(format!(
                    "`{}` is under `{above}`, which is {}",
                    f.path,
                    parent.ty.spell()
                ));
            }
        }
    }
    Ok(Schema {
        id: dto.id.clone(),
        title: if dto.title.is_empty() {
            dto.id.clone()
        } else {
            dto.title.clone()
        },
        description: dto.description.clone(),
        fields,
    })
}

/// Whether a value of `ty` is an object, or an array of them, so fields may sit under it.
fn holds_an_object(ty: &DataType) -> bool {
    match ty {
        DataType::Struct(..) => true,
        DataType::Array(e) => holds_an_object(e),
        _ => false,
    }
}

/// Whether a value of type `ty` keeps the contract `wants`. A value whose type only the row knows keeps any; an
/// object keeps any object type, since its fields are contracts of their own; an `i64` keeps `f64`, as it widens.
fn holds(wants: &DataType, ty: &DataType) -> bool {
    use DataType as T;
    match (wants, ty) {
        (_, T::Null | T::Variant) | (T::Variant, _) => true,
        (T::Struct(..), T::Struct(..)) => true,
        (T::Array(w), T::Array(t)) => holds(w, t),
        (T::F64, T::I64) => true,
        _ => wants == ty,
    }
}

/// A field of a record that breaks a schema.
#[derive(Clone, Debug, PartialEq)]
pub struct Finding {
    /// The field's keys from the record's root.
    keys: Vec<String>,
    /// The schema's id.
    schema: String,
    misfit: Misfit,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Misfit {
    /// The field's type is not one the schema's holds.
    Type {
        ty: DataType,
        /// What the schema has it as, spelled as a declaration is.
        wants: String,
    },
    /// The schema requires the field, and the record does not have it.
    Missing,
    /// The schema recommends the field, and the record does not have it. It never breaks the schema: it is told,
    /// and not counted with what does.
    Recommended,
}

impl Misfit {}

impl Finding {
    /// The field's path as the pipeline editor shows it.
    fn path(&self) -> String {
        self.keys.join(".")
    }
}

impl Schema {
    /// The record type of the rows that fit the schema: each field at its path, a field under an array in each of its
    /// elements, and a key only the fields under it name as an object of those.
    pub(crate) fn record_type(&self) -> DataType {
        self.tree().object_type()
    }

    /// The schema's fields as a tree, a node per key, in the schema's order.
    fn tree(&self) -> Node<'_> {
        let mut root = Node::default();
        for f in &self.fields {
            root.insert(&f.keys(), f);
        }
        root
    }
}

/// A key of a schema's tree (`Schema::tree`): the field the schema declares there, if any, and the keys under it.
#[derive(Default)]
struct Node<'s> {
    field: Option<&'s Field>,
    children: Vec<(String, Node<'s>)>,
}

impl<'s> Node<'s> {
    fn insert(&mut self, keys: &[String], field: &'s Field) {
        let Some((key, rest)) = keys.split_first() else {
            self.field = Some(field);
            return;
        };
        let child = match self.children.iter().position(|(k, _)| k == key) {
            Some(i) => &mut self.children[i].1,
            None => {
                self.children.push((key.clone(), Node::default()));
                &mut self.children.last_mut().expect("just pushed").1
            }
        };
        child.insert(rest, field);
    }

    /// The node as the object its children are the fields of.
    fn object_type(&self) -> DataType {
        let fields = (self.children.iter()).map(|(key, child)| (key.clone(), child.value_type()));
        DataType::Struct(fields.collect(), true)
    }

    /// The node's own type: its field's, with its children as the fields of the object it holds.
    fn value_type(&self) -> DataType {
        match self.field.map(|f| &f.ty) {
            // A key only children name is an object.
            None => self.object_type(),
            Some(ty) => self.type_as(ty),
        }
    }

    fn type_as(&self, ty: &DataType) -> DataType {
        match ty {
            DataType::Struct(..) => self.object_type(),
            DataType::Array(element) => DataType::Array(Box::new(self.type_as(element))),
            other => other.clone(),
        }
    }
}

/// What a record has at each path. An array's elements sit at the array's path, so a field under it is each
/// element's.
struct Shape<'r> {
    root: &'r DataType,
    at: HashMap<Vec<String>, &'r DataType>,
}

impl<'r> Shape<'r> {
    fn of(record: &'r DataType) -> Shape<'r> {
        let mut shape = Shape {
            root: record,
            at: HashMap::new(),
        };
        shape.walk(record, &mut Vec::new());
        shape
    }

    fn walk(&mut self, ty: &'r DataType, keys: &mut Vec<String>) {
        if !keys.is_empty() {
            self.at.insert(keys.clone(), ty);
        }
        if let Some(fields) = fields_of(ty) {
            for (key, inner) in fields {
                keys.push(key.clone());
                self.walk(inner, keys);
                keys.pop();
            }
        }
    }

    /// Whether a field at `keys` the record lacks is asked for: each key above it the record holds is an object, and
    /// none it lacks is one the field is asked for only `within`.
    fn asks(&self, keys: &[String], within: impl Fn(&[String]) -> bool) -> bool {
        (1..keys.len()).all(|n| match self.at.get(&keys[..n]) {
            Some(_) => self.object_at(&keys[..n]).is_some(),
            None => !within(&keys[..n]),
        })
    }

    /// The object at `keys`, where the record has one: the root, or a field holding an object or an array of them.
    fn object_at(&self, keys: &[String]) -> Option<&'r DataType> {
        if keys.is_empty() {
            return Some(self.root);
        }
        self.at.get(keys).copied().filter(|ty| holds_an_object(ty))
    }
}

/// The fields of an object, or of an array's element where that is one.
fn fields_of(ty: &DataType) -> Option<&[(String, DataType)]> {
    match ty {
        DataType::Struct(fields, _) => Some(fields),
        DataType::Array(element) => fields_of(element),
        _ => None,
    }
}

impl Schema {
    /// Where a record may break the schema: each field whose type the schema's does not hold, a key only the fields
    /// under it name holding anything but an object among them, and each field the schema requires or recommends that
    /// the record lacks, in the schema's order. A field the schema does not name keeps it, as does one whose type only
    /// the row knows. A field is lacking where the objects it is asked for within are there and do not declare it: a
    /// required one is asked for within the objects the schema names, a recommended one within every object above it.
    /// An open object may carry the key, but the pipeline has not shown that it does.
    fn check(&self, record: &DataType) -> Vec<Finding> {
        let shape = Shape::of(record);
        let declared: HashSet<&str> = self.fields.iter().map(|f| f.path.as_str()).collect();
        let object = DataType::Struct(Vec::new(), true);
        let mut out = Vec::new();
        for f in &self.fields {
            let keys = f.keys();
            // A key only the fields under it name is an object all the same: a value that is not one breaks it.
            for under in 1..keys.len() {
                let at = &keys[..under];
                let Some(ty) = shape.at.get(at) else { continue };
                if declared.contains(at.join(".").as_str())
                    || holds_an_object(ty)
                    || holds(&object, ty)
                    || out.iter().any(|o: &Finding| o.keys == at)
                {
                    continue;
                }
                out.push(Finding {
                    keys: at.to_vec(),
                    schema: self.id.clone(),
                    misfit: Misfit::Type {
                        ty: (*ty).clone(),
                        wants: object.spell(),
                    },
                });
            }
            match shape.at.get(&keys) {
                Some(ty) => {
                    if !holds(&f.ty, ty) {
                        out.push(Finding {
                            keys,
                            schema: self.id.clone(),
                            misfit: Misfit::Type {
                                ty: (*ty).clone(),
                                wants: f.ty.spell(),
                            },
                        });
                    }
                }
                None => {
                    let misfit = match f.requirement {
                        Requirement::Required => Misfit::Missing,
                        Requirement::Recommended => Misfit::Recommended,
                        Requirement::Optional => continue,
                    };
                    // A required field is asked for only within the objects the schema names (OCSF's attributes),
                    // so ECS's `event.kind` is asked of a row with no `event`; a recommended one only within
                    // objects the row has.
                    let within = |at: &[String]| {
                        f.requirement == Requirement::Recommended || declared.contains(at.join(".").as_str())
                    };
                    if shape.asks(&keys, within) {
                        out.push(Finding {
                            keys,
                            schema: self.id.clone(),
                            misfit,
                        });
                    }
                }
            }
        }
        out
    }

    /// The field at `keys`, a record's keys from its root, where the schema names one.
    fn field(&self, keys: &[String]) -> Option<&Field> {
        let path = keys.join(".");
        self.fields.iter().find(|f| f.path == path)
    }
}

/// How `schemas` map each field in Elasticsearch. A field has a mapping when every schema that gives it one gives the
/// same.
pub(crate) fn mapped<'s>(schemas: impl IntoIterator<Item = &'s Schema>) -> crate::io::elastic_mapping::Mapped<'s> {
    let mut said: HashMap<_, Option<_>> = HashMap::new();
    for f in schemas.into_iter().flat_map(|s| &s.fields) {
        let Some(m) = &f.elasticsearch else { continue };
        let was = said.entry(f.path.as_str()).or_insert(Some(m));
        *was = was.filter(|w| *w == m);
    }
    said.into_iter().filter_map(|(path, m)| Some((path, m?))).collect()
}

/// The description of the field at `path`, from the first of `schemas` that has one. None when none of them has.
pub(crate) fn description<'s>(schemas: &'s [Arc<Schema>], path: &str) -> Option<&'s str> {
    (schemas.iter().flat_map(|s| &s.fields))
        .find(|f| f.path == path && !f.description.trim().is_empty())
        .map(|f| f.description.as_str())
}

/// The type every one of `schemas` that names `path` gives it, where they agree and it is one a parse reads text as.
/// `None` where none names it, or they disagree.
pub(crate) fn read_as(schemas: &[Arc<Schema>], path: &str) -> Option<DataType> {
    let mut each = schemas.iter().filter_map(|s| s.fields.iter().find(|f| f.path == path));
    let ty = each.next()?.ty.clone();
    let readable = matches!(
        ty,
        DataType::Str | DataType::I64 | DataType::F64 | DataType::Bool | DataType::DateTime
    );
    (readable && each.all(|f| f.ty == ty)).then_some(ty)
}

/// Where a record breaks the schemas a pipeline produces: the findings of each, since the pipeline must write what each
/// of them requires. A finding two schemas share is the first's. A field that one requires and another recommends is
/// reported only as missing.
pub(crate) fn check(schemas: &[Arc<Schema>], record: &DataType) -> Vec<Finding> {
    let mut out: Vec<Finding> = Vec::new();
    for f in schemas.iter().flat_map(|s| s.check(record)) {
        if !out.iter().any(|o| o.keys == f.keys && o.misfit == f.misfit) {
            out.push(f);
        }
    }
    let missing: HashSet<Vec<String>> = (out.iter())
        .filter(|f| f.misfit == Misfit::Missing)
        .map(|f| f.keys.clone())
        .collect();
    out.retain(|f| f.misfit != Misfit::Recommended || !missing.contains(&f.keys));
    out
}

/// A field a schema requires or recommends that the record lacks, as a pipeline's author is shown it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, schemars::JsonSchema)]
pub struct Missing {
    /// The field's path, as the pipeline editor shows it.
    pub path: String,
    /// What a pipeline writes to keep it.
    pub(crate) written_as: String,
    /// The schema's title.
    pub(crate) schema: String,
    /// Required or recommended.
    pub(crate) requirement: Requirement,
}

/// Each field `findings` say the record lacks, with what to write it as and the schema asking for it.
pub(crate) fn missing(schemas: &[Arc<Schema>], findings: &[Finding]) -> Vec<Missing> {
    findings
        .iter()
        .filter_map(|f| {
            let requirement = match f.misfit {
                Misfit::Missing => Requirement::Required,
                Misfit::Recommended => Requirement::Recommended,
                Misfit::Type { .. } => return None,
            };
            let schema = schemas.iter().find(|s| s.id == f.schema)?;
            let field = schema.field(&f.keys)?;
            Some(Missing {
                path: f.path(),
                written_as: field.ty.spell(),
                schema: schema.title.clone(),
                requirement,
            })
        })
        .collect()
}

/// A sentence a check tells a pipeline's author (`told`).
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Told {
    /// The field's keys, for a field whose type misfits.
    pub(crate) keys: Option<Vec<String>>,
    pub(crate) message: String,
    /// Whether it says the rows break a schema. A recommended field they lack does not.
    pub(crate) breaks: bool,
    /// For a sentence of recommended fields the rows lack, those fields, for a reader that lists them itself.
    pub(crate) recommended: Option<Recommended>,
}

/// The fields a schema recommends and the rows lack, which review lists, a long list cut short.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, schemars::JsonSchema)]
pub struct Recommended {
    /// The schema's title.
    schema: String,
    /// Each field's path.
    fields: Vec<String>,
}

/// What a check's `findings` against `schemas` say to a pipeline's author: a sentence for each field whose type
/// misfits, with the field's keys, one for each schema's required fields the record lacks, and after them one for
/// each schema's recommended fields it lacks, which names every one and carries them, for a reader to cut short.
pub(crate) fn told(schemas: &[Arc<Schema>], findings: &[Finding]) -> Vec<Told> {
    let title = |id: &str| (schemas.iter().find(|s| s.id == id)).map_or(id.to_string(), |s| s.title.clone());
    let mut out = Vec::new();
    let mut missing: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    let mut recommended: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    for f in findings {
        match &f.misfit {
            Misfit::Type { ty, wants } => {
                let path = f.path();
                let schema = title(&f.schema);
                // A datetime is written as epoch milliseconds with a function, not by retyping it, which is worth saying.
                let how = match (ty, wants.as_str()) {
                    (DataType::DateTime, "i64") => " Write it as i64: `.epochMillis()` gives an i64.",
                    _ => "",
                };
                let message = match wants.starts_with('{') {
                    // An object's spelling is no fix to write: the fields under it are.
                    true => match under(schemas, f) {
                        Some(field) => format!(
                            "`{path}` is {}, but {schema} has it as an object. Write the fields under it, such as `{field}`.",
                            ty.spell()
                        ),
                        None => format!("`{path}` is {}, but {schema} has it as an object.", ty.spell()),
                    },
                    false => format!("`{path}` is {}, but {schema} has it as {wants}.{how}", ty.spell()),
                };
                out.push(Told {
                    keys: Some(f.keys.clone()),
                    message,
                    breaks: true,
                    recommended: None,
                });
            }
            Misfit::Missing => missing.entry(&f.schema).or_default().push(format!("`{}`", f.path())),
            Misfit::Recommended => recommended.entry(&f.schema).or_default().push(f.path()),
        }
    }
    let lack = |paths: &[String]| if paths.len() == 1 { "it" } else { "them" };
    // `a`, `b` and `c`: "and" before the last, as a sentence lists.
    let listed = |paths: &[String]| match paths.split_last() {
        Some((last, [])) => last.clone(),
        Some((last, rest)) => format!("{} and {last}", rest.join(", ")),
        None => String::new(),
    };
    for (schema, paths) in missing {
        out.push(Told {
            keys: None,
            message: format!(
                "{} requires {}; the rows lack {}.",
                title(schema),
                listed(&paths),
                lack(&paths)
            ),
            breaks: true,
            recommended: None,
        });
    }
    for (schema, paths) in recommended {
        let ticked: Vec<String> = paths.iter().map(|p| format!("`{p}`")).collect();
        out.push(Told {
            keys: None,
            message: format!(
                "{} recommends {}; the rows lack {}.",
                title(schema),
                listed(&ticked),
                lack(&paths)
            ),
            breaks: false,
            recommended: Some(Recommended {
                schema: title(schema),
                fields: paths,
            }),
        });
    }
    out
}

/// The path of the field the finding's schema asks for most directly under the finding's field, else of any under
/// it, the first of those it asks for alike: `user.id` under `user`, which ECS asks for over `user.domain`.
fn under(schemas: &[Arc<Schema>], finding: &Finding) -> Option<String> {
    let schema = schemas.iter().find(|s| s.id == finding.schema)?;
    let depth = finding.keys.len();
    let below = |f: &&Field| f.keys().starts_with(&finding.keys) && f.keys().len() > depth;
    let fields: Vec<&Field> = schema.fields.iter().filter(below).collect();
    let most = |of: &mut dyn Iterator<Item = &&Field>| of.min_by_key(|f| f.requirement).map(|f| f.path.clone());
    most(&mut fields.iter().filter(|f| f.keys().len() == depth + 1)).or_else(|| most(&mut fields.iter()))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// An Elasticsearch type `named` reads is one the type it reads as may be indexed as, so the two lists cannot
    /// drift apart.
    #[test]
    fn an_elasticsearch_name_reads_as_a_type_it_can_index() {
        use crate::io::elastic_mapping::types_for;
        let every = [
            DataType::Str,
            DataType::I64,
            DataType::F64,
            DataType::Bool,
            DataType::DateTime,
            DataType::Duration,
            DataType::Bytes,
            DataType::Variant,
            DataType::Struct(Default::default(), true),
        ];
        for name in every.iter().flat_map(types_for) {
            if let Some(ty) = named(name) {
                let parsed = crate::expr::parse::parse_type(ty).unwrap();
                assert!(
                    types_for(&parsed).contains(name),
                    "`{name}` reads as {ty}, which it cannot index"
                );
            }
        }
    }

    fn st(fields: &[(&str, DataType)]) -> DataType {
        DataType::Struct(fields.iter().map(|(k, t)| (k.to_string(), t.clone())).collect(), false)
    }

    fn open(fields: &[(&str, DataType)]) -> DataType {
        DataType::Struct(fields.iter().map(|(k, t)| (k.to_string(), t.clone())).collect(), true)
    }

    fn shown(findings: &[Finding]) -> Vec<String> {
        findings
            .iter()
            .map(|f| match &f.misfit {
                Misfit::Type { ty, wants } => format!("{} {}: {} not {wants}", f.schema, f.path(), ty.spell()),
                Misfit::Missing => format!("{} {}: missing", f.schema, f.path()),
                Misfit::Recommended => format!("{} {}: recommended", f.schema, f.path()),
            })
            .collect()
    }

    fn row(field: &str, ty: &str, required: bool) -> SchemaFieldDto {
        SchemaFieldDto {
            field: field.to_string(),
            ty: ty.to_string(),
            requirement: match required {
                true => Requirement::Required,
                false => Requirement::Optional,
            },
            ..Default::default()
        }
    }

    fn recommended(field: &str, ty: &str) -> SchemaFieldDto {
        SchemaFieldDto {
            requirement: Requirement::Recommended,
            ..row(field, ty, false)
        }
    }

    fn declared(id: &str, title: &str, rows: Vec<SchemaFieldDto>) -> Arc<Schema> {
        let dto = SchemaDto {
            id: id.to_string(),
            title: title.to_string(),
            description: String::new(),
            fields: rows,
        };
        Arc::new(read(&dto).unwrap())
    }

    /// A schema of fields, each a path, its type and its description.
    pub(crate) fn describing(rows: &[(&str, &str, &str)]) -> Arc<Schema> {
        let rows = rows.iter().map(|(path, ty, description)| SchemaFieldDto {
            description: description.to_string(),
            ..row(path, ty, false)
        });
        declared("s", "S", rows.collect())
    }

    /// The first schema that describes a field says what it is; one that only names it does not.
    #[test]
    fn a_field_has_the_description_of_the_first_schema_that_gives_one() {
        let schemas = [
            describing(&[("a", "str", "first"), ("b", "str", " ")]),
            describing(&[("a", "str", "second"), ("b", "str", "of b"), ("c", "str", "")]),
        ];
        let of = |path| description(&schemas, path);
        assert_eq!(
            [of("a"), of("b"), of("c"), of("d")],
            [Some("first"), Some("of b"), None, None]
        );
    }

    /// A schema that names a field and gives it no mapping leaves it to the others.
    #[test]
    fn the_schemas_map_a_field_where_those_that_map_it_agree() {
        let field = |path: &str, mapping: Option<serde_json::Value>| SchemaFieldDto {
            elasticsearch: mapping.map(|m| m.as_object().unwrap().clone()),
            ..row(path, "str", false)
        };
        let text = || Some(serde_json::json!({ "type": "match_only_text" }));
        let a = declared(
            "a",
            "A",
            vec![
                field("message", text()),
                field("host", text()),
                field("ip", None),
                field("url", text()),
            ],
        );
        let b = declared(
            "b",
            "B",
            vec![
                field("message", text()),
                field("host", None),
                field("other", text()),
                field("url", Some(serde_json::json!({ "type": "wildcard" }))),
            ],
        );
        let mut got: Vec<&str> = mapped([&*a, &*b]).into_keys().collect();
        got.sort();
        assert_eq!(
            got,
            ["host", "message", "other"],
            "`url` is mapped two ways, and `ip` none"
        );
    }

    #[test]
    fn a_schemas_record_type_holds_each_field_at_its_path() {
        let schema = declared(
            "s",
            "S",
            vec![
                row("user.name", "str", false),
                row("user", "{...}", true),
                row("src.ip", "str", false),
                row("hits.id", "str", false),
                row("hits", "array<{...}>", false),
                row("tags", "array<str>", false),
            ],
        );
        assert_eq!(
            schema.record_type(),
            open(&[
                ("user", open(&[("name", DataType::Str)])),
                ("src", open(&[("ip", DataType::Str)])),
                ("hits", DataType::Array(Box::new(open(&[("id", DataType::Str)])))),
                ("tags", DataType::Array(Box::new(DataType::Str))),
            ])
        );
    }

    /// A sign-in: a time in epoch milliseconds, objects, and an array of objects.
    fn login() -> Arc<Schema> {
        declared(
            "login",
            "Login",
            vec![
                row("activity_id", "i64", true),
                row("time", "i64", true),
                row("time_dt", "datetime", false),
                row("user", "{...}", true),
                row("user.name", "str", false),
                row("user.uid", "str", false),
                row("src_endpoint.ip", "str", false),
                row("src_endpoint.port", "i64", false),
                row("dst_endpoint", "{...}", false),
                row("status", "str", false),
                row("metadata", "{...}", true),
                row("metadata.product", "str", true),
                row("metadata.version", "str", false),
                row("observables", "array<{...}>", false),
                row("observables.name", "str", false),
                row("score", "f64", false),
                row("extra", "variant", false),
            ],
        )
    }

    /// A network connection, which names `user` and `time` as `login` does and `connection` alone.
    fn connection() -> Arc<Schema> {
        declared(
            "connection",
            "Connection",
            vec![
                row("time", "i64", true),
                row("user.name", "str", false),
                row("connection", "{...}", true),
                row("connection.uid", "str", false),
            ],
        )
    }

    #[test]
    fn a_table_that_does_not_read_is_refused_with_the_row() {
        let refused = |rows: Vec<SchemaFieldDto>| {
            read(&SchemaDto {
                id: "x".to_string(),
                title: String::new(),
                description: String::new(),
                fields: rows,
            })
            .unwrap_err()
        };
        assert_eq!(
            refused(vec![row("a", "str", false), row("a", "i64", false)]),
            "`a` is listed twice"
        );
        assert!(refused(vec![row("a", "string", false)]).starts_with("`a`: `string` is no type"));
        assert_eq!(
            refused(vec![row("a", "str", false), row("a.b", "i64", false)]),
            "`a.b` is under `a`, which is str"
        );
        assert!(refused(vec![row("a..b", "str", false)]).contains("no field path"));
        assert_eq!(
            read(&SchemaDto {
                id: "t".to_string(),
                ..Default::default()
            })
            .unwrap()
            .title,
            "t"
        );
    }

    #[test]
    fn what_a_check_finds_is_told_a_sentence_a_field_and_one_for_what_a_schema_lacks() {
        let login = login();
        let record = st(&[("time", DataType::DateTime)]);
        let told = told(std::slice::from_ref(&login), &login.check(&record));
        assert_eq!(
            told,
            [
                Told {
                    keys: Some(vec!["time".to_string()]),
                    message:
                        "`time` is datetime, but Login has it as i64. Write it as i64: `.epochMillis()` gives an i64."
                            .to_string(),
                    breaks: true,
                    recommended: None,
                },
                Told {
                    keys: None,
                    message: "Login requires `activity_id`, `user` and `metadata`; the rows lack them.".to_string(),
                    breaks: true,
                    recommended: None,
                },
            ]
        );
    }

    #[test]
    fn a_recommended_field_the_rows_lack_is_told_after_what_breaks_and_breaks_nothing() {
        let audit = declared(
            "audit",
            "Audit",
            vec![
                row("time", "i64", true),
                recommended("message", "str"),
                recommended("a", "str"),
                recommended("b", "str"),
                recommended("c", "str"),
                recommended("d", "str"),
                recommended("e", "str"),
                recommended("f", "str"),
                recommended("src", "{...}"),
                recommended("src.ip", "str"),
            ],
        );
        let schemas = std::slice::from_ref(&audit);
        let findings = audit.check(&st(&[("message", DataType::Str), ("src", st(&[]))]));
        assert_eq!(
            shown(&findings),
            [
                "audit time: missing",
                "audit a: recommended",
                "audit b: recommended",
                "audit c: recommended",
                "audit d: recommended",
                "audit e: recommended",
                "audit f: recommended",
                "audit src.ip: recommended",
            ],
            "a field the rows hold is not named, and one inside an object only where the object is there"
        );
        let told = told(schemas, &findings);
        assert_eq!(
            (told.iter())
                .map(|t| (t.message.as_str(), t.breaks))
                .collect::<Vec<_>>(),
            [
                ("Audit requires `time`; the rows lack it.", true),
                (
                    "Audit recommends `a`, `b`, `c`, `d`, `e`, `f` and `src.ip`; the rows lack them.",
                    false
                ),
            ]
        );
        assert_eq!(
            told[1].recommended,
            Some(Recommended {
                schema: "Audit".to_string(),
                fields: ["a", "b", "c", "d", "e", "f", "src.ip"].map(String::from).to_vec(),
            }),
            "the recommended fields are carried whole, for a reader to cut short"
        );
        let lacking = missing(schemas, &findings);
        assert_eq!(lacking.len(), 8, "{lacking:?}");
        assert_eq!(
            (lacking.iter().filter(|m| m.requirement == Requirement::Recommended)).count(),
            7
        );
        assert!(!audit.check(&st(&[])).iter().any(|f| f.path() == "src.ip"));
    }

    #[test]
    fn several_schemas_hold_a_field_to_the_strictest_requirement() {
        let a = declared("a", "A", vec![recommended("x", "str"), recommended("y", "str")]);
        let b = declared("b", "B", vec![row("x", "str", true), recommended("y", "str")]);
        let optional = declared("c", "C", vec![row("x", "str", false), row("z", "str", false)]);
        assert_eq!(
            shown(&check(&[a, b, optional], &st(&[]))),
            ["a y: recommended", "b x: missing"],
            "`x` is required by one and `y` told once, whatever the third leaves optional"
        );
    }

    #[test]
    fn a_check_names_a_type_a_field_does_not_hold_and_each_required_field_missing() {
        let record = st(&[
            ("time", DataType::DateTime),
            ("time_dt", DataType::DateTime),
            ("user", st(&[("name", DataType::Str), ("uid", DataType::I64)])),
            ("src_endpoint", st(&[("ip", DataType::Str), ("port", DataType::Str)])),
            ("status", DataType::Str),
            ("unmapped", st(&[("anything", DataType::Bytes)])),
            ("metadata", DataType::Variant),
            ("score", DataType::I64),
            ("extra", DataType::Bytes),
        ]);
        assert_eq!(
            shown(&login().check(&record)),
            [
                "login activity_id: missing",
                "login time: datetime not i64",
                "login user.uid: i64 not str",
                "login src_endpoint.port: str not i64",
            ],
            "an i64 keeps f64, and a variant keeps anything"
        );
    }

    #[test]
    fn an_array_the_schema_does_not_name_is_a_misfit_and_one_it_names_holds_its_elements() {
        let record = st(&[
            ("status", DataType::Array(Box::new(DataType::Str))),
            ("observables", DataType::Str),
            ("dst_endpoint", DataType::Array(Box::new(st(&[("ip", DataType::Str)])))),
        ]);
        let mut findings = login().check(&record);
        findings.retain(|f| f.misfit != Misfit::Missing);
        assert_eq!(
            shown(&findings),
            [
                "login dst_endpoint: array<{ip: str}> not {...}",
                "login status: array<str> not str",
                "login observables: str not array<{...}>",
            ]
        );
        let held = login().check(&st(&[(
            "observables",
            DataType::Array(Box::new(st(&[("name", DataType::I64)]))),
        )]));
        assert_eq!(
            shown(&held),
            [
                "login activity_id: missing",
                "login time: missing",
                "login user: missing",
                "login metadata: missing",
                "login observables.name: i64 not str",
            ],
            "a field under an array is each element's"
        );
    }

    #[test]
    fn a_key_only_the_fields_under_it_name_breaks_where_the_record_holds_no_object_there() {
        let people = declared("people", "People", vec![row("user.name", "str", false)]);
        let at_user = |ty: DataType| shown(&people.check(&st(&[("user", ty)])));
        assert_eq!(at_user(DataType::Str), ["people user: str not {...}"]);
        assert_eq!(
            at_user(DataType::Array(Box::new(DataType::Str))),
            ["people user: array<str> not {...}"]
        );
        for fits in [
            st(&[("name", DataType::Str)]),
            DataType::Array(Box::new(st(&[("name", DataType::Str)]))),
            DataType::Null,
            DataType::Variant,
        ] {
            assert!(at_user(fits.clone()).is_empty(), "{}", fits.spell());
        }
        let told = told(
            std::slice::from_ref(&people),
            &people.check(&st(&[("user", DataType::Str)])),
        );
        assert_eq!(
            told[0].message,
            "`user` is str, but People has it as an object. Write the fields under it, such as `user.name`."
        );
    }

    #[test]
    fn ecs_user_written_as_text_names_a_field_ecs_asks_for_under_it() {
        let fields = ecs::with_requirements(ecs::read(standard::ECS).unwrap(), ecs::Requirements::Ecs);
        let ecs = Arc::new(
            read(&SchemaDto {
                id: "ecs".to_string(),
                title: "ECS".to_string(),
                description: String::new(),
                fields,
            })
            .unwrap(),
        );
        let told = told(std::slice::from_ref(&ecs), &ecs.check(&st(&[("user", DataType::Str)])));
        assert_eq!(
            told[0].message,
            "`user` is str, but ECS has it as an object. Write the fields under it, such as `user.id`."
        );
    }

    #[test]
    fn a_required_field_inside_an_object_is_missing_only_where_the_object_is_there() {
        let login = login();
        let without = login.check(&st(&[]));
        assert!(!without.iter().any(|f| f.keys.len() > 1), "{without:?}");
        let with = login.check(&st(&[("metadata", st(&[("version", DataType::Str)]))]));
        assert!(
            with.iter()
                .any(|f| f.path() == "metadata.product" && f.misfit == Misfit::Missing),
            "{with:?}"
        );
        let opened = login.check(&st(&[("metadata", open(&[("version", DataType::Str)]))]));
        assert!(
            opened.iter().any(|f| f.path() == "metadata.product"),
            "an open object has not shown it holds the field: {opened:?}"
        );
    }

    #[test]
    fn a_required_field_under_an_object_the_schema_does_not_name_is_missing_where_the_object_is_not() {
        let event = declared(
            "event",
            "Event",
            vec![
                row("event.kind", "str", true),
                recommended("event.outcome", "str"),
                row("actor", "{...}", false),
                row("actor.user", "str", true),
            ],
        );
        let found = |record: &DataType| event.check(record).iter().map(Finding::path).collect::<Vec<_>>();
        assert_eq!(
            found(&st(&[])),
            ["event.kind"],
            "`event.outcome` is only recommended, and `actor` is named and optional, so neither field under them is \
             asked for"
        );
        assert_eq!(found(&st(&[("event", st(&[]))])), ["event.kind", "event.outcome"]);
        assert_eq!(
            found(&st(&[("event", DataType::Str)])),
            ["event"],
            "a key holding no object is its own misfit"
        );
        assert_eq!(found(&st(&[("actor", st(&[]))])), ["event.kind", "actor.user"]);
    }

    #[test]
    fn several_schemas_each_find_what_breaks_them() {
        let record = st(&[
            ("user", DataType::Str),
            ("time", DataType::DateTime),
            ("connection", DataType::I64),
        ]);
        assert_eq!(
            shown(&check(&[login(), connection()], &record)),
            [
                "login activity_id: missing",
                "login time: datetime not i64",
                "login user: str not {...}",
                "login metadata: missing",
                "connection connection: i64 not {...}",
            ],
            "`user` and `time` break both alike, and are told once"
        );
    }

    #[test]
    fn a_field_two_schemas_type_differently_breaks_each_it_does_not_fit() {
        let a = declared("a", "A", vec![row("port", "i64", false)]);
        let b = declared("b", "B", vec![row("port", "str", false)]);
        let of = |ty| shown(&check(&[a.clone(), b.clone()], &st(&[("port", ty)])));
        assert_eq!(of(DataType::I64), ["b port: i64 not str"]);
        assert_eq!(of(DataType::Bool), ["a port: bool not i64", "b port: bool not str"]);
    }
}
