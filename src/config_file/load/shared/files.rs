//! Files and objects: listing and reading them, writing them, and reaching the store or server that holds them.

use super::*;

/// The listing of `prefix` in `place`.
pub(in super::super) fn to_list(place: ListPlace, listing: &ListingDto, connections: ListConnections) -> ObjectQueue {
    let read_when = match listing.read_when {
        Some(ReadWhenDto::Immediately) => ReadWhen::Immediately,
        Some(ReadWhenDto::Unchanged) => ReadWhen::Unchanged,
        Some(ReadWhenDto::Settled) => ReadWhen::Settled,
        None => match place {
            ListPlace::S3 { .. } | ListPlace::Gcs(_) => ReadWhen::Immediately,
            ListPlace::Azure(_) | ListPlace::Sftp(_) => ReadWhen::Unchanged,
        },
    };
    ObjectQueue::List {
        connections: connections.0,
        read_when,
        place,
        prefix: listed_prefix(&listing.prefix).to_string(),
        poll_interval: Duration::from_secs(listing.poll_interval_secs.0),
        start: match listing.start {
            ListStartDto::Everything => ListStart::Everything,
            ListStartDto::New => ListStart::New,
        },
        after_commit: match listing.after_commit {
            AfterCommitDto::Keep => AfterCommit::Keep,
            AfterCommitDto::Delete => AfterCommit::Delete,
            // Validation refused a move with no prefix before any of this ran.
            AfterCommitDto::Move => AfterCommit::Move {
                prefix: move_target(
                    listed_prefix(&listing.prefix),
                    listing.move_prefix.as_deref().unwrap_or_default(),
                ),
            },
        },
    }
}

/// The prefix a listing matches keys by. A key never starts with `/`, so a leading one is dropped.
fn listed_prefix(prefix: &str) -> &str {
    prefix.trim_start_matches('/')
}

/// Where a move puts what follows `prefix` in a key: `to` with no leading `/`, ending in `/` exactly when `prefix`
/// does, so the `/` between the prefix and the rest of a key is kept in the moved key.
fn move_target(prefix: &str, to: &str) -> String {
    let stem = to.trim_matches('/');
    if prefix.ends_with('/') {
        format!("{stem}/")
    } else {
        stem.to_string()
    }
}

/// `directory` as one path: repeated slashes read as one, and no trailing slash but on the root.
pub(in super::super) fn sftp_directory(directory: &str) -> String {
    let parts: Vec<&str> = directory.trim().split('/').filter(|p| !p.is_empty()).collect();
    match (directory.trim().starts_with('/'), parts.join("/")) {
        (true, d) => format!("/{d}"),
        (false, d) => d,
    }
}

pub(in super::super) fn to_sftp_access(dto: &SftpAccessDto) -> SftpAccess {
    SftpAccess {
        host: dto.host.trim().to_string(),
        // `check_sftp_access` refused a port out of range.
        port: u16::try_from(dto.port).unwrap_or_default(),
        username: dto.username.trim().to_string(),
        // Validation refused naming both or neither before any of this ran, so the empty password is unreachable.
        credential: match (&dto.private_key, &dto.password) {
            (Some(key), _) => SftpCredential::PrivateKey(to_secret_ref(key)),
            (None, password) => SftpCredential::Password(to_secret_ref(
                password.as_ref().unwrap_or(&SecretRefDto::WorkerLocal(String::new())),
            )),
        },
        host_key: dto.host_key.trim().to_string(),
    }
}

pub(in super::super) fn to_s3_access(dto: &S3AccessDto) -> S3Access {
    S3Access {
        region: dto.region.clone(),
        endpoint: dto.endpoint.clone(),
        auth_endpoint: dto.auth_endpoint.clone(),
        sign_in: {
            let key = match (&dto.access_key_id, &dto.secret_access_key) {
                (Some(id), Some(secret)) => Some(AccessKey {
                    id: to_secret_ref(id),
                    secret: to_secret_ref(secret),
                }),
                // Half a key is refused where the fields are checked.
                _ => None,
            };
            match (&dto.role_arn, key) {
                (None, None) => AwsSignIn::Host,
                (None, Some(key)) => AwsSignIn::Key(key),
                // Part of a Roles Anywhere sign-in, or an access key beside one, is refused where the fields are
                // checked.
                (Some(arn), key) => AwsSignIn::Role(AssumedRole {
                    arn: arn.clone(),
                    by: match (&dto.roles_anywhere_certificate, &dto.trust_anchor_arn, &dto.profile_arn) {
                        (Some(certificate), Some(trust_anchor_arn), Some(profile_arn)) => AssumedBy::RolesAnywhere {
                            certificate: certificate.trim().to_string(),
                            trust_anchor_arn: trust_anchor_arn.clone(),
                            profile_arn: profile_arn.clone(),
                        },
                        _ => AssumedBy::Sts {
                            key,
                            external_id: dto.external_id.clone(),
                        },
                    },
                }),
            }
        },
    }
}

/// Refuses an object source's empty queue URL, and a visibility the queue would refuse.
pub(in super::super) fn check_queue(
    queue_url: &str,
    visibility: VisibilitySecs,
    what: &str,
    errors: &mut ItemErrors<'_>,
) {
    if queue_url.trim().is_empty() {
        errors.at("queueUrl").push(format!("{what} names no `queue URL`"));
    }
    check_visibility(visibility, VisibilitySecs::MAX, what, errors);
}

/// Refuses a visibility the queue would refuse: above `max`, its longest, or below the shortest any queue takes.
pub(in super::super) fn check_visibility(
    visibility: VisibilitySecs,
    max: u64,
    what: &str,
    errors: &mut ItemErrors<'_>,
) {
    if !(VisibilitySecs::MIN..=max).contains(&visibility.0) {
        errors.at("visibilitySecs").push(format!(
            "{what} hides a received message for {}s; `visibility seconds` must be between {} and {max}",
            visibility.0,
            VisibilitySecs::MIN,
        ));
    }
}

/// Refuses a listing source's poll and after-commit settings that would stall it or read an object twice.
pub(in super::super) fn check_listing(listing: &ListingDto, what: &str, errors: &mut ItemErrors<'_>) {
    let ListingDto {
        prefix,
        poll_interval_secs: poll_interval,
        start: _,
        after_commit,
        move_prefix,
        read_when: _,
    } = listing;
    let (poll_interval, after_commit) = (*poll_interval, *after_commit);
    if poll_interval.0 == 0 {
        errors.at("pollIntervalSecs").push(format!(
            "{what} lists its bucket every 0 seconds; `poll interval (seconds)` is at least 1"
        ));
    }
    let prefix = listed_prefix(prefix);
    match (after_commit, move_prefix.as_deref().map(|to| move_target(prefix, to))) {
        (AfterCommitDto::Move, None) => {
            errors.at("movePrefix").push(format!(
                "{what} moves what it reads and names no `move prefix` to move it under"
            ));
        }
        (AfterCommitDto::Move, Some(to)) if to.trim_end_matches('/').trim().is_empty() => {
            errors.at("movePrefix").push(format!(
                "{what} has an empty `move prefix`; name where a read object goes"
            ));
        }
        // `Path::parse` takes some stems by rewriting them, yet refuses the keys under the stem as written, so a stem
        // it rewrites is refused.
        (AfterCommitDto::Move, Some(to))
            if {
                let stem = to.strip_suffix('/').unwrap_or(&to);
                !object_store::path::Path::parse(stem).is_ok_and(|p| p.as_ref() == stem)
            } =>
        {
            errors.at("movePrefix").push(format!(
                "{what} moves what it reads under {to:?}, which is not an object path. A path is segments \
                 joined by single \"/\", none empty, \".\" or \"..\", \
                 and no control character"
            ));
        }
        (AfterCommitDto::Move, Some(to)) if to.starts_with(prefix) || prefix.starts_with(to.as_str()) => {
            let listed = if prefix.is_empty() {
                "the whole bucket, which it lists".to_string()
            } else {
                format!("the prefix {prefix:?} it lists")
            };
            errors.at("movePrefix").push(format!(
                "{what} moves what it reads under {to:?}, which overlaps {listed}, so it would list every moved \
                 object again. Name a `move prefix` outside it"
            ));
        }
        (AfterCommitDto::Keep | AfterCommitDto::Delete, Some(_)) => {
            errors.at("movePrefix").push(format!(
                "{what} names a `move prefix` and does not move what it reads; drop it, or set `after commit` to \"move\""
            ));
        }
        _ => {}
    }
}

/// Refuses an SFTP access block that cannot reach or sign in to its server as written. `what` names the connector.
pub(in super::super) fn check_sftp_access(a: &SftpAccessDto, what: &str, errors: &mut ItemErrors<'_>) {
    if a.host.trim().is_empty() {
        errors.at("host").push(format!("{what} names no `host`"));
    }
    if a.port == 0 || a.port > u32::from(u16::MAX) {
        errors.at("port").push(format!(
            "{what} has `port` {}; name the server's port, 1 to 65535, 22 by default",
            a.port
        ));
    }
    if a.username.trim().is_empty() {
        errors.at("username").push(format!("{what} names no `username`"));
    }
    if a.password.is_some() == a.private_key.is_some() {
        errors.at("password").push(format!(
            "{what} must name exactly one of `password` and `private key` to sign in with"
        ));
    }
    if let Err(e) = russh::keys::PublicKey::from_openssh(a.host_key.trim()) {
        errors.at("hostKey").push(format!(
            "{what} has a `host key` that is not a public key as OpenSSH writes it (\"ssh-ed25519 AAAA…\"): {e}. \
             Choose Get key in the form, or copy a key from one of the server's /etc/ssh/ssh_host_*_key.pub files"
        ));
    }
}

/// The checks every object store destination shares: its delivery limits, prefix and format.
pub(in super::super) fn check_objects(
    id: &str,
    o: &ObjectSettingsDto,
    url: &str,
    tls: &TlsDto,
    errors: &mut ItemErrors<'_>,
) {
    check_http_delivery(
        &HttpDelivery {
            id,
            address: Addressed::One { field: "endpoint", url },
            request_field: "maxObjectBytes",
            tls,
            // A file's parts, not requests: checked below.
            in_flight: None,
            request_bytes: o.max_object_bytes.0,
            request_limits: (ObjectBytes::MIN, ObjectBytes::MAX),
            request_what: "an object size",
            limit_why: "a file is finished early at this size",
            stall_after: o.stall_after_secs,
        },
        errors,
    );
    check_file_limits(id, o.in_flight, errors);
    if let Err(why) = crate::io::objects::check_prefix(&o.prefix.0) {
        errors
            .at("prefix")
            .push(format!("destination {id:?} has the `prefix` {:?}: {why}", o.prefix.0));
    }
    check_field(
        id,
        matches!(o.format, ObjectFormatDto::Text | ObjectFormatDto::Bytes),
        &o.field,
        errors,
    );
    if o.newlines.is_some() && !matches!(o.format, ObjectFormatDto::Text | ObjectFormatDto::Bytes) {
        errors.at("newlines").push(format!(
            "destination {id:?} names `newlines`, which only the \"text\" and \"bytes\" formats read"
        ));
    }
    if o.variant.is_some() && o.format != ObjectFormatDto::Parquet {
        errors.at("variant").push(format!(
            "destination {id:?} names `variant`, which only the \"parquet\" format reads"
        ));
    }
    let writes_record = matches!(
        o.format,
        ObjectFormatDto::Parquet | ObjectFormatDto::Avro | ObjectFormatDto::Csv
    );
    check_other_keys(id, writes_record, o.other_keys, &o.other_keys_column, errors);
    check_compression_level(id, o.compression(), o.compression_level, o.format.compressor(), errors);
    if o.format == ObjectFormatDto::Avro && o.compression == Some(CompressionDto::Lz4) {
        errors.at("compression").push(format!(
            "destination {id:?} writes Avro compressed with lz4, which Avro has no codec for; use \"gzip\", \"snappy\", \"zstd\" or \"none\""
        ));
    }
    check_file_interval(o.file_interval_secs, &format!("destination {id:?}"), "written", errors);
}

/// The checks every table destination shares: its delivery limits, compression level and `otherKeys`. `url` is the
/// address the destination writes to, and `field` is the name of the setting it comes from.
pub(in super::super) fn check_tables(
    id: &str,
    settings: &TableSettingsDto,
    field: &'static str,
    url: &str,
    tls: &TlsDto,
    errors: &mut ItemErrors<'_>,
) {
    check_compression_level(
        id,
        settings.compression,
        settings.compression_level,
        Compressor::Parquet,
        errors,
    );
    check_http_delivery(
        &HttpDelivery {
            id,
            address: Addressed::One { field, url },
            request_field: "maxObjectBytes",
            tls,
            // A file's parts, not requests: checked below.
            in_flight: None,
            request_bytes: settings.max_object_bytes.0,
            request_limits: (ObjectBytes::MIN, ObjectBytes::MAX),
            request_what: "a data file size",
            limit_why: "a file is finished early at this size",
            stall_after: settings.stall_after_secs,
        },
        errors,
    );
    check_file_limits(id, settings.in_flight, errors);
    check_file_interval(
        settings.file_interval_secs,
        &format!("destination {id:?}"),
        "committed",
        errors,
    );
    check_other_keys(id, true, settings.other_keys, &settings.other_keys_column, errors);
}

/// The upload concurrency of a destination that writes files.
pub(in super::super) fn check_file_limits(id: &str, in_flight: InFlight, errors: &mut ItemErrors<'_>) {
    if in_flight.0 == 0 || in_flight.0 > crate::io::settings::MAX_SENDERS {
        errors.at("inFlight").push(format!(
            "destination {id:?} uploads {} parts of a file at once; it must be between 1 and {}",
            in_flight.0,
            crate::io::settings::MAX_SENDERS
        ));
    }
}

/// A source waits up to the interval for its batches' acknowledgement, and after a crash reads that much again.
/// `finished` is what becomes of a file in its destination's words: an object store's is written, a table's committed.
pub(in super::super) fn check_file_interval(
    file_interval: FileInterval,
    what: &str,
    finished: &str,
    errors: &mut ItemErrors<'_>,
) {
    if file_interval.0 < FileInterval::MIN || file_interval.0 > FileInterval::MAX {
        errors.at("fileIntervalSecs").push(format!(
            "{what} has a `file interval (seconds)` of {}; it must be between {} and {} seconds. A file stays open that long, \
             and its batches are acknowledged only when it is {finished}, so a source waits up to that long for \
             them and, after a crash, reads that much again.",
            file_interval.0,
            FileInterval::MIN,
            FileInterval::MAX,
        ));
    }
}

/// What `newlines` names, where absent is `escape`.
pub(in super::super) fn to_newlines(newlines: Option<NewlinesDto>) -> Newlines {
    match newlines {
        None | Some(NewlinesDto::Escape) => Newlines::Escape,
        Some(NewlinesDto::Refuse) => Newlines::Refuse,
    }
}

pub(in super::super) fn to_objects(
    cloud: Cloud,
    o: &ObjectSettingsDto,
    settings: &CloudSettingsDto,
) -> DestinationKind {
    DestinationKind::Objects(ObjectsDestinationConfig {
        cloud,
        prefix: o.prefix.0.clone(),
        format: match o.format {
            ObjectFormatDto::Ndjson => ObjectFormat::Ndjson,
            ObjectFormatDto::Json => ObjectFormat::Json,
            ObjectFormatDto::Parquet => ObjectFormat::Parquet {
                native_variants: o.variant == Some(VariantDto::Native),
                other_keys: to_other_keys(o.other_keys, &o.other_keys_column),
            },
            ObjectFormatDto::Avro => ObjectFormat::Avro {
                other_keys: to_other_keys(o.other_keys, &o.other_keys_column),
            },
            ObjectFormatDto::Csv => ObjectFormat::Csv {
                other_keys: to_other_keys(o.other_keys, &o.other_keys_column),
            },
            ObjectFormatDto::Bytes => ObjectFormat::Bytes {
                field: bytes_field(&o.field).into(),
                newlines: to_newlines(o.newlines),
            },
            ObjectFormatDto::Text => ObjectFormat::Text {
                field: text_field(&o.field).into(),
                newlines: to_newlines(o.newlines),
            },
        },
        compression: o.compression().to_plan(o.compression_level, o.format.compressor()),
        storage_class: settings.storage_class.clone(),
        in_flight: o.in_flight.0,
        max_object_bytes: o.max_object_bytes.0,
        file_interval: std::time::Duration::from_secs(o.file_interval_secs.0),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_listing_drops_the_leading_slash_from_both_its_prefixes() {
        let listing = ListingDto {
            prefix: "/in/".into(),
            after_commit: AfterCommitDto::Move,
            move_prefix: Some("/done/".into()),
            ..ListingDto::default()
        };
        let place = ListPlace::S3 {
            bucket: "archive".into(),
            access: S3Access::default(),
        };
        let ObjectQueue::List {
            prefix,
            after_commit: AfterCommit::Move { prefix: to },
            ..
        } = to_list(place, &listing, ListConnections::default())
        else {
            panic!("a listing that moves what it reads");
        };
        assert_eq!((prefix.as_str(), to.as_str()), ("in/", "done/"));
    }

    #[test]
    fn a_move_keeps_the_slash_the_listed_key_had_whatever_slashes_the_move_prefix_carries() {
        for (prefix, to, moved) in [
            ("in/", "done/", "done/"),
            ("in/", "done", "done/"),
            ("in/", "/done/", "done/"),
            ("in", "done/", "done"),
            ("in", "done", "done"),
            ("app/", "archive/app/", "archive/app/"),
        ] {
            assert_eq!(move_target(prefix, to), moved, "{prefix} -> {to}");
        }
    }
}
