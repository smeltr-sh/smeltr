//! S3: how it is reached and signed, how its buckets are named, and its SQS queue.

use super::super::{ItemErrors, blank, check_queue, to_s3_access};
use super::{AccessDto, AnnouncedDto, BucketDto, EncryptionDto, NameRule, QueueDto, plain_name};
use crate::config_file::dto::{S3_ENDPOINT, S3AccessDto, SecretRefDto, VisibilitySecs};
use crate::io::settings::{Cloud, ListPlace, ObjectQueue, S3Store};
use crate::plan::fields::SourceMeta;
use serde::{Deserialize, Serialize};

/// The KMS key an S3 destination's objects are encrypted under.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KmsKeyDto {
    /// Absent leaves the bucket's default encryption.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    kms_key_id: Option<String>,
}

impl EncryptionDto for KmsKeyDto {
    fn check(&self, what: &str, errors: &mut ItemErrors<'_>) {
        if self.kms_key_id.as_deref().is_some_and(blank) {
            errors
                .at("kmsKeyId")
                .push(format!("{what} has an empty `KMS key id`; name one, or leave it out"));
        }
    }
}

impl AccessDto for S3AccessDto {
    type Store = BucketDto;
    type Encryption = KmsKeyDto;
    const NAME: NameRule = NameRule {
        noun: "bucket",
        scheme: "s3://",
        fits: |name| (3..=63).contains(&name.len()) && plain_name(name, &['.', '-']),
    };
    const STORAGE_CLASSES: &'static [&'static str] = crate::io::objects::S3_STORAGE_CLASSES;
    const LIST_META: SourceMeta = SourceMeta::S3_LIST;

    fn place(&self, name: &str) -> ListPlace {
        ListPlace::S3 {
            bucket: name.to_string(),
            access: to_s3_access(self),
        }
    }

    fn cloud(&self, name: &str, encryption: &KmsKeyDto) -> Cloud {
        Cloud::S3(S3Store {
            bucket: name.to_string(),
            kms_key_id: encryption.kms_key_id.clone(),
            access: to_s3_access(self),
        })
    }

    fn check(&self, what: &str, errors: &mut ItemErrors<'_>) {
        if self.access_key_id.is_some() != self.secret_access_key.is_some() {
            let missing = if self.access_key_id.is_none() {
                "accessKeyId"
            } else {
                "secretAccessKey"
            };
            errors.at(missing).push(format!(
                "{what} names half an access key. Name both `access key ID` and `secret access key`, or neither to use the \
                 host's credentials"
            ));
        }
        if (self.external_id.is_some() || self.auth_endpoint.is_some()) && self.role_arn.is_none() {
            errors.at("roleArn").push(format!(
                "{what} has an `external ID` or `auth endpoint` and no `role ARN`; both serve assuming a role"
            ));
        }
        self.check_roles_anywhere(what, errors);
        for (field, label, value) in [
            ("region", "region", &self.region),
            ("endpoint", "endpoint", &self.endpoint),
            ("authEndpoint", "auth endpoint", &self.auth_endpoint),
            ("roleArn", "role ARN", &self.role_arn),
            ("externalId", "external ID", &self.external_id),
            (
                "rolesAnywhereCertificate",
                "certificate",
                &self.roles_anywhere_certificate,
            ),
            ("trustAnchorArn", "trust anchor ARN", &self.trust_anchor_arn),
            ("profileArn", "profile ARN", &self.profile_arn),
        ] {
            if value.as_deref().is_some_and(|v| v.trim().is_empty()) {
                errors
                    .at(field)
                    .push(format!("{what} has an empty `{label}`; name one, or leave it out"));
            }
        }
    }

    fn urls(&self) -> Vec<(&'static str, &str)> {
        std::iter::once(("endpoint", self.endpoint.as_deref().unwrap_or(S3_ENDPOINT)))
            .chain(self.auth_endpoint.as_deref().map(|u| ("authEndpoint", u)))
            .collect()
    }

    fn certificates(&self) -> Vec<(&'static str, &str)> {
        let certificate = self.roles_anywhere_certificate.as_deref();
        certificate
            .map(|c| ("rolesAnywhereCertificate", c))
            .into_iter()
            .collect()
    }

    fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        let id = self.access_key_id.iter().map(|r| ("accessKeyId", r));
        id.chain(self.secret_access_key.iter().map(|r| ("secretAccessKey", r)))
            .collect()
    }

    fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        [&mut self.access_key_id, &mut self.secret_access_key]
            .into_iter()
            .flatten()
            .collect()
    }
}

impl S3AccessDto {
    /// Refuses part of a Roles Anywhere sign-in, and one beside what it replaces: an access key or an external ID,
    /// which only STS reads.
    fn check_roles_anywhere(&self, what: &str, errors: &mut ItemErrors<'_>) {
        let fields = [
            ("rolesAnywhereCertificate", &self.roles_anywhere_certificate),
            ("trustAnchorArn", &self.trust_anchor_arn),
            ("profileArn", &self.profile_arn),
        ];
        if fields.iter().all(|(_, v)| v.is_none()) {
            return;
        }
        for (field, _) in fields.iter().filter(|(_, v)| v.is_none()) {
            errors.at(field).push(format!(
                "{what} names part of a Roles Anywhere sign-in; name `certificate`, `trust anchor ARN` and \
                 `profile ARN` together"
            ));
        }
        if self.role_arn.is_none() {
            errors.at("roleArn").push(format!(
                "{what} signs in through Roles Anywhere and names no `role ARN` to assume; name the `role ARN`"
            ));
        }
        for (field, label, value) in [
            ("accessKeyId", "access key ID", self.access_key_id.is_some()),
            ("secretAccessKey", "secret access key", self.secret_access_key.is_some()),
            ("externalId", "external ID", self.external_id.is_some()),
        ] {
            if value {
                errors.at(field).push(format!(
                    "{what} signs in through Roles Anywhere, which takes no `{label}`; leave it out"
                ));
            }
        }
        use crate::io::roles_anywhere::{Resource, region_of};
        for (field, label, value, of, noun) in [
            (
                "trustAnchorArn",
                "trust anchor ARN",
                &self.trust_anchor_arn,
                Resource::TrustAnchor,
                "a trust anchor",
            ),
            (
                "profileArn",
                "profile ARN",
                &self.profile_arn,
                Resource::Profile,
                "a profile",
            ),
        ] {
            if let Some(arn) = value
                && !blank(arn)
                && region_of(arn, of).is_none()
            {
                errors
                    .at(field)
                    .push(format!("{what} has the `{label}` {arn:?}, which is not {noun}'s ARN"));
            }
        }
    }
}

/// S3's notifications on an SQS queue.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SqsDto {
    /// The queue's own URL, which names its region and account.
    queue_url: String,
    #[serde(default, skip_serializing_if = "VisibilitySecs::is_default")]
    visibility_secs: VisibilitySecs,
}

impl QueueDto<AnnouncedDto, S3AccessDto> for SqsDto {
    fn meta(&self) -> SourceMeta {
        SourceMeta::S3_SQS
    }

    fn check(&self, _: &AnnouncedDto, what: &str, errors: &mut ItemErrors<'_>) {
        check_queue(&self.queue_url, self.visibility_secs, what, errors);
    }

    fn queue(&self, _: &AnnouncedDto, access: &S3AccessDto) -> ObjectQueue {
        ObjectQueue::Sqs {
            queue_url: self.queue_url.trim().to_string(),
            access: to_s3_access(access),
        }
    }

    fn visibility(&self) -> VisibilitySecs {
        self.visibility_secs
    }

    fn url(&self) -> Option<(&'static str, &str)> {
        Some(("queueUrl", &self.queue_url))
    }
}
