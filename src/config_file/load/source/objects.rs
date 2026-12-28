use super::super::clouds::{
    AccessDto, AnnouncedDto, ContainerDto, ListedBucketDto, PubSubDto, QueueDto, SqsDto, StorageQueueDto, StoreNameDto,
    check_store_name,
};
use super::super::shared::*;
use super::SourceSpec;
use serde::{Deserialize, Serialize};

/// A source that reads objects as `Queue` announces them, from `Store` or from each store a message names, reached and
/// signed as `Access` says.
#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ObjectSourceDto<Store, Access, Queue> {
    #[serde(flatten)]
    store: Store,
    #[serde(flatten)]
    access: Access,
    #[serde(flatten)]
    tls: TlsDto,
    #[serde(flatten)]
    framing: FramingSettingsDto,
    #[serde(default, flatten)]
    read: ReadFormatDto,
    /// How this source's record bytes become text. See [`EncodingLabel`].
    #[serde(default, skip_serializing_if = "is_default")]
    encoding: EncodingLabel,
    #[serde(flatten)]
    queue: Queue,
    #[serde(flatten, default)]
    unknown: NoUnknownKeys,
}

pub type S3ListSourceDto = ObjectSourceDto<ListedBucketDto, S3AccessDto, ListingDto>;
pub type GcsListSourceDto = ObjectSourceDto<ListedBucketDto, GcsAccessDto, ListingDto>;
pub type AzureBlobListSourceDto = ObjectSourceDto<ContainerDto, AzureAccessDto, ListingDto>;
pub type S3SqsSourceDto = ObjectSourceDto<AnnouncedDto, S3AccessDto, SqsDto>;
pub type GcsPubSubSourceDto = ObjectSourceDto<AnnouncedDto, GcsAccessDto, PubSubDto>;
pub type AzureBlobQueueSourceDto = ObjectSourceDto<AnnouncedDto, AzureAccessDto, StorageQueueDto>;

impl<Store, Access: AccessDto, Queue: QueueDto<Store, Access>> SourceSpec for ObjectSourceDto<Store, Access, Queue> {
    fn check(&self, s: &SourceDto, errors: &mut ItemErrors<'_>) {
        let what = format!("source {:?}", s.id);
        check_tls_reaches(&self.tls, &s.urls(), &what, errors);
        self.access.check(&what, errors);
        check_encoding(&self.encoding, &s.id, errors);
        check_framing(
            FramingCheck {
                dto: &self.framing,
                default: FramingDto::Lines,
                id: &s.id,
                max: PAYLOAD_RESERVE,
                unit: "record",
            },
            errors,
        );
        self.queue.check(&self.store, &what, errors);
    }

    fn to_kind(&self) -> SourceKind {
        SourceKind::Objects(ObjectSourceConfig {
            queue: self.queue.queue(&self.store, &self.access),
            framing: to_framing(&self.framing, FramingDto::Lines),
            avro: None,
            visibility: Duration::from_secs(self.queue.visibility().0),
        })
    }

    fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        self.access.secrets()
    }

    fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        self.access.secrets_mut()
    }

    fn urls(&self) -> Vec<(&'static str, &str)> {
        self.queue.url().into_iter().chain(self.access.urls()).collect()
    }

    fn dials(&self) -> Vec<String> {
        (self.queue.url().map(|(_, url)| url.to_string()))
            .into_iter()
            .chain(self.access.dials())
            .collect()
    }

    fn tls(&self) -> Option<TlsDto> {
        Some(self.tls.clone())
    }

    fn access_certificates(&self) -> Vec<(&'static str, &str)> {
        self.access.certificates()
    }

    fn read(&self) -> Option<&ReadFormatDto> {
        Some(&self.read)
    }

    fn declared_meta(&self) -> SourceMeta {
        self.queue.meta()
    }

    fn single_worker(&self) -> bool {
        Queue::SINGLE_WORKER
    }

    fn encoding(&self) -> Encoding {
        self.encoding.encoding()
    }

    fn framing(&self) -> Option<&FramingSettingsDto> {
        Some(&self.framing)
    }
}

/// A listing of one store. A listed object is not hidden from other workers, so it takes the visibility timeout the
/// queue kinds default to.
impl<Store: StoreNameDto, Access: AccessDto> QueueDto<Store, Access> for ListingDto {
    // Nothing divides a listing across a group.
    const SINGLE_WORKER: bool = true;

    fn meta(&self) -> SourceMeta {
        Access::LIST_META
    }

    fn check(&self, store: &Store, what: &str, errors: &mut ItemErrors<'_>) {
        check_store_name::<Access>(store.name(), what, errors);
        check_listing(self, what, errors);
        let connections = store.connections().0;
        if !(1..=ListConnections::MAX).contains(&connections) {
            errors.at("listConnections").push(format!(
                "{what} sets `list connections` to {connections}; it must be from 1 to {}",
                ListConnections::MAX
            ));
        }
    }

    fn queue(&self, store: &Store, access: &Access) -> ObjectQueue {
        to_list(access.place(store.name()), self, store.connections())
    }

    fn url(&self) -> Option<(&'static str, &str)> {
        None
    }
}
