use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use object_store::path::Path;
use object_store::{GetOptions, ObjectStore, PutMode, PutOptions, PutPayload, UpdateVersion};
use parking_lot::Mutex;
use slatedb_txn_obj::{
    MonotonicId, ObjectCodec, TransactionalObjectError, TransactionalStorageProtocol,
};

/// A value kept in one object, with its version id on the object's first line. A write that names
/// a version replaces the object only while the object holds that version: the write is
/// conditional on the object's ETag. `ObjectStoreSequencedStorageProtocol` keeps one object per
/// version instead.
pub struct SingleObjectProtocol<T> {
    store: Arc<dyn ObjectStore>,
    path: Path,
    codec: Box<dyn ObjectCodec<T>>,
    /// The version id last read or written, and the object version that holds it.
    known: Mutex<Option<(MonotonicId, UpdateVersion)>>,
}

impl<T> SingleObjectProtocol<T> {
    pub fn new(store: Arc<dyn ObjectStore>, path: Path, codec: Box<dyn ObjectCodec<T>>) -> Self {
        Self {
            store,
            path,
            codec,
            known: Mutex::new(None),
        }
    }

    async fn read(&self) -> Result<Option<(MonotonicId, Bytes)>, TransactionalObjectError> {
        let res = match self.store.get_opts(&self.path, GetOptions::default()).await {
            Ok(res) => res,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let version = UpdateVersion {
            e_tag: res.meta.e_tag.clone(),
            version: res.meta.version.clone(),
        };
        let bytes = res.bytes().await?;
        let newline = bytes
            .iter()
            .position(|&b| b == b'\n')
            .ok_or(TransactionalObjectError::InvalidObjectState)?;
        let id = std::str::from_utf8(&bytes[..newline])
            .ok()
            .and_then(|id| id.parse::<u64>().ok())
            .ok_or(TransactionalObjectError::InvalidObjectState)?;
        let id = MonotonicId::new(id);
        *self.known.lock() = Some((id, version));
        Ok(Some((id, bytes.slice(newline + 1..))))
    }

    /// The object version that holds version id `id`, or `ObjectVersionExists` when the object
    /// holds another.
    async fn version_of(&self, id: MonotonicId) -> Result<UpdateVersion, TransactionalObjectError> {
        if let Some((known, version)) = self.known.lock().clone()
            && known == id
        {
            return Ok(version);
        }
        match self.read().await? {
            Some((stored, _)) if stored == id => {
                let known = self.known.lock().clone();
                known
                    .map(|(_, version)| version)
                    .ok_or(TransactionalObjectError::InvalidObjectState)
            }
            _ => Err(TransactionalObjectError::ObjectVersionExists),
        }
    }
}

#[async_trait]
impl<T: Send + Sync> TransactionalStorageProtocol<T, MonotonicId> for SingleObjectProtocol<T> {
    async fn write(
        &self,
        current_id: Option<MonotonicId>,
        new_value: &T,
    ) -> Result<MonotonicId, TransactionalObjectError> {
        let (mode, id) = match current_id {
            None => (PutMode::Create, MonotonicId::initial()),
            Some(current) => (
                PutMode::Update(self.version_of(current).await?),
                current.next(),
            ),
        };
        let mut bytes = format!("{}\n", id.id()).into_bytes();
        bytes.extend_from_slice(&self.codec.encode(new_value));
        let written = self
            .store
            .put_opts(&self.path, PutPayload::from(bytes), PutOptions::from(mode))
            .await;
        match written {
            Ok(res) => {
                let version = UpdateVersion {
                    e_tag: res.e_tag,
                    version: res.version,
                };
                *self.known.lock() = Some((id, version));
                Ok(id)
            }
            Err(
                object_store::Error::Precondition { .. }
                | object_store::Error::AlreadyExists { .. },
            ) => Err(TransactionalObjectError::ObjectVersionExists),
            Err(e) => Err(e.into()),
        }
    }

    async fn try_read_latest(&self) -> Result<Option<(MonotonicId, T)>, TransactionalObjectError> {
        let Some((id, body)) = self.read().await? else {
            return Ok(None);
        };
        let value = self
            .codec
            .decode(&body)
            .map_err(TransactionalObjectError::CallbackError)?;
        Ok(Some((id, value)))
    }
}
