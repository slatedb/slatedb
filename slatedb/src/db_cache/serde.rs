//! Serialize/Deserialize impls for CachedKey and CachedEntry to support DbCache impls that
//! can store cache items on-disk. Internally, the Serialize/Deserialize impls work by
//! converting these types to representations that derive Serialize/Deserialize. The purpose
//! of the indirection is to decouple the serialized format from the in-memory representation
//! used by the rest of the codebase.

use crate::db_cache::{CachedEntry, CachedItem, CachedKey, EncodedCachedFilter};
use crate::db_state::SsTableId;
use crate::error::SlateDBError;
use crate::filter_policy::BloomFilterPolicy;
use crate::format::block::Block;
use crate::format::sst_index::SsTableIndexOwned;
use crate::sst_stats::SstStats;
use bytes::Bytes;
use serde::de::Error;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::borrow::Cow;
use std::sync::Arc;
use ulid::Ulid;

// V1/V2 encoded `SsTableId` when it could identify either a WAL or compacted
// SST. Keep both variants, and their order, so existing cache keys remain
// decodable by bincode.
#[derive(Serialize, Deserialize)]
enum SerializedSsTableOrWalId {
    Wal(u64),
    Compacted(Ulid),
}

impl TryFrom<SerializedSsTableOrWalId> for SsTableId {
    type Error = &'static str;

    fn try_from(value: SerializedSsTableOrWalId) -> Result<Self, Self::Error> {
        match value {
            SerializedSsTableOrWalId::Wal(_) => Err("WAL entries are not valid in the SST cache"),
            SerializedSsTableOrWalId::Compacted(id) => Ok(SsTableId::from(id)),
        }
    }
}

// Mirrors the current `SsTableId`, which only wraps the ULID of a compacted
// SST.
#[derive(Serialize, Deserialize)]
struct SerializedSsTableId(Ulid);

impl From<SsTableId> for SerializedSsTableId {
    fn from(value: SsTableId) -> Self {
        Self(value.value())
    }
}

impl From<SerializedSsTableId> for SsTableId {
    fn from(value: SerializedSsTableId) -> Self {
        Self::from(value.0)
    }
}

// Bincode identifies enum variants by their index. New versions must be
// appended so the indices of existing cache-key formats remain stable.
#[derive(Serialize, Deserialize)]
enum SerializedCachedKey {
    V1(SerializedSsTableOrWalId, u64),
    V2(u64, SerializedSsTableOrWalId, u64),
    V3(u64, SerializedSsTableId, u64),
}

impl TryFrom<SerializedCachedKey> for CachedKey {
    type Error = &'static str;

    fn try_from(value: SerializedCachedKey) -> Result<Self, Self::Error> {
        Ok(match value {
            SerializedCachedKey::V1(sst_id, block_id) => CachedKey {
                db_cache_id: 0,
                sst_id: sst_id.try_into()?,
                block_id,
            },
            SerializedCachedKey::V2(db_cache_id, sst_id, block_id) => CachedKey {
                db_cache_id,
                sst_id: sst_id.try_into()?,
                block_id,
            },
            SerializedCachedKey::V3(db_cache_id, sst_id, block_id) => CachedKey {
                db_cache_id,
                sst_id: sst_id.into(),
                block_id,
            },
        })
    }
}

impl From<CachedKey> for SerializedCachedKey {
    fn from(value: CachedKey) -> Self {
        SerializedCachedKey::V3(value.db_cache_id, value.sst_id.into(), value.block_id)
    }
}

impl Serialize for CachedKey {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let serialized_key: SerializedCachedKey = self.clone().into();
        serialized_key.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for CachedKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let serialized_key = SerializedCachedKey::deserialize(deserializer)?;
        serialized_key.try_into().map_err(D::Error::custom)
    }
}

#[derive(Serialize, Deserialize)]
enum SerializedCachedEntryV1 {
    Block(Bytes),
    SsTableIndex(Bytes),
    BloomFilter(Bytes),
    SstStats(Bytes),
}

impl SerializedCachedEntryV1 {
    fn into_cached_entry(self) -> Result<CachedEntry, SlateDBError> {
        let item = match self {
            SerializedCachedEntryV1::Block(encoded) => {
                let block = Block::decode(encoded);
                CachedItem::Block(Arc::new(block))
            }
            SerializedCachedEntryV1::SsTableIndex(encoded) => {
                let index = SsTableIndexOwned::new(encoded)?;
                CachedItem::SsTableIndex(Arc::new(index))
            }
            SerializedCachedEntryV1::BloomFilter(encoded) => {
                // Produce an EncodedFilters item; decoding is deferred until
                // TableStore::read_filters resolves it against the configured
                // filter policies.
                CachedItem::EncodedFilters(Arc::from([EncodedCachedFilter {
                    name: BloomFilterPolicy::NAME.to_string(),
                    data: encoded,
                }]))
            }
            SerializedCachedEntryV1::SstStats(encoded) => {
                let stats = SstStats::decode(encoded)?;
                CachedItem::SstStats(Arc::new(stats))
            }
        };
        Ok(CachedEntry { item })
    }
}

/// Serialized representation of a composite filter block.
/// Format: list of (name, encoded_data) pairs.
#[derive(Serialize, Deserialize)]
struct SerializedCompositeFilters(Vec<(String, Bytes)>);

#[derive(Serialize, Deserialize)]
enum SerializedCachedEntryV2 {
    Filters(SerializedCompositeFilters),
}

#[derive(Serialize, Deserialize)]
enum SerializedCachedEntryV3 {
    SsTableIndex(SerializedSsTableIndex),
}

/// An SST index in the disk cache, stored as its arrays.
///
/// Each array is one byte string, with numbers in little-endian order. So on
/// a little-endian CPU, serializing, and estimating the serialized size,
/// copies no array. Foyer can estimate the size on each cache hit.
struct SerializedSsTableIndex(Arc<SsTableIndexOwned>);

/// The serialized form of [`SerializedSsTableIndex`].
#[derive(Serialize, Deserialize)]
struct SsTableIndexArrays<'a> {
    #[serde(borrow)]
    block_offsets: RawBytes<'a>,
    #[serde(borrow)]
    encoded_lens: Option<RawBytes<'a>>,
    #[serde(borrow)]
    index_keys: RawBytes<'a>,
    #[serde(borrow)]
    key_offsets: RawBytes<'a>,
}

/// A byte string that serde reads and writes in one piece, not byte by byte.
struct RawBytes<'a>(Cow<'a, [u8]>);

impl Serialize for RawBytes<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.0)
    }
}

impl<'de: 'a, 'a> Deserialize<'de> for RawBytes<'a> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = RawBytes<'de>;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a byte string")
            }

            fn visit_borrowed_bytes<E: Error>(self, v: &'de [u8]) -> Result<Self::Value, E> {
                Ok(RawBytes(Cow::Borrowed(v)))
            }

            fn visit_bytes<E: Error>(self, v: &[u8]) -> Result<Self::Value, E> {
                Ok(RawBytes(Cow::Owned(v.to_vec())))
            }

            fn visit_byte_buf<E: Error>(self, v: Vec<u8>) -> Result<Self::Value, E> {
                Ok(RawBytes(Cow::Owned(v)))
            }
        }
        deserializer.deserialize_bytes(Visitor)
    }
}

/// Returns the bytes of `values` in little-endian order. On a little-endian
/// CPU, this is a view of `values`, with no copy.
fn to_le_bytes<T: bytemuck::NoUninit, const N: usize>(
    values: &[T],
    #[allow(unused_variables)] to_le: fn(T) -> [u8; N],
) -> RawBytes<'_> {
    #[cfg(target_endian = "little")]
    let bytes = Cow::Borrowed(bytemuck::cast_slice(values));
    #[cfg(target_endian = "big")]
    let bytes = Cow::Owned(values.iter().flat_map(|&v| to_le(v)).collect());
    RawBytes(bytes)
}

/// Reads numbers of `N` bytes each, in little-endian order.
fn from_le_bytes<T, const N: usize>(
    bytes: &[u8],
    from_le: fn([u8; N]) -> T,
) -> Result<Box<[T]>, SlateDBError> {
    if !bytes.len().is_multiple_of(N) {
        return Err(SlateDBError::InvalidCachedIndex);
    }
    Ok(bytes
        .chunks_exact(N)
        .map(|chunk| {
            let mut value = [0u8; N];
            value.copy_from_slice(chunk);
            from_le(value)
        })
        .collect())
}

impl Serialize for SerializedSsTableIndex {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let index = &self.0;
        SsTableIndexArrays {
            block_offsets: to_le_bytes(index.block_offsets(), u64::to_le_bytes),
            encoded_lens: index
                .encoded_lens()
                .map(|lens| to_le_bytes(lens, u32::to_le_bytes)),
            index_keys: RawBytes(Cow::Borrowed(index.index_keys())),
            key_offsets: to_le_bytes(index.key_offsets(), u32::to_le_bytes),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for SerializedSsTableIndex {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let arrays = SsTableIndexArrays::deserialize(deserializer)?;
        let index = arrays.into_index().map_err(D::Error::custom)?;
        Ok(Self(Arc::new(index)))
    }
}

impl SsTableIndexArrays<'_> {
    fn into_index(self) -> Result<SsTableIndexOwned, SlateDBError> {
        let encoded_lens = match self.encoded_lens {
            Some(lens) => Some(from_le_bytes(&lens.0, u32::from_le_bytes)?),
            None => None,
        };
        SsTableIndexOwned::from_arrays(
            from_le_bytes(&self.block_offsets.0, u64::from_le_bytes)?,
            encoded_lens,
            self.index_keys.0.into_owned().into_boxed_slice(),
            from_le_bytes(&self.key_offsets.0, u32::from_le_bytes)?,
        )
    }
}

// Bincode identifies enum variants by their index. New versions must be
// appended so the indices of existing cache-entry formats remain stable.
#[derive(Serialize, Deserialize)]
enum SerializedCachedEntry {
    V1(SerializedCachedEntryV1),
    V2(SerializedCachedEntryV2),
    V3(SerializedCachedEntryV3),
}

impl SerializedCachedEntry {
    fn into_cached_entry(self) -> Result<CachedEntry, SlateDBError> {
        match self {
            SerializedCachedEntry::V1(entry) => entry.into_cached_entry(),
            SerializedCachedEntry::V3(SerializedCachedEntryV3::SsTableIndex(index)) => {
                Ok(CachedEntry {
                    item: CachedItem::SsTableIndex(index.0),
                })
            }
            SerializedCachedEntry::V2(entry) => match entry {
                SerializedCachedEntryV2::Filters(composite) => {
                    // Produce EncodedFilters; decoding is deferred until
                    // TableStore::read_filters resolves them against the
                    // configured filter policies.
                    let filters: Vec<EncodedCachedFilter> = composite
                        .0
                        .into_iter()
                        .map(|(name, data)| EncodedCachedFilter { name, data })
                        .collect();
                    Ok(CachedEntry {
                        item: CachedItem::EncodedFilters(filters.into()),
                    })
                }
            },
        }
    }
}

impl From<CachedEntry> for SerializedCachedEntry {
    fn from(value: CachedEntry) -> Self {
        match value.item {
            CachedItem::Block(block) => {
                let encoded = block.encode();
                SerializedCachedEntry::V1(SerializedCachedEntryV1::Block(encoded))
            }
            CachedItem::SsTableIndex(index) => SerializedCachedEntry::V3(
                SerializedCachedEntryV3::SsTableIndex(SerializedSsTableIndex(index)),
            ),
            CachedItem::Filters(filters) => {
                let pairs = filters
                    .iter()
                    .map(|nf| {
                        let mut buf = Vec::new();
                        nf.filter.encode(&mut buf);
                        (nf.name.clone(), Bytes::from(buf))
                    })
                    .collect();
                SerializedCachedEntry::V2(SerializedCachedEntryV2::Filters(
                    SerializedCompositeFilters(pairs),
                ))
            }
            CachedItem::EncodedFilters(filters) => {
                let pairs = filters
                    .iter()
                    .map(|ef| (ef.name.clone(), ef.data.clone()))
                    .collect();
                SerializedCachedEntry::V2(SerializedCachedEntryV2::Filters(
                    SerializedCompositeFilters(pairs),
                ))
            }
            CachedItem::SstStats(stats) => {
                let encoded = stats.encode();
                SerializedCachedEntry::V1(SerializedCachedEntryV1::SstStats(encoded))
            }
        }
    }
}

impl Serialize for CachedEntry {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let serialized_entry: SerializedCachedEntry = self.clone().into();
        serialized_entry.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for CachedEntry {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let serialized_entry = SerializedCachedEntry::deserialize(deserializer)?;
        serialized_entry
            .into_cached_entry()
            // the error returned by deserialize must be lowercase and not end in a .
            .map_err(|e| D::Error::custom(format!("slatedb error ({})", e).to_lowercase()))
    }
}

#[cfg(test)]
mod tests {
    use super::{
        RawBytes, SerializedCachedEntry, SerializedCachedEntryV1, SerializedCachedEntryV3,
        SerializedCachedKey, SerializedSsTableId, SsTableIndexArrays,
    };
    use crate::block_iterator::BlockIteratorLatest;
    use crate::db_cache::{CachedEntry, CachedItem, CachedKey};
    use crate::db_state::SsTableId;
    use crate::filter_policy::{BloomFilterPolicy, FilterPolicy, NamedFilter};
    use crate::flatbuffer_types::{BlockMeta, BlockMetaArgs, SsTableIndex, SsTableIndexArgs};
    use crate::format::sst::BlockBuilder;
    use crate::format::sst_index::SsTableIndexOwned;
    use crate::iter::IterationOrder;
    use crate::sst_stats::SstStats;
    use crate::test_utils::assert_iterator;
    use crate::types::RowEntry;
    use bytes::Bytes;
    use std::borrow::Cow;
    use std::sync::Arc;
    use ulid::Ulid;

    #[derive(serde::Serialize)]
    enum LegacySerializedSsTableOrWalId {
        Wal(u64),
        Compacted(Ulid),
    }

    #[derive(serde::Serialize)]
    enum LegacySerializedCachedKey {
        V1(LegacySerializedSsTableOrWalId, u64),
        V2(u64, LegacySerializedSsTableOrWalId, u64),
    }

    #[test]
    fn test_should_serialize_deserialize_compacted_sst_key() {
        let key = CachedKey {
            db_cache_id: 0,
            sst_id: SsTableId::from(Ulid::from((123, 456))),
            block_id: 99,
        };

        let encoded = bincode::serialize(&key).unwrap();
        let decoded: CachedKey = bincode::deserialize(&encoded).unwrap();

        assert_eq!(decoded, key);
    }

    #[test]
    fn test_should_serialize_cached_key_as_v3() {
        let key = CachedKey {
            db_cache_id: 5,
            sst_id: SsTableId::from(Ulid::from_parts(123, 0)),
            block_id: 99,
        };

        let encoded = bincode::serialize(&key).unwrap();
        let decoded: SerializedCachedKey = bincode::deserialize(&encoded).unwrap();

        match decoded {
            SerializedCachedKey::V3(db_cache_id, SerializedSsTableId(sst_id), block_id) => {
                assert_eq!(db_cache_id, key.db_cache_id);
                assert_eq!(sst_id, key.sst_id.value());
                assert_eq!(block_id, key.block_id);
            }
            _ => panic!("expected V3 cache key"),
        }
    }

    #[test]
    fn test_should_deserialize_legacy_compacted_sst_keys() {
        let sst_id = Ulid::from((123, 456));
        let expected_v1 = CachedKey {
            db_cache_id: 0,
            sst_id: SsTableId::from(sst_id),
            block_id: 98,
        };
        let expected_v2 = CachedKey {
            db_cache_id: 5,
            sst_id: SsTableId::from(sst_id),
            block_id: 99,
        };

        let encoded_v1 = bincode::serialize(&LegacySerializedCachedKey::V1(
            LegacySerializedSsTableOrWalId::Compacted(sst_id),
            expected_v1.block_id,
        ))
        .unwrap();
        let encoded_v2 = bincode::serialize(&LegacySerializedCachedKey::V2(
            expected_v2.db_cache_id,
            LegacySerializedSsTableOrWalId::Compacted(sst_id),
            expected_v2.block_id,
        ))
        .unwrap();

        assert_eq!(
            bincode::deserialize::<CachedKey>(&encoded_v1).unwrap(),
            expected_v1
        );
        assert_eq!(
            bincode::deserialize::<CachedKey>(&encoded_v2).unwrap(),
            expected_v2
        );
    }

    #[test]
    fn test_should_reject_legacy_wal_sst_key() {
        let encoded = bincode::serialize(&LegacySerializedCachedKey::V2(
            5,
            LegacySerializedSsTableOrWalId::Wal(123),
            99,
        ))
        .unwrap();

        let error = bincode::deserialize::<CachedKey>(&encoded).unwrap_err();
        assert!(error
            .to_string()
            .contains("WAL entries are not valid in the SST cache"));
    }

    #[tokio::test]
    async fn test_should_serialize_deserialize_block() {
        let rows = vec![
            RowEntry::new_value(b"foo", b"bar", 0),
            RowEntry::new_merge(b"biz", b"baz", 1),
            RowEntry::new_tombstone(b"bla", 2),
        ];
        let mut builder = BlockBuilder::new_latest(4096);
        for row in rows.iter() {
            assert!(builder.add(row.clone()).unwrap());
        }
        let block = Arc::new(builder.build().unwrap());
        let entry = CachedEntry {
            item: CachedItem::Block(block.clone()),
        };

        let encoded = bincode::serialize(&entry).unwrap();
        let decoded: CachedEntry = bincode::deserialize(&encoded).unwrap();

        let decoded_block = decoded.block().unwrap();
        assert!(block.as_ref() == decoded_block.as_ref());
        let mut iter = BlockIteratorLatest::new(decoded_block, IterationOrder::Ascending);
        assert_iterator(&mut iter, rows).await;
    }

    #[test]
    fn test_should_serialize_deserialize_index() {
        let first_keys = vec![b"foo".as_slice(), b"bar".as_slice(), b"baz".as_slice()];
        let index = Arc::new(build_index_with_first_keys(&first_keys));
        let entry = CachedEntry {
            item: CachedItem::SsTableIndex(index.clone()),
        };

        let encoded = bincode::serialize(&entry).unwrap();
        let decoded: CachedEntry = bincode::deserialize(&encoded).unwrap();

        let decoded_index = decoded.sst_index().unwrap();
        assert!(index.as_ref() == decoded_index.as_ref());
    }

    #[test]
    fn test_should_serialize_deserialize_filter() {
        let policy = BloomFilterPolicy::new(10);
        let mut builder = policy.builder();
        for k in [b"foo", b"bar", b"baz"] {
            builder.add_entry(&RowEntry::new(
                Bytes::copy_from_slice(k),
                crate::types::ValueDeletable::Value(Bytes::new()),
                0,
                None,
                None,
            ));
        }
        let filter = builder.build();
        let named = NamedFilter {
            name: BloomFilterPolicy::NAME.to_string(),
            filter: filter.clone(),
        };
        let entry = CachedEntry {
            item: CachedItem::Filters(Arc::from([named])),
        };

        let encoded = bincode::serialize(&entry).unwrap();
        let decoded: CachedEntry = bincode::deserialize(&encoded).unwrap();

        // Deserialization produces EncodedFilters, not Filters, because the
        // deserializer has no access to the filter policy list.
        assert!(decoded.filters().is_none());
        let encoded_filters = decoded.encoded_filters().unwrap();
        assert_eq!(1, encoded_filters.len());
        let decoded_ef = &encoded_filters[0];
        assert_eq!(decoded_ef.name, BloomFilterPolicy::NAME);
        // Verify the stored bytes round-trip to the original encoding.
        let mut original_bytes = Vec::new();
        filter.encode(&mut original_bytes);
        assert_eq!(Bytes::from(original_bytes), decoded_ef.data);
    }

    #[test]
    fn test_should_serialize_deserialize_stats() {
        let stats = Arc::new(SstStats {
            num_puts: 100,
            num_deletes: 10,
            num_merges: 5,
            raw_key_size: 2048,
            raw_val_size: 8192,
            block_stats: vec![],
        });
        let entry = CachedEntry {
            item: CachedItem::SstStats(stats.clone()),
        };

        let encoded = bincode::serialize(&entry).unwrap();
        let decoded: CachedEntry = bincode::deserialize(&encoded).unwrap();

        let decoded_stats = decoded.sst_stats().unwrap();
        assert_eq!(stats.as_ref(), decoded_stats.as_ref());
    }

    #[test]
    fn should_serialize_index_as_arrays() {
        let index = Arc::new(build_index_with_first_keys(&[b"", b"bar", b"baz"]));
        let entry = CachedEntry {
            item: CachedItem::SsTableIndex(index.clone()),
        };

        let encoded = bincode::serialize(&entry).unwrap();

        // The size estimate that Foyer uses matches the real size.
        assert_eq!(
            bincode::serialized_size(&entry).unwrap(),
            encoded.len() as u64
        );
        let decoded: SerializedCachedEntry = bincode::deserialize(&encoded).unwrap();
        let SerializedCachedEntry::V3(SerializedCachedEntryV3::SsTableIndex(decoded)) = decoded
        else {
            panic!("expected a V3 index entry");
        };
        assert!(index.as_ref() == decoded.0.as_ref());
    }

    #[test]
    fn should_round_trip_index_with_encoded_lens() {
        let index = Arc::new(
            SsTableIndexOwned::from_arrays(
                Box::new([0, 4096, 8192]),
                Some(Box::new([4000, 4010, 0])),
                Box::from(&b"abcd"[..]),
                Box::new([0, 0, 2, 4]),
            )
            .unwrap(),
        );
        let entry = CachedEntry {
            item: CachedItem::SsTableIndex(index.clone()),
        };

        let encoded = bincode::serialize(&entry).unwrap();
        let decoded: CachedEntry = bincode::deserialize(&encoded).unwrap();

        let decoded_index = decoded.sst_index().unwrap();
        assert!(index.as_ref() == decoded_index.as_ref());
        assert_eq!(decoded_index.encoded_len(1), 4010);
        assert_eq!(decoded_index.first_key(2), b"cd");
    }

    #[test]
    fn should_round_trip_empty_index() {
        let index = Arc::new(build_index_with_first_keys(&[]));
        let entry = CachedEntry {
            item: CachedItem::SsTableIndex(index.clone()),
        };

        let encoded = bincode::serialize(&entry).unwrap();
        let decoded: CachedEntry = bincode::deserialize(&encoded).unwrap();

        assert!(index.as_ref() == decoded.sst_index().unwrap().as_ref());
    }

    #[test]
    fn should_deserialize_v1_index_entry() {
        let index = build_index_with_first_keys(&[b"", b"bar", b"baz"]);
        let legacy = SerializedCachedEntry::V1(SerializedCachedEntryV1::SsTableIndex(index.data()));

        let encoded = bincode::serialize(&legacy).unwrap();
        let decoded: CachedEntry = bincode::deserialize(&encoded).unwrap();

        assert!(&index == decoded.sst_index().unwrap().as_ref());
    }

    fn le_u64(values: &[u64]) -> Vec<u8> {
        values.iter().flat_map(|v| v.to_le_bytes()).collect()
    }

    fn le_u32(values: &[u32]) -> Vec<u8> {
        values.iter().flat_map(|v| v.to_le_bytes()).collect()
    }

    #[rstest::rstest]
    // Valid arrays, so that the cases below fail only for their own reason.
    #[case(le_u64(&[0, 1]), Some(le_u32(&[7, 8])), b"ab".to_vec(), le_u32(&[0, 1, 2]), true)]
    // `key_offsets` has one entry too few.
    #[case(le_u64(&[0, 1]), None, b"ab".to_vec(), le_u32(&[0, 1]), false)]
    // `key_offsets` does not start at 0.
    #[case(le_u64(&[0, 1]), None, b"ab".to_vec(), le_u32(&[1, 1, 2]), false)]
    // `key_offsets` goes down.
    #[case(le_u64(&[0, 1]), None, b"ab".to_vec(), le_u32(&[0, 2, 1]), false)]
    // The last key does not end at the end of `index_keys`.
    #[case(le_u64(&[0, 1]), None, b"abc".to_vec(), le_u32(&[0, 1, 2]), false)]
    // `encoded_lens` has a different length.
    #[case(le_u64(&[0, 1]), Some(le_u32(&[7])), b"ab".to_vec(), le_u32(&[0, 1, 2]), false)]
    // `block_offsets` is not a whole number of `u64` values.
    #[case(vec![0; 12], None, b"ab".to_vec(), le_u32(&[0, 1, 2]), false)]
    fn should_check_index_arrays(
        #[case] block_offsets: Vec<u8>,
        #[case] encoded_lens: Option<Vec<u8>>,
        #[case] index_keys: Vec<u8>,
        #[case] key_offsets: Vec<u8>,
        #[case] valid: bool,
    ) {
        #[derive(serde::Serialize)]
        enum Entry<'a> {
            #[allow(dead_code)]
            V1(()),
            #[allow(dead_code)]
            V2(()),
            V3(EntryV3<'a>),
        }
        #[derive(serde::Serialize)]
        enum EntryV3<'a> {
            SsTableIndex(SsTableIndexArrays<'a>),
        }
        let raw = |bytes: Vec<u8>| RawBytes(Cow::Owned(bytes));
        let entry = Entry::V3(EntryV3::SsTableIndex(SsTableIndexArrays {
            block_offsets: raw(block_offsets),
            encoded_lens: encoded_lens.map(raw),
            index_keys: raw(index_keys),
            key_offsets: raw(key_offsets),
        }));

        let encoded = bincode::serialize(&entry).unwrap();

        assert_eq!(bincode::deserialize::<CachedEntry>(&encoded).is_ok(), valid);
    }

    fn build_index_with_first_keys(first_keys: &[&[u8]]) -> SsTableIndexOwned {
        let mut index_builder = flatbuffers::FlatBufferBuilder::new();
        let mut block_metas = Vec::new();
        for fk in first_keys {
            let fk = index_builder.create_vector(fk);
            let block_meta = BlockMeta::create(
                &mut index_builder,
                &BlockMetaArgs {
                    first_key: Some(fk),
                    offset: 0u64,
                    encoded_len: 0,
                },
            );
            block_metas.push(block_meta);
        }
        let block_metas = index_builder.create_vector(&block_metas);
        let index_wip = SsTableIndex::create(
            &mut index_builder,
            &SsTableIndexArgs {
                block_meta: Some(block_metas),
            },
        );
        index_builder.finish(index_wip, None);
        let index_bytes = Bytes::copy_from_slice(index_builder.finished_data());
        SsTableIndexOwned::new(index_bytes).unwrap()
    }
}
