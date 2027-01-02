//! Cassandra QueueV2 uses a logical minimum and retains the highest physical
//! message as the allocator's high-water mark, even after a full deletion.
use super::*;
use temporal_persistence::{EncodingType, queue_v2_util as util, store::QueueV2, wire};

pub(super) struct Queues(pub(super) Arc<Session>);

fn decode(data: Vec<u8>, encoding: &str) -> Result<wire::Queue> {
    if encoding != "Proto3" {
        return Err(PersistenceError::Deserialization(format!(
            "invalid queue encoding {encoding}"
        )));
    }
    wire::decode(&DataBlob::proto3(data))
}
fn applied(result: QueryResult) -> Result<bool> {
    let rows = result.into_rows_result().map_err(unavailable)?;
    let row = rows.first_row::<Row>().map_err(unavailable)?;
    match row.columns.first() {
        Some(Some(CqlValue::Boolean(v))) => Ok(*v),
        _ => Err(unavailable("missing QueueV2 conditional result")),
    }
}
impl Queues {
    async fn metadata(&self, kind: i32, name: &str) -> Result<(wire::Queue, i64, bool)> {
        let rows=self.0.query_unpaged("SELECT metadata_payload,metadata_encoding,version FROM queues WHERE queue_type=? AND queue_name=?",(kind,name)).await.map_err(driver_error)?.into_rows_result().map_err(unavailable)?;
        let (data, encoding, version) = rows
            .maybe_first_row::<(Vec<u8>, String, i64)>()
            .map_err(unavailable)?
            .ok_or_else(|| {
                PersistenceError::NotFound(format!(
                    "queue with type {kind} and name {name} not found"
                ))
            })?;
        let known = util::has_only_known_fields(&data);
        Ok((decode(data, &encoding)?, version, known))
    }
    async fn last(&self, kind: i32, name: &str) -> Result<Option<i64>> {
        let rows=self.0.query_unpaged("SELECT message_id FROM queue_messages WHERE queue_type=? AND queue_name=? AND queue_partition=0 ORDER BY message_id DESC LIMIT 1",(kind,name)).await.map_err(driver_error)?.into_rows_result().map_err(unavailable)?;
        Ok(rows
            .maybe_first_row::<(i64,)>()
            .map_err(unavailable)?
            .map(|(id,)| id))
    }
}
#[async_trait]
impl QueueV2 for Queues {
    async fn create_queue(&self, kind: i32, name: &str) -> Result<()> {
        let result=self.0.query_unpaged("INSERT INTO queues (queue_type,queue_name,metadata_payload,metadata_encoding,version) VALUES (?,?,?,'Proto3',0) IF NOT EXISTS",(kind,name,util::encode_queue(0))).await.map_err(driver_error)?;
        if !applied(result)? {
            return Err(PersistenceError::QueueAlreadyExists(format!(
                "queue type {kind} and name {name}"
            )));
        }
        Ok(())
    }
    async fn enqueue_message(&self, kind: i32, name: &str, b: &DataBlob) -> Result<i64> {
        self.metadata(kind, name).await?;
        let id = self
            .last(kind, name)
            .await?
            .map_or(0, |v| v.wrapping_add(1));
        let result=self.0.query_unpaged("INSERT INTO queue_messages (queue_type,queue_name,queue_partition,message_id,message_payload,message_encoding) VALUES (?,?,0,?,?,?) IF NOT EXISTS",(kind,name,id,&b.data,b.encoding_type.as_str())).await.map_err(driver_error)?;
        if !applied(result)? {
            return Err(PersistenceError::ConditionFailed(
                "conflict inserting queue message, likely due to concurrent writes".into(),
            ));
        }
        Ok(id)
    }
    async fn read_messages(
        &self,
        kind: i32,
        name: &str,
        page: &PageRequest,
    ) -> Result<ReadMessagesResponse> {
        let (meta, _, _) = self.metadata(kind, name).await?;
        if page.page_size <= 0 {
            return Err(PersistenceError::InvalidPersistenceRequest(
                "non-positive page size for reading queue messages".into(),
            ));
        }
        let min = util::min_message_id_to_read(kind, name, &page.next_page_token, &meta)?;
        let rows=self.0.query_unpaged("SELECT message_id,message_payload,message_encoding FROM queue_messages WHERE queue_type=? AND queue_name=? AND queue_partition=0 AND message_id>=? ORDER BY message_id ASC LIMIT ?",(kind,name,min,page.page_size)).await.map_err(driver_error)?.into_rows_result().map_err(unavailable)?;
        let mut messages = vec![];
        for row in rows.rows::<(i64, Vec<u8>, String)>().map_err(unavailable)? {
            let (id, data, encoding) = row.map_err(unavailable)?;
            let encoding = EncodingType::parse(&encoding).ok_or_else(|| {
                PersistenceError::Deserialization(format!("unknown encoding {encoding}"))
            })?;
            messages.push(QueueV2Message {
                id,
                data: DataBlob::new(data, encoding),
            });
        }
        Ok(ReadMessagesResponse {
            next_page_token: util::next_read_messages_token(messages.last().map(|m| m.id)),
            messages,
        })
    }
    async fn range_delete_messages(&self, kind: i32, name: &str, max: i64) -> Result<Option<i64>> {
        if max < 0 {
            return Err(PersistenceError::InvalidPersistenceRequest(format!(
                "max message id for queue range delete is invalid: id is {max} but must be >= 0"
            )));
        }
        let (meta, version, known) = self.metadata(kind, name).await?;
        let min = util::partition(kind, name, &meta)?.min_message_id;
        let Some(last) = self.last(kind, name).await? else {
            return Ok(Some(0));
        };
        let Some(range) = util::delete_range(max, min, last) else {
            return Ok(Some(0));
        };
        if !known {
            return Err(PersistenceError::Unimplemented(
                "queue metadata contains unknown fields".into(),
            ));
        }
        // These are different partitions. A failed metadata CAS can follow
        // a committed range tombstone. Retrying the same range is safe.
        self.0.query_unpaged("DELETE FROM queue_messages WHERE queue_type=? AND queue_name=? AND queue_partition=0 AND message_id>=? AND message_id<=?",(kind,name,range.min_message_id,range.max_message_id)).await.map_err(driver_error)?;
        #[cfg(feature = "eval-queue-interrupt")]
        if kind == 3
            && name == "race"
            && std::env::var("GITHUB_ACTIONS").as_deref() == Ok("true")
            && let Some(dir) = std::env::var_os("QUEUE_CAS_GATE")
        {
            let dir = std::path::PathBuf::from(dir);
            std::fs::write(dir.join("deleted"), []).map_err(unavailable)?;
            let start = std::time::Instant::now();
            while !dir.join("resume").exists() {
                if start.elapsed().as_secs() >= 90 {
                    return Err(unavailable("fixture gate timed out"));
                }
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
        }
        let result=self.0.query_unpaged("UPDATE queues SET metadata_payload=?,metadata_encoding='Proto3',version=? WHERE queue_type=? AND queue_name=? IF version=?",(util::encode_queue(range.new_min_message_id),version.wrapping_add(1),kind,name,version)).await.map_err(driver_error)?;
        if !applied(result)? {
            return Err(PersistenceError::ConditionFailed(
                "conflict updating queue, likely due to concurrent writes".into(),
            ));
        }
        Ok(Some(range.messages_to_delete))
    }
    async fn list_queues(&self, kind: i32, page: &PageRequest) -> Result<ListQueuesResponse> {
        if page.page_size <= 0 {
            return Err(PersistenceError::InvalidPersistenceRequest(
                "non-positive page size for listing queues".into(),
            ));
        }
        let pager = CassandraQueues::new(self.0.clone(), Schema::Classic);
        let mut token = page.next_page_token.clone();
        let mut queues = Vec::new();
        for _ in 0..10 {
            let (result,next)=pager.page("SELECT queue_name,metadata_payload,metadata_encoding,version FROM queues WHERE queue_type=? ALLOW FILTERING".into(),vec![Int(kind)],page.page_size-queues.len() as i32,&token).await?;
            let rows = result.into_rows_result().map_err(unavailable)?;
            for row in rows
                .rows::<(String, Vec<u8>, String, i64)>()
                .map_err(unavailable)?
            {
                let (queue_name, data, encoding, _) = row.map_err(unavailable)?;
                let min =
                    util::partition(kind, &queue_name, &decode(data, &encoding)?)?.min_message_id;
                let last = self.last(kind, &queue_name).await?;
                queues.push(QueueInfo {
                    queue_name,
                    message_count: last.map_or(0, |v| v.wrapping_sub(min).wrapping_add(1)),
                    last_message_id: last.unwrap_or(-1),
                });
            }
            token = next;
            if token.is_empty() || queues.len() >= page.page_size as usize {
                break;
            }
        }
        Ok(ListQueuesResponse {
            queues,
            next_page_token: token,
        })
    }
}
