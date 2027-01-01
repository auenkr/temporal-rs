//! Workflow lists using the same sort values and page token as the Go visibility store.
use std::collections::BTreeMap;

use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::SecondsFormat;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use temporal_common::{
    enums::GoEnum,
    go::{self, Duration},
    metrics::Handler,
    payload,
};
use temporal_persistence::{
    DataBlob, PersistenceError as Error, Result,
    time::{self, Time},
};
use temporal_proto::temporal::api::enums::v1::WorkflowExecutionStatus;
use temporal_searchattribute::{self as sa, NameTypeMap};

use super::{HttpBulkTransport, query::Converter};
use crate::store::{Count, Division, ExecutionInfo, Page, Query, SearchAttributeSources};

pub struct WorkflowList {
    http: HttpBulkTransport,
    attributes: SearchAttributeSources,
    metrics: Handler,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase")]
struct Cursor {
    search_after: Option<Vec<Value>>,
    query_time: Option<Time>,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Next<'a> {
    search_after: &'a [Value],
    query_time: String,
}

#[derive(Deserialize)]
struct Response {
    hits: Hits,
}
#[derive(Deserialize)]
struct Hits {
    hits: Vec<Hit>,
}
#[derive(Deserialize)]
struct Hit {
    #[serde(rename = "_source")]
    source: Source,
    sort: Vec<Value>,
}

impl WorkflowList {
    pub(super) async fn put_mapping(&self, index: &str, fields: &sa::TypeMap) -> Result<()> {
        self.http.put_mapping(index, fields).await
    }

    async fn search(&self, index: &str, body: &Value) -> Result<Vec<u8>> {
        self.http.read(index, &["_search"], Some(body)).await
    }

    pub(super) async fn get(
        &self,
        index: &str,
        workflow: &str,
        run: &str,
    ) -> Result<ExecutionInfo> {
        #[derive(Deserialize)]
        struct Document {
            found: bool,
            #[serde(rename = "_source")]
            source: Option<Source>,
        }
        let id = super::document_id(workflow, run);
        let data = self.http.read(index, &["_doc", &id], None).await?;
        let types = self.attributes.types(index).await?;
        let doc: Document = serde_json::from_slice(&data).map_err(internal)?;
        if !doc.found {
            return Err(Error::NotFound(format!(
                "Workflow execution with RunId {run} not found"
            )));
        }
        doc.source
            .ok_or_else(|| internal("missing _source"))?
            .execution(&types)
    }

    pub(super) async fn count(&self, index: &str, query: &Query) -> Result<Count> {
        if !matches!(query.division, Division::Workflows) {
            return Err(Error::Unimplemented(
                "only workflow counts are enabled".into(),
            ));
        }
        let (mut converter, types) = self
            .attributes
            .converter(&Converter, index, query, &self.metrics)
            .await?;
        let params = converter.convert(&query.query)?;
        let mut filters: Vec<_> = params.filter.into_iter().collect();
        if !query.namespace_id.is_empty() {
            filters.push(json!({"term":{"NamespaceId":query.namespace_id}}));
        }
        let mut body = json!({"query":{"bool":{"filter":filters}}});
        // The shared converter permits one GROUP BY field per query.
        let Some(column) = params.group_by.first() else {
            #[derive(Deserialize)]
            struct Total {
                count: i64,
            }
            let data = self.http.read(index, &["_count"], Some(&body)).await?;
            let total: Total = serde_json::from_slice(&data).map_err(internal)?;
            return Ok(Count {
                count: total.count,
                ..Count::default()
            });
        };
        let field = column.field_name.as_str();
        let mut terms = json!({"field":field});
        if field == sa::sadefs::TEMPORAL_NAMESPACE_DIVISION {
            terms["missing"] = json!("");
        }
        body["size"] = json!(0);
        body["track_total_hits"] = json!(false);
        body["aggs"] = json!({(field):{"terms":terms}});
        let data = self.search(index, &body).await?;
        #[derive(Deserialize)]
        struct Aggregations {
            aggregations: BTreeMap<String, Buckets>,
        }
        #[derive(Deserialize)]
        struct Buckets {
            buckets: Vec<Bucket>,
        }
        #[derive(Deserialize)]
        struct Bucket {
            key: Value,
            doc_count: i64,
        }
        let mut response: Aggregations = serde_json::from_slice(&data).map_err(internal)?;
        let buckets = response
            .aggregations
            .remove(field)
            .ok_or_else(|| internal("missing aggregation"))?;
        let ty = types.get_type(field).map_err(internal)?;
        let mut result = Count::default();
        for bucket in buckets.buckets {
            let encoded = payload::encode(&bucket.key).map_err(internal)?;
            let value = sa::decode_value(&encoded, ty, false).map_err(internal)?;
            let group = sa::encode_value(value.as_ref(), ty).map_err(internal)?;
            result.groups.push((vec![group], bucket.doc_count));
            result.count += bucket.doc_count;
        }
        Ok(result)
    }
    pub fn new(
        http: HttpBulkTransport,
        attributes: SearchAttributeSources,
        metrics: Handler,
    ) -> Self {
        Self {
            http,
            attributes,
            metrics,
        }
    }

    pub async fn list(&self, index: &str, query: &Query, size: i32, token: &[u8]) -> Result<Page> {
        if !matches!(query.division, Division::Workflows) {
            return Err(Error::Unimplemented(
                "only workflow listing is enabled".into(),
            ));
        }
        let cursor = if token.is_empty() {
            Cursor::default()
        } else {
            serde_json::from_slice::<Option<Cursor>>(token)
                .map_err(|e| {
                    Error::InvalidArgument(format!("unable to deserialize page token: {e}"))
                })?
                .unwrap_or_default()
        };
        let now = cursor.query_time.unwrap_or_else(time::now);
        let (converter, types) = self
            .attributes
            .converter(&Converter, index, query, &self.metrics)
            .await?;
        let params = converter.with_query_time(now).convert(&query.query)?;
        if !params.group_by.is_empty() {
            return Err(Error::InvalidArgument(
                "GROUP BY clause is not supported".into(),
            ));
        }
        let mut filters: Vec<_> = params.filter.into_iter().collect();
        if !query.namespace_id.is_empty() {
            filters.push(json!({"term":{"NamespaceId":query.namespace_id}}));
        }
        let default = params.order_by.is_empty();
        let sort = if default {
            vec![
                json!({"CloseTime":{"order":"desc","missing":"_first"}}),
                json!({"StartTime":{"order":"desc","missing":"_first"}}),
            ]
        } else {
            let mut fields: Vec<_> = params
                .order_by
                .iter()
                .map(|(col, desc)| {
                    let order = if *desc { "desc" } else { "asc" };
                    json!({(&col.field_name):{"order":order,"missing":"_last"}})
                })
                .collect();
            fields.push(json!({"RunId":"desc"}));
            fields
        };
        let mut body = json!({"track_total_hits":false, "sort":sort});
        if size != 0 {
            body["size"] = json!(size);
        }
        if let Some(after) = cursor.search_after.filter(|a| !a.is_empty()) {
            if after.len() != sort.len() {
                return Err(Error::InvalidArgument(format!(
                    "invalid page token for given sort fields: expected {} fields, got {}",
                    sort.len(),
                    after.len()
                )));
            }
            if default {
                filters.push(after_default(&after)?);
            } else {
                body["search_after"] = Value::Array(after);
            }
        }
        body["query"] = json!({"bool":{"filter":filters}});
        let data = self.search(index, &body).await?;
        let response: Response = serde_json::from_slice(&data).map_err(internal)?;
        let hits = response.hits.hits;
        let mut page = Page::default();
        if let Some(last) = hits.last().filter(|_| hits.len() == size as usize) {
            page.next_page_token = go::json::to_vec(&Next {
                search_after: &last.sort,
                query_time: time::to_rfc3339_nano(now),
            })
            .map_err(internal)?;
        }
        page.executions = hits
            .into_iter()
            .map(|h| h.source.execution(&types))
            .collect::<Result<_>>()?;
        Ok(page)
    }
}

// Default pagination compares nanosecond timestamps lexicographically, with
// missing close times first. Elasticsearch uses integer extrema for missing dates.
fn after_default(after: &[Value]) -> Result<Value> {
    let date = |value: &Value| match value.as_i64() {
        Some(i64::MIN | i64::MAX) => Ok(None),
        Some(ns) => Ok(Some(
            Time::from_timestamp_nanos(ns).to_rfc3339_opts(SecondsFormat::Nanos, true),
        )),
        None => Err(Error::InvalidArgument(
            "invalid page token: expected integer timestamp".into(),
        )),
    };
    let start = date(&after[1])?.ok_or_else(|| {
        Error::Internal(
            "last field of sorter cannot be a nullable field: \"StartTime\" has null values".into(),
        )
    })?;
    let exists = json!({"exists":{"field":"CloseTime"}});
    let (older, same) = match date(&after[0])? {
        None => (exists.clone(), json!({"bool":{"must_not":[exists]}})),
        Some(close) => (
            json!({"range":{"CloseTime":{"lt":close}}}),
            json!({"term":{"CloseTime":close}}),
        ),
    };
    Ok(
        json!({"bool":{"minimum_should_match":1,"should":[older,{"bool":{"filter":[same,{"range":{"StartTime":{"lt":start}}}]}}]}}),
    )
}

fn internal(e: impl std::fmt::Display) -> Error {
    Error::Internal(format!(
        "unable to parse Elasticsearch visibility result: {e}"
    ))
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "PascalCase")]
struct Source {
    namespace_id: String,
    workflow_id: String,
    run_id: String,
    workflow_type: String,
    start_time: Option<Time>,
    execution_time: Option<Time>,
    close_time: Option<Time>,
    execution_duration: i64,
    execution_status: Option<String>,
    history_length: i64,
    history_size_bytes: i64,
    state_transition_count: i64,
    task_queue: String,
    parent_workflow_id: String,
    parent_run_id: String,
    root_workflow_id: String,
    root_run_id: String,
    memo: Option<String>,
    memo_encoding: String,
    #[serde(flatten)]
    attributes: BTreeMap<String, Value>,
}

impl Source {
    fn execution(self, types: &NameTypeMap) -> Result<ExecutionInfo> {
        if self.memo.is_some() && self.memo_encoding.is_empty() {
            return Err(internal("missing MemoEncoding"));
        }
        let memo = STANDARD
            .decode(self.memo.unwrap_or_default())
            .map_err(internal)?;
        let mut fields = BTreeMap::new();
        for (name, value) in self.attributes {
            let Ok(ty) = types.get_user_type(&name) else {
                continue;
            };
            let encoded = payload::encode(&value).map_err(internal)?;
            fields.insert(
                name,
                sa::decode_value(&encoded, ty, true).map_err(internal)?,
            );
        }
        let (search_attributes, error) = sa::encode(&fields, Some(types));
        if let Some(e) = error {
            return Err(internal(e));
        }
        let status = self
            .execution_status
            .as_deref()
            .map(WorkflowExecutionStatus::parse_go_name)
            .transpose()
            .map_err(internal)?
            .unwrap_or_default();
        Ok(ExecutionInfo {
            namespace_id: self.namespace_id,
            workflow_id: self.workflow_id,
            run_id: self.run_id,
            type_name: self.workflow_type,
            start_time: self.start_time.unwrap_or_else(time::zero),
            execution_time: self.execution_time.unwrap_or_else(time::zero),
            close_time: self.close_time.unwrap_or_else(time::zero),
            execution_duration: Duration::from_nanos(self.execution_duration),
            status: status as i32,
            history_length: self.history_length,
            history_size_bytes: self.history_size_bytes,
            state_transition_count: self.state_transition_count,
            task_queue: self.task_queue,
            parent_workflow_id: self.parent_workflow_id,
            parent_run_id: self.parent_run_id,
            root_workflow_id: self.root_workflow_id,
            root_run_id: self.root_run_id,
            memo: DataBlob::from_row(memo, &self.memo_encoding),
            search_attributes,
        })
    }
}
