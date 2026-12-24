use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use chrono::{DateTime, SecondsFormat};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use temporal_common::{
    error::ServiceError,
    metrics::{Handler, defs, tags},
};
use temporal_config::elasticsearch::Config;
use temporal_dynamicconfig::{Namespace, Property};
use temporal_persistence::{
    PersistenceError, Result,
    time::{self, Time},
};
use temporal_persistence_visibility_manager::DeleteWorkflowExecutionRequest;
use temporal_searchattribute::{self as sa, NameTypeMap, TypeMap, VisibilityStore, sadefs};

use super::{
    BoolQuery, Client, EsQuery, EsQueryConverter, ProcessorConfig, RangeQuery,
    client::Search,
    document,
    processor::{Operation, Processor},
};
use crate::{
    query::{QueryConverter, Value},
    store::{Closed, Count, ExecutionInfo, Page, Query, Record, SearchAttributeSources, Store},
};

#[derive(Clone)]
pub struct ElasticsearchConfig {
    pub disable_order_by_clause: Property<bool, Namespace>,
    /// Finds the next page with conditions instead of `search_after`, if the order is the default.
    pub enable_manual_pagination: Property<bool, Namespace>,
    /// `None` for services that only read.
    pub processor: Option<ProcessorConfig>,
}

/// Visibility in an index of Elasticsearch, which can be shared with Go servers.
pub struct ElasticsearchStore {
    client: Arc<Client>,
    index: String,
    attributes: SearchAttributeSources,
    config: ElasticsearchConfig,
    processor: Option<Processor>,
    metrics: Handler,
}

/// Go servers read and write the same JSON.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase")]
struct PageToken {
    /// The sort values of the last hit.
    #[serde(default)]
    search_after: Option<Vec<Json>>,
    /// What `NOW()` means on all pages. Older servers do not set it.
    #[serde(default)]
    query_time: Option<String>,
}

impl PageToken {
    fn parse(data: &[u8]) -> Result<(Vec<Json>, Option<Time>)> {
        let failed = |e: String| {
            PersistenceError::InvalidArgument(format!("unable to deserialize page token: {e}"))
        };
        if data.is_empty() {
            return Ok((Vec::new(), None));
        }
        let token: Option<Self> =
            serde_json::from_slice(data).map_err(|e| failed(e.to_string()))?;
        let Some(token) = token else {
            return Ok((Vec::new(), None));
        };
        let query_time = token
            .query_time
            .map(|text| {
                time::parse_rfc3339(&text).ok_or_else(|| failed(format!("cannot parse {text:?}")))
            })
            .transpose()?;
        Ok((token.search_after.unwrap_or_default(), query_time))
    }

    fn write(search_after: Vec<Json>, query_time: Time) -> Result<Vec<u8>> {
        let token = Self {
            search_after: Some(search_after),
            query_time: Some(time::to_rfc3339_nano(query_time)),
        };
        serde_json::to_vec(&token)
            .map_err(|e| PersistenceError::Internal(format!("unable to serialize page token: {e}")))
    }
}

/// Newest first, open executions before closed ones. The index is sorted like that.
const DEFAULT_ORDER: [&str; 2] = [sadefs::CLOSE_TIME, sadefs::START_TIME];

fn default_sort() -> Vec<Json> {
    DEFAULT_ORDER
        .map(|field| json!({ field: { "order": "desc", "missing": "_first" } }))
        .into()
}

/// The values of [`DEFAULT_ORDER`] in a page token. `None` for a missing time.
fn parse_default_order(search_after: &[Json]) -> Result<Vec<Option<Value>>> {
    search_after
        .iter()
        .map(|value| match value.as_i64() {
            Some(i64::MAX | i64::MIN) => Ok(None),
            Some(nanos) => {
                let time = DateTime::from_timestamp_nanos(nanos);
                let text = time.to_rfc3339_opts(SecondsFormat::Nanos, true);
                Ok(Some(Value::String(text)))
            }
            None => Err(PersistenceError::InvalidArgument(format!(
                "invalid page token: expected interger type, got {value}"
            ))),
        })
        .collect()
}

/// Conditions of which each document after the given one matches exactly one, in the default order.
/// With the values `a` and `b` they are `A < a` and `A = a AND B < b`.
fn after(last: &[Option<Value>]) -> Result<Vec<EsQuery>> {
    if let Some(None) = last.last() {
        return Err(PersistenceError::Internal(format!(
            "last field of sorter cannot be a nullable field: {:?} has null values",
            sadefs::START_TIME
        )));
    }
    let fields: Vec<_> = DEFAULT_ORDER.into_iter().zip(last).collect();
    let conditions = (0..fields.len()).map(|k| {
        let mut query = BoolQuery::default();
        for (field, value) in &fields[..k] {
            let field = (*field).to_owned();
            match value {
                Some(value) => query.filter.push(EsQuery::Term(field, value.clone())),
                None => query.must_not.push(EsQuery::Exists(field)),
            }
        }
        let (field, value) = &fields[k];
        let field = (*field).to_owned();
        query.filter.push(match value {
            Some(value) => EsQuery::Range(RangeQuery {
                field,
                lower: None,
                upper: Some((value.clone(), false)),
            }),
            None => EsQuery::Exists(field),
        });
        query.into()
    });
    Ok(conditions.collect())
}

struct Params {
    query: Option<BoolQuery>,
    sort: Vec<Json>,
    group_by: Option<String>,
}

fn convert(query: &Query, converter: &mut QueryConverter<'_, EsQueryConverter>) -> Result<Params> {
    let params = converter.convert(&query.query)?;
    let namespace = (!query.namespace_id.is_empty()).then(|| {
        let id = Value::String(query.namespace_id.clone());
        EsQuery::Term(sadefs::NAMESPACE_ID.to_owned(), id)
    });
    let query = match (namespace, params.filter) {
        (None, None) => None,
        (None, Some(EsQuery::Bool(query))) => Some(query),
        (namespace, filter) => Some(BoolQuery::all(
            namespace.into_iter().chain(filter).collect(),
        )),
    };
    let sort = params.order_by.iter().map(|(column, descending)| {
        let order = if *descending { "desc" } else { "asc" };
        json!({ &column.field_name: { "order": order, "missing": "_last" } })
    });
    Ok(Params {
        query,
        sort: sort.collect(),
        group_by: params.group_by.into_iter().next().map(|c| c.field_name),
    })
}

impl ElasticsearchStore {
    /// Must run inside a Tokio runtime. Does not connect to Elasticsearch.
    pub fn new(
        settings: &Config,
        attributes: SearchAttributeSources,
        config: ElasticsearchConfig,
        metrics: &Handler,
    ) -> Result<Self> {
        let client = Client::new(settings).map_err(|e| {
            PersistenceError::Other(format!(
                "unable to create Elasticsearch client (URL = {}://{}, username = {:?}): {e}",
                settings.url.scheme, settings.url.host, settings.username
            ))
        })?;
        let client = Arc::new(client);
        let processor = config
            .processor
            .as_ref()
            .map(|config| Processor::start(client.clone(), config, metrics));
        Ok(Self {
            client,
            index: settings.visibility_index().to_owned(),
            attributes,
            config,
            processor,
            metrics: metrics.with_tags(&[tags::operation(defs::names::ELASTICSEARCH_VISIBILITY)]),
        })
    }

    async fn index(&self, record: &Record, closed: Option<&Closed>) -> Result<()> {
        let document = async {
            let types = self.attributes.types(&self.index).await?;
            document::encode(record, closed, &types)
        };
        let document = document.await.inspect_err(|_| {
            defs::ELASTICSEARCH_DOCUMENT_GENERATE_FAILURES_COUNT
                .with(&self.metrics)
                .record(1);
        })?;
        let operation = Operation::index(
            &self.index,
            document::id(&record.workflow_id, &record.run_id),
            record.task_id,
            document::task_key(record),
            &document,
        )?;
        self.write(operation).await
    }

    async fn write(&self, operation: Operation) -> Result<()> {
        let (Some(processor), Some(config)) = (&self.processor, &self.config.processor) else {
            return Err(PersistenceError::Internal(
                "this service has no Elasticsearch processor for writes".into(),
            ));
        };
        let Some(ack) = processor.add(operation).await else {
            return Err(PersistenceError::Internal(
                "visibility task received error: visibility processor was shut down".into(),
            ));
        };
        let timeout = config.ack_timeout.get();
        match tokio::time::timeout(timeout.to_std(), ack.wait()).await {
            Ok(true) => Ok(()),
            Ok(false) => Err(PersistenceError::Unavailable(
                "visibility task received NACK".into(),
            )),
            Err(_) => Err(PersistenceError::Timeout(format!(
                "visibility task timed out waiting for ACK after {timeout}"
            ))),
        }
    }

    fn read(&self, id: &str, source: &Json, types: &NameTypeMap) -> Result<ExecutionInfo> {
        document::decode(id, source, types).inspect_err(|_| {
            defs::ELASTICSEARCH_DOCUMENT_PARSE_FAILURES_COUNT
                .with(&self.metrics)
                .record(1);
        })
    }

    /// The request for a page.
    fn search(
        &self,
        query: &Query,
        params: Params,
        page_size: i32,
        search_after: Vec<Json>,
    ) -> Result<Search> {
        let invalid = |msg: &str| Err(PersistenceError::InvalidArgument(msg.to_owned()));
        if params.group_by.is_some() {
            return invalid("GROUP BY clause is not supported");
        }
        let namespace = query.namespace.as_str();
        let is_default = params.sort.is_empty();
        let sort = if is_default {
            default_sort()
        } else {
            // It can be slow, which blocks writes.
            if self.config.disable_order_by_clause.value(namespace) {
                return invalid("ORDER BY clause is not supported");
            }
            defs::ELASTICSEARCH_CUSTOM_ORDER_BY_CLAUSE_COUNT
                .with(&self.metrics)
                .record_with(1, &[tags::namespace(namespace)]);
            let mut sort = params.sort;
            // Makes the order unambiguous.
            sort.push(json!({ sadefs::RUN_ID: { "order": "desc" } }));
            sort
        };
        let mut search = Search {
            query: None,
            sort,
            size: page_size,
            search_after: Vec::new(),
        };
        let mut filter = params.query;
        if !search_after.is_empty() {
            if search_after.len() != search.sort.len() {
                return invalid(&format!(
                    "invalid page token for given sort fields: expected {} fields, got {}",
                    search.sort.len(),
                    search_after.len()
                ));
            }
            if is_default && self.config.enable_manual_pagination.value(namespace) {
                let mut query = filter.unwrap_or_default();
                if !query.should.is_empty() {
                    query = BoolQuery::all(vec![query.into()]);
                }
                query.should = after(&parse_default_order(&search_after)?)?;
                filter = Some(query);
            } else {
                search.search_after = search_after;
            }
        }
        search.query = filter.map(|query| EsQuery::from(query).to_json());
        Ok(search)
    }
}

impl VisibilityStore for ElasticsearchStore {
    fn index_name(&self) -> &str {
        &self.index
    }

    fn validate_custom_search_attributes(
        &self,
        values: &BTreeMap<String, Option<sa::Value>>,
    ) -> Result<(), ServiceError> {
        validate(values)
    }
}

fn validate(values: &BTreeMap<String, Option<sa::Value>>) -> Result<(), ServiceError> {
    let errors: Vec<_> = values
        .values()
        .flatten()
        .filter_map(|value| document::validate(value).err())
        .map(|e| format!("[{e}]"))
        .collect();
    if errors.is_empty() {
        return Ok(());
    }
    Err(ServiceError::invalid_argument(format!(
        "Visibility store validation errors: {}",
        errors.join(", ")
    )))
}

#[async_trait]
impl Store for ElasticsearchStore {
    fn name(&self) -> &str {
        "elasticsearch"
    }

    /// Unlike in SQL databases, this replaces an older record.
    async fn record_started(&self, record: &Record) -> Result<()> {
        self.index(record, None).await
    }

    async fn record_closed(&self, record: &Record, closed: &Closed) -> Result<()> {
        self.index(record, Some(closed)).await
    }

    async fn upsert(&self, record: &Record) -> Result<()> {
        self.index(record, None).await
    }

    async fn delete(&self, request: &DeleteWorkflowExecutionRequest) -> Result<()> {
        let id = document::id(&request.workflow_id, &request.run_id);
        self.write(Operation::delete(&self.index, id, request.task_id))
            .await
    }

    async fn list(&self, query: &Query, page_size: i32, page_token: &[u8]) -> Result<Page> {
        let (converter, types) = self
            .attributes
            .converter(&EsQueryConverter, &self.index, query, &self.metrics)
            .await?;
        let (search_after, query_time) = PageToken::parse(page_token)?;
        let query_time = query_time.unwrap_or_else(time::now);
        let params = convert(query, &mut converter.with_query_time(query_time))?;
        let search = self.search(query, params, page_size, search_after)?;
        let mut hits = self
            .client
            .search(&self.index, &search)
            .await
            .map_err(|e| e.during(query.operation))?;

        let executions = hits
            .iter()
            .map(|hit| self.read(&hit.id, &hit.source, &types))
            .collect::<Result<_>>()?;
        let full = usize::try_from(page_size).is_ok_and(|size| size == hits.len());
        let next_page_token = match hits.pop() {
            Some(last) if full => PageToken::write(last.sort, query_time)?,
            _ => Vec::new(),
        };
        Ok(Page {
            executions,
            next_page_token,
        })
    }

    async fn count(&self, query: &Query) -> Result<Count> {
        let (mut converter, types) = self
            .attributes
            .converter(&EsQueryConverter, &self.index, query, &self.metrics)
            .await?;
        let params = convert(query, &mut converter)?;
        let filter = params.query.map(|query| EsQuery::from(query).to_json());
        let Some(field) = params.group_by else {
            let count = self.client.count(&self.index, filter.as_ref()).await;
            return Ok(Count {
                count: count.map_err(|e| e.during(query.operation))?,
                groups: Vec::new(),
            });
        };

        // Workflows do not have the field. They would not be counted.
        let missing = (field == sadefs::TEMPORAL_NAMESPACE_DIVISION).then_some("");
        let buckets = self
            .client
            .count_by(&self.index, filter.as_ref(), &field, missing)
            .await
            .map_err(|e| e.during(query.operation))?;
        let other = |e: String| PersistenceError::Other(e);
        let value_type = types.get_type(&field).map_err(|e| other(e.to_string()))?;
        let mut result = Count::default();
        for (key, count) in buckets {
            let value = document::parse_value(&key, value_type)
                .map_err(|e| other(format!("unable to parse value {key}: {e}")))?;
            let value = sa::encode_value(Some(&value), value_type)
                .map_err(|e| other(format!("unable to encode value {key}: {e}")))?;
            let count = count
                .as_i64()
                .ok_or_else(|| other(format!("unable to parse 'doc_count' field: {count}")))?;
            result.count += count;
            result.groups.push((vec![value], count));
        }
        Ok(result)
    }

    async fn get(&self, _: &str, run_id: &str, workflow_id: &str) -> Result<ExecutionInfo> {
        let id = document::id(workflow_id, run_id);
        let hit = self
            .client
            .get(&self.index, &id)
            .await
            .map_err(|e| e.during("GetWorkflowExecution"))?;
        let types = self.attributes.types(&self.index).await?;
        let Some(hit) = hit else {
            return Err(PersistenceError::NotFound(format!(
                "Workflow execution with RunId {run_id} not found"
            )));
        };
        self.read(&hit.id, &hit.source, &types)
    }

    async fn add_search_attributes(&self, search_attributes: &TypeMap) -> Result<()> {
        let change = async {
            self.client
                .put_mapping(&self.index, search_attributes)
                .await?;
            self.client.wait_for_yellow_status(&self.index).await
        };
        change
            .await
            .map_err(|e| PersistenceError::Other(e.to_string()))
    }

    async fn close(&self) {
        if let Some(processor) = &self.processor {
            processor.stop().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use temporal_searchattribute::testing::{TestMapper, TestMapperProvider, TestProvider};

    use super::*;
    use crate::store::Division;

    fn store(manual_pagination: bool, disable_order_by: bool) -> ElasticsearchStore {
        let mut settings = Config::default();
        settings.url.scheme = "http".into();
        settings.url.host = "localhost:9200".into();
        let attributes = SearchAttributeSources {
            types: Arc::new(TestProvider::Sql),
            mappers: Arc::new(TestMapperProvider::new(TestMapper::default())),
        };
        let config = ElasticsearchConfig {
            disable_order_by_clause: Property::fixed(disable_order_by),
            enable_manual_pagination: Property::fixed(manual_pagination),
            processor: None,
        };
        ElasticsearchStore::new(&settings, attributes, config, &Handler::noop()).unwrap()
    }

    async fn search(
        store: &ElasticsearchStore,
        namespace: &str,
        query: &str,
        search_after: Vec<Json>,
    ) -> Result<Search> {
        let query = Query {
            operation: "Test",
            namespace_id: match namespace {
                "" => String::new(),
                _ => "id".into(),
            },
            namespace: namespace.into(),
            division: Division::Workflows,
            query: query.into(),
        };
        let metrics = Handler::noop();
        let (mut converter, _) = store
            .attributes
            .converter(&EsQueryConverter, "", &query, &metrics)
            .await?;
        let params = convert(&query, &mut converter)?;
        store.search(&query, params, 10, search_after)
    }

    fn no_division() -> Json {
        json!({"bool": {"must_not": [{"exists": {"field": "TemporalNamespaceDivision"}}]}})
    }

    #[tokio::test]
    async fn adds_the_namespace_and_the_order() {
        let store = store(true, false);
        let request = search(&store, "test-namespace", "", vec![]).await.unwrap();
        assert_eq!(
            request.query,
            Some(json!({"bool": {"filter": [{"term": {"NamespaceId": "id"}}, no_division()]}}))
        );
        assert_eq!(
            Json::from(request.sort),
            json!([
                {"CloseTime": {"order": "desc", "missing": "_first"}},
                {"StartTime": {"order": "desc", "missing": "_first"}},
            ])
        );
        assert_eq!(request.size, 10);

        let request = search(&store, "", "", vec![]).await.unwrap();
        assert_eq!(request.query, Some(no_division()));

        let query = "ORDER BY AliasForInt01 DESC, WorkflowId";
        let token = vec![json!(1), json!("wf"), json!("run")];
        let request = search(&store, "test-namespace", query, token.clone())
            .await
            .unwrap();
        assert_eq!(
            Json::from(request.sort),
            json!([
                {"Int01": {"order": "desc", "missing": "_last"}},
                {"WorkflowId": {"order": "asc", "missing": "_last"}},
                {"RunId": {"order": "desc"}},
            ])
        );
        assert_eq!(request.search_after, token);
    }

    #[tokio::test]
    async fn finds_the_next_page() {
        let last = vec![json!(1_700_000_000_000_000_001_i64), json!(5)];
        let request = search(&store(false, false), "", "", last.clone())
            .await
            .unwrap();
        assert_eq!(request.query, Some(no_division()));
        assert_eq!(request.search_after, last);

        let store = store(true, false);
        let request = search(&store, "", "", last).await.unwrap();
        assert!(request.search_after.is_empty());
        let close_time = "2023-11-14T22:13:20.000000001Z";
        let start_time = "1970-01-01T00:00:00.000000005Z";
        let next = json!([
            {"bool": {"filter": [{"range": {"CloseTime": {"lt": close_time}}}]}},
            {"bool": {"filter": [
                {"term": {"CloseTime": close_time}},
                {"range": {"StartTime": {"lt": start_time}}},
            ]}},
        ]);
        let query = request.query.unwrap();
        assert_eq!(query["bool"]["should"], next);
        assert_eq!(query["bool"]["must_not"], no_division()["bool"]["must_not"]);

        // The last execution is open.
        let last = vec![json!(i64::MAX), json!(5)];
        let query = search(&store, "", "", last).await.unwrap().query.unwrap();
        assert_eq!(
            query["bool"]["should"],
            json!([
                {"bool": {"filter": [{"exists": {"field": "CloseTime"}}]}},
                {"bool": {
                    "must_not": [{"exists": {"field": "CloseTime"}}],
                    "filter": [{"range": {"StartTime": {"lt": start_time}}}],
                }},
            ])
        );
    }

    #[tokio::test]
    async fn rejects_requests() {
        let store = store(true, true);
        for (query, last, expected) in [
            (
                "GROUP BY ExecutionStatus",
                vec![],
                "GROUP BY clause is not supported",
            ),
            (
                "ORDER BY WorkflowId",
                vec![],
                "ORDER BY clause is not supported",
            ),
            (
                "",
                vec![json!(1)],
                "invalid page token for given sort fields: expected 2 fields, got 1",
            ),
            (
                "",
                vec![json!("a"), json!(1)],
                "invalid page token: expected interger type, got \"a\"",
            ),
        ] {
            assert_eq!(
                search(&store, "test-namespace", query, last).await,
                Err(PersistenceError::InvalidArgument(expected.into()))
            );
        }
        let last = vec![json!(1), json!(i64::MAX)];
        let error = search(&store, "", "", last).await.unwrap_err();
        assert!(matches!(error, PersistenceError::Internal(_)));
    }

    #[test]
    fn reads_and_writes_tokens_of_go() {
        let json = br#"{"SearchAfter":[9223372036854775807,"a",null,1.5],"QueryTime":"2023-03-21T14:00:32.5Z"}"#;
        let (search_after, query_time) = PageToken::parse(json).unwrap();
        assert_eq!(
            search_after,
            [json!(i64::MAX), json!("a"), Json::Null, json!(1.5)]
        );
        assert_eq!(
            PageToken::write(search_after, query_time.unwrap()).unwrap(),
            json
        );
        for empty in ["", "null", "{}", r#"{"SearchAfter":null,"QueryTime":null}"#] {
            assert_eq!(PageToken::parse(empty.as_bytes()), Ok((vec![], None)));
        }
        for invalid in ["{", r#"{"QueryTime":"now"}"#] {
            assert!(PageToken::parse(invalid.as_bytes()).is_err());
        }
    }

    #[test]
    fn lists_all_invalid_values() {
        let long = || Some(sa::Value::String("x".repeat(40_000)));
        let mut values = BTreeMap::from([("a".to_owned(), Some("b".into())), ("b".into(), None)]);
        assert!(validate(&values).is_ok());
        values.insert("c".into(), long());
        values.insert("d".into(), long());
        let error = "[strings with more than 32766 bytes are not supported (got string of len \
                     40000)]";
        assert_eq!(
            validate(&values).unwrap_err().message(),
            format!("Visibility store validation errors: {error}, {error}")
        );
    }
}
