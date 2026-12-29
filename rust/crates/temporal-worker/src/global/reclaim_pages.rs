//! Read only the continuation token. No execution or deletion client is needed.
use crate::delete_namespace::executions::NEXT_PAGE;
use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::Deserialize;
use std::sync::Arc;
use temporal_common::{error::ServiceError, payload};
use temporal_workflow::{Error, Registry, value};

#[async_trait]
pub trait VisibilityPages: Send + Sync {
    async fn next_token(
        &self,
        id: &str,
        namespace: &str,
        query: &str,
        size: i64,
        token: Option<&[u8]>,
    ) -> Result<Vec<u8>, ServiceError>;
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Params {
    namespace: String,
    #[serde(rename = "NamespaceID")]
    namespace_id: String,
    page_size: i64,
    next_page_token: Option<String>,
}

pub(super) fn register(
    registry: &mut Registry,
    namespace: &str,
    id: &str,
    pages: Arc<dyn VisibilityPages>,
) {
    let scope = Arc::new((namespace.to_owned(), id.to_owned()));
    registry.activity(NEXT_PAGE, move |context, input| {
        let pages = pages.clone();
        let scope = scope.clone();
        async move {
            let invalid =
                || Error::application("invalid reclaim page request", "InvalidArgument", true);
            if !context.info.is_local {
                return Err(invalid());
            }
            let [arg] = input.as_ref().map_or(&[][..], |p| p.payloads.as_slice()) else {
                return Err(invalid());
            };
            let params: Params = value::from_json(Some(arg)).map_err(|_| invalid())?;
            if params.namespace != scope.0 || params.namespace_id != scope.1 {
                return Err(invalid());
            }
            let token = params
                .next_page_token
                .map(|s| STANDARD.decode(s))
                .transpose()
                .map_err(|_| invalid())?;
            let query = temporal_searchattribute::sadefs::query_with_any_namespace_division("");
            let next = pages
                .next_token(
                    &scope.1,
                    &scope.0,
                    &query,
                    params.page_size,
                    token.as_deref(),
                )
                .await
                .map_err(|err| crate::service_error(&err))?;
            Ok(Some(value::single(payload::from_bytes(next))))
        }
    });
}
