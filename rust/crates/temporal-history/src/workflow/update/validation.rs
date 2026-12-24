use temporal_proto::temporal::api::update::v1::{Acceptance, Meta, Request, Response};

use crate::error::{Error, Result};

pub(super) const REQUEST: &str = "*update.Request";
pub(super) const ACCEPTANCE: &str = "*update.Acceptance";
pub(super) const REJECTION: &str = "*update.Rejection";
pub(super) const RESPONSE: &str = "*update.Response";

fn is_set(condition: bool, field: &str, message: &str) -> Result<()> {
    if condition {
        return Ok(());
    }
    Err(Error::invalid_argument(format!(
        "invalid {message}: {field} is not set"
    )))
}

fn meta(update_id: &str, meta: Option<&Meta>, message: &str) -> Result<()> {
    is_set(meta.is_some(), "meta", message)?;
    let actual = meta.map_or("", |meta| &meta.update_id);
    is_set(!actual.is_empty(), "meta.update_id", message)?;
    if actual != update_id {
        return Err(Error::invalid_argument(format!(
            "invalid {message}: meta.update_id != {update_id}"
        )));
    }
    Ok(())
}

pub(super) fn request(update_id: &str, request: &Request) -> Result<()> {
    meta(update_id, request.meta.as_ref(), REQUEST)?;
    is_set(request.input.is_some(), "input", REQUEST)?;
    let name = request.input.as_ref().map_or("", |input| &input.name);
    is_set(!name.is_empty(), "input.name", REQUEST)?;
    callbacks_have_request_id(request)
}

pub(super) fn callbacks_have_request_id(request: &Request) -> Result<()> {
    if request.completion_callbacks.is_empty() || !request.request_id.is_empty() {
        return Ok(());
    }
    Err(Error::invalid_argument(format!(
        "invalid {REQUEST}: request_id is required when completion_callbacks are set"
    )))
}

pub(super) fn acceptance(message: &Acceptance) -> Result<()> {
    is_set(
        message.accepted_request_sequencing_event_id != 0,
        "accepted_request_sequencing_event_id",
        ACCEPTANCE,
    )?;
    is_set(
        !message.accepted_request_message_id.is_empty(),
        "accepted_request_message_id",
        ACCEPTANCE,
    )
}

pub(super) fn response(update_id: &str, response: &Response) -> Result<()> {
    meta(update_id, response.meta.as_ref(), RESPONSE)?;
    is_set(response.outcome.is_some(), "outcome", RESPONSE)
}
