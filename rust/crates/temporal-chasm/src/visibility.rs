//! The component that updates the visibility record of an execution (`visibility.go`). It must be a
//! child of the root.

use std::collections::BTreeMap;

use temporal_common::error::ServiceError;
use temporal_common::payload;
use temporal_proto::temporal::api::common::v1::{Memo, Payload, SearchAttributes};
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmVisibilityData, ChasmVisibilityTaskData,
};
use temporal_searchattribute::sadefs;

use crate::component::{Component, ComponentField, DataField, Handle, LifecycleState};
use crate::context::{Context, MutableContext};
use crate::registry::{ComponentType, Library};
use crate::task::{SideEffectTaskHandler, TaskAttributes, TaskHandler, TaskInvocation, TaskType};
use crate::type_id::generate_type_id;

pub type Fields = BTreeMap<String, Payload>;

pub fn component_id() -> u32 {
    generate_type_id("core.vis")
}

pub fn task_id() -> u32 {
    generate_type_id("core.visTask")
}

/// The library with the components of the framework.
pub fn library() -> Library {
    Library::new("core")
        .component(ComponentType::new::<Visibility>("vis").detached())
        .task(TaskType::side_effect("visTask", VisibilityTask))
}

pub struct Visibility;

const SEARCH_ATTRIBUTES: DataField<SearchAttributes> = DataField::new("SA");
const MEMO: DataField<Memo> = DataField::new("Memo");

impl Component for Visibility {
    type Data = ChasmVisibilityData;

    const FIELDS: &'static [&'static str] = &[SEARCH_ATTRIBUTES.name(), MEMO.name()];

    fn lifecycle_state(
        _ctx: &Context<'_>,
        _this: Handle<Self>,
    ) -> Result<LifecycleState, ServiceError> {
        Ok(LifecycleState::Running)
    }
}

/// Runs on the visibility queue, which handles it without calling the handler.
pub struct VisibilityTask;

impl TaskHandler for VisibilityTask {
    type Component = Visibility;
    type Task = ChasmVisibilityTaskData;
}

impl SideEffectTaskHandler for VisibilityTask {
    fn validate(
        &self,
        ctx: &Context<'_>,
        component: Handle<Visibility>,
        _invocation: &TaskInvocation,
        task: &ChasmVisibilityTaskData,
    ) -> Result<bool, ServiceError> {
        Ok(task.transition_count == ctx.data(component)?.transition_count)
    }
}

/// Invalidates earlier tasks.
pub(crate) fn add_task(
    ctx: &mut MutableContext<'_>,
    this: Handle<Visibility>,
) -> Result<(), ServiceError> {
    let data = ctx.data_mut(this)?;
    data.transition_count += 1;
    let transition_count = data.transition_count;
    ctx.add_task::<VisibilityTask>(
        this,
        TaskAttributes::immediate(),
        ChasmVisibilityTaskData { transition_count },
    )
}

fn without_nil(mut fields: Fields) -> Fields {
    fields.retain(|_, payload| !payload::is_nil(payload));
    fields
}

fn check_names(fields: &Fields) -> Result<(), ServiceError> {
    match fields.keys().find(|name| sadefs::is_reserved(name)) {
        Some(name) => Err(ServiceError::invalid_argument(format!(
            "search attribute {name} is reserved by system"
        ))),
        None => Ok(()),
    }
}

/// Go's `NewVisibilityWithData` in a field of the root component. Nil payloads are left out.
pub fn create<P: Component>(
    ctx: &mut MutableContext<'_>,
    root: Handle<P>,
    field: ComponentField<Visibility>,
    search_attributes: Fields,
    memo: Fields,
) -> Result<Handle<Visibility>, ServiceError> {
    check_names(&search_attributes)?;
    let this = ctx.set_component(root, field, ChasmVisibilityData::default())?;
    let indexed_fields = without_nil(search_attributes);
    if !indexed_fields.is_empty() {
        ctx.set_data(this, SEARCH_ATTRIBUTES, SearchAttributes { indexed_fields })?;
    }
    let fields = without_nil(memo);
    if !fields.is_empty() {
        ctx.set_data(this, MEMO, Memo { fields })?;
    }
    add_task(ctx, this)?;
    Ok(this)
}

pub fn search_attributes(
    ctx: &Context<'_>,
    this: Handle<Visibility>,
) -> Result<Fields, ServiceError> {
    let data = ctx.data_field(this, SEARCH_ATTRIBUTES)?;
    Ok(data
        .map(|data| data.indexed_fields.clone())
        .unwrap_or_default())
}

pub fn memo(ctx: &Context<'_>, this: Handle<Visibility>) -> Result<Fields, ServiceError> {
    let data = ctx.data_field(this, MEMO)?;
    Ok(data.map(|data| data.fields.clone()).unwrap_or_default())
}

/// Nil payloads remove search attributes.
pub fn merge_search_attributes(
    ctx: &mut MutableContext<'_>,
    this: Handle<Visibility>,
    changes: Fields,
) -> Result<(), ServiceError> {
    if changes.is_empty() {
        return Ok(());
    }
    check_names(&changes)?;
    if ctx.data_field(this, SEARCH_ATTRIBUTES)?.is_none() {
        ctx.set_data(this, SEARCH_ATTRIBUTES, SearchAttributes::default())?;
    }
    if let Some(data) = ctx.data_field(this, SEARCH_ATTRIBUTES)? {
        payload::merge(&mut data.indexed_fields, changes);
        if data.indexed_fields.is_empty() {
            ctx.remove_data(this, SEARCH_ATTRIBUTES)?;
        }
    }
    add_task(ctx, this)
}

pub fn replace_search_attributes(
    ctx: &mut MutableContext<'_>,
    this: Handle<Visibility>,
    search_attributes: Fields,
) -> Result<(), ServiceError> {
    check_names(&search_attributes)?;
    let indexed_fields = without_nil(search_attributes);
    if !indexed_fields.is_empty() {
        ctx.set_data(this, SEARCH_ATTRIBUTES, SearchAttributes { indexed_fields })?;
    } else if ctx.data_field(this, SEARCH_ATTRIBUTES)?.is_some() {
        ctx.remove_data(this, SEARCH_ATTRIBUTES)?;
    } else {
        return Ok(());
    }
    add_task(ctx, this)
}

/// Nil payloads remove fields.
pub fn merge_memo(
    ctx: &mut MutableContext<'_>,
    this: Handle<Visibility>,
    changes: Fields,
) -> Result<(), ServiceError> {
    if changes.is_empty() {
        return Ok(());
    }
    if ctx.data_field(this, MEMO)?.is_none() {
        ctx.set_data(this, MEMO, Memo::default())?;
    }
    if let Some(data) = ctx.data_field(this, MEMO)? {
        payload::merge(&mut data.fields, changes);
        if data.fields.is_empty() {
            ctx.remove_data(this, MEMO)?;
        }
    }
    add_task(ctx, this)
}

pub fn replace_memo(
    ctx: &mut MutableContext<'_>,
    this: Handle<Visibility>,
    memo: Fields,
) -> Result<(), ServiceError> {
    let fields = without_nil(memo);
    if !fields.is_empty() {
        ctx.set_data(this, MEMO, Memo { fields })?;
    } else if ctx.data_field(this, MEMO)?.is_some() {
        ctx.remove_data(this, MEMO)?;
    } else {
        return Ok(());
    }
    add_task(ctx, this)
}
