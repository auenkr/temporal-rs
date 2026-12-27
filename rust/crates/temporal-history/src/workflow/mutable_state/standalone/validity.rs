use super::*;

impl MutableState {
    pub(crate) fn validate_activity_reference(
        &self,
        reference: &ComponentRef,
        stamp: i32,
    ) -> Result<bool> {
        // The root is identified by the execution alone, even if the caller
        // supplied an initial component transition.
        if reference.path.is_empty() {
            return self.standalone_valid(stamp);
        }
        let missing = || {
            Error::not_found(format!(
                "activity not found for ID: {}",
                reference.key.business_id
            ))
        };
        let path = temporal_chasm::path::encode(&reference.path, false)?;
        let node = self.chasm_nodes.get(&path).ok_or_else(missing)?;
        if reference.component_initial.is_some()
            && !temporal_chasm::transition_history::compare(
                reference.component_initial.as_ref(),
                node.metadata.initial_versioned_transition.as_ref(),
            )
            .is_eq()
        {
            return Err(missing());
        }

        // Go ReadComponent distinguishes materialized activity data, lazy data
        // and a component of the wrong type. Return the wire errors safely.
        let message = match node.metadata.attributes.as_ref() {
            Some(Attributes::ComponentAttributes(component))
                if component.type_id == temporal_chasm::visibility::component_id() =>
            {
                "interface conversion: chasm.Component is *chasm.Visibility, not *activity.Activity"
            }
            Some(Attributes::DataAttributes(_)) => match path.as_str() {
                "LastAttempt" => {
                    "component value is not of type Component: *activitypb.ActivityAttemptState"
                }
                "RequestData" => {
                    "component value is not of type Component: *activitypb.ActivityRequestData"
                }
                _ => "expect chasm node to have ComponentAttributes: actual attributes: &{}",
            },
            _ => return Err(missing()),
        };
        Err(Error::internal(message))
    }
}
