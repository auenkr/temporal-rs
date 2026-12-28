use crate::delete_namespace::{
    GENERATE_DELETED_NAMESPACE_NAME, RENAME_NAMESPACE, generate_deleted_namespace_name,
    rename_namespace,
};
use temporal_persistence::manager::MetadataManager;
use temporal_proto::temporal::api::common::v1::Payloads;
use temporal_workflow::{Error, Registry, value};

fn arguments<const COUNT: usize>(
    local: bool,
    input: Option<Payloads>,
) -> Result<[String; COUNT], Error> {
    if !local {
        return Err(Error::application("local activity required", "", true));
    }
    let payloads = input.unwrap_or_default().payloads;
    if payloads.len() != COUNT {
        return Err(Error::application("invalid argument count", "", true));
    }
    let mut result = std::array::from_fn(|_| String::new());
    for (slot, payload) in result.iter_mut().zip(&payloads) {
        *slot = value::from_json(Some(payload))
            .map_err(|error| Error::application(error.to_string(), "", true))?;
    }
    Ok(result)
}

pub(super) fn register(registry: &mut Registry, metadata: MetadataManager) {
    let lookup = metadata.clone();
    registry.activity(GENERATE_DELETED_NAMESPACE_NAME, move |context, input| {
        let lookup = lookup.clone();
        async move {
            let [id, name] = arguments::<2>(context.info.is_local, input)?;
            let deleted = generate_deleted_namespace_name(&lookup, &id, &name)
                .await
                .map_err(|error| Error::application(error.to_string(), "", false))?;
            Ok(Some(value::single(value::json(&deleted))))
        }
    });
    registry.activity(RENAME_NAMESPACE, move |context, input| {
        let metadata = metadata.clone();
        async move {
            let [id, previous, new] = arguments::<3>(context.info.is_local, input)?;
            rename_namespace(&metadata, None, &id, &previous, &new)
                .await
                .map_err(|error| crate::service_error(&error))?;
            Ok(None)
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_only_ordered_strings() {
        let mut input = Payloads {
            payloads: vec![value::json("id"), value::json("previous")],
        };
        assert!(arguments::<2>(false, Some(input.clone())).is_err());
        assert!(arguments::<3>(true, Some(input.clone())).is_err());
        assert_eq!(
            arguments::<2>(true, Some(input.clone())).unwrap(),
            ["id", "previous"]
        );
        input.payloads.push(value::json("deleted"));
        assert_eq!(
            arguments::<3>(true, Some(input.clone())).unwrap(),
            ["id", "previous", "deleted"]
        );
        input.payloads[2] = value::json(&42);
        assert!(arguments::<3>(true, Some(input)).is_err());
    }
}
