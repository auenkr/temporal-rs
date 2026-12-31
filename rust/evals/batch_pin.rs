        // Inserted only into the disposable Frontend build, before the normal
        // concurrency check and forwarding of the complete start request.
        let mut start_request = start_request;
        if start_request.workflow_id == "eval-job" {
            use temporal_proto::temporal::api::{
                deployment::v1::WorkerDeploymentVersion,
                workflow::v1::{
                    VersioningOverride,
                    versioning_override::{Override, PinnedOverride, PinnedOverrideBehavior},
                },
            };
            start_request.versioning_override = Some(VersioningOverride {
                r#override: Some(Override::Pinned(PinnedOverride {
                    behavior: PinnedOverrideBehavior::Pinned.into(),
                    version: Some(WorkerDeploymentVersion {
                        deployment_name: "batchprobe".into(),
                        build_id: "v1".into(),
                        ..Default::default()
                    }),
                })),
                ..Default::default()
            });
        }
