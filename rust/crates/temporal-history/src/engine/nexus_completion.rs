use temporal_chasm::component_ref::{ComponentRef, RefConsistency};
use temporal_chasm::transition_history::{StalenessError, check_staleness};
use temporal_proto::temporal::server::api::persistence::v1::ChasmNexusCompletion;

use super::*;
use crate::workflow::event_loader::is_not_found;

impl WorkflowApi {
    pub(crate) async fn complete_chasm_operation(
        &self,
        reference: ComponentRef,
        completion: ChasmNexusCompletion,
    ) -> Result<()> {
        let workflow = reference.archetype_id == workflow_archetype_id();
        if !workflow
            && reference.archetype_id != temporal_chasm::scheduler::archetype()
            && reference.archetype_id
                != temporal_chasm::type_id::generate_type_id("nexusoperation.operation")
        {
            return Err(Error::NotPorted("unsupported CHASM completion archetype"));
        }
        let mut invoked = false;
        let creation = reference
            .clone()
            .for_consistency(RefConsistency::ComponentCreation)?;
        let result = self
            .apply_chasm_completion(creation, &completion, &mut invoked)
            .await;
        if workflow
            && !invoked
            && !completion.request_id.is_empty()
            && result.as_ref().is_err_and(is_not_found)
        {
            // A reset may have moved the operation. Only the operation request ID
            // can disambiguate reuse of its path after dropping both transitions.
            let current = reference.for_consistency(RefConsistency::CurrentRun)?;
            return self
                .apply_chasm_completion(current, &completion, &mut invoked)
                .await;
        }
        result
    }

    async fn apply_chasm_completion(
        &self,
        reference: ComponentRef,
        completion: &ChasmNexusCompletion,
        invoked: &mut bool,
    ) -> Result<()> {
        let shard = self.shard()?;
        let id = &reference.key;
        let key = WorkflowKey::new(&id.namespace_id, &id.business_id, &id.run_id);
        #[cfg(feature = "eval-scheduler-chain")]
        let routed = if reference.archetype_id == temporal_chasm::scheduler::archetype()
            && super::scheduler_grant::committed_fixture()
        {
            Some(
                super::scheduler_grant::routed_target(shard.as_ref(), &reference, completion)
                    .await?,
            )
        } else {
            None
        };
        let workflow = reference.archetype_id == workflow_archetype_id();
        let mut lease = if workflow {
            self.load_target(&shard, &key).await?
        } else {
            self.any_run(&shard, &key, reference.archetype_id).await?
        };
        if let Some(transition) = reference.execution_last_update {
            let check = |lease: &mut Lease| {
                check_staleness(
                    &lease
                        .state()
                        .expect("loaded")
                        .execution_info()
                        .transition_history,
                    &transition,
                )
            };
            if matches!(check(&mut lease), Err(StalenessError::StaleState(_))) {
                lease.clear();
                lease = lease
                    .load_ready(shard.clone(), (self.settings)(&key.namespace_id))
                    .await?;
            }
            match check(&mut lease) {
                Ok(()) => {}
                Err(StalenessError::StaleState(_)) => {
                    return Err(Error::unavailable("stale state, please retry"));
                }
                Err(error @ StalenessError::StaleReference(_)) => {
                    return Err(Error::not_found(error.to_string()));
                }
                Err(error) => return Err(error.into()),
            }
        }
        let state = lease.state().expect("loaded");
        super::child::require_active(state, shard.as_ref())?;
        if reference.archetype_id == temporal_chasm::scheduler::archetype() {
            #[cfg(feature = "eval-scheduler-chain")]
            if let Some(target) = routed
                && (state.execution_state().run_id != key.run_id
                    || !state
                        .scheduler_invoker_state()?
                        .buffered_starts
                        .iter()
                        .any(|start| {
                            start.has_callback
                                && start.request_id == completion.request_id
                                && start.workflow_id == target.workflow_id
                                && start.run_id == target.run_id
                        }))
            {
                return Err(Error::invalid_argument(
                    "scheduler callback binding mismatch",
                ));
            }
            *invoked = true;
            #[cfg(feature = "eval-scheduler-chain")]
            let before = super::scheduler_grant::permit::Before::load(state, shard.as_ref())?;
            #[cfg(feature = "eval-scheduler-chain")]
            let version = state.update_condition().1;
            if !state.complete_scheduler_action(
                &reference,
                completion.clone(),
                &shard.services().metrics,
            )? {
                return lease.release();
            }
            // The next waiting start may have become sendable.
            #[cfg(feature = "eval-scheduler-chain")]
            if let Some(before) = before {
                before.compare(state)?.witness().await?;
                super::scheduler_grant::permit::break_commit(
                    &key,
                    shard.shard_id(),
                    version,
                    "ready",
                )
                .await?;
            }
        } else {
            state.complete_chasm_operation(
                &reference,
                completion.clone(),
                &shard.services().metrics,
                invoked,
            )?;
        }
        if workflow
            || (reference.archetype_id == temporal_chasm::scheduler::archetype()
                && !state.is_running())
        {
            return super::callback::persist(lease, shard.as_ref()).await;
        }
        let lease = lease
            .persist(
                shard.as_ref(),
                Write::Update(UpdateWorkflowMode::UpdateCurrent),
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            )
            .await?;
        #[cfg(feature = "eval-scheduler-chain")]
        if super::scheduler_grant::permit::breaks(&key, "readied") {
            lease.release()?;
            return Err(Error::unavailable("injected unknown scheduler commit"));
        }
        lease.release()
    }
}
