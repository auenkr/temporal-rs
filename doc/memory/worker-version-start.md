# Worker deployment version starts

The parent deployment workflow calls StartWorkerDeploymentVersionWorkflow.
History receives a start with the parent execution in the request identity,
but the version state keeps the original modifier identity. The initial
status is Created, drainage_info is present and empty, and the production
sync batch size is 25. Preserve absence versus presence of compute_config.
Version workflow IDs use colon separators, including when a build ID already
contains colons or dots.

The registration overlay captures 256 real Go version starts alongside
the existing update-with-start requests. Rust takes only the clock value
from each Go payload and reconstructs the full envelope and binary input.
