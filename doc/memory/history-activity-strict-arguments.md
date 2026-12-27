# Single-selector activity runners

`36c61c7e` applies to the combined runner on M2 `1861715e3`. `273c36b8` applies to the shared runner on `2f4296fd`. Pick each on its owning line. Intermediate `960b0fe4` only stages the unmodified shared runner for argument testing; it does not install shared scenarios on M2. Do not merge the entire candidate as a service integration.

Both runners now require exactly one argument before accessing `$1`. Existing allowlists still reject empty and unknown names. All seven original callers pass a single valid name; no prior evidence is invalidated. The separate failure-limit runner intentionally accepts zero arguments.

The isolated Actions check requires exit 2 before results creation for missing, empty, unknown and trailing arguments, including empty trailing strings and additional valid names. Valid selectors must reach an isolated setup stub returning 73 and create their expected directory. This tests argument handling only, not service behavior. Submitted once from `6dd45dc1` for 27 negative and seven positive checks; result pending.
