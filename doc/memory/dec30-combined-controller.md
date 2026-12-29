# Scoped Worker integration over 2a6c5a6c2

The net changes from ebbdfee53 through 4fbabbc3d, 3c9c26fee and ba7ab3164
retain the existing controller status query. The manual provisioning workflow
keeps the private Rust controller opt-in. Run 52610730177 compared the parent,
version and controller with simulated task assignments. This does not establish
external provider behavior, last-group deletion or replay.

The restore comparison from 45691a18a through be53f1a9c adds peer-outage
alongside startup-overlap. Both need the visibility barrier. Only the outage
case interrupts the remote peer. Run 52612170750 observed both arms resume
on attempt one and finish 3/3. These are focused results. Combined validation
is pending and stock activation is unchanged.
