# Standalone Nexus History operations on the closed receiver base

Branch off `be268a7e4`, Go `6f1263af4e13f70502187053004d4680d582e043`.
Reuse the five Describe production paths and three comparison paths from
M6 `e95097142`, including the size correction from `c96240a12` and the
future-reference status fix from `14a346eb7`. Do not layer those picks twice.
Prior evidence `52161958224` is for the older tree, not this candidate.

The isolated `nexus_cancel_swap` selector exercises Go→Go, Rust→Go,
Rust→Rust and Go→Rust with Go peers. Check explicit/current reads, malformed,
mismatched and future references, unchanged expiry, pending wake on replay
and close, SQL transitions and full terminal response against cold Go.
Live approximate sizes can vary with cache state. This is CHASM
NexusOperationService, not HistoryService.CancelNexusOperation.

Actions 52225752588 passed at ac395bf4c after the missing shared
checkCancelReplay extraction was restored. Original run 52225073568
failed during fixture compilation before either owner ran. The four
Describe pairs passed independently of the Terminate and Delete scenario.
