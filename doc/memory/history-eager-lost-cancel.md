# Cancel a lost workflow eager grant during retry backoff

`history_eager_lost_cancel` passed paired Actions `52184262807`, job `161368728959`, artifact `18006336711`, at `7087bcbb6697a554d1ef8323c9ea14fca051dc15` on `553ab5706`. PostgreSQL, pinned Go `6f1263af4`, unchanged Go peers. This is workflow activity cancellation, not standalone CHASM or cancellation in the scheduling task.

After the committed response was discarded, History changed owners before the 25s StartToClose deadline. The replacement recovered the unchanged started row and persisted unstarted attempt 2 with the exact timeout failure. A signal drove a workflow task requesting cancellation of schedule 5 during ten-second backoff. Cancellation preceded retry by 9.84s Go → Rust and 9.66s Rust → Go.

Each 15-event history had one request (10, workflow task completion 9) and one cancellation (11, started ID zero, identity `cancel-worker`, encoded `ACTIVITY_ID_NOT_STARTED`), no activity start or competing terminal event. Replaying the original workflow task while granted, in backoff, after cancellation and past retry returned exact `NotFound: Workflow task not found.` with nil response and unchanged SQL in both directions. Next event/pending moved from 6/1 to 13/0. No Matching backlog at checks or delivery during a 26s poll spanning retry. No Rust fix needed. This does not test a concurrent pickup race or prove indefinite non-delivery.

## Second replacement after cancellation

Actions `52186572552`, job `161376224042`, artifact `18006388991`, passed at `0ccac062d73257b097dc4be6f4c5ece1bd0191f0` on `1612cb105`. The cancellation scenario now uses 23s backoff to allow a second crash, membership removal and verified fresh History process. Go → Rust → Go recovered with 12.05s remaining before retry; Rust → Go → Rust had 12.03s. Go peer PIDs stayed fixed.

The execution, current pointer, activity rows and ordered history nodes matched the snapshot taken immediately after cancellation while stopped, after recovery and past retry. Both returning owners described zero pending activities. All ten original workflow-task replays returned exact NotFound and no response, including the new recovered-cancel stage before retry. Each 15-event history retained exactly one cancellation with the same attributes. Neither 26s poll delivered an activity; both spanned the deadline by about 14s. This is not downtime through the deadline or a simultaneous pickup race. No Rust change needed.
