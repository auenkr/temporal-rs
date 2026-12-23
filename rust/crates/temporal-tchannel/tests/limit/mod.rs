//! An overall time limit for tests that wait for the network. Also used by temporal-membership.

use std::{
    io::Write,
    process,
    sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel},
    thread,
    time::Duration,
};

/// Ends the test process with a message unless the result is dropped in time.
///
/// It uses a thread so that it also works when the async runtime itself is stuck.
#[must_use]
pub fn seconds(limit: u64) -> Sender<()> {
    let test = thread::current().name().unwrap_or("test").to_owned();
    let (guard, done): (_, Receiver<()>) = channel();
    thread::spawn(move || {
        if done.recv_timeout(Duration::from_secs(limit)) == Err(RecvTimeoutError::Timeout) {
            // Not eprintln, which the test harness captures and would lose here.
            let _ = writeln!(std::io::stderr(), "{test} did not finish in {limit} s");
            process::exit(101);
        }
    });
    guard
}
