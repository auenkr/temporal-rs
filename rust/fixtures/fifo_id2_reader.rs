// Included inside fifo_reader only in the disposable unit test build.
impl FifoReader {
    pub(super) fn synthetic_ack(self: &Arc<Self>, id: i64) -> (i64, i64, i64, bool) {
        let mut state = lock(&self.state);
        let passed = self.ack_in_memory(&mut state, id);
        self.maybe_delete(&mut state);
        (passed, state.ack_level, state.loaded, state.is_deleting)
    }

    pub(super) fn deletion_done(&self) -> bool {
        let state = lock(&self.state);
        !state.is_deleting && state.deleted_level == 2
    }
}
