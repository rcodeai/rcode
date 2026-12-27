use super::{PreparedSources, SourceInputs};
use std::sync::{Arc, Mutex};

struct ReentrantInput {
    prepared: Arc<PreparedSources>,
}

impl Drop for ReentrantInput {
    fn drop(&mut self) {
        let unlocked = self.prepared.inputs.values.try_lock().is_ok();
        assert!(unlocked, "clear_values dropped an input while holding the values lock");
        assert!(self.prepared.inputs().get::<ReentrantInput>().is_none());
    }
}

#[test]
fn clear_values_drops_stored_inputs_after_releasing_values_lock() {
    let prepared = Arc::new(PreparedSources {
        inputs: SourceInputs::default(),
        entries: Mutex::new(Vec::new()),
    });
    let probe = Arc::new(ReentrantInput { prepared: Arc::clone(&prepared) });
    prepared
        .inputs
        .values
        .lock()
        .expect("test values lock poisoned")
        .insert(std::any::TypeId::of::<ReentrantInput>(), probe);
    prepared.inputs.clear_values();
    assert!(prepared.inputs().get::<ReentrantInput>().is_none());
}
