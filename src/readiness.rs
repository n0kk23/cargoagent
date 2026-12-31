use tokio::sync::watch;

#[derive(Clone)]
pub(crate) struct SourceReadiness {
    state: watch::Sender<Vec<bool>>,
    index: usize,
}

pub(crate) fn channel(count: usize) -> (Vec<SourceReadiness>, watch::Receiver<Vec<bool>>) {
    let (state, receiver) = watch::channel(vec![false; count]);
    let sources = (0..count)
        .map(|index| SourceReadiness {
            state: state.clone(),
            index,
        })
        .collect();
    (sources, receiver)
}

impl SourceReadiness {
    pub(crate) fn set(&self, ready: bool) {
        self.state.send_if_modified(|sources| {
            // Each handle is created for one entry in this fixed-size vector.
            let source = &mut sources[self.index];
            let changed = *source != ready;
            *source = ready;
            changed
        });
    }
}

pub(crate) fn all_ready(sources: &[bool]) -> bool {
    sources.iter().all(|ready| *ready)
}
