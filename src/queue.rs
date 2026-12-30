#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LifecycleState {
    Running,
    Draining,
    Stopping,
}

struct Queue {}

pub(crate) struct BoundedQueue {}
