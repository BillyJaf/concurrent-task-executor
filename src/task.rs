pub struct Task {
    id: usize,
    task: Box<dyn FnOnce() + Send + 'static>,
}

impl Task {
    pub fn new<T, R>(task_id: usize, task: T) -> Self 
        where T: FnOnce() -> R + Send + 'static
    {
        Task { id: task_id, task: Box::new(move || { let _ = task(); }) }
    }

    pub fn id(&self) -> usize {
        self.id
    }

    pub fn run(self) {
        (self.task)();
    }
}
