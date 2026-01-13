## API

### `Executor`

The main struct for running tasks.

#### Methods

```rust 
new(num_workers: u8, max_queue_size: usize) -> Self;
```
Creates a new executor instance.

```rust 
submit_task<F, R>(&mut self, task: F) -> Result<(), QueueError> 
        where F: FnOnce() -> R + Send + 'static;
```
Submit a task to the backlog.

```rust 
complete_started_tasks_and_shutdown(self);
```
Shutdown the executor without starting new tasks from the backlog (tasks already assigned to workers will complete).

```rust 
complete_all_tasks_and_shutdown(self);
```
Shutdown the executor, but complete all tasks in the backlog before doing so.

```rust 
curr_queue_size(&self) -> usize;
```
Retrieve the number of tasks in the backlog.

## Modelling, Correctness,  Fairness

The `Executor` struct consists of the following:   
```rust
struct Executor {
    tasks_submitted: usize,
    workers: Vec<JoinHandle<()>>,
    guarded_queue: Arc<(Mutex<Queue>, Condvar)>,
}
```

Several invariants are enforced to ensure runtime correctness.

### Threading Model

- The `Executor` has a single **owner thread** and spawns several **worker threads** (the number of which is specified by the user).
- The **owner thread** submits tasks to the backlog and has the ability to shut itself down, preventing further task completion.
- The **worker threads** poll the backlog for tasks and complete them as they arrive. They do not possess any other  ability or implement any methods.

### Invariants

- Once an `Executor` has been created, it may only be interacted with through exposed methods (`Executor::submit_task`, `Executor::complete_all_tasks_and_shutdown`, ...); the user may **NOT** change any fields through non-exposed methods.
- Any field that contains data not atomically reference counted (`Arc<T>`) must **ONLY** be read and written to by the **owner thread**.
- Only the **owner thread** may signal the condition variable (`Condvar`) and it may not wait on this variable. Any **worker thread** may wait on this condition variable, but it must **NOT** signal it.

Other invariants (such as ensuring mutual exclusion when accessing data guarded with a `Mutex` are ensured by the Rust Compiler and therefore do not need to be checked). Violating **ANY** of these invariants will result in **undefined behaviour**. Anyone that uses the `Executor` library in the intended way, with the exposed methods, should not violate any of these invariants.

### Correctness

The first invariant that must be upheld, '*Once an `Executor` has been created, it may only be interacted with through exposed methods*', must be enforced by the user - there is nothing to demonstrate here. However, to minimise the potential for user error, none of the fields in the `Executor` struct are marked `pub` and hence can only be interacted with through the intended methods.

The second and third invariants:   
- *Any field that contains data not atomically reference counted (`Arc<T>`) must **ONLY** be read and written to by the **owner thread***. 
- *Only the **owner thread** may signal the condition variable (`Condvar`) and it may not wait on this variable. Any **worker thread** may wait on this condition variable, but it must **NOT** signal it.*.

Can be confirmed by first analysing all methods that the **owner thread** may run and ensure that they never wait for the condition variable - they only signal it. Secondly, we may analyse the **worker thread** routine (which is consitent across all workers) and ensure that they don't access any fields that are not atomically reference counted and also that they only ever wait on the condition variable, they do not signal it.

To demonstrate these, we may first look at the portion of the `Executor::new` method that is run by the **owner thread**:

```rust 
pub fn new(num_workers: u8, max_queue_size: usize) -> Self {
        let queue: Queue = Queue::new(max_queue_size);
        let mut workers: Vec<JoinHandle<()>> = Vec::with_capacity(max_queue_size);
        let guarded_queue: Arc<(Mutex<Queue>, Condvar)> = Arc::new((Mutex::new(queue), Condvar::new()));

        for worker_id in 1..num_workers+1 {

            println!("[SYS] Created worker {}", worker_id);
            let guarded_queue_clone: Arc<(Mutex<Queue>, Condvar)> = guarded_queue.clone();
            let worker_handle: JoinHandle<()> = thread::spawn(move || { /* snip */ });
            workers.push(worker_handle);
        }

        Executor { 
            tasks_submitted: 0,
            workers,
            guarded_queue,
        }
    }
```

This code, run by the **owner thread** initialises all fields of the `Executor` struct and spawns the requested amount of **worker threads** which all run a routine that we will analyse later. Clearly, 


