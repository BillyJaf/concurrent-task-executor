# Concurrent Task Executor with a Bounded Queue / Backlog

A concurrent task executor with a bounded queue, made in Rust, that executes jobs asynchronously relative to the caller.   
Users can create an instance of the `Executor` with a specified queue size and worker thread count. The `Executor` creates a pool of worker threads that contend for access to a FIFO ring-buffer queue to gain ownership of (and then run) any task (closure) that the user inputs to the `Executor`.

### Please Note

Once users finish submitting tasks to the `Executor`, users must call either `Executor::complete_started_tasks_and_shutdown` to complete all tasks that are currently being run and then shutdown, or `Executor::complete_all_tasks_and_shutdown` to complete all tasks in the queue and then shutdown. If the user does not properly shutdown the `Executor`, then there is no guarantee that a started task will halt in a safe state. For example, if your submitted task involves writing to a file, then failure to correctly shutdown the `Executor` could result in file corruption.

## Example Usage
### Code
```rust
fn main() {
  let num_workers: u8 = 5;
  let queue_size: usize = 5;
  let mut executor = Executor::new(num_workers, queue_size);

  let task = || {
    println!("Hello, World!")
  };

  for _ in 0..5 {
    executor.submit_task(task.clone()).unwrap();
  }

  executor.complete_started_tasks_and_shutdown();
}
```

### Output
```
[SYS] Created worker 1
[SYS] Created worker 2
[SYS] Created worker 3
[SYS] Created worker 4
[SYS] Created worker 5
[SYS] Worker 1 beginning task 1
Hello, World!
[SYS] Worker 1 finished task 1
[SYS] Worker 4 beginning task 2
Hello, World!
[SYS] Worker 4 finished task 2
[SYS] Worker 3 beginning task 3
[USER] Shutdown requested, allowing assigned tasks to complete
Hello, World!
[SYS] Worker 3 finished task 3
[SYS] Worker 5 beginning task 4
Hello, World!
[SYS] Worker 5 finished task 4
[SYS] Worker 2 beginning task 5
Hello, World!
[SYS] Worker 2 finished task 5
[SYS] Shutdown started
[SYS] Worker 4 has shutdown
[SYS] Worker 1 has shutdown
[SYS] Worker 3 has shutdown
[SYS] Worker 5 has shutdown
[SYS] Worker 2 has shutdown
[SYS] Shutdown complete
```


## API

#### Construction

Create a new `Executor` instance:

```rust 
new(num_workers: u8, max_queue_size: usize) -> Self;
```

### Tasks

Retrieve the current number of tasks in the backlog:

```rust 
curr_queue_size(&self) -> usize;
```

Attempt to add a task to the backlog. Returns `Ok(())` on success, `QueueError::QueueFull` if the queue is full:

```rust 
submit_task<F, R>(&mut self, task: F) -> Result<(), QueueError> 
        where F: FnOnce() -> R + Send + 'static;
```

### Shutdown

Complete all tasks that are currently in the queue and then shutdown:

```rust 
complete_all_tasks_and_shutdown(self);
```

Complete any task that has already been assigned a worker (not necessarily all tasks in the queue) and shutdown:

```rust 
complete_started_tasks_and_shutdown(self);
```

## Modelling, Correctness,  Fairness


### Threading Model

- The `Executor` has a single **owner thread** and spawns several **worker threads** (the number of which is specified by the user).
- The **owner thread** submits tasks to the backlog and has the ability to shut itself down, preventing further task completion.
- The **worker threads** poll the backlog for tasks and complete them as they arrive. They do not possess any other  ability or implement any methods.

### Invariants

- Once an `Executor` has been created, it may only be interacted with through exposed methods (`Executor::submit_task`, `Executor::complete_all_tasks_and_shutdown`, ...); the user may **NOT** change any fields through non-exposed methods.
- The `Queue` of jobs requires mutual exclusion for interaction - both the **owner thread** and any **worker thread** must hold the `Queue` `MutexGuard` to read from or write to the `Queue`.
- Only the **owner thread** may signal the condition variable (`Condvar`) and it may not wait on this variable. Any **worker thread** may wait on this condition variable, but it must **NOT** signal it.

Other invariants (such as ensuring mutual exclusion when accessing data guarded with a `Mutex` are ensured by the Rust Compiler and therefore do not need to be checked). Violating **ANY** of these invariants will result in **undefined behaviour**. Anyone that uses the `Executor` library in the intended way, with the exposed methods, should not violate any of these invariants.

With this model and these invariants in mind, the design choices can be explained.   

The `Executor` struct consists of the following:   
```rust
struct Executor {
  tasks_submitted: usize,
  workers: Vec<JoinHandle<()>>,
  guarded_queue: Arc<(Mutex<Queue>, Condvar)>,
}
```

The `Queue` struct consists of the following:
```rust
struct Queue {
  max_queue_size: usize,
  shutdown: bool,
  empty_then_shutdown: bool,
  queue: VecDeque<Task>,
}
```

And the `Task` struct consists of the following:
```rust
pub struct Task {
  id: usize,
  task: Box<dyn FnOnce() + Send + 'static>,
}
```

In the `Executor` struct, the only field that requires mutual exclusion is the `Queue`. A tuple that contains this guarded `Queue` and a condition variable `CondVar` is atomically reference counted in an `Arc`, allowing for references to the same tuple to be held across mutliple threads. This design decision is trivial - multiple threads want write access to the `Queue` for adding / removing tasks and hence, if there was no mutual exclusion, dirty reads would occur. The `Queue` struct holds four fields: `max_queue_size`, `queue`, `shutdown` and `empty_then_shutdown`. The actual queue of tasks is implemented with `std::collections::VecDeque`. Since the `Executor` has a bounded-backlog of tasks, using a ring-buffer structure with the known capacity (`max_queue_size`) is trivial as it provides `O(1)` push to the tail and pop from the head. The representation of a `Task` contains a heap-allocated `id` along with a data-pointer and vtable-pointer (precisely what is required to call the passed closure).   

Most of these decisions are self explanatory. What is not, is why the two fields `shutdown` and `empty_then_shutdown` are included in the `Queue` struct and therefore guaranteed thread mutual exclusion. Interestingly, if these fields are not guarded, deadlock can occur. To see how, we may first inspect the `Executor::complete_started_tasks_and_shutdown` method:

```rust
pub fn complete_started_tasks_and_shutdown(self) {
  println!("[USER] Shutdown requested, allowing assigned tasks to complete");
  {
    let (lock, cond) = &*self.guarded_queue;
    let mut queue = lock.lock().unwrap();
    println!("[SYS] Shutdown started");
    queue.set_shutdown();
    cond.notify_all();
  }
  for worker in self.workers {
    worker.join().unwrap();
  }
  println!("[SYS] Shutdown complete");
}
```
This method contends for the `MutexGuard` that protects the `Queue`. Upon acquiring the `MutexGuard`, set the `shutdown` `bool` in the `Queue` to true, notify all **worker thread**s that are waiting on `CondVar`, drop the `MutexGuard` and then join all of the **worker threads** (the **owner thread** blocks and waits for the workers to complete). Now we may look at the loop that is run by each of the **worker thread**s:

```rust
'find_task: loop {
    let task = {
        let (lock, cond): &(Mutex<Queue>, Condvar) = &*guarded_queue_clone;
        let mut queue: MutexGuard<'_, Queue> = lock.lock().unwrap();

        if queue.shutdown() {
            break;
        }

        while queue.curr_queue_size() == 0 {

            if queue.empty_then_shutdown() {
                break 'find_task;
            }

            queue = cond.wait(queue).unwrap();

            if queue.shutdown() {
                break 'find_task;
            }
        }

        let task: Task = queue.try_retrieve().unwrap();
        println!("[SYS] Worker {} beginning task {}", worker_id, task.id());
        task
    };

    let task_id: usize = task.id();
    task.run();
    println!("[SYS] Worker {} finished task {}", worker_id, task_id);
};
println!("[SYS] Worker {} has shutdown", worker_id);
```

Lets consider the case where the **owner thread** has just executed most of `Executor::complete_started_tasks_and_shutdown` and is about to drop the `MutexGuard` - no **worker thread** has the `MutexGuard`. We may split this into two cases:
1. The **worker thread** is blocking while attempting to acquire the `MutexGuard`, or the **worker thread** is currently running a task (and will then try to contend for the `MutexGuard` after completing). In this case, upon acquiring the `MutexGuard`, the **owner thread** has already set `shutdown` to true - the **worker thread** will evalaute `queue.shutdown()` to `true` and `break` without running another task.
2. The **worker thread** was waiting on `CondVar` while the **owner thread** was executing `Executor::complete_started_tasks_and_shutdown`. In this case, the **worker thread** will be notified and competes for the `MutexGuard` to continue. Upon acquiring, the **worker thread** will evalaute `queue.shutdown()` to `true` and `break` without running another task.

In both cases, we see that no further tasks are assigned to **worker thread**s - only tasks that have already been assigned are completed. Hence, the system is correct when the `shutdown` `bool` is guarded. Now, lets look at what would happen if we do not guard this variable. Consider the following updated structs:

The `Executor` struct consists of the following:   
```rust
struct Executor {
  tasks_submitted: usize,
  workers: Vec<JoinHandle<()>>,
  guarded_queue: Arc<(Mutex<Queue>, Condvar)>,
  shutdown: bool,
}
```

With method:

```rust
pub fn complete_started_tasks_and_shutdown(self) {
  println!("[USER] Shutdown requested, allowing assigned tasks to complete");
  {
    let (_, cond) = &*self.guarded_queue;
    println!("[SYS] Shutdown started");
    queue.set_shutdown();
    cond.notify_all();
  }
  for worker in self.workers {
    worker.join().unwrap();
  }
  println!("[SYS] Shutdown complete");
}
```

And the `Queue` struct consists of the following:
```rust
struct Queue {
  max_queue_size: usize,
  empty_then_shutdown: bool,
  queue: VecDeque<Task>,
}
```

Consider the updated the critical region of each **worker thread**:

```rust
let task = {
        let (lock, cond): &(Mutex<Queue>, Condvar) = &*guarded_queue_clone;
        let mut queue: MutexGuard<'_, Queue> = lock.lock().unwrap();

        if shutdown {
            break;
        }

        while queue.curr_queue_size() == 0 {

            if queue.empty_then_shutdown() {
                break 'find_task;
            }

            queue = cond.wait(queue).unwrap();

            if shutdown {
                break 'find_task;
            }
        }

        let task: Task = queue.try_retrieve().unwrap();
        println!("[SYS] Worker {} beginning task {}", worker_id, task.id());
        task
    };
```
By no longer requiring the **owner thread** to hold the `MutexGuard` to set the `shutdown` `bool`, it is possible for **worker thread**s to be executing this region of code while the **owner thread** is calling `Executor::complete_started_tasks_and_shutdown` which can result in a lost signal and a deadlock. To illustrate this, consider the following trace:

The worker thread begins its loop, acquiring the lock and checking if the `Executor` has been shutdown - in this case it hasn't.   
**worker thread**:
```rust
let (lock, cond): &(Mutex<Queue>, Condvar) = &*guarded_queue_clone;
let mut queue: MutexGuard<'_, Queue> = lock.lock().unwrap();

if shutdown {
    break;
}
```

Before continuing, the **worker thread** is preempted by the OS scheduler in favour of the **owner thread**. The **owner thread** calls `Executor::complete_started_tasks_and_shutdown` which runs the following.   
**owner thread**:
```rust
println!("[USER] Shutdown requested, allowing assigned tasks to complete");
{
  let (_, cond) = &*self.guarded_queue;
  println!("[SYS] Shutdown started");
  queue.set_shutdown();
  cond.notify_all();
}
for worker in self.workers {
  worker.join().unwrap();
}
```

The owner thread has now signalled to any **worker thread** waiting on the `CondVar` to wake up and contend for the `MutexGuard` - since our **worker thread** was not waiting, this does not affect it. The **owner thread** is now waiting for all **worker thread**s to finish and is blocking until this occurs. The OS scheduler begins to run our **worker thread** again.   
**worker thread**:
```rust
while queue.curr_queue_size() == 0 {
  if queue.empty_then_shutdown() {
    break 'find_task;
  }

  queue = cond.wait(queue).unwrap();

  if shutdown {
    break 'find_task;
  }
}
```

Assume that there are no tasks in the `Queue`. The **worker thread** checks if `queue.empty_then_shutdown()` has been set (which it hasn't) and then waits on the condition variable. Recall one of our invariants:
- *Only the **owner thread** may signal the condition variable (`CondVar`) and it may not wait on this variable. Any **worker thread** may wait on this condition variable, but it must **NOT** signal it.*   

Our **owner thread** has signalled the condition variable and is blocking until all **worker thread**s complete. However, this signal was lost and our **worker thread** is now waiting on a condition variable that will never be signalled (as the **owner thread** is blocking) which results in a deadlock as both threads require action from the other to continue. Hence, we must guard the `shutdown` `bool` behind the `Queue` `Mutex` and, with near identical logic, we must also guard the `empty_then_shutdown` `bool` behind this `Mutex` to prevent deadlock.


