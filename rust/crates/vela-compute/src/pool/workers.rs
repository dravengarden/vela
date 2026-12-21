//! Lend an idle thread to one pool for the lifetime of its borrowed work.
//! Never queue behind another pool (a worker can itself make a nested pool).
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::{Mutex, OnceLock, mpsc};
use std::time::{Duration, Instant};

type Job = Box<dyn FnOnce() + Send>;

struct Worker {
    run: mpsc::Sender<Job>,
    done: mpsc::Receiver<std::thread::Result<()>>,
}

impl Worker {
    fn new() -> Self {
        let (run, jobs) = mpsc::channel::<Job>();
        let (finished, done) = mpsc::channel();
        std::thread::Builder::new()
            .name("vela-query".into())
            .spawn(move || {
                let mut next = jobs.recv();
                while let Ok(job) = next {
                    let result = catch_unwind(AssertUnwindSafe(job));
                    if finished.send(result).is_err() {
                        break;
                    }
                    next = match jobs.recv_timeout(Duration::from_secs(1)) {
                        Ok(job) => Ok(job),
                        Err(mpsc::RecvTimeoutError::Disconnected) => break,
                        Err(mpsc::RecvTimeoutError::Timeout) => {
                            crate::memory::release();
                            jobs.recv()
                        }
                    };
                }
            })
            .expect("start query worker");
        Self { run, done }
    }
}

struct Cache {
    idle: Mutex<Vec<Worker>>,
    limit: usize,
}

pub(super) fn scope<R>(
    job: impl Fn(Instant) + Sync,
    body: impl FnOnce(&mut dyn FnMut()) -> R,
) -> R {
    static CACHE: OnceLock<Cache> = OnceLock::new();
    let cache = CACHE.get_or_init(|| Cache {
        idle: Mutex::default(),
        // At most one idle helper per CPU, capped at the largest query's
        // helper count (64 threads including the caller).
        limit: std::thread::available_parallelism().map_or(1, |n| n.get().min(63)),
    });
    cache.scope(job, body)
}

impl Cache {
    fn scope<R>(
        &self,
        job: impl Fn(Instant) + Sync,
        body: impl FnOnce(&mut dyn FnMut()) -> R,
    ) -> R {
        // A failure of the handoff or join itself must never let a borrow
        // escape. Ordinary panics in the body or the job unwind after joining.
        struct Abort;
        impl Drop for Abort {
            fn drop(&mut self) {
                std::process::abort();
            }
        }
        let mut workers = Vec::new();
        let result = catch_unwind(AssertUnwindSafe(|| {
            body(&mut || {
                let start = Instant::now();
                let idle = self.idle.lock().unwrap().pop();
                let worker = idle.unwrap_or_else(Worker::new);
                let job = &job;
                let task: Box<dyn FnOnce() + Send + '_> = Box::new(move || job(start));
                let guard = Abort;
                // SAFETY: the only borrow is of job, which lives in this frame.
                // Each worker receives one task. It consumes the box (also on
                // panic) before signalling done. No handle escapes to body,
                // and we wait for every signal before leaving this frame.
                let task =
                    unsafe { std::mem::transmute::<Box<dyn FnOnce() + Send + '_>, Job>(task) };
                worker.run.send(task).unwrap();
                workers.push(worker);
                std::mem::forget(guard);
            })
        }));
        let guard = Abort;
        // Even a panic payload can have a panicking destructor. Keep all
        // payloads until no worker can touch job.
        let mut failures = Vec::new();
        for worker in &workers {
            if let Err(panic) = worker.done.recv().unwrap() {
                failures.push(panic);
            }
        }
        std::mem::forget(guard);
        let value = result.unwrap_or_else(|panic| resume_unwind(panic));
        if let Some(panic) = failures.pop() {
            resume_unwind(panic);
        }
        if !workers.is_empty() {
            let mut idle = self.idle.lock().unwrap();
            let room = self.limit - idle.len();
            idle.extend(workers.into_iter().take(room));
        }
        value
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn reuse_is_bounded_and_nested_work_does_not_queue() {
        let cache = Cache {
            idle: Mutex::default(),
            limit: 1,
        };
        let thread = || {
            let id = OnceLock::new();
            cache.scope(
                |_| id.set(std::thread::current().id()).unwrap(),
                |spawn| spawn(),
            );
            id.into_inner().unwrap()
        };
        let first = thread();
        assert_eq!(thread(), first);
        cache.scope(
            |_| assert_ne!(thread(), std::thread::current().id()),
            |spawn| {
                spawn();
                spawn();
            },
        );
        assert_eq!(cache.idle.lock().unwrap().len(), 1);
    }

    #[test]
    fn both_sides_join_before_unwinding() {
        let cache = Cache {
            idle: Mutex::default(),
            limit: 2,
        };
        for caller in [true, false] {
            let finished = AtomicBool::new(false);
            let result = catch_unwind(|| {
                cache.scope(
                    |_| {
                        std::thread::sleep(Duration::from_millis(10));
                        finished.store(true, Ordering::Release);
                        assert!(caller);
                    },
                    |spawn| {
                        spawn();
                        assert!(!caller);
                    },
                );
            });
            assert!(result.is_err());
            assert!(finished.load(Ordering::Acquire));
        }
    }
}
