//! Work that a lane's step hands to TiFlash's I/O pool.
//!
//! An operator waits for storage by polling a future inside a BP task. The
//! future must not block the CPU thread, so it leaves its work as a job in the
//! slot of the running step. The caller of [`step`] takes the job, runs it on
//! an I/O thread, and then steps the lane again. The lane that waits is the one
//! that brings the job, so it needs no other notification. The job still wakes
//! the waker of the latest poll, for a lane that waits in another way.
use std::cell::RefCell;
use std::future::poll_fn;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use arrow_schema::ArrowError;

/// What a job does to the memory: TiFlash runs those that write first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Direction {
    Reads,
    Writes,
}

/// Blocking work of one lane. It runs once, on any thread. Dropping it instead
/// fails the future that waits for it.
pub(crate) struct Job {
    pub(crate) direction: Direction,
    work: Box<dyn FnOnce() + Send>,
}

impl Job {
    pub(crate) fn run(self) {
        (self.work)()
    }
}

enum Slot {
    /// No step runs on this thread.
    Closed,
    Open,
    Full(Job),
}

thread_local! {
    static SLOT: RefCell<Slot> = const { RefCell::new(Slot::Closed) };
}

/// Run one step of a lane, and return the job that the lane now waits for.
pub(crate) fn step<R>(work: impl FnOnce() -> R) -> (R, Option<Job>) {
    // Also closes the slot when `work` panics.
    struct Close;
    impl Drop for Close {
        fn drop(&mut self) {
            SLOT.set(Slot::Closed);
        }
    }
    SLOT.set(Slot::Open);
    let _close = Close;
    let result = work();
    let job = match SLOT.replace(Slot::Closed) {
        Slot::Full(job) => Some(job),
        Slot::Open | Slot::Closed => None,
    };
    (result, job)
}

/// Run `work` as the job of the current step and wait for its result. It is an
/// error to start a job outside a step, or a second one in the same step.
///
/// Dropping the future abandons the result. The job still owns what `work`
/// captured, until it has run or is dropped.
pub(crate) async fn on_io<T: Send + 'static>(
    direction: Direction,
    work: impl FnOnce() -> Result<T, ArrowError> + Send + 'static,
) -> Result<T, ArrowError> {
    let reply = Arc::new(Reply(Mutex::new(State {
        result: None,
        waker: None,
    })));
    let answer = Answer(Some(reply.clone()));
    submit(Job {
        direction,
        work: Box::new(move || answer.send(work())),
    })?;
    poll_fn(|cx| reply.poll(cx)).await
}

fn submit(job: Job) -> Result<(), ArrowError> {
    // A refused job is dropped after the slot is released: that wakes a waker.
    let refused = SLOT.with_borrow_mut(|slot| match slot {
        Slot::Open => {
            *slot = Slot::Full(job);
            None
        }
        Slot::Full(_) => Some((job, "one step started two storage jobs")),
        Slot::Closed => Some((job, "a storage job was started outside a step")),
    });
    match refused {
        None => Ok(()),
        Some((_, message)) => Err(crate::invalid(message)),
    }
}

struct Reply<T>(Mutex<State<T>>);

struct State<T> {
    result: Option<Result<T, ArrowError>>,
    waker: Option<Waker>,
}

impl<T> Reply<T> {
    fn poll(&self, cx: &Context<'_>) -> Poll<Result<T, ArrowError>> {
        let mut state = self.0.lock().unwrap();
        match state.result.take() {
            Some(result) => Poll::Ready(result),
            None => {
                state.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
}

/// The job's end of a [`Reply`].
struct Answer<T>(Option<Arc<Reply<T>>>);

impl<T> Answer<T> {
    fn send(mut self, result: Result<T, ArrowError>) {
        self.settle(|| result);
    }

    fn settle(&mut self, result: impl FnOnce() -> Result<T, ArrowError>) {
        let Some(reply) = self.0.take() else {
            return;
        };
        let waker = {
            let mut state = reply.0.lock().unwrap();
            state.result = Some(result());
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

impl<T> Drop for Answer<T> {
    fn drop(&mut self) {
        self.settle(|| Err(crate::invalid("a storage job was dropped before it ended")));
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::pin::pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Wake;

    use super::*;

    #[derive(Default)]
    struct Wakes(AtomicUsize);

    impl Wake for Wakes {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Step a future to its end, running each job on another thread. Returns
    /// the number of jobs too.
    pub(crate) fn drive<T>(future: impl Future<Output = T>) -> (T, usize) {
        let mut future = pin!(future);
        let wakes = Arc::new(Wakes::default());
        let waker = Waker::from(wakes.clone());
        for jobs in 0.. {
            let mut cx = Context::from_waker(&waker);
            match step(|| future.as_mut().poll(&mut cx)) {
                (Poll::Ready(value), None) => return (value, jobs),
                (Poll::Pending, Some(job)) => {
                    assert_eq!(wakes.0.load(Ordering::SeqCst), jobs);
                    std::thread::spawn(|| job.run()).join().unwrap();
                    assert_eq!(wakes.0.load(Ordering::SeqCst), jobs + 1);
                }
                (Poll::Ready(_), Some(_)) => panic!("a finished future left a job"),
                (Poll::Pending, None) => panic!("a future waits without a job"),
            }
        }
        unreachable!()
    }

    fn message<T: std::fmt::Debug>(result: Result<T, ArrowError>) -> String {
        result.unwrap_err().to_string()
    }

    #[test]
    fn a_lane_runs_its_jobs_one_after_the_other() {
        let (sum, jobs) = drive(async {
            let first = on_io(Direction::Writes, || Ok(40)).await.unwrap();
            first + on_io(Direction::Reads, || Ok(2)).await.unwrap()
        });
        assert_eq!((sum, jobs), (42, 2));
        let (failed, _) = drive(on_io(Direction::Reads, || {
            Err::<(), _>(crate::invalid("disk"))
        }));
        assert!(message(failed).contains("disk"));
    }

    #[test]
    fn a_job_needs_a_step_of_its_own() {
        let mut cx = Context::from_waker(Waker::noop());
        let Poll::Ready(outside) = pin!(on_io(Direction::Reads, || Ok(1))).poll(&mut cx) else {
            panic!("expected an error");
        };
        assert!(message(outside).contains("outside a step"));

        let mut first = pin!(on_io(Direction::Reads, || Ok(1)));
        let mut second = pin!(on_io(Direction::Reads, || Ok(2)));
        let ((), job) = step(|| {
            assert!(first.as_mut().poll(&mut cx).is_pending());
            let Poll::Ready(refused) = second.as_mut().poll(&mut cx) else {
                panic!("expected an error");
            };
            assert!(message(refused).contains("two storage jobs"));
        });
        job.unwrap().run();
        let Poll::Ready(Ok(1)) = first.as_mut().poll(&mut cx) else {
            panic!("the first job was lost");
        };
    }

    #[test]
    fn a_dropped_job_fails_its_future_and_a_panic_closes_the_slot() {
        let mut cx = Context::from_waker(Waker::noop());
        let mut waiting = pin!(on_io(Direction::Reads, || Ok(1)));
        let (_, job) = step(|| waiting.as_mut().poll(&mut cx).is_pending());
        drop(job);
        let Poll::Ready(lost) = waiting.as_mut().poll(&mut cx) else {
            panic!("expected an error");
        };
        assert!(message(lost).contains("dropped"));

        let panicked = std::panic::catch_unwind(|| step::<()>(|| panic!("test")));
        assert!(panicked.is_err());
        let job = Job {
            direction: Direction::Writes,
            work: Box::new(|| {}),
        };
        assert!(message(submit(job)).contains("outside a step"));
    }

    #[test]
    fn an_abandoned_job_still_owns_its_state() {
        let state = Arc::new(());
        let mut cx = Context::from_waker(Waker::noop());
        let held = state.clone();
        let mut waiting = Box::pin(on_io(Direction::Writes, move || Ok(held)));
        let (_, job) = step(|| waiting.as_mut().poll(&mut cx).is_pending());
        drop(waiting);
        assert_eq!(Arc::strong_count(&state), 2);
        job.unwrap().run();
        assert_eq!(Arc::strong_count(&state), 1);
    }
}
