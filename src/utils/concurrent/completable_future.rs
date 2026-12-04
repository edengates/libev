/*
 * Copyright 2026 Ada Morgan, John Regan and the libev contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::{io, mem};

/// How a [`CompletableFuture`] ended, which is what [`when_complete`](CompletableFuture::when_complete) tells.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// It has a value.
    Success,
    /// It has an error of this kind.
    Failure(io::ErrorKind),
    /// It was cancelled.
    Cancelled,
}

/// Represents an asynchronous task, which any thread can complete once, with a value or with an error.
///
/// A handle can be cloned and every clone is the same future. Anyone who is interested in how it ended can use
/// [`when_complete`](Self::when_complete). The value is taken by a callback of [`on_success`](Self::on_success), or by
/// [`get`](Self::get), or by awaiting the future, so it is taken once, by the first one that gets to it.
///
/// # Examples
///
/// ```
/// # use libev::utils::concurrent::CompletableFuture;
/// # use std::{io, thread};
/// let future = CompletableFuture::new();
/// let completer = future.clone();
/// thread::spawn(move || completer.complete("Hello Friend!"));
///
/// // blocks until the other thread has completed it
/// assert_eq!(future.get()?, "Hello Friend!");
/// # Ok::<(), io::Error>(())
/// ```
pub struct CompletableFuture<T> {
    inner: Arc<Inner<T>>,
}

struct Inner<T> {
    state: Mutex<State<T>>,
    ready: Condvar,
}

struct State<T> {
    slot: Slot<T>,
    outcome: Option<Outcome>,
    listeners: Vec<Box<dyn FnOnce(Outcome) + Send>>,
    on_success: Option<Box<dyn FnOnce(T) + Send>>,
    on_error: Option<Box<dyn FnOnce(io::Error) + Send>>,
    waker: Option<Waker>,
}

enum Slot<T> {
    Pending,
    Ready(io::Result<T>),
    Taken,
}

/// What the callback that takes the result of a future is called with.
enum Delivery<T> {
    Success(Box<dyn FnOnce(T) + Send>, T),
    Error(Box<dyn FnOnce(io::Error) + Send>, io::Error),
}

impl<T> Delivery<T> {
    fn run(self) {
        match self {
            Self::Success(callback, value) => callback(value),
            Self::Error(callback, error) => callback(error),
        }
    }
}

impl<T> CompletableFuture<T> {
    /// Creates a new [`CompletableFuture`] that is not complete.
    pub fn new() -> Self {
        let state = State {
            slot: Slot::Pending,
            outcome: None,
            listeners: Vec::new(),
            on_success: None,
            on_error: None,
            waker: None,
        };
        Self {
            inner: Arc::new(Inner {
                state: Mutex::new(state),
                ready: Condvar::new(),
            }),
        }
    }

    /// Creates a new [`CompletableFuture`] that is complete with the `value`.
    pub fn completed_future(value: T) -> Self {
        let future = Self::new();
        future.complete(value);
        future
    }

    /// Creates a new [`CompletableFuture`] that is complete with the `error`.
    pub fn failed_future(error: io::Error) -> Self {
        let future = Self::new();
        future.complete_exceptionally(error);
        future
    }

    /// Completes the future with the `value`. Returns `false`, and drops the value, if it is complete already.
    pub fn complete(&self, value: T) -> bool {
        self.finish(Ok(value), Outcome::Success)
    }

    /// Completes the future with the `error`. Returns `false`, and drops the error, if it is complete already.
    pub fn complete_exceptionally(&self, error: io::Error) -> bool {
        let outcome = Outcome::Failure(error.kind());
        self.finish(Err(error), outcome)
    }

    /// Completes the future with the error of a cancellation, whose kind is [`Interrupted`]. Returns `false` if it is
    /// complete already.
    ///
    /// [`Interrupted`]: io::ErrorKind::Interrupted
    pub fn cancel(&self) -> bool {
        self.finish(
            Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled")),
            Outcome::Cancelled,
        )
    }

    /// Whether this task has completed, no matter how it ended.
    pub fn is_done(&self) -> bool {
        self.lock().outcome.is_some()
    }

    /// Whether this task was cancelled.
    pub fn is_cancelled(&self) -> bool {
        self.lock().outcome == Some(Outcome::Cancelled)
    }

    /// Whether this task has an error, which a cancellation is as well.
    pub fn is_completed_exceptionally(&self) -> bool {
        matches!(
            self.lock().outcome,
            Some(Outcome::Failure(_) | Outcome::Cancelled)
        )
    }

    /// How the future ended, or `None` if it is not complete.
    pub fn outcome(&self) -> Option<Outcome> {
        self.lock().outcome
    }

    /// Provide a callback for completion handling.
    ///
    /// This is an asynchronous operation. The callback is called on the thread that completes the future, or on this
    /// one if it is complete already. It is told how the future ended, and it does not take the value.
    ///
    /// Any number of callbacks are called, in the order they were added in.
    pub fn when_complete(&self, callback: impl FnOnce(Outcome) + Send + 'static) -> &Self {
        let mut state = self.lock();
        match state.outcome {
            Some(outcome) => {
                drop(state);
                callback(outcome);
            }
            None => state.listeners.push(Box::new(callback)),
        }
        self
    }

    /// Provide a callback for success handling.
    ///
    /// This is an asynchronous operation. The callback is called on the thread that completes the future, or on this
    /// one if it is complete already. The callback takes the value, so there is none left for [`get`](Self::get).
    ///
    /// There is one callback, a later one replaces it. It is not called if the future ends with an error.
    pub fn on_success(&self, callback: impl FnOnce(T) + Send + 'static) -> &Self {
        let mut state = self.lock();
        match &state.slot {
            Slot::Pending => state.on_success = Some(Box::new(callback)),
            Slot::Ready(Ok(_)) => {
                let Slot::Ready(Ok(value)) = mem::replace(&mut state.slot, Slot::Taken) else {
                    unreachable!()
                };
                drop(state);
                callback(value);
            }
            Slot::Ready(Err(_)) | Slot::Taken => {}
        }
        self
    }

    /// Provide a callback for exception handling.
    ///
    /// This is an asynchronous operation. The callback is called on the thread that completes the future, or on this
    /// one if it is complete already, also when the future is cancelled. The callback takes the error, so there is
    /// none left for [`get`](Self::get).
    ///
    /// There is one callback, a later one replaces it. It is not called if the future ends with a value.
    pub fn on_error(&self, callback: impl FnOnce(io::Error) + Send + 'static) -> &Self {
        let mut state = self.lock();
        match &state.slot {
            Slot::Pending => state.on_error = Some(Box::new(callback)),
            Slot::Ready(Err(_)) => {
                let Slot::Ready(Err(error)) = mem::replace(&mut state.slot, Slot::Taken) else {
                    unreachable!()
                };
                drop(state);
                callback(error);
            }
            Slot::Ready(Ok(_)) | Slot::Taken => {}
        }
        self
    }

    /// Blocks the current thread until the result is ready, and takes it.
    ///
    /// # Errors
    ///
    /// Returns the error of the future, or an [`Other`] error if the result was taken by a callback or by another call.
    ///
    /// [`Other`]: io::ErrorKind::Other
    pub fn get(&self) -> io::Result<T> {
        let mut state = self.lock();
        loop {
            match &state.slot {
                Slot::Ready(_) => {
                    let Slot::Ready(result) = mem::replace(&mut state.slot, Slot::Taken) else {
                        unreachable!()
                    };
                    return result;
                }
                Slot::Taken => {
                    return Err(io::Error::other(
                        "the result was taken by a callback or by another call",
                    ));
                }
                Slot::Pending => {
                    state = self
                        .inner
                        .ready
                        .wait(state)
                        .unwrap_or_else(PoisonError::into_inner)
                }
            }
        }
    }

    fn finish(&self, result: io::Result<T>, outcome: Outcome) -> bool {
        let (listeners, waker, delivery) = {
            let mut state = self.lock();
            if !matches!(state.slot, Slot::Pending) {
                return false;
            }
            state.outcome = Some(outcome);

            // the result goes to the callback if there is one, and stays here for the one who takes it otherwise
            let delivery = match result {
                Ok(value) => match state.on_success.take() {
                    Some(callback) => Some(Delivery::Success(callback, value)),
                    None => {
                        state.slot = Slot::Ready(Ok(value));
                        None
                    }
                },
                Err(error) => match state.on_error.take() {
                    Some(callback) => Some(Delivery::Error(callback, error)),
                    None => {
                        state.slot = Slot::Ready(Err(error));
                        None
                    }
                },
            };
            if delivery.is_some() {
                state.slot = Slot::Taken;
            }
            (
                mem::take(&mut state.listeners),
                state.waker.take(),
                delivery,
            )
        };

        // nothing is called with the lock held, so a callback may use the future
        for listener in listeners {
            listener(outcome);
        }
        if let Some(delivery) = delivery {
            delivery.run();
        }
        self.inner.ready.notify_all();
        if let Some(waker) = waker {
            waker.wake();
        }
        true
    }

    fn lock(&self) -> MutexGuard<'_, State<T>> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl<T> Default for CompletableFuture<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Clone for CompletableFuture<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T> Future for CompletableFuture<T> {
    type Output = io::Result<T>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self.lock();
        match &state.slot {
            Slot::Ready(_) => {
                let Slot::Ready(result) = mem::replace(&mut state.slot, Slot::Taken) else {
                    unreachable!()
                };
                Poll::Ready(result)
            }
            Slot::Taken => Poll::Ready(Err(io::Error::other(
                "the result was taken by a callback or by another call",
            ))),
            Slot::Pending => {
                state.waker = Some(context.waker().clone());
                Poll::Pending
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Wake;
    use std::thread;
    use std::time::Duration;

    /// Runs a future on this thread, which parks until the future wakes it.
    fn block_on<F: Future>(future: F) -> F::Output {
        struct Unpark(thread::Thread);
        impl Wake for Unpark {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
        }

        let mut future = Box::pin(future);
        let waker = Waker::from(Arc::new(Unpark(thread::current())));
        loop {
            if let Poll::Ready(output) = future.as_mut().poll(&mut Context::from_waker(&waker)) {
                return output;
            }
            thread::park_timeout(Duration::from_secs(5));
        }
    }

    #[test]
    fn the_first_completion_wins() {
        let future = CompletableFuture::new();
        assert!(!future.is_done());
        assert_eq!(future.outcome(), None);

        assert!(future.complete(1));
        assert!(!future.complete(2));
        assert!(!future.complete_exceptionally(io::ErrorKind::TimedOut.into()));
        assert!(!future.cancel());
        assert!(future.is_done() && !future.is_cancelled() && !future.is_completed_exceptionally());
        assert_eq!(future.outcome(), Some(Outcome::Success));
        assert_eq!(future.get().unwrap(), 1);
    }

    #[test]
    fn completes_with_an_error() {
        let future = CompletableFuture::<u8>::new();
        assert!(
            future.complete_exceptionally(io::Error::new(io::ErrorKind::TimedOut, "no answer"))
        );
        assert_eq!(
            future.outcome(),
            Some(Outcome::Failure(io::ErrorKind::TimedOut))
        );
        assert!(future.is_completed_exceptionally() && !future.is_cancelled());
        let error = future.get().unwrap_err();
        assert_eq!(
            (error.kind(), error.to_string()),
            (io::ErrorKind::TimedOut, "no answer".to_owned())
        );
    }

    #[test]
    fn is_cancelled() {
        let future = CompletableFuture::<u8>::new();
        assert!(future.cancel());
        assert!(future.is_done() && future.is_cancelled() && future.is_completed_exceptionally());
        assert_eq!(future.get().unwrap_err().kind(), io::ErrorKind::Interrupted);
        assert!(!future.complete(1));
    }

    #[test]
    fn creates_complete_futures() {
        assert_eq!(CompletableFuture::completed_future(7).get().unwrap(), 7);
        let failed = CompletableFuture::<u8>::failed_future(io::ErrorKind::NotFound.into());
        assert_eq!(failed.get().unwrap_err().kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn tells_every_callback_once_how_it_ended() {
        let future = CompletableFuture::<u8>::new();
        let told = Arc::new(Mutex::new(Vec::new()));
        for name in ["first", "second"] {
            let told = told.clone();
            future.when_complete(move |outcome| told.lock().unwrap().push((name, outcome)));
        }
        assert!(told.lock().unwrap().is_empty());

        future.complete_exceptionally(io::ErrorKind::TimedOut.into());
        future.complete_exceptionally(io::ErrorKind::NotFound.into());
        let late = told.clone();
        future.when_complete(move |outcome| late.lock().unwrap().push(("late", outcome))); // complete already

        let failure = Outcome::Failure(io::ErrorKind::TimedOut);
        assert_eq!(
            *told.lock().unwrap(),
            [("first", failure), ("second", failure), ("late", failure)]
        );
    }

    #[test]
    fn a_callback_may_use_the_future() {
        let future = CompletableFuture::new();
        let inner = future.clone();
        future.when_complete(move |_| assert!(inner.is_done() && !inner.complete(2)));
        assert!(future.complete(1));
        assert_eq!(future.get().unwrap(), 1);
    }

    #[test]
    fn gives_the_value_to_the_success_callback() {
        let future = CompletableFuture::<u8>::new();
        let (received, failed) = (Arc::new(Mutex::new(None)), Arc::new(AtomicUsize::new(0)));
        let (sink, counter) = (received.clone(), failed.clone());
        future
            .on_success(move |value| *sink.lock().unwrap() = Some(value))
            .on_error(move |_| {
                counter.fetch_add(1, Ordering::SeqCst);
            });

        future.complete(5);
        assert_eq!(*received.lock().unwrap(), Some(5));
        assert_eq!(failed.load(Ordering::SeqCst), 0);
        assert_eq!(future.get().unwrap_err().kind(), io::ErrorKind::Other); // it was taken
    }

    #[test]
    fn gives_the_error_to_the_error_callback() {
        let future = CompletableFuture::<u8>::new();
        let (received, succeeded) = (Arc::new(Mutex::new(None)), Arc::new(AtomicUsize::new(0)));
        let (sink, counter) = (received.clone(), succeeded.clone());
        future
            .on_success(move |_| {
                counter.fetch_add(1, Ordering::SeqCst);
            })
            .on_error(move |error| *sink.lock().unwrap() = Some(error.kind()));

        future.cancel();
        assert_eq!(*received.lock().unwrap(), Some(io::ErrorKind::Interrupted));
        assert_eq!(succeeded.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn keeps_what_has_no_callback_for_get() {
        let future = CompletableFuture::<u8>::new();
        future.on_success(|_| unreachable!());
        future.complete_exceptionally(io::ErrorKind::NotFound.into());
        assert_eq!(future.get().unwrap_err().kind(), io::ErrorKind::NotFound);

        let future = CompletableFuture::<u8>::new();
        future.on_error(|_| unreachable!());
        future.complete(3);
        assert_eq!(future.get().unwrap(), 3);
    }

    #[test]
    fn calls_the_callbacks_at_once_if_the_future_is_complete() {
        let future = CompletableFuture::completed_future(5);
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        future
            .on_error(|_| unreachable!())
            .on_success(move |value| {
                assert_eq!(value, 5);
                counted.fetch_add(1, Ordering::SeqCst);
            });
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        future.on_success(|_| unreachable!()); // the value is gone

        let failed = CompletableFuture::<u8>::failed_future(io::ErrorKind::NotFound.into());
        let kind = Arc::new(Mutex::new(None));
        let sink = kind.clone();
        failed.on_error(move |error| *sink.lock().unwrap() = Some(error.kind()));
        assert_eq!(*kind.lock().unwrap(), Some(io::ErrorKind::NotFound));
    }

    #[test]
    fn a_later_callback_replaces_the_one_before() {
        let future = CompletableFuture::<u8>::new();
        future.on_success(|_| unreachable!());
        let received = Arc::new(Mutex::new(None));
        let sink = received.clone();
        future.on_success(move |value| *sink.lock().unwrap() = Some(value));
        future.complete(9);
        assert_eq!(*received.lock().unwrap(), Some(9));
    }

    #[test]
    fn the_value_is_taken_once() {
        let future = CompletableFuture::completed_future(5);
        assert_eq!(future.get().unwrap(), 5);
        assert_eq!(future.get().unwrap_err().kind(), io::ErrorKind::Other);
        assert!(future.is_done());
    }

    #[test]
    fn blocks_until_another_thread_completes_it() {
        let future = CompletableFuture::new();
        let completer = future.clone();
        let handle = thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));
            completer.complete("late")
        });
        assert_eq!(future.get().unwrap(), "late");
        assert!(handle.join().unwrap());
    }

    #[test]
    fn can_be_awaited() {
        let future = CompletableFuture::<u8>::new();
        let completer = future.clone();
        let handle = thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));
            completer.complete_exceptionally(io::ErrorKind::TimedOut.into())
        });
        assert_eq!(
            block_on(future).unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
        handle.join().unwrap();

        assert_eq!(block_on(CompletableFuture::completed_future(3)).unwrap(), 3);
    }
}
