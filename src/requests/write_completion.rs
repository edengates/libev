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

use std::{io, mem};

/// Reports what happened to a message that was written to a [`BufferedChannel`].
///
/// The previous listener of the one that wrote the message completes it once its [`write`] has returned: with
/// `Ok(())` when it has handled the message and passed its result on to the next handler, or with the error that its
/// [`write`] returned. An error that is reported here does not close the channel, while an error of a message without
/// a [`WriteCompletion`] does.
///
/// It is completed exactly once. If the channel is closed before the message was handled, it is completed with
/// [`NotConnected`].
///
/// [`BufferedChannel`]: crate::entities::channel::middleman::BufferedChannel
/// [`write`]: crate::hooks::ListenerAdapter::write
/// [`NotConnected`]: io::ErrorKind::NotConnected
#[must_use]
pub struct WriteCompletion {
    callback: Box<dyn FnOnce(io::Result<()>)>,
}

impl WriteCompletion {
    /// Creates a completion that calls the `callback` with the result of the write.
    pub fn new(callback: impl FnOnce(io::Result<()>) + 'static) -> Self {
        Self {
            callback: Box::new(callback),
        }
    }

    /// Completes the write with the result.
    pub fn complete(mut self, result: io::Result<()>) {
        self.take()(result);
    }

    /// Takes the callback, which leaves a callback that does nothing, so it is called only once.
    fn take(&mut self) -> Box<dyn FnOnce(io::Result<()>)> {
        mem::replace(&mut self.callback, Box::new(|_| {}))
    }
}

impl Drop for WriteCompletion {
    fn drop(&mut self) {
        self.take()(Err(io::ErrorKind::NotConnected.into()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::rc::Rc;

    #[test]
    fn complete_once() {
        let results = Rc::new(RefCell::new(Vec::new()));
        let sink = Rc::clone(&results);
        WriteCompletion::new(move |result| {
            sink.borrow_mut().push(result.map_err(|error| error.kind()))
        })
        .complete(Ok(()));
        assert_eq!(*results.borrow(), [Ok(())]);
    }

    #[test]
    fn dropped_is_not_connected() {
        let results = Rc::new(RefCell::new(Vec::new()));
        let sink = Rc::clone(&results);
        drop(WriteCompletion::new(move |result| {
            sink.borrow_mut().push(result.map_err(|error| error.kind()))
        }));
        assert_eq!(*results.borrow(), [Err(io::ErrorKind::NotConnected)]);
    }
}
