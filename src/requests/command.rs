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

use crate::events::GenericEvent;
use crate::requests::WriteCompletion;
use futures_sink::Sink;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

/// The sink of the previous listener of a channel, which handles the requests of the channel in order.
pub type Parent<T> = Rc<RefCell<dyn Sink<Command<T>, Error = io::Error> + Unpin>>;

/// A request of a channel to its previous listener.
pub enum Command<T> {
    Write(T, Option<WriteCompletion>),
    Flush,
    Close,
    Event(Box<dyn GenericEvent>),
}

/// Queues the requests of a channel until its listener handles them.
pub(crate) struct CommandQueue<T> {
    commands: VecDeque<Command<T>>,
}

impl<T> CommandQueue<T> {
    pub(crate) fn pop_front(&mut self) -> Option<Command<T>> {
        self.commands.pop_front()
    }

    pub(crate) fn clear(&mut self) {
        self.commands.clear();
    }
}

impl<T> Unpin for CommandQueue<T> {}

impl<T> Default for CommandQueue<T> {
    fn default() -> Self {
        Self {
            commands: VecDeque::new(),
        }
    }
}

impl<T> Sink<Command<T>> for CommandQueue<T> {
    type Error = io::Error;

    fn poll_ready(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn start_send(self: Pin<&mut Self>, command: Command<T>) -> io::Result<()> {
        self.get_mut().commands.push_back(command);
        Ok(())
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// Passes the `command` on to the `parent`. Every sink of a channel is always ready, so it is not polled first.
pub(crate) fn send<T>(parent: &Parent<T>, command: Command<T>) -> io::Result<()> {
    Pin::new(&mut *parent.borrow_mut()).start_send(command)
}
