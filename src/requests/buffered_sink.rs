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

use crate::SocketManager;
use crate::entities::channel::concrete::ThreadChannel;
use crate::entities::channel::middleman::BufferedChannel;
use crate::requests::{Command, Parent};
use crate::utils::Buffer;
use crate::utils::{EventManager, EventQueue};
use bytes::BytesMut;
use futures_sink::Sink;
use std::any::Any;
use std::cell::RefCell;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

pub struct BufferedSink {
    socket_manager: SocketManager,
    buffer: Rc<RefCell<Buffer>>,
    thread_channel: ThreadChannel<BytesMut, BytesMut>,
    events: EventQueue<BytesMut>,
    parent: Parent<BytesMut>,
}

impl BufferedSink {
    pub(crate) fn new(
        socket_manager: &SocketManager,
        buffer: &Rc<RefCell<Buffer>>,
        thread_channel: &ThreadChannel<BytesMut, BytesMut>,
        events: &EventQueue<BytesMut>,
    ) -> Rc<Self> {
        let socket = SocketSink {
            socket_manager: socket_manager.clone(),
            buffer: Rc::clone(buffer),
        };
        Rc::new(Self {
            socket_manager: socket_manager.clone(),
            buffer: Rc::clone(buffer),
            thread_channel: thread_channel.at_position(0),
            events: Rc::clone(events),
            parent: Rc::new(RefCell::new(socket)),
        })
    }
}

/// Writes the messages of the first listener to the socket. The socket ignores the events.
struct SocketSink {
    socket_manager: SocketManager,
    buffer: Rc<RefCell<Buffer>>,
}

impl SocketSink {
    fn write(&self, message: BytesMut) -> io::Result<()> {
        self.buffer.borrow_mut().write(
            message,
            self.socket_manager.threshold(),
            self.socket_manager.large_threshold(),
        )
    }
}

impl Sink<Command<BytesMut>> for SocketSink {
    type Error = io::Error;

    fn poll_ready(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn start_send(self: Pin<&mut Self>, command: Command<BytesMut>) -> io::Result<()> {
        match command {
            Command::Write(message, None) => self.write(message),
            Command::Write(message, Some(completion)) => {
                completion.complete(self.write(message));
                Ok(())
            }
            Command::Flush => {
                self.buffer.borrow_mut().emit();
                Ok(())
            }
            Command::Close => {
                self.buffer.borrow_mut().close();
                Ok(())
            }
            Command::Event(_) => Ok(()),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

impl EventManager for Rc<BufferedSink> {
    type Output = BytesMut;

    fn events(&self) -> &EventQueue<BytesMut> {
        &self.events
    }

    fn channel(&self) -> Parent<BytesMut> {
        Rc::clone(&self.parent)
    }

    fn position(&self) -> usize {
        0
    }

    fn channels(&self, channels: &mut Vec<Box<dyn Any>>) {
        channels.push(Box::new(BufferedChannel::new(
            self.socket_manager.clone(),
            Rc::clone(&self.buffer),
            self.thread_channel.clone(),
            Rc::clone(&self.events),
            self.channel(),
        )));
    }

    fn thread_channel(&self) -> Box<dyn Any + Send + Sync> {
        Box::new(self.thread_channel.clone())
    }

    async fn handle(&mut self) -> io::Result<bool> {
        Ok(false)
    }

    fn clear(&mut self) {
        self.events.borrow_mut().clear();
    }
}
