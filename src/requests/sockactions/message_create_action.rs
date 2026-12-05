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

use crate::entities::channel::middleman::BufferedChannel;
use crate::requests::WriteCompletion;
use crate::requests::sockactions::SocketAction;
use std::future::{self, IntoFuture, Ready};
use std::io;

/// Specialized [`SocketAction`] used for sending messages to [`BufferedChannel`]s.
///
/// This `struct` is created by [`BufferedChannel::send_message`]. See its documentation for more.
#[must_use]
pub struct MessageCreateAction<'a, N, P> {
    channel: &'a mut BufferedChannel<N, P>,
    message: P,
}

impl<'a, N, P> MessageCreateAction<'a, N, P> {
    pub(crate) fn new(channel: &'a mut BufferedChannel<N, P>, message: P) -> Self {
        Self { channel, message }
    }
}

impl<N, P> SocketAction<()> for MessageCreateAction<'_, N, P> {
    fn complete(self) -> io::Result<()> {
        let data = self.channel.write(self.message);
        self.channel.flush();
        data
    }

    /// The result is reported once the next listener has handled the message, see [`SocketAction::queue`].
    fn queue<S, F>(self, success: S, failure: F) -> io::Result<()>
    where
        S: FnOnce(()) + 'static,
        F: FnOnce(io::Error) + 'static,
    {
        self.channel.write_notify(
            self.message,
            WriteCompletion::new(move |result| match result {
                Ok(()) => success(()),
                Err(error) => failure(error),
            }),
        );
        self.channel.flush();
        Ok(())
    }
}

impl<N, P> IntoFuture for MessageCreateAction<'_, N, P> {
    type Output = io::Result<()>;
    type IntoFuture = Ready<io::Result<()>>;

    fn into_future(self) -> Self::IntoFuture {
        future::ready(self.complete())
    }
}
