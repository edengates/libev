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

use crate::utils::concurrent::CompletableFuture;
use std::io;

/// The future of [`SocketManager::connect`], which a channel completes once it is connected, or once it has failed to.
///
/// The error is kept as it is when the connection fails, as the [`SocketHandler`] that drops it would lose it. If the
/// channel is dropped before either happened, the future fails with [`ConnectionAborted`], so anyone who waits for it
/// is never left waiting.
///
/// [`SocketManager::connect`]: crate::SocketManager::connect
/// [`SocketHandler`]: crate::handle::SocketHandler
/// [`ConnectionAborted`]: io::ErrorKind::ConnectionAborted
pub(crate) struct ConnectFuture(Option<CompletableFuture<()>>);

impl ConnectFuture {
    /// For a channel that is not connecting, for example one that was accepted.
    pub(crate) fn none() -> Self {
        Self(None)
    }

    pub(crate) fn new(connection: CompletableFuture<()>) -> Self {
        Self(Some(connection))
    }

    pub(crate) fn connected(&mut self) {
        if let Some(connection) = self.0.take() {
            connection.complete(());
        }
    }

    /// Fails the connection with an error of the same kind and message, an [`io::Error`] can not be cloned.
    pub(crate) fn failed(&mut self, error: &io::Error) {
        if let Some(connection) = self.0.take() {
            connection.fail(io::Error::new(error.kind(), error.to_string()));
        }
    }
}

impl Drop for ConnectFuture {
    fn drop(&mut self) {
        if let Some(connection) = self.0.take() {
            let error = io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "closed before the connection was established",
            );
            connection.fail(error);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::concurrent::Outcome;

    fn pending() -> (ConnectFuture, CompletableFuture<()>) {
        let connection = CompletableFuture::new();
        (ConnectFuture::new(connection.clone()), connection)
    }

    #[test]
    fn connected() {
        let (mut pending, connection) = pending();
        pending.connected();
        assert_eq!(connection.outcome(), Some(Outcome::Success));
        // It ends once, later results and the drop change nothing
        pending.failed(&io::ErrorKind::TimedOut.into());
        drop(pending);
        assert_eq!(connection.outcome(), Some(Outcome::Success));
    }

    #[test]
    fn failed() {
        let (mut pending, connection) = pending();
        pending.failed(&io::Error::new(io::ErrorKind::ConnectionRefused, "refused"));
        assert_eq!(
            connection.outcome(),
            Some(Outcome::Failure(io::ErrorKind::ConnectionRefused))
        );
        assert_eq!(connection.get().unwrap_err().to_string(), "refused");
    }

    #[test]
    fn dropped() {
        let (pending, connection) = pending();
        drop(pending);
        assert_eq!(
            connection.outcome(),
            Some(Outcome::Failure(io::ErrorKind::ConnectionAborted))
        );
    }

    #[test]
    fn none() {
        let mut pending = ConnectFuture::none();
        pending.connected();
        pending.failed(&io::ErrorKind::TimedOut.into());
    }
}
