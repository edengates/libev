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

use crate::requests::sockactions::SocketAction;
use std::io;

/// A [`SocketAction`] that supplies a fallback action when another action fails.
///
/// This `struct` is created by the [`on_error_flat_map`](SocketAction::on_error_flat_map) method on
/// [`SocketAction`]. See its documentation for more.
#[must_use]
pub struct FlatMapErrorObjectAction<A, M> {
    action: A,
    map: M,
}

impl<A, M> FlatMapErrorObjectAction<A, M> {
    pub(crate) fn new(action: A, map: M) -> Self {
        Self { action, map }
    }
}

// The default `queue` is the right one here, for the same reason as in `FlatMapObjectAction`: the fallback action is
// created later and usually borrows another channel. So `queue` completes the actions right away.
impl<A, M, B, T> SocketAction<T> for FlatMapErrorObjectAction<A, M>
where
    A: SocketAction<T>,
    M: FnOnce(io::Error) -> B,
    B: SocketAction<T>,
{
    fn complete(self) -> io::Result<T> {
        match self.action.complete() {
            Ok(result) => Ok(result),
            Err(error) => (self.map)(error).complete(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::requests::sockactions::operator::captor;

    struct CompletedSocketAction {
        result: io::Result<u32>,
    }

    impl SocketAction<u32> for CompletedSocketAction {
        fn complete(self) -> io::Result<u32> {
            self.result
        }
    }

    fn completed(result: io::Result<u32>) -> CompletedSocketAction {
        CompletedSocketAction { result }
    }

    #[test]
    fn complete() {
        let action = completed(Ok(2)).on_error_flat_map(|_| completed(Ok(0)));
        assert_eq!(action.complete().unwrap(), 2);

        let action = completed(Err(io::ErrorKind::BrokenPipe.into()))
            .on_error_flat_map(|_| completed(Ok(0)));
        assert_eq!(action.complete().unwrap(), 0);

        let action = completed(Err(io::ErrorKind::BrokenPipe.into()))
            .on_error_flat_map(|_| completed(Err(io::ErrorKind::TimedOut.into())));
        assert_eq!(
            action.complete().unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
    }

    #[test]
    fn queue() {
        for (result, expected) in [(Ok(2), 2), (Err(io::ErrorKind::BrokenPipe.into()), 0)] {
            let (received, on_success) = captor();
            completed(result)
                .on_error_flat_map(|_| completed(Ok(0)))
                .queue(on_success, |_| panic!())
                .unwrap();
            assert_eq!(*received.all_values(), [expected]);
        }

        let (failed, on_failure) = captor();
        completed(Err(io::ErrorKind::BrokenPipe.into()))
            .on_error_flat_map(|_| completed(Err(io::ErrorKind::TimedOut.into())))
            .queue(|_| panic!(), move |error| on_failure(error.kind()))
            .unwrap();
        assert_eq!(*failed.all_values(), [io::ErrorKind::TimedOut]);
    }
}
