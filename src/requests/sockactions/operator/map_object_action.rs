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
use std::marker::PhantomData;

/// A [`SocketAction`] that maps the result of another action with a function.
///
/// This `struct` is created by the [`map`](SocketAction::map) method on [`SocketAction`]. See its documentation for
/// more.
#[must_use]
pub struct MapObjectAction<A, M, I> {
    action: A,
    function: M,
    marker: PhantomData<fn() -> I>,
}

impl<A, M, I> MapObjectAction<A, M, I> {
    pub(crate) fn new(action: A, function: M) -> Self {
        Self {
            action,
            function,
            marker: PhantomData,
        }
    }
}

impl<A, M: 'static, I, O> SocketAction<O> for MapObjectAction<A, M, I>
where
    A: SocketAction<I>,
    M: FnOnce(I) -> O,
{
    fn complete(self) -> io::Result<O> {
        self.action.complete().map(self.function)
    }

    fn queue<S, F>(self, success: S, failure: F) -> io::Result<()>
    where
        S: FnOnce(O) + 'static,
        F: FnOnce(io::Error) + 'static,
    {
        let function = self.function;
        self.action
            .queue(move |result| success(function(result)), failure)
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

    #[test]
    fn complete() {
        let action = CompletedSocketAction { result: Ok(2) }.map(|value| value * 10);
        assert_eq!(action.complete().unwrap(), 20);

        let action = CompletedSocketAction {
            result: Err(io::ErrorKind::BrokenPipe.into()),
        }
        .map(|value| value * 10);
        assert_eq!(
            action.complete().unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
    }

    #[test]
    fn queue() {
        let (received, on_success) = captor();
        CompletedSocketAction { result: Ok(2) }
            .map(|value| value.to_string())
            .queue(on_success, |_| panic!())
            .unwrap();
        assert_eq!(*received.all_values(), ["2"]);

        let (failed, on_failure) = captor();
        CompletedSocketAction {
            result: Err(io::ErrorKind::BrokenPipe.into()),
        }
        .map(|value| value.to_string())
        .queue(|_| panic!(), move |error| on_failure(error.kind()))
        .unwrap();
        assert_eq!(*failed.all_values(), [io::ErrorKind::BrokenPipe]);
    }
}
