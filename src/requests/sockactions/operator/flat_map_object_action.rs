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

/// A [`SocketAction`] that chains another action on the result of an action.
///
/// This `struct` is created by the [`flat_map`](SocketAction::flat_map) method on [`SocketAction`]. See its
/// documentation for more.
#[must_use]
pub struct FlatMapObjectAction<A, M, I> {
    action: A,
    function: M,
    marker: PhantomData<fn() -> I>,
}

impl<A, M, I> FlatMapObjectAction<A, M, I> {
    pub(crate) fn new(action: A, function: M) -> Self {
        Self {
            action,
            function,
            marker: PhantomData,
        }
    }
}

// The default `queue` is the right one here: the second action is created from the result of the first, and it
// usually borrows another channel, which a callback that runs later could not use. So `queue` completes both actions
// right away, and its callbacks report that they were handed over, not what the listeners did with them.
impl<A, M, I, B, O> SocketAction<O> for FlatMapObjectAction<A, M, I>
where
    A: SocketAction<I>,
    M: FnOnce(I) -> B,
    B: SocketAction<O>,
{
    fn complete(self) -> io::Result<O> {
        (self.function)(self.action.complete()?).complete()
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
        let action = completed(Ok(2)).flat_map(|value| completed(Ok(value * 10)));
        assert_eq!(action.complete().unwrap(), 20);

        let action = completed(Err(io::ErrorKind::BrokenPipe.into()))
            .flat_map(|value| completed(Ok(value * 10)));
        assert_eq!(
            action.complete().unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );

        let action = completed(Ok(2)).flat_map(|_| completed(Err(io::ErrorKind::TimedOut.into())));
        assert_eq!(
            action.complete().unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
    }

    #[test]
    fn queue() {
        let (received, on_success) = captor();
        completed(Ok(2))
            .flat_map(|value| completed(Ok(value * 10)))
            .queue(on_success, |_| panic!())
            .unwrap();
        assert_eq!(*received.all_values(), [20]);

        for (first, second, expected) in [
            (
                Err(io::ErrorKind::BrokenPipe),
                Ok(()),
                io::ErrorKind::BrokenPipe,
            ),
            (
                Ok(()),
                Err(io::ErrorKind::TimedOut),
                io::ErrorKind::TimedOut,
            ),
        ] {
            let (failed, on_failure) = captor();
            completed(first.map(|_| 2).map_err(io::Error::from))
                .flat_map(move |value| completed(second.map(|_| value).map_err(io::Error::from)))
                .queue(|_| panic!(), move |error| on_failure(error.kind()))
                .unwrap();
            assert_eq!(*failed.all_values(), [expected]);
        }
    }
}
