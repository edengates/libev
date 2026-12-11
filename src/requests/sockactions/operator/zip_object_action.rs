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
use crate::requests::sockactions::operator::{Callback, fail, wrap};
use std::cell::RefCell;
use std::io;
use std::rc::Rc;

/// A [`SocketAction`] that accumulates the results of several actions into a [`Vec`].
///
/// This `struct` is created by the [`zip`](SocketAction::zip) method on [`SocketAction`]. See its documentation for
/// more.
#[must_use]
pub struct ZipObjectAction<A, I> {
    action: A,
    other: I,
}

impl<A, I> ZipObjectAction<A, I> {
    pub(crate) fn new(action: A, other: I) -> Self {
        Self { action, other }
    }
}

impl<A, I, T: 'static> SocketAction<Vec<T>> for ZipObjectAction<A, I>
where
    A: SocketAction<T>,
    I: Iterator,
    I::Item: SocketAction<T>,
{
    fn complete(self) -> io::Result<Vec<T>> {
        let mut data = vec![self.action.complete()?];
        for action in self.other {
            data.push(action.complete()?);
        }
        Ok(data)
    }

    fn queue<S, F>(self, success: S, failure: F) -> io::Result<()>
    where
        S: FnOnce(Vec<T>) + 'static,
        F: FnOnce(io::Error) + 'static,
    {
        let other: Vec<I::Item> = self.other.collect();
        let data = Rc::new(Results {
            values: RefCell::new(Vec::with_capacity(other.len() + 1)),
            total: other.len() + 1,
        });
        let success = Callback::new(success);
        let failure = Callback::new(failure);
        if let Err(error) = self
            .action
            .queue(done(0, &data, &success), fail(&success, &failure))
        {
            fail(&success, &failure)(error);
        }
        for (index, action) in other.into_iter().enumerate() {
            if let Err(error) =
                action.queue(done(index + 1, &data, &success), fail(&success, &failure))
            {
                fail(&success, &failure)(error);
            }
        }
        Ok(())
    }
}

/// The results of the actions in the order they completed, each with the position of its action.
struct Results<T> {
    values: RefCell<Vec<(usize, T)>>,
    total: usize,
}

fn done<T, S: FnOnce(Vec<T>)>(
    index: usize,
    data: &Rc<Results<T>>,
    success: &Rc<Callback<S>>,
) -> impl FnOnce(T) + use<T, S> {
    let data = Rc::clone(data);
    let success = wrap(success);
    move |value| {
        data.values.borrow_mut().push((index, value));
        if data.values.borrow().len() == data.total {
            let mut values = data.values.take();
            values.sort_unstable_by_key(|(index, _)| *index);
            success(values.into_iter().map(|(_, value)| value).collect());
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
        let action = completed(Ok(1)).zip([completed(Ok(2)), completed(Ok(3))]);
        assert_eq!(action.complete().unwrap(), [1, 2, 3]);

        assert_eq!(
            completed(Ok(1))
                .zip(Vec::<CompletedSocketAction>::new())
                .complete()
                .unwrap(),
            [1]
        );

        let action = completed(Err(io::ErrorKind::BrokenPipe.into())).zip([completed(Ok(2))]);
        assert_eq!(
            action.complete().unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );

        let action = completed(Ok(1)).zip([
            completed(Ok(2)),
            completed(Err(io::ErrorKind::TimedOut.into())),
        ]);
        assert_eq!(
            action.complete().unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
    }

    #[test]
    fn queue() {
        let (succeeded, on_success) = captor();
        completed(Ok(1))
            .zip([completed(Ok(2)), completed(Ok(3))])
            .queue(on_success, |_| panic!())
            .unwrap();
        assert_eq!(*succeeded.all_values(), [[1, 2, 3]]);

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
            (
                Err(io::ErrorKind::BrokenPipe),
                Err(io::ErrorKind::TimedOut),
                io::ErrorKind::BrokenPipe,
            ),
        ] {
            let (failed, on_failure) = captor();
            completed(first.map(|_| 1).map_err(io::Error::from))
                .zip([completed(second.map(|_| 2).map_err(io::Error::from))])
                .queue(|_| panic!(), move |error| on_failure(error.kind()))
                .unwrap();
            assert_eq!(*failed.all_values(), [expected]);
        }

        let (succeeded, on_success) = captor();
        let data = Rc::new(Results {
            values: RefCell::default(),
            total: 3,
        });
        let success = Callback::new(on_success);
        let [first, second, third] = [0, 1, 2].map(|index| done(index, &data, &success));
        third(3);
        first(1);
        second(2);
        assert_eq!(*succeeded.all_values(), [[1, 2, 3]]);
    }
}
