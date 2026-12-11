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

//! The actions returned by the operators of [`SocketAction`], such as [`map`] and [`flat_map`].
//!
//! [`SocketAction`]: crate::requests::sockactions::SocketAction
//! [`map`]: crate::requests::sockactions::SocketAction::map
//! [`flat_map`]: crate::requests::sockactions::SocketAction::flat_map
use std::cell::Cell;
use std::io;
use std::rc::Rc;

mod combine_object_action;
pub use combine_object_action::CombineObjectAction;
mod flat_map_error_object_action;
pub use flat_map_error_object_action::FlatMapErrorObjectAction;
mod flat_map_object_action;
pub use flat_map_object_action::FlatMapObjectAction;
mod map_error_object_action;
pub use map_error_object_action::MapErrorObjectAction;
mod map_object_action;
pub use map_object_action::MapObjectAction;
mod zip_object_action;
pub use zip_object_action::ZipObjectAction;

/// A callback that is called at most once, shared by the callbacks of an operator.
pub(crate) struct Callback<C>(Cell<Option<C>>);

impl<C> Callback<C> {
    pub(crate) fn new(callback: C) -> Rc<Self> {
        Rc::new(Self(Cell::new(Some(callback))))
    }

    fn take(&self) -> Option<C> {
        self.0.take()
    }
}

pub(crate) fn wrap<V, C: FnOnce(V)>(callback: &Rc<Callback<C>>) -> impl FnOnce(V) + use<V, C> {
    let callback = Rc::clone(callback);
    move |value| {
        if let Some(callback) = callback.take() {
            callback(value);
        }
    }
}

pub(crate) fn fail<S, F: FnOnce(io::Error)>(
    success: &Rc<Callback<S>>,
    failure: &Rc<Callback<F>>,
) -> impl FnOnce(io::Error) + use<S, F> {
    let success = Rc::clone(success);
    let failure = wrap(failure);
    move |error| {
        success.take();
        failure(error);
    }
}

/// The values that a callback was called with, for the tests of the operators.
#[cfg(test)]
pub(crate) struct ArgumentCaptor<T>(std::cell::RefCell<Vec<T>>);

#[cfg(test)]
impl<T> ArgumentCaptor<T> {
    /// Returns all captured values.
    pub(crate) fn all_values(&self) -> std::cell::Ref<'_, Vec<T>> {
        self.0.borrow()
    }
}

/// A callback that captures what it was called with, for the tests of the operators.
#[cfg(test)]
pub(crate) fn captor<T: 'static>() -> (Rc<ArgumentCaptor<T>>, impl FnOnce(T) + 'static) {
    let values = Rc::new(ArgumentCaptor(std::cell::RefCell::default()));
    let sink = Rc::clone(&values);
    (values, move |value| sink.0.borrow_mut().push(value))
}
