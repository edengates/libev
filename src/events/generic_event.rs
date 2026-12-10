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

use std::any::Any;

/// Interface for events supported by `Channel`.
pub trait GenericEvent: Any + Send {}

// We do the downcasting on dyn GenericEvent because type parameters would make the trait not dyn-compatible.
impl dyn GenericEvent {
    /// Returns `true` if the inner type is the same as `T`.
    pub fn is<T: GenericEvent>(&self) -> bool {
        (self as &dyn Any).is::<T>()
    }

    /// Returns some mutable reference to the inner value if it is of type `T`, or
    /// `None` if it isn't.
    pub fn downcast_mut<T: GenericEvent>(&mut self) -> Option<&mut T> {
        (self as &mut dyn Any).downcast_mut::<T>()
    }
}

/// The types a listener can receive its events as, either `dyn GenericEvent` or a single event type.
pub trait Sealed: 'static {
    fn downcast(event: Box<dyn GenericEvent>) -> Result<Box<Self>, Box<dyn GenericEvent>>;

    fn upcast(self: Box<Self>) -> Box<dyn GenericEvent>;
}

impl Sealed for dyn GenericEvent {
    fn downcast(event: Box<dyn GenericEvent>) -> Result<Box<Self>, Box<dyn GenericEvent>> {
        Ok(event)
    }

    fn upcast(self: Box<Self>) -> Box<dyn GenericEvent> {
        self
    }
}

impl<T: GenericEvent> Sealed for T {
    fn downcast(event: Box<dyn GenericEvent>) -> Result<Box<Self>, Box<dyn GenericEvent>> {
        if !event.is::<T>() {
            return Err(event);
        }
        (event as Box<dyn Any>)
            .downcast::<T>()
            .map_err(|_| unreachable!())
    }

    fn upcast(self: Box<Self>) -> Box<dyn GenericEvent> {
        self
    }
}
