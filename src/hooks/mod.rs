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

//! Every [`BufferedChannel`] has its registered [`ListenerAdapter`]s that deal with the handling and forwarding of
//! [`GenericEvent`]s.
//!
//! All of the [`ListenerAdapter`]s of a [`BufferedChannel`] are single-threaded.
//!
//! [`BufferedChannel`]: crate::entities::channel::middleman::BufferedChannel
//! [`GenericEvent`]: crate::events::GenericEvent
mod event_listener;
pub use event_listener::EventListener;
mod listener_adapter;
pub use listener_adapter::ListenerAdapter;
