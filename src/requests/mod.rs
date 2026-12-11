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

//! Interactions between the listeners of a channel, such as the requests to write, send or close it.
mod buffered_sink;
mod command;
pub mod sockactions;
mod write_completion;
pub(crate) use buffered_sink::BufferedSink;
pub(crate) use command::{Command, CommandQueue, Parent, Requester, send};
pub use write_completion::WriteCompletion;
