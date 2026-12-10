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

#[cfg(unix)]
use bytes::Buf;
use bytes::BytesMut;
use std::{io, mem};

#[derive(Default)]
pub struct Buffer {
    queued: Vec<BytesMut>,
    ready: Vec<BytesMut>,
    closed: bool,
    input_shutdown: bool,
    size: usize,
    slowmode: bool,
    slowmode_changed: bool,
    deafened: bool,
}

impl Buffer {
    fn update(&mut self, threshold: usize, large_threshold: usize) {
        let slowmode = if self.slowmode {
            self.size >= threshold
        } else {
            self.size > large_threshold
        };
        self.slowmode_changed |= slowmode != self.slowmode;
        self.slowmode = slowmode;
    }

    pub fn write(
        &mut self,
        message: BytesMut,
        threshold: usize,
        large_threshold: usize,
    ) -> io::Result<()> {
        if self.closed {
            return Err(io::ErrorKind::NotConnected.into());
        }
        self.size += message.len();
        self.update(threshold, large_threshold);
        self.queued.push(message);
        Ok(())
    }

    pub fn skip(&mut self, size: usize, threshold: usize, large_threshold: usize) {
        self.size -= size;
        self.update(threshold, large_threshold);
    }

    pub fn emit(&mut self) {
        if self.ready.is_empty() {
            mem::swap(&mut self.ready, &mut self.queued);
        } else {
            self.ready.append(&mut self.queued);
        }
    }

    pub fn read(&mut self, limit: usize) -> Vec<BytesMut> {
        if self.ready.len() <= limit {
            mem::take(&mut self.ready)
        } else {
            let rest = self.ready.split_off(limit);
            mem::replace(&mut self.ready, rest)
        }
    }

    pub fn reuse(&mut self, mut packet: Vec<BytesMut>) {
        if self.queued.capacity() == 0 {
            packet.clear();
            self.queued = packet;
        }
    }

    pub fn take_slowmode_change(&mut self) -> bool {
        mem::take(&mut self.slowmode_changed)
    }

    pub fn is_slowmode(&self) -> bool {
        self.slowmode
    }

    pub fn bytes_queued(&self) -> usize {
        self.size
    }

    pub fn close(&mut self) {
        self.closed = true;
    }

    pub fn is_open(&self) -> bool {
        !self.closed
    }

    pub fn shutdown_input(&mut self) {
        self.input_shutdown = true;
    }

    pub fn is_input_shutdown(&self) -> bool {
        self.input_shutdown
    }

    pub fn set_deafened(&mut self, deafened: bool) {
        self.deafened = deafened;
    }

    pub fn is_deafened(&self) -> bool {
        self.deafened
    }
}

#[cfg(unix)]
pub(crate) fn advance(buffers: &mut Vec<BytesMut>, mut length: usize) {
    let count = buffers
        .iter()
        .take_while(|buffer| {
            let is_written = buffer.len() <= length;
            if is_written {
                length -= buffer.len();
            }
            is_written
        })
        .count();
    buffers.drain(..count);
    if let Some(buffer) = buffers.first_mut() {
        buffer.advance(length);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn advance() {
        let mut buffers = vec![BytesMut::from(&b"pi"[..]), BytesMut::from(&b"ng"[..])];
        super::advance(&mut buffers, 3);
        assert_eq!(buffers, [BytesMut::from(&b"g"[..])]);
        super::advance(&mut buffers, 1);
        assert!(buffers.is_empty());
    }

    #[test]
    fn slowmode() {
        let mut buffer = Buffer::default();
        buffer
            .write(BytesMut::zeroed(40 * 1024), 32 * 1024, 64 * 1024)
            .unwrap();
        assert!(!buffer.is_slowmode());
        buffer
            .write(BytesMut::zeroed(40 * 1024), 32 * 1024, 64 * 1024)
            .unwrap();
        assert!(buffer.is_slowmode());
        assert!(buffer.take_slowmode_change());
        assert_eq!(buffer.bytes_queued(), 80 * 1024);

        buffer.skip(40 * 1024, 32 * 1024, 64 * 1024);
        assert_eq!(buffer.bytes_queued(), 40 * 1024);
        assert!(buffer.is_slowmode());
        assert!(!buffer.take_slowmode_change());

        buffer.skip(10 * 1024, 32 * 1024, 64 * 1024);
        assert!(!buffer.is_slowmode());
        assert!(buffer.take_slowmode_change());
    }
}
