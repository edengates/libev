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

use crate::handle::Request;
use std::io;
use windows_sys::Win32::Foundation::{
    ERROR_CONNECTION_ABORTED, ERROR_CONNECTION_REFUSED, ERROR_HOST_UNREACHABLE,
    ERROR_NETNAME_DELETED, ERROR_NETWORK_UNREACHABLE, ERROR_PORT_UNREACHABLE, ERROR_SEM_TIMEOUT,
    NTSTATUS, RtlNtStatusToDosError,
};

/// The error of a code that the status of a completion has, with the kind that tells what happened.
///
/// The standard library knows the codes of the sockets, but a completion has the codes of the system, for example
/// `ERROR_CONNECTION_REFUSED` instead of `WSAECONNREFUSED`, which it has no kind for. Without it a connection that is
/// refused could not be told from any other failure.
fn dos_error(code: u32) -> io::Error {
    let error = io::Error::from_raw_os_error(code as i32);
    let kind = match code {
        ERROR_CONNECTION_REFUSED | ERROR_PORT_UNREACHABLE => io::ErrorKind::ConnectionRefused,
        ERROR_NETWORK_UNREACHABLE => io::ErrorKind::NetworkUnreachable,
        ERROR_HOST_UNREACHABLE => io::ErrorKind::HostUnreachable,
        ERROR_CONNECTION_ABORTED => io::ErrorKind::ConnectionAborted,
        ERROR_NETNAME_DELETED => io::ErrorKind::ConnectionReset,
        ERROR_SEM_TIMEOUT => io::ErrorKind::TimedOut,
        _ => return error,
    };
    if error.kind() == kind {
        error
    } else {
        io::Error::new(kind, error)
    }
}

/// An operation that has completed, together with the [`Request`] that was submitted for it.
pub struct Completion {
    request: Box<dyn Request>,
    transferred: usize,
    error: Option<io::Error>,
}

impl Completion {
    pub(crate) fn new(mut request: Box<dyn Request>, transferred: usize) -> Self {
        // SAFETY: The pointer is the `OVERLAPPED` inside of the request, which is owned here and lives as long as it.
        let status = unsafe { (*request.overlapped()).Internal } as NTSTATUS;
        // SAFETY: It only converts the integer that it is given.
        let error = (status != 0).then(|| dos_error(unsafe { RtlNtStatusToDosError(status) }));
        Self {
            request,
            transferred,
            error,
        }
    }

    /// The number of bytes that the operation has transferred.
    pub fn transferred(&self) -> usize {
        self.transferred
    }

    /// Returns the request, or the error that the operation has failed with.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidInput`](io::ErrorKind::InvalidInput) if the request is not an `R`.
    pub fn into_request<R: Request>(self) -> io::Result<Box<R>> {
        let (request, _, error) = self.into_parts()?;
        match error {
            Some(error) => Err(error),
            None => Ok(request),
        }
    }

    /// Returns the request, the number of bytes that the operation has transferred, and the error that the operation
    /// has failed with, if any.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidInput`](io::ErrorKind::InvalidInput) if the request is not an `R`.
    pub fn into_parts<R: Request>(self) -> io::Result<(Box<R>, usize, Option<io::Error>)> {
        let request = self
            .request
            .into_any()
            .downcast::<R>()
            .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        Ok((request, self.transferred, self.error))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use windows_sys::Win32::Foundation::ERROR_ACCESS_DENIED;

    #[test]
    fn dos_error_kinds() {
        for (code, kind) in [
            (ERROR_CONNECTION_REFUSED, io::ErrorKind::ConnectionRefused),
            (ERROR_PORT_UNREACHABLE, io::ErrorKind::ConnectionRefused),
            (ERROR_NETWORK_UNREACHABLE, io::ErrorKind::NetworkUnreachable),
            (ERROR_HOST_UNREACHABLE, io::ErrorKind::HostUnreachable),
            (ERROR_CONNECTION_ABORTED, io::ErrorKind::ConnectionAborted),
            (ERROR_NETNAME_DELETED, io::ErrorKind::ConnectionReset),
            (ERROR_SEM_TIMEOUT, io::ErrorKind::TimedOut),
        ] {
            assert_eq!(dos_error(code).kind(), kind, "{code}");
        }
        // The codes that the standard library knows are left as they are
        let error = dos_error(ERROR_ACCESS_DENIED);
        assert_eq!(
            (error.kind(), error.raw_os_error()),
            (
                io::ErrorKind::PermissionDenied,
                Some(ERROR_ACCESS_DENIED as i32)
            )
        );
    }
}
