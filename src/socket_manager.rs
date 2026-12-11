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

use crate::entities::channel::concrete::ThreadChannel;
use crate::handle::{self, socket};
use crate::utils::Buffer;
use crate::utils::cache::ChannelCacheView;
use crate::utils::concurrent::{CompletableFuture, ScheduledThreadPoolExecutor};
use crate::utils::config::{SocketConfig, ThreadingConfig};
use crate::utils::{EventManagerProvider, EventManagerProxy, EventQueue};
use bytes::BytesMut;
use std::cell::RefCell;
use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::rc::Rc;
use std::sync::mpsc::Receiver;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use std::vec;
use typedmap::TypedDashMap;

/// The core of libev. Acts as a manager for all channels. All parts of the API can be accessed starting from this
/// struct.
///
/// To create new instances use the [`DefaultSocketManagerBuilder`](crate::DefaultSocketManagerBuilder).
#[derive(Clone)]
pub struct SocketManager {
    inner: Arc<SocketManagerImpl>,
}

struct SocketManagerImpl {
    threading_config: ThreadingConfig,
    socket_config: SocketConfig,
    provider: EventManagerProvider,
    context_map: OnceLock<TypedDashMap>,
    channel_cache: ChannelCacheView,
}

impl SocketManager {
    pub(crate) fn new(
        threading_config: ThreadingConfig,
        socket_config: SocketConfig,
        provider: EventManagerProvider,
    ) -> Self {
        Self {
            inner: Arc::new(SocketManagerImpl {
                threading_config,
                socket_config,
                provider,
                context_map: OnceLock::new(),
                channel_cache: ChannelCacheView::default(),
            }),
        }
    }

    /// [`ScheduledThreadPoolExecutor`] used for the channels created by [`connect`](Self::connect) and for the accepted
    /// connections.
    pub fn worker_pool(&self) -> &ScheduledThreadPoolExecutor {
        self.inner.threading_config.worker_pool()
    }

    /// [`ScheduledThreadPoolExecutor`] used for the sockets bound by [`bind`](Self::bind).
    pub fn socket_pool(&self) -> &ScheduledThreadPoolExecutor {
        self.inner.threading_config.socket_pool()
    }

    /// This value is the backlog passed to `listen(2)` for the sockets bound by [`bind`](Self::bind).
    pub fn backlog(&self) -> i32 {
        self.inner.threading_config.backlog()
    }

    /// This value is the maximum number of connections to accept per read loop.
    pub fn concurrency(&self) -> usize {
        self.inner.threading_config.concurrency()
    }

    /// This value is the size, in bytes, of the buffer used to read messages.
    pub fn buffer_size(&self) -> usize {
        self.inner.threading_config.buffer_size()
    }

    /// This value is the amount of time that libev will wait before accepting new connections again after the first
    /// error.
    pub fn reconnect_delay(&self) -> Duration {
        self.inner.threading_config.reconnect_delay()
    }

    /// This value is the maximum amount of time that libev will wait between attempts to accept new connections.
    ///
    /// Can be set using [`DefaultSocketManagerBuilder::set_max_reconnect_delay`].
    ///
    /// [`DefaultSocketManagerBuilder::set_max_reconnect_delay`]: crate::DefaultSocketManagerBuilder::set_max_reconnect_delay
    pub fn max_reconnect_delay(&self) -> Duration {
        self.inner.threading_config.max_reconnect_delay()
    }

    /// This value is the total number of queued bytes at which a channel in slow mode leaves slow mode.
    pub fn threshold(&self) -> usize {
        self.inner.threading_config.threshold()
    }

    /// This value is the total number of queued bytes at which a channel starts to use slow mode.
    pub fn large_threshold(&self) -> usize {
        self.inner.threading_config.large_threshold()
    }

    /// This value is the maximum time that [`shutdown`](Self::shutdown) and a closed channel wait for pending
    /// messages.
    pub fn shutdown_timeout(&self) -> Duration {
        self.inner.threading_config.shutdown_timeout()
    }

    /// This value is the maximum number of chunks to read per read loop.
    pub fn chunk_limit(&self) -> usize {
        self.inner.threading_config.chunk_limit()
    }

    /// This value is the maximum number of messages written with one gathering write.
    pub fn packet_limit(&self) -> usize {
        self.inner.threading_config.packet_limit()
    }

    /// Used to determine whether or not the system may suppress the power of the pool threads.
    pub fn is_power_suppressed_enabled(&self) -> bool {
        self.inner.threading_config.is_power_suppressed_enabled()
    }

    /// Gets the value of the `TCP_NODELAY` option used for each connection.
    pub fn tcp_no_delay(&self) -> bool {
        self.inner.socket_config.tcp_no_delay()
    }

    /// Used to determine whether or not the `SO_KEEPALIVE` option is set on each connection.
    pub fn is_keep_alive_enabled(&self) -> bool {
        self.inner.socket_config.is_keep_alive_enabled()
    }

    /// This value is the idle time before the first keepalive probe, or `None` for the value of the operating system.
    pub fn keep_alive(&self) -> Option<Duration> {
        self.inner.socket_config.keep_alive()
    }

    /// Gets the value of the `SO_LINGER` option used for each connection, or `None` if disabled.
    pub fn close_timeout(&self) -> Option<Duration> {
        self.inner.socket_config.close_timeout()
    }

    /// This value is the connect timeout of [`connect`](Self::connect).
    pub fn connect_timeout(&self) -> Duration {
        self.inner.socket_config.connect_timeout()
    }

    /// This value is the AFK timeout of each channel, or `None` if disabled.
    pub fn afk_timeout(&self) -> Option<Duration> {
        self.inner.socket_config.afk_timeout()
    }

    /// Used to determine whether or not `SO_REUSEPORT` is set on the sockets bound by [`bind`](Self::bind).
    pub fn is_address_shared(&self) -> bool {
        self.inner.socket_config.is_address_shared()
    }

    /// Used to determine whether or not the IPv6 sockets bound by [`bind`](Self::bind) also accept IPv4 connections.
    pub fn is_fallback_enabled(&self) -> bool {
        self.inner.socket_config.is_fallback_enabled()
    }

    /// This value is the maximum time that the listeners of a closed channel may still handle the remaining events.
    pub fn timeout(&self) -> Duration {
        self.inner.socket_config.timeout()
    }

    /// The data mappings to use in this [`SocketManager`], shared by all its channels.
    pub fn context_map(&self) -> &TypedDashMap {
        self.inner.context_map.get_or_init(TypedDashMap::new)
    }

    /// [`ChannelCacheView`] of all cached channels of this [`SocketManager`].
    pub fn channel_cache(&self) -> &ChannelCacheView {
        &self.inner.channel_cache
    }

    /// Gets all channels of this [`SocketManager`].
    ///
    /// This copies the backing store into a list. This means every call creates a new list with O(n) complexity. It is
    /// recommended to store this into a local variable or use [`channel_cache`](Self::channel_cache) and use its more
    /// efficient versions of handling these values.
    pub fn channels<N: 'static, P: 'static>(&self) -> Vec<ThreadChannel<N, P>> {
        self.inner.channel_cache.to_vec()
    }

    /// Gets a channel that has the same id as the one provided.
    ///
    /// If there is no channel with an id that matches the provided one, then this returns `None`.
    pub fn channel_by_id<N: 'static, P: 'static>(&self, id: u64) -> Option<ThreadChannel<N, P>> {
        self.inner.channel_cache.element_by_id(id)
    }

    pub(crate) fn proxy(
        &self,
        buffer: &Rc<RefCell<Buffer>>,
        thread_channel: &ThreadChannel<BytesMut, BytesMut>,
        inbound: &Rc<EventQueue<BytesMut>>,
    ) -> Rc<dyn EventManagerProxy> {
        (self.inner.provider)(self, buffer, thread_channel, inbound)
    }

    /// Creates a new socket, which will be bound to the specified address, and returns its local address.
    ///
    /// Binding with a port number of 0 will request that the OS assigns a port to this socket, the returned address
    /// has it. Only the first address returned by `address` is used. The socket is handled by the
    /// [`socket_pool`](Self::socket_pool), the accepted connections by the [`worker_pool`](Self::worker_pool).
    ///
    /// # Errors
    ///
    /// Returns an error if the address could not be resolved or the socket could not be bound, and [`Deadlock`] if
    /// called on the thread of the [`socket_pool`](Self::socket_pool).
    ///
    /// [`Deadlock`]: io::ErrorKind::Deadlock
    pub fn bind<A: ToSocketAddrs>(&self, address: A) -> io::Result<SocketAddr> {
        let address = address
            .to_socket_addrs()?
            .next()
            .ok_or(io::ErrorKind::InvalidInput)?;
        let listener = socket::listener(
            &address,
            self.backlog(),
            self.is_address_shared(),
            self.is_fallback_enabled(),
        )?;
        let address = listener.local_addr()?;
        let socket_manager = self.clone();
        let pool = self.socket_pool().provide();
        if pool.is_current() {
            return Err(io::ErrorKind::Deadlock.into());
        }
        sync(handle::bind(pool, listener, socket_manager))?;
        Ok(address)
    }

    /// Opens a TCP connection to a remote host, with a new channel.
    ///
    /// Every address that the `address` resolves to is tried in turn, until a connection is established.
    ///
    /// Returns once the connection process has started, with a [`CompletableFuture`] that tells how it ends:
    ///
    /// - When the connection is established, the future completes with `Ok(())` and a [`ChannelReadyEvent`] is fired.
    /// - If the remote side refuses the connection, is not reachable, or does not answer within the
    ///   [`connect_timeout`](Self::connect_timeout) on every address, the future fails with the error of the last
    ///   one, for example [`ConnectionRefused`] or [`TimedOut`], and the channel is closed. No event is fired, as the
    ///   channel never became ready.
    /// - If the channel is closed before the connection is established, for example because this [`SocketManager`] is
    ///   shut down, the future fails with [`ConnectionAborted`].
    ///
    /// The future does not have to be used: a connection works just the same if it is dropped. This method does not
    /// wait for the connection, so it can be called from a listener.
    ///
    /// # Errors
    ///
    /// Returns an error if the address could not be resolved or the connection process could not be started.
    ///
    /// [`ChannelReadyEvent`]: crate::events::channel::ChannelReadyEvent
    /// [`ConnectionRefused`]: io::ErrorKind::ConnectionRefused
    /// [`TimedOut`]: io::ErrorKind::TimedOut
    /// [`ConnectionAborted`]: io::ErrorKind::ConnectionAborted
    pub fn connect<A: ToSocketAddrs>(&self, address: A) -> io::Result<CompletableFuture<()>> {
        let addresses: Vec<SocketAddr> = address.to_socket_addrs()?.collect();
        let connection = CompletableFuture::new();
        self.connect_any(addresses.into_iter(), connection.clone())?;
        Ok(connection)
    }

    fn connect_any(
        &self,
        mut addresses: vec::IntoIter<SocketAddr>,
        connection: CompletableFuture<()>,
    ) -> io::Result<()> {
        let mut error = io::Error::from(io::ErrorKind::InvalidInput);
        while let Some(address) = addresses.next() {
            let attempt = CompletableFuture::new();
            let data = socket::client(&address).and_then(|socket| {
                let pool = self.worker_pool().provide();
                match handle::connect(pool, socket, address, self.clone(), attempt.clone())
                    .try_recv()
                {
                    Ok(Err(error)) => Err(error),
                    _ => Ok(()),
                }
            });
            match data {
                Ok(()) => {
                    attempt.on_success({
                        let connection = connection.clone();
                        move |_| {
                            connection.complete(());
                        }
                    });
                    let socket_manager = self.clone();
                    attempt.on_error(move |error| {
                        if addresses.len() == 0
                            || connection.is_done()
                            || error.kind() == io::ErrorKind::ConnectionAborted
                        {
                            connection.fail(error);
                        } else if let Err(error) =
                            socket_manager.connect_any(addresses, connection.clone())
                        {
                            connection.fail(error);
                        }
                    });
                    return Ok(());
                }
                Err(data) => error = data,
            }
        }
        Err(error)
    }

    /// Shuts down this [`SocketManager`], closing all its connections.
    ///
    /// After this command is issued the [`SocketManager`] can not be used anymore. Already enqueued messages are still
    /// going to be sent, for at most the [`shutdown_timeout`](Self::shutdown_timeout). If you want this instance to
    /// shut down without sending, use [`shutdown_now`](Self::shutdown_now).
    pub fn shutdown(&self) {
        self.inner.threading_config.shutdown()
    }

    /// Shuts down this [`SocketManager`] instantly, closing all its connections.
    ///
    /// This will also cancel all queued messages. If you want this instance to shut down without cancelling enqueued
    /// messages, use [`shutdown`](Self::shutdown).
    ///
    /// # Errors
    ///
    /// Returns an error if one of the shards could not be shut down.
    pub fn shutdown_now(&self) -> io::Result<()> {
        self.inner.threading_config.shutdown_now()
    }

    /// Blocks the current thread until the shutdown has completed.
    ///
    /// This will not implicitly call [`shutdown`](Self::shutdown), you are responsible to ensure that the shutdown
    /// process has started. Returns `false` if the `timeout` elapsed first.
    pub fn await_shutdown(&self, timeout: Duration) -> bool {
        self.inner.threading_config.await_shutdown(timeout)
    }
}

fn sync(data: Receiver<io::Result<()>>) -> io::Result<()> {
    data.recv()
        .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))?
}
