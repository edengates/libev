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
use crate::utils::cache::{CacheView, SnowflakeCacheView};
use std::any::Any;
use std::sync::OnceLock;

type Channels<N, P> = SnowflakeCacheView<ThreadChannel<N, P>>;

/// Read-only view on internal libev cache of channels.
///
/// This can be useful to check information such as size without creating an immutable snapshot first.
///
/// The cache holds the channel of the last listener of each connection, `N` and `P` are its message types.
#[derive(Default)]
pub struct ChannelCacheView {
    view: OnceLock<Box<dyn CacheView>>,
}

impl ChannelCacheView {
    /// Creates an immutable snapshot of the current cache state.
    pub fn to_vec<N: 'static, P: 'static>(&self) -> Vec<ThreadChannel<N, P>> {
        self.view()
            .map(SnowflakeCacheView::to_vec)
            .unwrap_or_default()
    }

    /// Retrieves the entity represented by the provided ID.
    pub fn element_by_id<N: 'static, P: 'static>(&self, id: u64) -> Option<ThreadChannel<N, P>> {
        self.view()?.element_by_id(id)
    }

    /// Performs the given action for each element of the cache until all elements have been processed.
    pub fn for_each<N: 'static, P: 'static, F: FnMut(&ThreadChannel<N, P>)>(&self, action: F) {
        if let Some(view) = self.view() {
            view.for_each(action);
        }
    }

    /// The current size of this cache.
    pub fn len(&self) -> usize {
        self.view.get().map_or(0, |view| view.len())
    }

    /// Whether the cache is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn add<N: 'static, P: 'static>(&self, channel: ThreadChannel<N, P>) {
        let view: &dyn Any = self
            .view
            .get_or_init(|| Box::new(Channels::<N, P>::default()))
            .as_ref();
        if let Some(view) = view.downcast_ref::<Channels<N, P>>() {
            view.add(channel);
        }
    }

    pub(crate) fn remove(&self, id: u64) {
        if let Some(view) = self.view.get() {
            view.remove(id);
        }
    }

    /// The view of the cached channels, if `N` and `P` are their types of messages.
    fn view<N: 'static, P: 'static>(&self) -> Option<&Channels<N, P>> {
        let view: &dyn Any = self.view.get()?.as_ref();
        view.downcast_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::entities::Snowflake;
    use crate::handle::CompletionService;
    use crate::utils::concurrent::Dispatcher;
    use std::sync::Arc;

    #[test]
    fn element_by_id() {
        let port = Arc::new(CompletionService::new_factory()(8).unwrap());
        let cache = ChannelCacheView::default();
        assert!(cache.element_by_id::<u8, u16>(7).is_none());
        cache.add(ThreadChannel::<u8, u16>::new(
            7,
            1,
            Arc::new(Dispatcher::new(&port).0),
        ));

        assert_eq!(cache.element_by_id::<u8, u16>(7).unwrap().id(), 7);
        assert!(cache.element_by_id::<u8, u16>(8).is_none());
        assert!(cache.element_by_id::<u16, u8>(7).is_none());
        assert_eq!(cache.to_vec::<u8, u16>().len(), 1);
        assert!(cache.to_vec::<u16, u8>().is_empty());
        let mut total = 0;
        cache.for_each(|_: &ThreadChannel<u8, u16>| total += 1);
        cache.for_each(|_: &ThreadChannel<u16, u8>| total += 10);
        assert_eq!(total, 1);
        assert_eq!(cache.len(), 1);

        cache.remove(7);
        assert!(cache.is_empty());
    }
}
