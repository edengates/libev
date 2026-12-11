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

use crate::entities::Snowflake;
use crate::utils::cache::CacheView;
use rustc_hash::FxHashMap;
use std::sync::{PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

/// Read-only view on a cache of entities with an ID.
pub(crate) struct SnowflakeCacheView<T> {
    elements: RwLock<FxHashMap<u64, T>>,
}

impl<T> Default for SnowflakeCacheView<T> {
    fn default() -> Self {
        Self {
            elements: RwLock::default(),
        }
    }
}

impl<T: Snowflake + Clone> SnowflakeCacheView<T> {
    /// Creates an immutable snapshot of the current cache state.
    pub(crate) fn to_vec(&self) -> Vec<T> {
        self.read().values().cloned().collect()
    }

    /// Retrieves the entity represented by the provided ID.
    pub(crate) fn element_by_id(&self, id: u64) -> Option<T> {
        self.read().get(&id).cloned()
    }

    /// Performs the given action for each element of the cache until all elements have been processed.
    pub(crate) fn for_each<F: FnMut(&T)>(&self, action: F) {
        self.read().values().for_each(action);
    }

    pub(crate) fn add(&self, element: T) {
        self.write().insert(element.id(), element);
    }
}

impl<T> SnowflakeCacheView<T> {
    fn read(&self) -> RwLockReadGuard<'_, FxHashMap<u64, T>> {
        self.elements.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, FxHashMap<u64, T>> {
        self.elements
            .write()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl<T: Send + Sync + 'static> CacheView for SnowflakeCacheView<T> {
    fn len(&self) -> usize {
        self.read().len()
    }

    fn remove(&self, id: u64) {
        self.write().remove(&id);
    }
}
