use memory_utils::cache::stretto::UseMemoryCache;
use std::fmt::Debug;
use std::sync::Arc;

/// Drops every cached lookup of one entity: `id_key` and the by-name key of each of `names`.
///
/// Uses `delete_cache` (`try_remove`) so the removal is applied before the next lookup,
/// unlike the buffered `remove` which may leave the stale value readable for a moment.
/// A failed removal does not fail the caller, whose change is already committed, but it
/// is logged because the stale value then stays readable until it expires.
pub async fn clear_cached_lookups<A, V>(
    app: &A,
    id_key: String,
    names: &[&str],
    by_name_key: fn(&str) -> String,
) where
    A: UseMemoryCache<Arc<String>, V>,
    V: Debug + Send + Sync + Clone + 'static,
{
    let keys = std::iter::once(id_key).chain(names.iter().map(|name| by_name_key(name)));
    for key in keys {
        let key = Arc::new(key);
        if let Err(e) = app.delete_cache(&key).await {
            tracing::warn!(
                "Failed to drop cached lookup {}; it may stay stale until it expires: {:?}",
                key,
                e
            );
        }
    }
}
