import type { RealtimeBatch, RealtimeEvent, ResyncEvent, Subscription } from "./session.ts";

/**
 * Minimal query-client surface shared by TanStack Query, SWR-like caches, and app
 * caches. The adapter does not import a query library.
 */
export interface QueryCacheLike {
  getQueryData<T = unknown>(queryKey: readonly unknown[]): T | undefined;
  setQueryData<T = unknown>(
    queryKey: readonly unknown[],
    updater: (previous: T | undefined) => T | undefined
  ): unknown;
  invalidateQueries?(filters: { queryKey: readonly unknown[] }): unknown;
  refetchQueries?(filters: { queryKey: readonly unknown[]; exact?: boolean }): Promise<unknown>;
}

export interface LiveQueryBindingOptions<TData> {
  subscription: Subscription;
  queryKey: readonly unknown[];
  cache: QueryCacheLike;
  /** Apply a batch to the current cache value. Return the same value to skip a write. */
  apply: (current: TData | undefined, batch: RealtimeBatch) => TData | undefined;
  /** Optional side effect for events the reducer cannot apply. */
  onUnhandled?: (batch: RealtimeBatch) => void;
  /** Refresh the authoritative query after a resync. */
  refresh?: () => Promise<unknown>;
  onResync?: (event: ResyncEvent) => void;
  onError?: (error: unknown) => void;
}

/**
 * Bind one logical subscription to a query cache. The adapter is intentionally thin:
 * the live rule classifies and batches; the application owns the query-shaped merge.
 */
export function bindLiveQuery<TData>(options: LiveQueryBindingOptions<TData>): () => void {
  const { subscription, queryKey, cache, apply } = options;
  const offBatch = subscription.onBatch((batch) => {
    try {
      cache.setQueryData<TData>(queryKey, (previous) => apply(previous, batch));
    } catch (error) {
      options.onError?.(error);
    }
  });

  const offResync = subscription.onResync((event) => {
    options.onResync?.(event);
    if (options.refresh) {
      void options.refresh().catch((error) => options.onError?.(error));
    } else {
      void cache.refetchQueries?.({ queryKey, exact: true }).catch?.((error) => options.onError?.(error));
    }
  });

  const offClose = subscription.onClose(() => {
    offBatch();
    offResync();
    offClose();
  });

  return () => {
    offBatch();
    offResync();
    offClose();
  };
}

export interface SubscriptionSnapshot<T> {
  readonly current: T;
  subscribe(run: (value: T) => void): () => void;
}

/**
 * Convert a subscription's managed state or events into a Svelte-compatible readable
 * store without importing Svelte. `svelte/store` can consume this shape directly.
 */
export function toReadable<T>(
  subscription: Subscription,
  select: (subscription: Subscription) => T
): SubscriptionSnapshot<T> {
  let current = select(subscription);
  const subscribers = new Set<(value: T) => void>();
  const update = () => {
    const next = select(subscription);
    if (Object.is(next, current)) return;
    current = next;
    for (const subscriber of subscribers) subscriber(current);
  };
  const offBatch = subscription.onBatch(update);
  const offClose = subscription.onClose(() => {
    offBatch();
    offClose();
  });
  return {
    get current() {
      return current;
    },
    subscribe(run) {
      subscribers.add(run);
      run(current);
      return () => subscribers.delete(run);
    }
  };
}

/**
 * Convenience helper for event feeds. Returns a readable list capped to `limit` items.
 * The caller decides how to map and identify events.
 */
export function createEventFeed<T>(
  subscription: Subscription,
  map: (event: RealtimeEvent) => T | undefined,
  identify: (value: T) => string,
  limit = 2000
): SubscriptionSnapshot<T[]> {
  let current: T[] = [];
  const subscribers = new Set<(value: T[]) => void>();
  const notify = () => {
    for (const subscriber of subscribers) subscriber(current);
  };
  const offEvent = subscription.onEvent((event) => {
    const value = map(event);
    if (value === undefined) return;
    const id = identify(value);
    const next = [value, ...current.filter((item) => identify(item) !== id)];
    current = next.length > limit ? next.slice(0, limit) : next;
    notify();
  });
  const offClose = subscription.onClose(() => {
    offEvent();
    offClose();
  });
  return {
    get current() {
      return current;
    },
    subscribe(run) {
      subscribers.add(run);
      run(current);
      return () => subscribers.delete(run);
    }
  };
}
