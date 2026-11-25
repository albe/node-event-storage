# API Reference

This page lists all constructors and public methods of the three main classes.

!!! note "Stability"
    Methods marked **✅ Stable** are part of the documented public API and follow semantic versioning — they will not change in an incompatible way without a major version bump.

    Methods without that mark are **public but not yet stable**: they exist and work, but their signatures or behaviour may change in a minor release.

---

## EventStore

`EventStore` is the main entry point of the library.

```javascript
import { EventStore } from 'event-storage';
```

`EventStore` extends Node's `EventEmitter`.  After construction it emits a
`'ready'` event when it is safe to read and write.

### Constructor

```javascript
new EventStore([storeName], [config])
```

All options are listed in [Configuration](configuration.md#eventstore-options).

### Methods

#### `close()` ✅ Stable

```javascript
eventstore.close((error) => { /* closed */ })
```

Close the event store and free all resources. The optional callback is invoked once everything written is synced as configured and the lock is released.

---

#### `makeReadOnly([callback])` ✅ Stable

```javascript
eventstore.makeReadOnly([callback])
```

Flush pending writes, close the writable storage, and reopen the store in read-only mode.
The optional `callback` is called after the new read-only storage has emitted `'opened'`.

This is mainly useful for deployment handover workflows where one process stops writing and the same process switches into read-only mode; for most applications, `eventstore.close(); new EventStore(..., { readOnly: true })` is the simpler option.

---

#### `commit(streamName, events, [expectedVersion], [metadata], [callback])` ✅ Stable

```javascript
eventstore.commit(streamName, events [, expectedVersion] [, metadata] [, callback]) → commit
```

Append one or more events to a stream.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `streamName` | `string` | — | Name of the target stream. |
| `events` | `object\|Array<object>` | — | Event or array of events to commit. |
| `expectedVersion` | `number` | `ExpectedVersion.Any` | Optimistic concurrency version check. Use `ExpectedVersion.Any` (`-1`) to skip, `ExpectedVersion.EmptyStream` (`0`) for a new stream, or any positive integer for an exact version match. |
| `metadata` | `object` | `{}` | Additional metadata merged into every event's metadata envelope. |
| `expectedVersion` | `number\|CommitCondition` | `ExpectedVersion.Any` | Either a stream version (see above) or the `condition` returned by `query()` for a DCB-style check. |
| `callback` | `function(commit)` | — | Called with the `commit` object after all events have been flushed to disk. |

Returns the `commit` object as soon as the events are in the write buffer. It already holds its position in the log (`commitId` is the number of events before it), so a caller can hand it on before the events are durable. The callback receives the same object once the events are acknowledged as described in [Guarantees](guarantees.md).

Throws `OptimisticConcurrencyError` synchronously when the stream is not at `expectedVersion`, or when events matching the `CommitCondition` were appended since the query. The callback is not called with an error.

---

#### `query(selectorOrDcbQuery, [matcher], [minRevision], [raw])`

```javascript
eventstore.query(selectorOrDcbQuery [, matcher [, minRevision [, raw]]]) → { stream, condition }
```

Read the events relevant for a decision and capture a `CommitCondition` for a later `commit()`.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `selectorOrDcbQuery` | `Array<string\|Array>\|{ items }` | — | A stream selector tree (same algebra as `fromStreams()`), or a `DcbQuery` object `{ items: [{ types, tags }] }` (requires `typeAccessor` / `tagsAccessor`). |
| `matcher` | `function\|object\|null` | `null` | Optional matcher that narrows both the returned stream and the conflict check. |
| `minRevision` | `number` | `1` | First global revision to include in the returned stream. |
| `raw` | `boolean` | `false` | Return NDJSON `Buffer` chunks. |

Returns `stream` (an `EventStream` over all matching events) and `condition`. Passing `condition` as `expectedVersion` to `commit()` throws `OptimisticConcurrencyError` if any event matching the selector (and matcher) was appended after the query. Streams referenced in the selector that do not exist yet are treated as empty. See [Dynamic Consistency Boundaries](dcb.md).

---

#### `commitCondition(selectorOrDcbQuery, [matcher], [noneMatchAfter])`

```javascript
eventstore.commitCondition(selectorOrDcbQuery [, matcher [, noneMatchAfter]]) → CommitCondition
```

Build the `CommitCondition` for a query at a given position without reading, e.g. when the events were read earlier or by another process. The selector or `DcbQuery` is resolved like in `query()`, so types and tags address the streams the store maintains for them.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `selectorOrDcbQuery` | `Array<string\|Array>\|{ items }` | — | Same as for `query()`. |
| `matcher` | `function\|object\|null` | `null` | Optional matcher that conflicting events must also match. |
| `noneMatchAfter` | `number` | current store length | The global position up to which events were considered. Only events after it can conflict. |

`query(q, matcher)` returns the same condition as `commitCondition(q, matcher)` at the time of the query.

---

#### `getStreamVersion(streamName)` ✅ Stable

```javascript
eventstore.getStreamVersion(streamName) → number
```

Return the current version (event count) of a stream, or `-1` if the stream does not exist.

---

#### `getEventStream(streamName, [minRevision], [maxRevision], [predicate], [raw])` ✅ Stable

```javascript
eventstore.getEventStream(streamName [, minRevision [, maxRevision [, predicate [, raw]]]]) → EventStream | false
```

Return an `EventStream` for the named stream, or `false` if no such stream exists. `minRevision` and `maxRevision` are 1-based and inclusive; negative values count from the end.

- `predicate` supports function and object matchers.
- `raw=true` returns newline-delimited JSON `Buffer` chunks (NDJSON) for direct network streaming.

---

#### `getAllEvents([minRevision], [maxRevision], [predicate], [raw])` ✅ Stable

```javascript
eventstore.getAllEvents([minRevision [, maxRevision [, predicate [, raw]]]]) → EventStream
```

Return an `EventStream` covering every event in the store across all streams.  Equivalent to `getEventStream('_all', ...)`.

---

#### `getEventStreamForCategory(categoryName, [minRevision], [maxRevision], [predicate], [raw])` ✅ Stable

```javascript
eventstore.getEventStreamForCategory(categoryName [, minRevision [, maxRevision [, predicate [, raw]]]]) → EventStream
```

Return a joined `EventStream` for all streams whose names begin with
`categoryName + '-'` (flat layout) or `categoryName + '/'` (hierarchical layout).  If a dedicated physical stream named `categoryName`
already exists, that stream is returned directly.

Throws if no streams for the category exist.

---

#### `createEventStream(streamName, matcher, [reindex])` ✅ Stable

```javascript
eventstore.createEventStream(streamName, matcher [, reindex]) → EventStream
```

Create a new named stream backed by an index that includes every event matching `matcher`. Matchers are evaluated against the stored document `{ stream, payload, metadata }`. `matcher` can be:

- a plain object using nested equality,
- array values for OR semantics,
- scalar comparison operators (`$gt`, `$gte`, `$lt`, `$lte`, `$eq`, `$ne`),
- the string prefix operator `$startsWith`,
- array-containment operators (`$has`, `$hasAny`), or
- a predicate `(document) => boolean`.

`reindex` (default `true`) scans existing events to populate the new index; pass `false` when no existing event can match.

For the full matcher syntax, see [Matchers](matchers.md).

Returns an `EventStream` over the pre-existing matching events.

Throws if a stream with that name already exists, or if the store is read-only.

---

#### `deleteEventStream(streamName)` ✅ Stable

```javascript
eventstore.deleteEventStream(streamName)
```

Delete the index for the named stream.  Does nothing if the stream does not exist.  Existing events are not removed; the index will be rebuilt on the next write to that stream name.

Throws if the store is read-only.

---

#### `closeEventStream(streamName)` ✅ Stable

```javascript
eventstore.closeEventStream(streamName)
```

Permanently seal a stream so that no new events are indexed into it.  The stream remains readable; any attempt to write to it will throw.  The closure is persisted by renaming the index file (e.g. `stream-foo.index` → `stream-foo.closed.index`).

Throws if the store is read-only, the stream does not exist, or the stream is already closed.

---

#### `preCommit(hook)` ✅ Stable

```javascript
eventstore.preCommit(hook)
```

Register a hook called synchronously before each event is persisted.  The hook receives `(event, partitionMetadata)` and may throw to abort the write.  Equivalent to `eventstore.on('preCommit', hook)`.

Throws if the store is read-only.

---

#### `preRead(hook)` ✅ Stable

```javascript
eventstore.preRead(hook)
```

Register a hook called synchronously before each event is read.  The hook receives `(position, partitionMetadata)` and may throw to abort the read.  Equivalent to `eventstore.on('preRead', hook)`.

---

#### `length` ✅ Stable

```javascript
eventstore.length → number
```

Total number of events in the store.

---

#### `on(event, listener)` / `addListener(event, listener)`

```javascript
eventstore.on(event, listener) → this
```

Register an event listener.  For `'preCommit'` and `'preRead'` events the listener is forwarded to the underlying storage.  All other events are handled by the standard `EventEmitter`.

---

#### `once(event, listener)`

```javascript
eventstore.once(event, listener) → this
```

Like `on()` but the listener is invoked at most once.

---

#### `off(event, listener)` / `removeListener(event, listener)`

```javascript
eventstore.off(event, listener) → this
```

Remove a previously registered listener.

---

#### `fromStreams(streamName, streamNames, [minRevision], [maxRevision], [predicate], [raw])`

```javascript
eventstore.fromStreams(streamName, streamNames [, minRevision [, maxRevision [, predicate [, raw]]]]) → EventStream
```

Create a virtual stream from selected streams.

- Selector arrays are evaluated with alternating operators by depth:
  - depth 0: `OR`
  - depth 1: `AND`
  - depth 2: `OR`
  - ...
- `['a', 'b']` means `a OR b`.
- `[['a', 'b']]` means `a AND b`.
- `[['tag1', 'tag2', ['typeA', 'typeB']], ['tag3', 'tag4']]` means `(tag1 AND tag2 AND (typeA OR typeB)) OR (tag3 AND tag4)`.

| Parameter | Type | Description |
|-----------|------|-------------|
| `streamName` | `string` | Transient name for the resulting virtual stream. |
| `streamNames` | `Array<string\|Array>` | Stream selector tree (strings as leaves, arrays as nested groups). |

Streams that do not exist are treated as empty: in an `OR` group they have no effect, in an `AND` group they make that branch empty.

---

#### `getConsumer(streamName, identifier, [initialState], [since])`

```javascript
eventstore.getConsumer(streamName, identifier [, initialState [, since]]) → Consumer
eventstore.getConsumer(identifier) → Consumer | null
```

Return a durable `Consumer` that tracks its position across process restarts. Called with a single argument, it returns the already running consumer registered under that identifier, or `null`.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `streamName` | `string` | — | Stream to consume, or `'_all'` for all events. |
| `identifier` | `string` | — | Unique consumer name (used for the state file). |
| `initialState` | `object` | `{}` | Initial consumer state. |
| `since` | `number` | `0` | Stream revision to start from. |

---

#### `scanConsumers(callback, [autoStart])`

```javascript
eventstore.scanConsumers(callback [, autoStart])
```

Asynchronously scan all consumer state files.

`callback` signature: `(error, consumers: Array<{ name, stream, identifier }>)`. With `autoStart = true`, every discovered consumer is opened via `getConsumer(stream, identifier)` before the callback runs.

---

### Events emitted

| Event | Payload | Description |
|-------|---------|-------------|
| `'ready'` | — | Emitted once the store is open and indexes are consistent. |
| `'commit'` | `commit` | Emitted after each successful `commit()` call. |
| `'stream-created'` | `streamName` | Emitted when a new stream index is created. |
| `'stream-available'` | `streamName` | Emitted when an existing stream is discovered on disk. |
| `'stream-deleted'` | `streamName` | Emitted after `deleteEventStream()`. |
| `'stream-closed'` | `streamName` | Emitted after `closeEventStream()`. |
| `'stream-migrated'` | `streamName`, `newName` | Emitted when a writer moves a type stream from a version before 1.5 to its `types/<type>` name on open. |
| `'unfinished-commit'` | `lastEvent` | Emitted when a partial commit is detected on open. |

---

### Related exports

These are named exports of the package (`import { ExpectedVersion } from 'event-storage'`), not properties of `EventStore`.

| Export | Value | Description |
|--------|-------|-------------|
| `ExpectedVersion.Any` | `-1` | Skip version check. |
| `ExpectedVersion.EmptyStream` | `0` | Assert the stream is new. |
| `OptimisticConcurrencyError` | `Error` subclass | Thrown when an expected-version or `CommitCondition` check fails. |
| `CommitCondition` | class | Returned by `query()`; pass it to `commit()`. `condition.without(...types)` returns a narrowed condition at the same position that ignores new events of those types (requires `typeAccessor`). |
| `LOCK_AUTO` | constant | Reclaim the storage lock only if the process holding it is gone, otherwise throw (default). |
| `LOCK_THROW` | constant | Always throw if the storage lock is held. |
| `LOCK_RECLAIM` | constant | Forcefully reclaim storage lock on open. |
| `VERSION` | `string` | Package version (also available as `EventStore.VERSION`). |
| `matches`, `buildRawBufferMatcher` | functions | Low-level matcher utilities. |

### Projections subpath

`import { createProjection, composeProjections, buildDecisionModel } from 'event-storage/projections'` (not yet stable).

| Export | Description |
|--------|-------------|
| `createProjection({ initialState, when, tagFilter? })` | Creates a projection; its `query` is derived from the handler types and the tag filter. |
| `composeProjections({ name: projection, ... })` | Combines projections; state has one key per projection, query is the OR of all parts. |
| `buildDecisionModel(store, projectionOrMap)` | Reads the matching events and returns an immutable `DecisionModel` with `state` and `commitCondition`; pass `commitCondition` to `commit()`. |
| `DecisionModel#since([condition])` | `EventStream` of the events matching the condition (default `commitCondition`) committed after the model was built, i.e. those that block a commit. |
| `DecisionModel#update()` | Returns a new model with only the events committed since applied (or the same model when nothing is new). |

See [DCB → Projections and Decision Models](dcb.md#projections-and-decision-models).

---

## EventStream

`EventStream` is returned by `EventStore.getEventStream()` and related methods.

```javascript
import { EventStream } from 'event-storage';
```

`EventStream` extends Node's `stream.Readable`.

### Constructor

```javascript
new EventStream(name, eventStore, [minRevision], [maxRevision], [predicate], [raw])
```

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `name` | `string` | — | Stream name (must exist in `eventStore`). |
| `eventStore` | `EventStore` | — | The owning `EventStore`. |
| `minRevision` | `number` | `1` | First event revision to include (1-based, inclusive). Negative values count from the end. |
| `maxRevision` | `number` | `-1` | Last event revision to include (inclusive). `-1` means the last event. |
| `predicate` | `function\|object\|null` | `null` | Optional matcher. In object mode functions receive `(payload, metadata)`. In raw mode functions receive `(buffer)`. |
| `raw` | `boolean` | `false` | Emit NDJSON `Buffer` chunks instead of payload objects. |

In practice, `EventStream` instances are obtained from `EventStore` methods rather than constructed directly.

### Methods

#### `from(revision)` ✅ Stable

```javascript
stream.from(revision) → this
```

Set the starting revision (1-based, inclusive; negative counts from the end).

---

#### `until(revision)` ✅ Stable

```javascript
stream.until(revision) → this
```

Set the ending revision (inclusive; negative counts from the end).

---

#### `fromStart()` ✅ Stable

```javascript
stream.fromStart() → this
```

Reset the start position to the first event in the stream.

---

#### `fromEnd()` ✅ Stable

```javascript
stream.fromEnd() → this
```

Set the start position to the last event in the stream.

---

#### `toEnd()` ✅ Stable

```javascript
stream.toEnd() → this
```

Set the end position to the last event in the stream.

---

#### `toStart()` ✅ Stable

```javascript
stream.toStart() → this
```

Set the end position to the first event in the stream.

---

#### `first(amount)` ✅ Stable

```javascript
stream.first(amount) → this
```

Limit the stream to the first `amount` events in chronological order.

---

#### `last(amount)` ✅ Stable

```javascript
stream.last(amount) → this
```

Limit the stream to the last `amount` events in chronological order.

---

#### `forwards([amount])` ✅ Stable

```javascript
stream.forwards([amount]) → this
```

Read the current range in forward (chronological) order.  If `amount` is given, advance the end of the range by `amount` events from the current start.

---

#### `backwards([amount])` ✅ Stable

```javascript
stream.backwards([amount]) → this
```

Read the current range in backward (reverse-chronological) order.  If `amount` is given, extend the range `amount` events backwards from the current start.

---

#### `forEach(callback)` ✅ Stable

```javascript
stream.forEach(callback)
```

Iterate over every event, providing access to both the event payload and its storage metadata.

`callback` signature: `(event, metadata, streamName)`.

---

#### `previous(amount)`

```javascript
stream.previous(amount) → this
```

Move the end of the range `amount` events before the current start (used internally by `last()` / `backwards()`).

---

#### `following(amount)`

```javascript
stream.following(amount) → this
```

Move the end of the range `amount` events after the current start (used internally by `first()` / `forwards()`).

---

#### `reverse()`

```javascript
stream.reverse() → this
```

Swap `minRevision` and `maxRevision`, reversing the read direction.

---

#### `events`

```javascript
stream.events → Array<object>
```

Return all events in the current range as an array (event payloads only).  The result is cached after the first access; call `reset()` to clear the cache.

---

#### `[Symbol.iterator]()`

```javascript
for (const event of stream) { … }
```

Make the stream iterable in a `for…of` loop, yielding event payloads.

---

#### `reset()`

```javascript
stream.reset() → this
```

Reset the internal iterator and event cache so the stream can be iterated again from scratch.

---

#### `next()`

```javascript
stream.next() → { payload, metadata, stream } | false
```

Return the next event object from the iterator, or `false` when the stream is exhausted.

---

### Raw Streaming (NDJSON)

All stream-reading methods accept `raw = true` to emit NDJSON `Buffer` chunks; see [Writing and Reading Events](reading-writing.md#raw-mode-ndjson-for-network-streaming). Matcher semantics in both modes are described in [Matchers](matchers.md).

---

## Storage

`Storage` is the low-level append-only document store used internally by `EventStore`.  It can be used directly for advanced use cases.

```javascript
import { Storage } from 'event-storage';

// Writable storage (default export)
const store = new Storage('mystore', { dataDirectory: './data' });
store.open();

// Read-only storage
const reader = new Storage.ReadOnly('mystore', { dataDirectory: './data' });
reader.open();
```

`Storage` (writable) and `Storage.ReadOnly` both extend a shared readable base class, which extends `EventEmitter`.

### Constructor — `Storage` (writable)

```javascript
new Storage([storageName], [config])
```

All options are listed in [Configuration](configuration.md#storage-options).

### Constructor — `Storage.ReadOnly`

```javascript
new Storage.ReadOnly([storageName], [config])
```

Accepts the same options except the write-specific ones. In addition to the read API it watches the data directory for new partitions and index files created by a concurrent writer (see [Multiple Processes](multi-process.md)).

### Shared methods (readable and writable)

#### `open()` ✅ Stable

```javascript
storage.open() → boolean
```

Open the storage and all loaded indexes.  Emits `'opened'`.  The writable variant also acquires a lock; throws `StorageLockedError` if the storage is already locked by another process that is still running (unless `config.lock = LOCK_RECLAIM`).

---

#### `close()` ✅ Stable

```javascript
storage.close((error) => { /* closed */ })
```

Close the storage and release all resources (file handles, indexes, write buffers, file watcher).  Emits `'closed'` and invokes the optional callback once a writer synced everything as configured and released the lock.

---

#### `preRead(hook)` ✅ Stable

```javascript
storage.preRead(hook)
```

Register a synchronous hook called before every document read.  The hook receives `(position, partitionMetadata)` and may throw to abort the read.  Equivalent to `storage.on('preRead', hook)`.

---

#### `read(number, [index])` ✅ Stable

```javascript
storage.read(number [, index]) → object | false
```

Read a single document by its 1-based position inside the given index (or the primary index when omitted).  Returns `false` when the position is out of range.

---

#### `readRange(from, [until], [index])` ✅ Stable

```javascript
storage.readRange(from [, until [, index]]) → Generator<object>
```

Return a generator that yields documents in the range `[from, until]` (1-based, inclusive).  Negative values count from the end.  Pass `index = false` to bypass the primary index and iterate partitions directly in sequence-number order.

If `from > until` (after normalisation) the range is yielded in reverse order.

---

#### `openReadonlyIndex(name)` ✅ Stable

```javascript
storage.openReadonlyIndex(name) → ReadableIndex
```

Open an existing index file that carries a status marker in its name (e.g. `stream-foo.closed`) without registering it in the secondary-index write path.

Throws if the index file does not exist.

---

#### `openIndex(name, [matcher])` ✅ Stable

```javascript
storage.openIndex(name [, matcher]) → ReadableIndex
```

Open an existing secondary index for reading.  If `matcher` is provided its HMAC is validated against the value stored in the index metadata.

Throws if the index does not exist or if the HMAC validation fails.

---

#### `length`

```javascript
storage.length → number
```

Number of documents in the primary index.

---

### Writable-only methods

#### `preCommit(hook)` ✅ Stable

```javascript
storage.preCommit(hook)
```

Register a synchronous hook called before each document is written.  The hook receives `(document, partitionMetadata)` and may throw to abort the write.  Equivalent to `storage.on('preCommit', hook)`.

---

#### `write(document, [callback])` ✅ Stable

```javascript
storage.write(document [, callback]) → number
```

Append a document to storage and return its 1-based sequence number.

`callback` is invoked once the document (and its index entry) has been flushed to disk.

---

#### `ensureIndex(name, [matcher])` ✅ Stable

```javascript
storage.ensureIndex(name [, matcher]) → ReadableIndex
```

Return an existing secondary index by name, or create it if it does not exist.  When creating, `matcher` is required and can be either a property-equality object or a predicate `(document) => boolean`.

Throws if the index doesn't exist and no `matcher` was given.

---

#### `flush()` ✅ Stable

```javascript
storage.flush() → boolean
```

Flush all write buffers for all partitions and indexes to disk synchronously.  Returns `true` if any data was actually written.

---

#### `reindex([fromSequenceNumber])` ✅ Stable

```javascript
storage.reindex([fromSequenceNumber])
```

Rebuild the primary index and all currently loaded secondary indexes by scanning partition files directly, starting from `fromSequenceNumber` (default `0` = full rebuild).

---

#### `unlock()`

```javascript
storage.unlock()
```

Forcefully remove the lock file, regardless of which process created it.  Only call this when you are certain no other process has the storage open for writing.

---

#### `lock()`

```javascript
storage.lock() → boolean
```

Attempt to acquire the write lock.  Returns `false` if this instance already holds the lock, and throws `StorageLockedError` if another process holds it.  Called automatically by `open()`.

---

#### `truncate(after)`

```javascript
storage.truncate(after)
```

Truncate all partitions and indexes after the given 1-based sequence number.  Negative values count from the end.  Used internally for crash recovery; use with care.

---

#### `checkTornWrites()`

```javascript
storage.checkTornWrites()
```

Scan every partition for torn writes (documents that extend beyond the end of their file), repair the affected partitions, and rebuild any lagging index entries.  Called automatically by `open()` / `unlock()` when a previous writer did not close cleanly.

---

#### `forEachDistinctPartitionOf(entries, iterationHandler)`

```javascript
storage.forEachDistinctPartitionOf(entries, iterationHandler)
```

Iterate the unique partitions referenced by an iterable list of index entries, invoking `iterationHandler(entry)` once per distinct partition.

---

### ReadOnly-only methods

#### `storageFilesFilter(filename)`

```javascript
storage.storageFilesFilter(filename) → boolean
```

Return `true` when `filename` belongs to this storage instance (used internally as the file-watcher filter callback).

---

### Events emitted by Storage

| Event | Payload | Description |
|-------|---------|-------------|
| `'opened'` | — | Emitted after `open()` completes. |
| `'closed'` | — | Emitted after `close()` completes. |
| `'wrote'` | `document, entry, indexPosition` | Emitted after each document is indexed. |
| `'index-created'` | `name` | Emitted when a new secondary index is created. |
| `'index-add'` | `name, length, document` | Emitted when a document is added to a secondary index. |
| `'partition-created'` | `id` | Emitted when a new partition file is opened. |
| `'truncate'` | `prevLength, newLength` | Emitted (read-only storage) when the primary index is truncated by the writer. |
