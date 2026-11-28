import fs from 'fs';
import path from 'path';
import WritablePartition from '../Partition/WritablePartition.js';
import WritableIndex, { Entry as WritableIndexEntry } from '../Index/WritableIndex.js';
import ReadableStorage from './ReadableStorage.js';
import StorageLock, { StorageLockedError, LOCK_THROW, LOCK_RECLAIM, LOCK_AUTO } from './StorageLock.js';
import { assert } from '../utils/util.js';
import { ensureDirectory, parallel } from '../utils/fsUtil.js';
import { matches, buildMetadataForMatcher, buildMatcherFromMetadata } from '../utils/metadataUtil.js';
import { normalizeNamedCtorArgs } from '../utils/apiHelpers.js';
import SyncScheduler from '../SyncScheduler.js';

const PARTITION_PROBE_SEPARATOR = '~';

const PROBE_SUFFIX_PATTERN = new RegExp(PARTITION_PROBE_SEPARATOR + '\\d+$');

const DEFAULT_WRITE_BUFFER_SIZE = 16 * 1024;

// Bounds the events that the repair after a crash needs to scan.
const DEFAULT_CHECKPOINT_INTERVAL = 5 * 60 * 1000;

// Index entries and document headers store sequence numbers, file positions and sizes as unsigned 32-bit integers.
const MAX_UINT32 = 0xFFFFFFFF;

/**
 * @typedef {object|function(object):boolean} Matcher
 */

/**
 * An append-only storage with highly performant positional range scans.
 * It's highly optimized for an event-store and hence does not support compaction or data-rewrite, nor any querying
 */
class WritableStorage extends ReadableStorage {

    /**
     * @param {string} [storageName] The name of the storage.
     * @param {object} [config] An object with storage parameters.
     * @param {object} [config.serializer] A serializer object with methods serialize(document) and deserialize(data).
     * @param {function(object): string} config.serializer.serialize Default is JSON.stringify.
     * @param {function(string): object} config.serializer.deserialize Default is JSON.parse.
     * @param {string} [config.dataDirectory] The path where the storage data should reside. Default '.'.
     * @param {string} [config.indexDirectory] The path where the indexes should be stored. Defaults to dataDirectory.
     * @param {string} [config.indexFile] The name of the primary index. Default '{storageName}.index'.
     * @param {number} [config.readBufferSize] Size of the read buffer in bytes. Default 4096.
     * @param {number} [config.writeBufferSize] Size of the write buffer in bytes. Default 16384.
     * @param {number} [config.maxWriteBufferDocuments] How many documents to have in the write buffer at max. 0 means as much as possible. Default 0.
     * @param {boolean} [config.syncOnFlush] If fsync should be called on write buffer flush. Set this if you need strict durability. Defaults to false.
     * @param {number} [config.syncInterval] Group commit: sync all changed partitions together at most every this many ms and only then invoke write callbacks. Ignored when `syncOnFlush` is set. Defaults to 0 (off).
     * @param {number} [config.checkpointInterval] How often in ms to sync the changed indexes and record up to which position they are on disk, so that the repair after a crash only rebuilds the index entries written since. 0 records checkpoints only on open. Defaults to 5 minutes.
     * @param {boolean} [config.dirtyReads] If dirty reads should be allowed. This means that writes that are in write buffer but not yet flushed can be read. Defaults to true.
     * @param {function(object, number): string} [config.partitioner] A function that takes a document and sequence number and returns a partition name that the document should be stored in. Defaults to write all documents to the primary partition.
     * @param {object} [config.indexOptions] An options object that should be passed to all indexes on construction.
     * @param {string} [config.hmacSecret] A private key that is used to verify matchers retrieved from indexes.
     * @param {number} [config.lock] One of LOCK_* constants that defines how an existing lock should be handled. Default LOCK_AUTO.
     */
    constructor(storageName = 'storage', config = {}) {
        ({ name: storageName, options: config } = normalizeNamedCtorArgs(storageName, config));
        const defaults = {
            partitioner: (document, number) => '',
            writeBufferSize: DEFAULT_WRITE_BUFFER_SIZE,
            maxWriteBufferDocuments: 0,
            syncOnFlush: false,
            syncInterval: 0,
            checkpointInterval: DEFAULT_CHECKPOINT_INTERVAL,
            dirtyReads: true,
            dataDirectory: '.',
            lock: LOCK_AUTO
        };
        config = Object.assign(defaults, config);
        assert(Number.isInteger(config.syncInterval) && config.syncInterval >= 0, 'syncInterval must be a non-negative integer.');
        assert(Number.isInteger(config.checkpointInterval) && config.checkpointInterval >= 0, 'checkpointInterval must be a non-negative integer.');
        const syncScheduler = new SyncScheduler(config);
        config.indexOptions = Object.assign({ syncScheduler }, config.indexOptions);
        ensureDirectory(config.dataDirectory);
        super(storageName, config);

        this.syncScheduler = syncScheduler;
        this.checkpoints = [];
        this.closing = null;
        this.checkpointInterval = config.checkpointInterval;

        this.lockFile = path.resolve(this.dataDirectory, this.storageFile + '.lock');
        this.storageLock = new StorageLock(this.lockFile, this.storageFile, config.lock);
        this.partitioner = config.partitioner;
        this.partitionIds = {};
        this.truncations = 0;
    }

    /**
     * Acquires the write lock synchronously.
     * Removes an orphaned lock first (always with LOCK_RECLAIM, with LOCK_AUTO only when its owner process is gone);
     * torn-write repair then runs after the primary index is open, before `'opened'` is emitted.
     *
     * @param {function(): void} [callback] Called after indexes open, before `'opened'` is emitted.
     *   Can be used as a synchronous alternative to listening to the `'opened'` event.
     * @returns {boolean}
     * @throws {StorageLockedError} If this storage is locked by another process.
     */
    open(callback) {
        assert(!this.closing, `Storage ${this.storageFile} is still closing. Wait for the close() callback before opening it again.`);
        const checkpoint = this.storageLock.readCheckpoint();
        const needsRepair = this.storageLock.reclaimOrphaned();

        if (!this.lock()) {
            return true;
        }

        return super.open(() => {
            // A clean close synced all indexes. After a repair, only the entries up to the previous checkpoint are known
            // to be on disk, until the next checkpoint syncs the rebuilt ones.
            this.startCheckpoints(needsRepair ? this.checkTornWrites(checkpoint) : this.index.length);
            callback?.();
        });
    }

    /**
     * Record the first checkpoint in the new lock directory. After a clean close all indexes are on disk, so that is
     * the length of the primary index. A repair does not sync the entries it rebuilt, so it passes the position of
     * the previous checkpoint (or less, if the files ended before it), not the repaired length: a crash before the
     * next checkpoint rebuilds the same entries again.
     *
     * @private
     * @param {number} position The global position up to which all indexes are on disk.
     */
    startCheckpoints(position) {
        this.queueCheckpoint(done => this.storageLock.writeCheckpoint(position, done));
        if (this.checkpointInterval > 0) {
            this.checkpointTimer = setInterval(() => this.checkpoint(), this.checkpointInterval);
            this.checkpointTimer.unref();
        }
    }

    /**
     * Indexes are not synced on flush, because the repair after a crash can rebuild them from the partitions.
     * A checkpoint syncs all indexes changed since the previous one in the background, and only then records the
     * length the primary index had before, so the repair only needs to rebuild what was written since.
     *
     * @internal
     * @param {function(Error|null)} [callback] Called once the checkpoint is recorded, or with the error of a failed
     *   sync. Without a callback, a failure is emitted as `'error'`.
     */
    checkpoint(callback) {
        this.queueCheckpoint(done => {
            this.flush();
            const length = this.index.length;
            const truncations = this.truncations;
            const syncs = [];
            this.forEachModifiedIndex(index => syncs.push(next => index.fileHandlePool.sync(index, next)));
            parallel(syncs, error => {
                if (error) {
                    done(error);
                } else if (this.truncations !== truncations) {
                    // A truncation meanwhile rewrites entries before that length, which this checkpoint did not sync.
                    done(null);
                } else {
                    this.storageLock.writeCheckpoint(length, done);
                }
            });
        }, callback);
    }

    /**
     * Checkpoints follow each other, so that an older one never overwrites a newer one.
     *
     * @private
     * @param {function(function(Error|null))} task
     * @param {function(Error|null)} [callback] Called once the task is done. Without a callback, a failure is emitted
     *   as `'error'`.
     */
    queueCheckpoint(task, callback) {
        this.checkpoints.push({ task, callback });
        if (this.checkpoints.length === 1) {
            this.nextCheckpoint();
        }
    }

    /**
     * @private
     */
    nextCheckpoint() {
        const { task, callback } = this.checkpoints[0];
        task(error => {
            this.checkpoints.shift();
            if (typeof callback === 'function') {
                callback(error);
            } else if (error) {
                this.emit('error', error);
            }
            if (this.checkpoints.length > 0) {
                this.nextCheckpoint();
            }
        });
    }

    /**
     * Iterate over the primary and all secondary indexes changed since the last iteration. Each one is marked as
     * unchanged before the handler is called, so an index that changes again while it is synced is iterated again
     * the next time.
     *
     * @private
     * @param {function(WritableIndex)} iterationHandler
     */
    forEachModifiedIndex(iterationHandler) {
        const visit = index => {
            if (index.modified) {
                index.modified = false;
                iterationHandler(index);
            }
        };
        visit(this.index);
        this.forEachSecondaryIndex(visit);
    }

    /**
     * Helper method to iterate over all writable secondary indexes.
     * Opens each index before calling the callback (passing the previous open status),
     * and closes it afterwards if it was not already open.
     *
     * @protected
     * @param {function(WritableIndex, string, boolean)} iterationHandler Called with (index, name, wasOpen).
     * @param {object} [matchDocument] If supplied, only indexes the document matches on will be iterated.
     */
    forEachWritableSecondaryIndex(iterationHandler, matchDocument) {
        this.forEachSecondaryIndex((index, name) => {
            /* c8 ignore next */
            if (!(index instanceof WritableIndex)) return;
            const wasOpen = index.isOpen();
            if (!wasOpen) index.open();
            iterationHandler(index, name, wasOpen);
            if (!wasOpen) index.close();
        }, matchDocument);
    }

    /**
     * Scan every partition's last document to detect torn writes inline.
     * A document is torn when its expected end exceeds the actual file size:
     *   position + documentWriteSize(dataSize) > partition.size
     *
     * @private
     * @returns {{ lastValidSequenceNumber: number, maxPartitionSequenceNumber: number }}
     */
    findTornWriteBoundary() {
        let lastValidSequenceNumber = Number.MAX_SAFE_INTEGER;
        let maxPartitionSequenceNumber = -1;
        this.forEachPartition(partition => {
            partition.open();
            const last = partition.readLast();
            /* c8 ignore next */
            if (!last) return;
            const { header: { sequenceNumber, dataSize }, position } = last;
            if (position + partition.documentWriteSize(dataSize) > partition.size) {
                // Torn write: the document extends beyond the end of the file.
                lastValidSequenceNumber = Math.min(lastValidSequenceNumber, sequenceNumber);
            } else {
                maxPartitionSequenceNumber = Math.max(maxPartitionSequenceNumber, sequenceNumber);
            }
        });
        return { lastValidSequenceNumber, maxPartitionSequenceNumber };
    }

    /**
     * Check all partitions for torn writes, physically repair each partition, truncate all indexes
     * to the torn-write boundary, and then reindex to rebuild any missing index entries.
     *
     * A document is torn when the partition file ends before the document's expected end position
     * (i.e. position + documentWriteSize(dataSize) > partition.size).  Detected inline in
     * findTornWriteBoundary(), without any checkTornWrite() call.
     *
     * Indexes are not synced while the storage is open, only by a checkpoint. So the repair rebuilds all index
     * entries after the last checkpoint from the partitions.
     *
     * @param {number} [checkpoint] The global position up to which all indexes were on disk. Defaults to the length of the primary index.
     * @returns {number} The global position up to which all indexes are still on disk: at most the checkpoint, so
     *   that it can be recorded again for the new lock.
     */
    checkTornWrites(checkpoint = this.index.length) {
        const { lastValidSequenceNumber, maxPartitionSequenceNumber } = this.findTornWriteBoundary();
        const torn = lastValidSequenceNumber < Number.MAX_SAFE_INTEGER;
        if (torn) {
            this.forEachPartition(partition => {
                partition.open();
                partition.truncateAfterSequence(lastValidSequenceNumber - 1);
            });
        }
        const writtenUntil = torn ? lastValidSequenceNumber : maxPartitionSequenceNumber + 1;

        this.index.open();
        const indexedUntil = Math.min(checkpoint, this.index.length, writtenUntil);
        // The primary index can lag behind the partitions (entries missing) or run ahead of them (entries for
        // documents that never reached the disk), because the OS writes the files back in no particular order.
        if (torn || indexedUntil < Math.max(writtenUntil, this.index.length)) {
            this.reindex(indexedUntil);
        }

        this.forEachPartition(partition => partition.close());
        return indexedUntil;
    }

    /**
     * Move the recorded checkpoint back to the given position, because the index entries after it are removed: the
     * entries written in their place are not on disk until the next checkpoint. The record is queued behind a running
     * checkpoint, which then records nothing, because the length it took before includes the removed entries.
     *
     * @private
     * @param {number} position
     */
    rewindCheckpoint(position) {
        this.truncations++;
        this.queueCheckpoint(done => {
            if (position < this.storageLock.readCheckpoint()) {
                this.storageLock.writeCheckpoint(position, done);
            } else {
                done(null);
            }
        });
    }

    /**
     * Rebuild the primary index and all loaded secondary indexes starting from the given sequence
     * number by scanning the partition data directly.
     * This is the building block for both auto-repair (invoked automatically when the primary
     * index is found to be lagging in checkTornWrites()) and for user-driven re-indexing after
     * index corruption.
     *
     * @api
     * @param {number} [fromSequenceNumber=0] The number of primary index entries to keep intact.
     *   All index entries beyond this position will be removed and rebuilt from partition data.
     *   Defaults to 0, which rebuilds all indexes from scratch.
     */
    reindex(fromSequenceNumber = 0) {
        this.rewindCheckpoint(fromSequenceNumber);
        this.index.truncate(fromSequenceNumber);

        // Truncate all loaded secondary indexes to match the new primary length.
        this.forEachWritableSecondaryIndex(index => {
            // find(0) returns 0, so truncate(0) will remove all entries when fromSequenceNumber===0
            index.truncate(fromSequenceNumber === 0 ? 0 : index.find(fromSequenceNumber));
        });

        // Scan partitions in sequence-number order and rebuild index entries.
        // iterateDocumentsNoIndex opens any closed partitions automatically.
        for (const { document, entry } of this.iterateDocumentsNoIndex(fromSequenceNumber)) {
            const newEntry = new WritableIndexEntry(this.index.length + 1, entry.position, entry.size, entry.partition);
            this.index.add(newEntry);

            this.forEachWritableSecondaryIndex((secIndex) => {
                secIndex.add(newEntry);
            }, document);
        }

        this.flush();
    }

    /**
     * @api
     * @returns {{pid: number, hostname: string, pidNamespace: string|null, lockedAt: string}|null} The process holding
     *   the lock, or null if the storage is not locked or the lock carries no owner information.
     */
    readLockOwner() {
        return this.storageLock.readOwner();
    }

    /**
     * @returns {boolean} If this writer holds the storage lock.
     */
    get locked() {
        return this.storageLock.held;
    }

    /**
     * Attempt to lock this storage by means of a lock directory.
     * @returns {boolean} True if the lock was created or false if the lock is already in place.
     * @throws {StorageLockedError} If this storage is already locked by another process.
     * @throws {Error} If the lock could not be created.
     */
    lock() {
        return this.storageLock.acquire();
    }

    /**
     * Unlock this storage, no matter if it was previously locked by this writer.
     * Only use this if you are sure there is no other process still having a writer open.
     * @returns {boolean} True if an orphaned lock from another process was removed.
     */
    unlock() {
        return this.storageLock.release();
    }

    /**
     * Hand the changed indexes to the sync scheduler and wait for it to sync everything written, through the still
     * open file descriptors, and for a running checkpoint. Then close all files and unlock the storage, because a store
     * without a lock is not repaired on the next open, and emit `'closed'`. The storage can only be opened again after
     * that, until then it is still locked.
     *
     * @api
     * @param {function(Error=): void} [callback] Called once the storage is closed and unlocked, or with the error of a failed sync.
     */
    close(callback) {
        if (this.closing) {
            this.closing.push(callback);
            return;
        }
        this.closing = [callback];
        clearInterval(this.checkpointTimer);
        this.flush();
        this.forEachModifiedIndex(index => this.syncScheduler.flushed(index));
        parallel([
            next => this.queueCheckpoint(done => done(null), next),
            next => this.syncScheduler.drain(next)
        ], error => {
            this.closeFiles();
            if (!error && this.locked) {
                this.unlock();
            }
            const callbacks = this.closing.filter(Boolean);
            this.closing = null;
            if (error) {
                if (callbacks.length === 0) this.emit('error', error);
                for (const waiting of callbacks) waiting(error);
                return;
            }
            this.emit('closed');
            for (const waiting of callbacks) waiting();
        });
    }

    /**
     * Reject a write that the index format can not record, before anything is written. Otherwise the document would
     * land in the partition and the index entry would fail afterwards, leaving data and index diverged.
     *
     * @private
     * @param {WritablePartition} partition The partition the document will be written to.
     * @throws {Error} if the storage or the partition is full.
     */
    assertWithinLimits(partition) {
        assert(this.index.length < MAX_UINT32,
            `Storage is full: it can hold at most ${MAX_UINT32} documents.`);
        assert(partition.size <= MAX_UINT32,
            `Partition ${partition.name} is full: documents must start within the first 4 GiB of a partition. Use a partitioner that spreads the documents over more partitions.`);
    }

    /**
     * Add an index entry for the given document at the position and size.
     *
     * @private
     * @param {number} partitionId The partition where the document is stored.
     * @param {number} position The file offset where the document is stored.
     * @param {number} size The size of the stored document.
     * @param {object} document The document to add to the index.
     * @param {function} [callback] The callback to call when the index is written to disk.
     * @returns {EntryInterface} The index entry item.
     */
    addIndex(partitionId, position, size, document, callback) {
        if (!this.index.isOpen()) {
            this.index.open();
        }

        /*if (this.index.lastEntry.position + this.index.lastEntry.size !== position) {
         this.emit('index-corrupted');
         throw new Error('Corrupted index, needs to be rebuilt!');
         }*/

        const entry = new WritableIndexEntry(this.index.length + 1, position, size, partitionId);
        this.index.add(entry, (indexPosition) => {
            this.emit('wrote', document, entry, indexPosition);
            /* c8 ignore next 3  */
            if (typeof callback === 'function') {
                return callback(indexPosition);
            }
        });
        this.emit('index-add', '_all', this.index.length, document);
        return entry;
    }

    /**
     * Register a handler that is called before a document is written to storage.
     * The handler receives the document and the partition metadata and may throw to abort the write.
     * Multiple handlers can be registered; all run on every write in registration order.
     * Equivalent to `storage.on('preCommit', hook)`.
     *
     * @api
     * @param {function(object, object): void} hook A function receiving (document, partitionMetadata).
     */
    preCommit(hook) {
        this.on('preCommit', hook);
    }

    /**
     * Resolve the id and file name of the partition for a partition name.
     *
     * A partition id is the 32-bit hash of the partition file name, both here and when readers scan the files.
     * If that id is already taken by a partition with a different file name (hash collision), the partition is
     * stored in the file `<partitionName>~1` instead, and so on. The probing is deterministic, so the same
     * name always resolves to the same file, and readers derive the same id from the file name.
     *
     * @private
     * @param {string} partitionShortName The partition name returned by the partitioner.
     * @param {string} partitionName The partition file name without probe suffix.
     * @returns {{ id: number, fileName: string }}
     */
    resolvePartition(partitionShortName, partitionName) {
        const cached = this.partitionIds[partitionShortName];
        if (cached !== undefined) {
            return cached;
        }
        let fileName = partitionName;
        let partitionId = WritablePartition.idFor(fileName);
        for (let probe = 1; partitionId in this.partitions && this.partitions[partitionId].name !== fileName; probe++) {
            fileName = partitionName + PARTITION_PROBE_SEPARATOR + probe;
            partitionId = WritablePartition.idFor(fileName);
        }
        const resolved = { id: partitionId, fileName };
        this.partitionIds[partitionShortName] = resolved;
        return resolved;
    }

    buildPartitionConfig(partitionShortName) {
        if (typeof this.partitionConfig.metadata !== 'function') {
            return this.partitionConfig;
        }
        return { ...this.partitionConfig, metadata: this.partitionConfig.metadata(partitionShortName) };
    }

    ensurePartitionDirectory(partitionName) {
        if (!partitionName.includes('/')) {
            return;
        }
        ensureDirectory(path.join(this.dataDirectory, path.dirname(partitionName)));
    }

    createNamedPartition(partitionId, partitionName, partitionShortName) {
        if (partitionId in this.partitions) {
            return;
        }
        assert(!PROBE_SUFFIX_PATTERN.test(partitionShortName),
            `Invalid partition name "${partitionShortName}". Names ending in "${PARTITION_PROBE_SEPARATOR}<number>" are reserved.`);
        const partitionConfig = this.buildPartitionConfig(partitionShortName);
        this.ensurePartitionDirectory(partitionName);
        this.partitions[partitionId] = this.createPartition(partitionName, partitionConfig);
        this.emit('partition-created', partitionId);
    }

    /**
     * Get a partition either by name or by id.
     * If a partition with the given name does not exist, a new one will be created.
     * If a partition with the given id does not exist, an error is thrown.
     *
     * Partition opening and LRU tracking are delegated to `super.getPartition()`.
     *
     * @protected
     * @param {string|number} partitionIdentifier The partition name or the partition Id
     * @returns {ReadablePartition}
     * @throws {Error} If an id is given and no such partition exists.
     */
    getPartition(partitionIdentifier) {
        if (typeof partitionIdentifier === 'string') {
            const partitionShortName = partitionIdentifier;
            const partitionName = this.storageFile + (partitionIdentifier.length ? '.' + partitionIdentifier : '');
            const { id, fileName } = this.resolvePartition(partitionShortName, partitionName);
            this.createNamedPartition(id, fileName, partitionShortName);
            partitionIdentifier = id;
        }
        return super.getPartition(partitionIdentifier);
    }

    /**
     * @api
     * @param {object} document The document to write to storage.
     * @param {function} [callback] A function that will be called when the document is written to disk.
     * @returns {number} The 1-based document sequence number in the storage.
     */
    write(document, callback) {
        const data = this.serializer.serialize(document).toString();
        const dataSize = Buffer.byteLength(data, 'utf8');

        const partitionName = this.partitioner(document, this.index.length + 1);
        const partition = this.getPartition(partitionName);
        this.assertWithinLimits(partition);
        this.emit('preCommit', document, partition.metadata);

        const position = partition.write(data, this.length, callback);

        assert(position !== false, 'Error writing document.');

        const indexEntry = this.addIndex(partition.id, position, dataSize, document);
        this.forEachSecondaryIndex((index, name) => {
            index.open();
            index.add(indexEntry);
            this.emit('index-add', name, index.length, document);
        }, document);

        return this.index.length;
    }

    /**
     * Ensure that an index with the given name and document matcher exists.
     * Will create the index if it doesn't exist, otherwise return the existing index.
     *
     * @api
     * @param {string} name The index name.
     * @param {Matcher} [matcher] An object that describes the document properties that need to match to add it this index or a function that receives a document and returns true if the document should be indexed.
     * @param {boolean} [reindex=true] Whether to scan existing documents and populate the new index. Set to false when it is known that no existing documents can match the matcher.
     * @returns {ReadableIndex} The index containing all documents that match the query.
     * @throws {Error} if the index doesn't exist yet and no matcher was specified.
     */
    ensureIndex(name, matcher, reindex = true) {
        if (name === '_all') {
            return this.index;
        }
        if (name in this.secondaryIndexes) {
            return this.secondaryIndexes[name].index;
        }

        const indexName = this.storageFile + '.' + name + '.index';
        if (fs.existsSync(path.join(this.indexDirectory, indexName))) {
            return this.openIndex(name, matcher);
        }

        assert((typeof matcher === 'object' || typeof matcher === 'function') && matcher !== null, 'Need to specify a matcher.');

        const metadata = buildMetadataForMatcher(matcher, this.hmac);
        const { index } = this.createIndex(indexName, Object.assign({}, this.indexOptions, { metadata }));
        if (reindex) {
            try {
                this.forEachDocument((document, indexEntry) => {
                    if (matches(document, matcher)) {
                        index.add(indexEntry);
                    }
                });
            } catch (e) {
                index.destroy();
                throw e;
            }
        }

        this.secondaryIndexes[name] = { index, matcher };
        this.indexMatcher.add(name, matcher);
        this.emit('index-created', name);
        return index;
    }

    /**
     * Flush all write buffers to disk.
     * This is a sync method and will invoke all previously registered flush callbacks.
     *
     * @api
     * @returns {boolean} Returns true if a flush on any partition or the main index was executed.
     */
    flush() {
        let result = this.index.flush();
        this.forEachPartition(partition => result = result | partition.flush());
        this.forEachSecondaryIndex(index => index.flush());
        return result;
    }

    /**
     * Iterate all distinct partitions in which the given iterable list of entries are stored.
     * @param {Iterable<Index.Entry>} entries
     * @param {function(Index.Entry)} iterationHandler
     */
    forEachDistinctPartitionOf(entries, iterationHandler) {
        const partitions = [];
        const numPartitions = Object.keys(this.partitions).length;
        for (let entry of entries) {
            if (partitions.indexOf(entry.partition) >= 0) {
                continue;
            }
            partitions.push(entry.partition);
            iterationHandler(entry);
            if (partitions.length === numPartitions) {
                break;
            }
        }
    }

    /**
     * Truncate all partitions after the given (global) sequence number.
     *
     * Assumes the primary index is fully consistent with the partition data. Looks up the first
     * index entry after `after` for each affected partition and truncates the partition file
     * at that entry's byte position.
     *
     * @private
     * @param {number} after The document sequence number to truncate after.
     */
    truncatePartitions(after) {
        if (after === 0) {
            this.forEachPartition(partition => partition.truncate(0));
            return;
        }

        // We need the first entry that is cut off in each partition.
        this.forEachDistinctPartitionOf(this.index.range(after + 1), entry => this.getPartition(entry.partition).truncate(entry.position));
    }

    /**
     * Truncate the storage after the given sequence number.
     *
     * @param {number} after The document sequence number to truncate after.
     */
    truncate(after) {
        /*
         To truncate the store following steps need to be done:

         1) find all partition positions after which their files should be truncated
         2) truncate all partitions accordingly
         3) truncate/rewrite all indexes
         */
        this.index.open();

        if (after < 0) {
            after += this.index.length;
        }

        this.rewindCheckpoint(after);
        this.truncatePartitions(after);

        this.index.truncate(after);
        this.forEachWritableSecondaryIndex(index => {
            index.truncate(index.find(after));
        });
    }

    /**
     * @inheritDoc
     * Open an existing secondary index and repair any stale entries beyond the current primary
     * index length. Stale entries can be present when checkTornWrites() truncated the primary
     * index before this secondary index was loaded into memory.
     */
    openIndex(name, matcher) {
        const index = super.openIndex(name, matcher);
        const lastEntry = index.lastEntry;
        if (lastEntry !== false && lastEntry.number > this.index.length) {
            // Secondary index is ahead of primary: truncate stale entries.
            index.truncate(index.find(this.index.length));
        }
        return index;
    }

    /**
     * @protected
     * @param {string} name
     * @param {object} [options]
     * @returns {{ index: WritableIndex, matcher: Matcher }}
     */
    createIndex(name, options = {}) {
        const index = new WritableIndex(name, { ...options, fileHandlePool: this.indexHandlePool });
        let matcher;

        // If the index contains a matcher (possibly a serialized function) we check HMAC
        // to prevent evaluating unknown code.
        if (index.metadata.matcher) {
            try {
                matcher = buildMatcherFromMetadata(index.metadata, this.hmac);
            } catch (e) {
                index.destroy();
                throw e;
            }
        }

        return { index, matcher };
    }

    /**
     * The writer loads every secondary index it finds, so that new documents are added to it and the repair after a
     * crash reaches it, even before anybody opens it. Indexes of closed streams take no new documents.
     *
     * @protected
     * @param {string} name The name of the secondary index.
     */
    foundIndexFile(name) {
        super.foundIndexFile(name);
        if (!name.endsWith('.closed')) {
            this.openIndex(name);
        }
    }

    /**
     * @protected
     * @param {string} name
     * @param {object} [config]
     * @returns {WritablePartition}
     */
    createPartition(name, config = {}) {
        return new WritablePartition(name, { ...config, fileHandlePool: this.partitionHandlePool, syncScheduler: this.syncScheduler });
    }

}

export default WritableStorage;
export { StorageLockedError, LOCK_THROW, LOCK_RECLAIM, LOCK_AUTO };
