import ReadableStorage from './ReadableStorage.js';
import Watcher from '../Watcher.js';

const DEFAULT_SCAN_DELAY_MS = 10;

/**
 * An append-only storage with highly performant positional range scans.
 * It's highly optimized for an event-store and hence does not support compaction or data-rewrite, nor any querying
 */
class ReadOnlyStorage extends ReadableStorage {

    /**
     * @inheritdoc
     */
    constructor(storageName = 'storage', config = {}) {
        super(storageName, config);
        this.storageFilesFilter = this.storageFilesFilter.bind(this);
        this.onStorageFileChanged = this.onStorageFileChanged.bind(this);
        this.waitingIndexes = new Map();
    }

    /**
     * Returns true if the given filename belongs to this storage.
     * @param {string} filename
     * @returns {boolean}
     */
    storageFilesFilter(filename) {
        if (!filename) {
            return true;
        }
        return !filename.endsWith('.branch') && !filename.endsWith('.lock') && (filename === this.storageFile || filename.substring(0, this.storageFile.length + 1) === this.storageFile + '.');
    }

    /**
     * Open the storage and indexes and create read and write buffers eagerly.
     * Will emit an 'opened' event if finished.
     *
     * @api
     * @param {function(): void} [callback] Called after indexes open, before `'opened'` is emitted.
     *   Can be used as a synchronous alternative to listening to the `'opened'` event.
     * @returns {boolean}
     */
    open(callback) {
        if (!this.watcher) {
            this.watcher = new Watcher([this.dataDirectory, this.indexDirectory], this.storageFilesFilter);
            this.watcher.on('rename', this.onStorageFileChanged);
            // Emit change events without filename as a signal to resync
            this.watcher.on('change', (filename) => !filename && this.scheduleScan());
        }
        return super.open(callback);
    }

    /**
     * Schedule a fresh scan of the filesystem to get the ReadOnly instance in sync.
     * Scheduling will be throttled so multiple calls will not cause multiple scan operations.
     * Note though that the callback will not be deduplicated, so calling this repeatedly with the same callback will
     * lead to this callback being executed multiple times once the scan is finished.
     *
     * @param {function} [callback] If provided, will be added to the callbacks invoked after the next full scan.
     * @param {number} [time=SCAN_DELAY_MS] The delay in ms to schedule the scan for
     */
    scheduleScan(callback, time = DEFAULT_SCAN_DELAY_MS) {
        if (typeof callback === 'function') {
            this.onScanFinished = this.onScanFinished || [];
            this.onScanFinished.push(callback);
        }
        this.scanSchedule = this.scanSchedule || setTimeout(() =>
            this.scanFiles(() => {
                this.scanSchedule = null;
                const callbacks = this.onScanFinished || [];
                this.onScanFinished = [];
                callbacks.forEach(callback => callback());
            }), typeof callback === 'number' ? callback : time);
    }

    /**
     * @private
     * @param {string} filename
     */
    onStorageFileChanged(filename) {
        if (!filename) {
            return;
        }
        if (filename.endsWith('.index')) {
            const indexName = filename.substring(this.storageFile.length + 1, filename.length - 6);
            // New indexes are not automatically opened in the reader
            this.emit('index-created', indexName);
            return;
        }

        this.registerPartitionFile(filename);
    }

    /**
     * Close the storage and frees up all resources.
     * Will emit a 'closed' event when finished.
     *
     * @api
     * @param {function(Error=): void} [callback] Called once the storage is closed.
     */
    close(callback) {
        if (this.scanSchedule) {
            clearTimeout(this.scanSchedule);
            this.scanSchedule = null;
        }
        this.onScanFinished = [];
        this.waitingIndexes.clear();
        if (this.watcher) {
            this.watcher.close();
            this.watcher = null;
        }
        super.close(callback);
    }

    /**
     * @protected
     * @param {string} name
     * @param {object} [options]
     * @returns {{ index: ReadableIndex, matcher?: object|function }}
     */
    createIndex(name, options = {}) {
        const { index } = super.createIndex(name, options);
        const indexShortName = name.replace(this.storageFile + '.', '').replace('.index', '');
        index.on('append', (prevLength, newLength) => {
            if (!this.watcher) {
                // If the watcher has been removed, this means this storage was closed and we don't want to handle events any more
                return;
            }
            if (this.waitingIndexes.has(index)) {
                // Emitted after the entries that are still waiting, so that listeners see the positions in order
                return;
            }
            this.processAppendedEntries(index, indexShortName, prevLength + 1);
        });
        index.on('truncate', (prevLength, newLength) => {
            const waiting = this.waitingIndexes.get(index);
            if (waiting) {
                waiting.position = Math.min(waiting.position, newLength + 1);
            }
            if (index === this.index) {
                this.emit('truncate', prevLength, newLength);
            }
        });
        return { index };
    }

    /**
     * @protected
     * @param {string} name
     * @param {object} [options]
     * @returns {ReadOnlyPartition}
     */
    createPartition(name, options = {}) {
        const partition = super.createPartition(name, options);
        partition.on('append', () => this.resumeWaitingIndexes());
        return partition;
    }

    /**
     * Emit the events for all index entries starting at the given position.
     *
     * The watch events and flushes of index and partition files are not ordered, so an entry can arrive
     * before its document. The remaining entries then wait until the document is available.
     *
     * @private
     * @param {ReadableIndex} index
     * @param {string} indexShortName
     * @param {number} from The 1-based index position of the first appended entry.
     */
    processAppendedEntries(index, indexShortName, from) {
        const until = index.length;
        for (let position = from; position <= until; position++) {
            const entry = index.get(position);
            /* c8 ignore next 3 */
            if (entry === false) {
                return;
            }
            const isPartitionKnown = entry.partition in this.partitions;
            if (!isPartitionKnown || !this.getPartition(entry.partition).containsDocument(entry.position, entry.size)) {
                this.waitingIndexes.set(index, { indexShortName, position });
                if (!isPartitionKnown) {
                    this.scheduleScan(() => this.resumeWaitingIndexes());
                }
                return;
            }
            this.emitAppendedEntry(index, indexShortName, entry, position);
        }
    }

    /**
     * @private
     */
    resumeWaitingIndexes() {
        const waitingIndexes = [...this.waitingIndexes];
        this.waitingIndexes.clear();
        for (const [index, { indexShortName, position }] of waitingIndexes) {
            this.processAppendedEntries(index, indexShortName, position);
        }
    }

    /**
     * Read a single appended entry and emit the same events as the writer does for it.
     * A read failure is surfaced as an `'error'` event (when observed) rather than crashing the reader.
     * @private
     */
    emitAppendedEntry(index, indexShortName, entry, position) {
        let document;
        try {
            document = this.readFrom(entry.partition, entry.position, entry.size);
        } catch (error) {
            /* c8 ignore next  */
            this.emit('error', error);
            return;
        }
        if (index === this.index) {
            this.emit('wrote', document, entry, position);
            this.emit('index-add', '_all', position, document);
        } else {
            this.emit('index-add', indexShortName, position, document);
        }
    }
}

export default ReadOnlyStorage;
