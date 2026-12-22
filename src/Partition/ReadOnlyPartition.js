import ReadablePartition from './ReadablePartition.js';
import WatchesFile from '../WatchesFile.js';

/**
 * A read-only partition is a readable partition that keeps it's size in sync with the underlying file.
 */
class ReadOnlyPartition extends WatchesFile(ReadablePartition) {

    /**
     * @inheritDoc
     */
    constructor(name, options = {}) {
        super(name, options);
    }

    /**
     * Check if the document is completely written to the file.
     * The watch event for this file can arrive later than the one for the index referencing the document,
     * so the known size is updated if the document lies beyond it.
     *
     * @param {number} position The file position of the document.
     * @param {number} size The byte size of the document.
     * @returns {boolean}
     */
    containsDocument(position, size) {
        const end = position + this.documentWriteSize(size);
        if (end > this.size) {
            this.onChange();
        }
        return end <= this.size;
    }

    /**
     * @inheritDoc
     */
    readFrom(position, size = 0, headerOut = null, backwardsHint = false) {
        this.containsDocument(position, size);
        return super.readFrom(position, size, headerOut, backwardsHint);
    }

    /**
     * @private
     * @param {string} [filename]
     */
    onChange(filename) {
        /* c8 ignore next 3 */
        if (!this.isOpen()) {
            return;
        }
        const prevSize = this.size;
        this.size = this.readFileSize();
        if (this.size > prevSize) {
            this.emit('append', prevSize, this.size);
        }
        if (this.size < prevSize) {
            this.emit('truncate', prevSize, this.size);
        }
    }

    /**
     * @private
     * @param {string} filename
     */
    onRename(filename) {
        this.close();
    }

}

export default ReadOnlyPartition;