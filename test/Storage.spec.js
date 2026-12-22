import expect from 'expect.js';
import fs from 'fs-extra';
import fsSync from 'fs';
import path from 'path';
import Storage, { ReadOnly as ReadOnlyStorage, StorageLockedError, LOCK_RECLAIM, LOCK_THROW } from '../src/Storage.js';
import os from 'os';
import { spawnSync } from 'child_process';
import { matches } from '../src/utils/metadataUtil.js';
import FileHandlePool from '../src/FileHandlePool.js';
import spyOnSyncs from './syncSpy.js';
import Index from '../src/Index.js';
import zlib from 'zlib';
//import lz4 from 'lz4';
import { fileURLToPath } from 'url';

const __dirname = fileURLToPath(new URL('.', import.meta.url));
const dataDirectory = __dirname + 'data';

describe('Storage', function() {

    /**
     * @var {WritableStorage}
     */
    let storage;
    let refs = [];

    function createStorage(options = {}) {
        const newStorage = new Storage(Object.assign({ dataDirectory }, options));
        refs.push(newStorage);
        return newStorage;
    }

    function createReader(options = {}) {
        const newStorage = new ReadOnlyStorage(Object.assign({ dataDirectory }, options));
        refs.push(newStorage);
        return newStorage;
    }

    beforeEach(function () {
        try {
            fs.emptyDirSync(dataDirectory);
        } catch (e) {
        }
    });

    afterEach(function () {
        refs.forEach(ref => ref.close());
        refs = [];
        if (storage) storage.close();
        storage = null;
    });

    it('creates the storage directory if it does not exist', function() {
        fs.removeSync(dataDirectory);
        storage = createStorage();
        expect(fs.existsSync(dataDirectory)).to.be(true);
    });

    it('can be opened multiple times', function(){
        storage = createStorage();
        storage.open();
        expect(() => {
            storage.open();
        }).to.not.throwError();
    });

    describe('write', function() {

        it('writes objects', function(done) {
            storage = createStorage();
            storage.open();

            storage.write({ foo: 'bar' }, done);
        });

        it('writes documents sequentially', function() {
            storage = createStorage();
            storage.open();

            for (let i = 1; i <= 10; i++) {
                expect(storage.write({ foo: 'bar' })).to.be(i);
            }
            expect(storage.index.length).to.be(10);
        });

        it('can write durable', function(done) {
            storage = createStorage({ maxWriteBufferDocuments: 1, syncOnFlush: true });
            storage.open();

            storage.write({ foo: 'bar' }, () => {
                let fileContent = fs.readFileSync('test/data/storage', 'utf8');
                expect(fileContent).to.contain(JSON.stringify({ foo: 'bar' }));
                done();
            });
        });

        it('can write durable with a sync interval', function(done) {
            storage = createStorage({ syncInterval: 5 });
            storage.open();

            storage.write({ foo: 'bar' }, () => {
                expect(storage.syncScheduler.callbacks.length).to.be(0);
                let fileContent = fs.readFileSync('test/data/storage', 'utf8');
                expect(fileContent).to.contain(JSON.stringify({ foo: 'bar' }));
                done();
            });
        });

        it('syncs all changed partitions and new directories in one shared run', function(done) {
            storage = createStorage({ syncInterval: 1000, partitioner: (document) => document.stream });
            storage.open();
            let fsyncCalls = 0;
            const originalFsync = fsSync.fsyncSync;
            fsSync.fsyncSync = (fd) => { fsyncCalls++; return originalFsync(fd); };
            const acknowledged = [];
            for (let i = 0; i < 10; i++) {
                storage.write({ stream: 'stream-' + i }, () => acknowledged.push(i));
                storage.write({ stream: 'stream-' + i });
            }
            // The partitions flush their write buffers on the next tick
            setImmediate(() => {
                try {
                    expect(fsyncCalls).to.be(0);
                    storage.syncScheduler.run();
                    // 10 partitions, the new primary index file and one shared directory sync; index entries are only synced by a checkpoint
                    expect(fsyncCalls).to.be(12);
                    expect(acknowledged).to.eql([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
                    done();
                } catch (e) {
                    done(e);
                } finally {
                    fsSync.fsyncSync = originalFsync;
                }
            });
        });

        it('acknowledges pending writes on close', function() {
            storage = createStorage({ syncInterval: 1000 });
            storage.open();
            let acknowledged = false;
            storage.write({ foo: 'bar' }, () => (acknowledged = true));
            storage.close();
            expect(acknowledged).to.be(true);
        });

        it('ignores the sync interval when syncOnFlush is set', function() {
            storage = createStorage({ syncInterval: 1000, syncOnFlush: true });
            storage.open();
            expect(storage.syncScheduler.immediate).to.be(true);
            expect(storage.syncScheduler.interval).to.be(0);
            expect(storage.getPartition('').syncScheduler).to.be(storage.syncScheduler);
        });

        it('throws on an invalid sync interval', function() {
            expect(() => createStorage({ syncInterval: -1 })).to.throwError(/syncInterval/);
            expect(() => createStorage({ syncInterval: 1.5 })).to.throwError(/syncInterval/);
        });

        it('rejects a document that would start beyond 4 GiB of its partition without writing it', function() {
            storage = createStorage();
            storage.open();
            storage.write({ foo: 'bar' });
            const partition = storage.getPartition('');
            const size = partition.size;
            partition.size = 2 ** 32;

            expect(() => storage.write({ foo: 'baz' })).to.throwError(/Partition .* is full/);
            partition.size = size;
            expect(storage.index.length).to.be(1);
            expect(partition.size).to.be(size);
        });

        it('rejects a document when the index can hold no further entries', function() {
            storage = createStorage();
            storage.open();
            storage.write({ foo: 'bar' });
            const partitionSize = storage.getPartition('').size;
            Object.defineProperty(storage.index, 'length', { value: 0xFFFFFFFF, configurable: true });

            expect(() => storage.write({ foo: 'baz' })).to.throwError(/Storage is full/);
            delete storage.index.length;
            expect(storage.index.length).to.be(1);
            expect(storage.getPartition('').size).to.be(partitionSize);
        });

        it('reopens partition if partition was closed', function() {
            storage = createStorage();
            storage.open();

            const part = storage.getPartition('');
            part.close();
            expect(() => storage.write({ foo: 'bar' })).to.not.throwError();
            expect(storage.index.length).to.be(1);
        });

        it('can partition writes', function(done) {
            storage = createStorage({ partitioner: (doc, number) => 'part-' + ((number-1) % 4) });
            storage.open();

            for (let i = 1; i <= 4; i++) {
                storage.write({ foo: 'bar' }, i === 4 ? () => {
                    expect(fs.existsSync('test/data/storage.part-0')).to.be(true);
                    expect(fs.existsSync('test/data/storage.part-1')).to.be(true);
                    expect(fs.existsSync('test/data/storage.part-2')).to.be(true);
                    expect(fs.existsSync('test/data/storage.part-3')).to.be(true);
                    done();
                } : undefined);
            }
        });

        it('can open secondary indexes lazily', function() {
            storage = createStorage();
            const index = storage.ensureIndex('foo', { type: 'foo' });
            storage.close();

            expect(index.isOpen()).to.be(false);
            for (let i = 1; i <= 10; i++) {
                storage.write({ type: (i % 3) ? 'bar' : 'foo' });
            }
            expect(index.isOpen()).to.be(true);
        });

    });

    describe('partition id collisions', function() {

        // Both names hash to the same 32-bit partition id, independent of the storage name.
        const first = 'product-5829';
        const second = 'account-8444';

        function partitionerFor(doc) {
            return doc.partition;
        }

        it('stores colliding partitions in separate files', function() {
            storage = createStorage({ partitioner: partitionerFor });
            storage.open();

            storage.write({ partition: first, foo: 1 });
            storage.write({ partition: second, foo: 2 });

            expect(storage.read(1)).to.eql({ partition: first, foo: 1 });
            expect(storage.read(2)).to.eql({ partition: second, foo: 2 });
            storage.close();

            expect(fs.existsSync(path.join(dataDirectory, 'storage.' + first))).to.be(true);
            expect(fs.existsSync(path.join(dataDirectory, 'storage.' + second))).to.be(false);
            expect(fs.existsSync(path.join(dataDirectory, 'storage.' + second + '~1'))).to.be(true);
        });

        it('resolves colliding partitions to the same files after reopening', function(done) {
            storage = createStorage({ partitioner: partitionerFor });
            storage.open();
            storage.write({ partition: first, foo: 1 });
            storage.write({ partition: second, foo: 2 });
            storage.close();

            storage = createStorage({ partitioner: partitionerFor });
            storage.once('opened', () => {
                storage.write({ partition: second, foo: 3 });
                storage.write({ partition: first, foo: 4 });
                storage.close();

                const files = fs.readdirSync(dataDirectory).filter(file => file.startsWith('storage.') && !file.endsWith('.lock') && !file.endsWith('.index'));
                expect(files.sort()).to.eql(['storage.' + second + '~1', 'storage.' + first].sort());

                const reader = createReader();
                reader.once('opened', () => {
                    expect(reader.read(1)).to.eql({ partition: first, foo: 1 });
                    expect(reader.read(2)).to.eql({ partition: second, foo: 2 });
                    expect(reader.read(3)).to.eql({ partition: second, foo: 3 });
                    expect(reader.read(4)).to.eql({ partition: first, foo: 4 });
                    done();
                });
                reader.open();
            });
            storage.open();
        });

        it('keeps documents readable that were written into a colliding partition before', function(done) {
            // Simulates a store written by an older version, where the second partition shared the first one's file.
            storage = createStorage({ partitioner: (doc) => doc.partition === second ? first : doc.partition });
            storage.open();
            storage.write({ partition: first, foo: 1 });
            storage.write({ partition: second, foo: 2 });
            storage.close();

            storage = createStorage({ partitioner: partitionerFor });
            storage.once('opened', () => {
                storage.write({ partition: second, foo: 3 });
                expect(storage.read(1)).to.eql({ partition: first, foo: 1 });
                expect(storage.read(2)).to.eql({ partition: second, foo: 2 });
                expect(storage.read(3)).to.eql({ partition: second, foo: 3 });
                expect(fs.existsSync(path.join(dataDirectory, 'storage.' + second + '~1'))).to.be(true);
                done();
            });
            storage.open();
        });

        it('passes the partition name to the metadata function for a probed partition', function() {
            storage = createStorage({ partitioner: partitionerFor, metadata: (name) => ({ name }) });
            storage.open();
            const seen = [];
            storage.preCommit((document, partitionMetadata) => seen.push(partitionMetadata.name));

            storage.write({ partition: first });
            storage.write({ partition: second });

            expect(seen).to.eql([first, second]);
        });

        it('rejects new partition names that end in a probe suffix', function() {
            storage = createStorage({ partitioner: partitionerFor });
            storage.open();

            expect(() => storage.write({ partition: 'foo~1' })).to.throwError(/reserved/);
            expect(storage.write({ partition: 'foo~bar' })).to.be(1);
        });

    });

    describe('length', function() {

        it('returns the amount of documents in the storage', function(done) {
            storage = createStorage();
            storage.open(() => {
                for (let i = 1; i <= 10; i++) {
                    storage.write({ foo: 'bar' });
                    expect(storage.length).to.be(i);
                }
                storage.close();
                storage.open(() => {
                    expect(storage.length).to.be(10);
                    done();
                });
            });
        });

    });

    describe('read', function() {

        it('returns false when trying to read out of bounds', function() {
            storage = createStorage();
            storage.open();

            storage.write({ foo: 'bar' });
            expect(storage.read(2)).to.be(false);
        });

        it('can read back written documents', function() {
            storage = createStorage();
            storage.open();

            storage.write({ foo: 'bar' });
            expect(storage.read(1)).to.eql({ foo: 'bar' });

            storage.close();
            storage.open();

            expect(storage.read(1)).to.eql({ foo: 'bar' });
        });

        it('can read back random documents', function() {
            storage = createStorage();
            storage.open();

            for (let i = 1; i <= 10; i++) {
                storage.write({ foo: i });
            }

            expect(storage.read(5)).to.eql({ foo: 5 });

            storage.close();
            storage.open();

            expect(storage.read(5)).to.eql({ foo: 5 });
        });

        it('can read back from partitioned storage', function(done) {
            storage = createStorage({ partitioner: (doc, number) => 'part-' + ((number-1) % 4) });
            storage.open();

            for (let i = 1; i <= 8; i++) {
                storage.write({ foo: i });
            }

            for (let i = 1; i <= 8; i++) {
                expect(storage.read(i)).to.eql({ foo: i });
            }

            storage.close();
            storage.open();

            for (let i = 1; i <= 8; i++) {
                expect(storage.read(i)).to.eql({ foo: i });
            }

            storage.close();
            storage = createStorage();
            storage.once('opened', () => {
                for (let i = 1; i <= 8; i++) {
                    expect(storage.read(i)).to.eql({ foo: i });
                }
                done();
            });
            storage.open();
        });

        it('can read with using secondary index', function() {
            storage = createStorage();
            storage.open();
            let odd = storage.ensureIndex('odd', (doc) => (doc.foo % 2) === 1);

            for (let i = 1; i <= 10; i++) {
                storage.write({ foo: i });
            }

            expect(storage.read(3, odd)).to.eql({ foo: 5 });

            storage.close();
            storage.open();

            expect(storage.read(3, odd)).to.eql({ foo: 5 });
        });

        it('can open secondary indexes lazily', function() {
            storage = createStorage();
            const index = storage.ensureIndex('foo', { type: 'foo' });
            for (let i = 1; i <= 10; i++) {
                storage.write({ type: (i % 3) ? 'bar' : 'foo' });
            }
            storage.close();

            expect(index.isOpen()).to.be(false);
            storage.read(1, index);
            expect(index.isOpen()).to.be(true);
        });

        it('works with arbitrarily sized documents', function(done) {
            storage = createStorage({ writeBufferSize: 1024 });
            storage.open();

            for (let i = 1; i <= 10; i++) {
                storage.write({ foo: i, pad: ' '.repeat(storage.partitionConfig.writeBufferSize * i / 12) });
            }

            storage.close();
            storage = createStorage();
            storage.once('opened', () => {
                for (let i = 1; i <= 8; i++) {
                    expect(storage.read(i).foo).to.eql(i);
                }
                done();
            });
            storage.open();
        });

    });

    describe('readRange', function() {

        it('can read full range', function() {
            storage = createStorage();
            storage.open();

            for (let i = 1; i <= 10; i++) {
                storage.write({ foo: i });
            }
            storage.close();
            storage.open();

            let documents = storage.readRange(1);
            let i = 1;
            for (let doc of documents) {
                expect(doc).to.eql({ foo: i++ });
            }
            expect(i).to.be(11);
        });

        it('can read full range in reverse', function() {
            storage = createStorage();
            storage.open();

            for (let i = 1; i <= 20; i++) {
                storage.write({ foo: i });
            }
            storage.close();
            storage.open();

            let i = 20;
            let documents = storage.readRange(i, 1);
            for (let doc of documents) {
                expect(doc).to.eql({ foo: i-- });
            }
            expect(i).to.be(0);
        });

        it('reads all items in reverse when range length is a multiple of batch size', function() {
            // 12 items: sequence 12, 1 (step 11) → old code yielded 2..12 then exited,
            // missing item 1.  Regression test for the >= readUntil boundary fix.
            storage = createStorage();
            storage.open();

            for (let i = 1; i <= 12; i++) {
                storage.write({ foo: i });
            }
            storage.close();
            storage.open();

            let i = 12;
            let documents = storage.readRange(i, 1);
            for (let doc of documents) {
                expect(doc).to.eql({ foo: i-- });
            }
            expect(i).to.be(0);
        });

        it('can read a sub range', function() {
            storage = createStorage();
            storage.open();

            for (let i = 1; i <= 10; i++) {
                storage.write({ foo: i });
            }
            storage.close();
            storage.open();

            let documents = storage.readRange(4, 6);
            let i = 4;
            for (let doc of documents) {
                expect(doc).to.eql({ foo: i++ });
            }
            expect(i).to.be(7);
        });

        it('can read a range from end', function() {
            storage = createStorage();
            storage.open();

            for (let i = 1; i <= 10; i++) {
                storage.write({ foo: i });
            }
            storage.close();
            storage.open();

            let documents = storage.readRange(-4);
            let i = 7;
            for (let doc of documents) {
                expect(doc).to.eql({ foo: i++ });
            }
            expect(i).to.be(11);
        });

        it('can read a range until a position from end', function() {
            storage = createStorage();
            storage.open();

            for (let i = 1; i <= 10; i++) {
                storage.write({ foo: i });
            }
            storage.close();
            storage.open();

            let documents = storage.readRange(1, -4);   // readRange(1, 7)
            let i = 1;
            for (let doc of documents) {
                expect(doc).to.eql({ foo: i++ });
            }
            expect(i).to.be(8);
        });

        it('can read a range from secondary index', function() {
            storage = createStorage();
            storage.open();
            let odd = storage.ensureIndex('odd', (doc) => (doc.foo % 2) === 1);

            for (let i = 1; i <= 10; i++) {
                storage.write({ foo: i });
            }
            storage.close();
            storage.open();

            let documents = storage.readRange(1, 3, odd);
            let i = 1;
            for (let doc of documents) {
                expect(doc).to.eql({ foo: i });
                i += 2;
            }
            expect(i).to.be(7);
        });

        it('throws on invalid range', function() {
            storage = createStorage();
            storage.open();

            for (let i = 1; i <= 10; i++) {
                storage.write({ foo: i });
            }
            storage.close();
            storage.open();

            expect(() => storage.readRange(0).next()).to.throwError();
            expect(() => storage.readRange(11).next()).to.throwError();
            expect(() => storage.readRange(1, 14).next()).to.throwError();
        });

        it('can open secondary indexes lazily', function() {
            storage = createStorage();
            const index = storage.ensureIndex('foo', { type: 'foo' });
            for (let i = 1; i <= 10; i++) {
                storage.write({ type: (i % 3) ? 'bar' : 'foo' });
            }
            storage.close();

            expect(index.isOpen()).to.be(false);
            Array.from(storage.readRange(1, 2, index));
            expect(index.isOpen()).to.be(true);
        });

        it('iterates partitions in sequenceNumber order when index is false', function() {
            storage = createStorage({ partitioner: (doc, number) => 'part-' + ((number - 1) % 3) });
            storage.open();

            for (let i = 1; i <= 9; i++) {
                storage.write({ foo: i });
            }
            storage.close();
            storage.open();

            const documents = Array.from(storage.readRange(1, -1, false));
            expect(documents.length).to.be(9);
            for (let i = 0; i < 9; i++) {
                expect(documents[i]).to.eql({ foo: i + 1 });
            }
        });

        it('iterates partitions in reverse sequenceNumber order when index is false', function() {
            storage = createStorage({ partitioner: (doc, number) => 'part-' + ((number - 1) % 3) });
            storage.open();

            for (let i = 1; i <= 9; i++) {
                storage.write({ foo: i });
            }
            storage.close();
            storage.open();

            const documents = Array.from(storage.readRange(9, 1, false));
            expect(documents.length).to.be(9);
            for (let i = 0; i < 9; i++) {
                expect(documents[i]).to.eql({ foo: 9 - i });
            }
        });

        it('iterates partitions in sequenceNumber order for a sub-range when index is false', function() {
            storage = createStorage({ partitioner: (doc, number) => 'part-' + ((number - 1) % 3) });
            storage.open();

            for (let i = 1; i <= 9; i++) {
                storage.write({ foo: i });
            }
            storage.close();
            storage.open();

            const documents = Array.from(storage.readRange(3, 7, false));
            expect(documents.length).to.be(5);
            for (let i = 0; i < 5; i++) {
                expect(documents[i]).to.eql({ foo: i + 3 });
            }
        });

        it('forEachDocument with noIndex calls callback with document, sequenceNumber and position', function() {
            storage = createStorage({ partitioner: (doc, number) => 'part-' + ((number - 1) % 3) });
            storage.open();

            for (let i = 1; i <= 6; i++) {
                storage.write({ foo: i });
            }
            storage.close();
            storage.open();

            const entries = [];
            storage.forEachDocument((document, entryInfo) => entries.push({ document, ...entryInfo }), true);
            expect(entries.length).to.be(6);
            for (let i = 0; i < 6; i++) {
                expect(entries[i].document).to.eql({ foo: i + 1 });
                expect(entries[i].number).to.be(i);
                expect(typeof entries[i].position).to.be('number');
            }
        });

    });

    describe('ensureIndex', function() {

        it('creates non-existing indexes', function() {
            storage = createStorage();
            storage.open();

            storage.ensureIndex('foo', () => true);
            expect(fs.existsSync('test/data/storage.foo.index')).to.be(true);
        });

        it('returns global index for `_all`', function() {
            storage = createStorage();
            const index = storage.ensureIndex('_all');
            expect(index).to.be(storage.index);
        })

        it('can be called multiple times', function() {
            storage = createStorage();
            storage.open();

            const index1 = storage.ensureIndex('foo', () => true);
            const index2 = storage.ensureIndex('foo', () => true);
            expect(index1).to.be(index2);
        });

        it('throws when calling for non-existing index without matcher', function() {
            storage = createStorage();
            storage.open();

            expect(() => storage.ensureIndex('foo')).to.throwError(/matcher/);
        });

        it('indexes documents by function matcher', function() {
            storage = createStorage();
            storage.open();
            let index = storage.ensureIndex('foo', (doc) => doc.type === 'Foo');
            storage.write({type: 'Bar'});
            storage.write({type: 'Foo'});
            storage.write({type: 'Baz'});
            expect(index.length).to.be(1);
        });

        it('indexes documents by property object matcher', function() {
            storage = createStorage();
            storage.open();
            let index = storage.ensureIndex('foo', { type: 'Foo' });
            storage.write({type: 'Bar'});
            storage.write({type: 'Foo'});
            storage.write({type: 'Baz'});
            expect(index.length).to.be(1);
        });

        it('indexes documents by property object matcher ignoring undefined properties', function(done) {
            storage = createStorage();
            storage.open();
            storage.write({type: 'Bar', other: '1'});
            storage.write({type: 'Foo', other: '2'});
            storage.write({type: 'Baz', other: '3'}, () => {
                let index = storage.ensureIndex('foo', {type: 'Foo', other: undefined});

                expect(index.length).to.be(1);
                done();
            });
        });

        it('reopens existing indexes', function() {
            storage = createStorage();
            storage.open();
            let index = storage.ensureIndex('foo', () => true);
            storage.write({foo: 'bar'});
            expect(index.length).to.be(1);
            storage.close();

            storage = createStorage();
            storage.open();

            index = storage.ensureIndex('foo', () => true);
            expect(index.length).to.be(1);
        });

        it('restores matcher from existing index', function() {
            storage = createStorage();
            storage.open();
            let index = storage.ensureIndex('foo', (doc) => doc.type === 'Foo');
            storage.write({type: 'Foo'});
            expect(index.length).to.be(1);
            storage.close();

            storage = createStorage();
            storage.open();

            index = storage.ensureIndex('foo');
            storage.write({type: 'Foo'});
            expect(index.length).to.be(2);
        });

        it('throws when hmac does not validate matcher from existing index', function() {
            storage = createStorage({ hmacSecret: 'foo' });
            storage.open();
            storage.ensureIndex('foo-hmac', (doc) => doc.type === 'Foo');
            storage.close();

            storage = createStorage({ hmacSecret: 'bar' });
            storage.open();

            expect(() => storage.ensureIndex('foo-hmac', (doc) => doc.type === 'Foo')).to.throwError();
        });

        it('throws when reopening with different matcher', function() {
            storage = createStorage();
            storage.open();
            storage.ensureIndex('foo-matcher', () => true);
            storage.close();

            storage = createStorage();
            storage.open();

            expect(() => storage.ensureIndex('foo-matcher', (doc) => doc.type === 'Foo')).to.throwError();
        });

        it('does not create an index when filling it fails', function() {
            storage = createStorage();
            storage.open();
            storage.write({type: 'Foo'});

            const originalAdd = Index.prototype.add;
            Index.prototype.add = () => { throw new Error('Failure'); };
            try {
                storage.ensureIndex('foo-new', (doc) => doc.type === 'Foo');
            } catch (e) {}
            expect(fs.existsSync('test/data/storage.foo-new.index')).to.be(false);
            Index.prototype.add = originalAdd;
        });

    });

    describe('openIndex', function() {

        it('throws on non-existing indexes', function () {
            storage = createStorage();
            storage.open();

            expect(() => storage.openIndex('foo')).to.throwError(/does not exist/);
        });

        it('throws when hmac does not validate matcher from existing index', function () {
            storage = createStorage({ hmacSecret: 'foo'});
            storage.open();
            storage.ensureIndex('foo', (doc) => doc.type === 'Foo');
            storage.close();

            storage = createStorage({ hmacSecret: 'bar'});
            storage.open();
            expect(() => storage.openIndex('foo')).to.throwError(/HMAC/);
        });

        it('opens existing indexes', function () {
            storage = createStorage();
            storage.open();
            storage.ensureIndex('foo', (doc) => doc.type === 'Foo');
            storage.write({type: 'Foo'});
            storage.close();

            storage = createStorage();
            storage.open();
            const index = storage.openIndex('foo');
            expect(index.length).to.be(1);
        });

        it('reuses cached readonly indexes', function () {
            const index = new Index('storage.foo.closed.index', { dataDirectory });
            expect(index.isOpen()).to.be(true);
            index.close();
            expect(fs.existsSync(path.join(dataDirectory, 'storage.foo.closed.index'))).to.be(true);

            storage = createStorage();
            storage.open();

            const first = storage.openReadonlyIndex('foo.closed');
            const second = storage.openReadonlyIndex('foo.closed');

            expect(first).to.be(second);
            expect(first.isOpen()).to.be(true);
            expect(second.isOpen()).to.be(true);
            storage.close();
            expect(first.isOpen()).to.be(false);
            storage.open();
            const third = storage.openReadonlyIndex('foo.closed');
            expect(third).to.not.be(first);
            expect(third.isOpen()).to.be(true);
        });

    });

    describe('truncate', function() {

        it('does nothing if truncating after the current position', function() {
            storage = createStorage();
            storage.open();

            for (let i = 1; i <= 10; i++) {
                storage.write({ foo: i });
            }
            storage.close();
            storage.open();

            storage.truncate(12);

            expect(storage.length).to.be(10);
        });

        it('correctly truncates to empty', function() {
            storage = createStorage();
            storage.open();

            for (let i = 1; i <= 10; i++) {
                storage.write({ foo: i });
            }
            storage.close();
            storage.open();

            storage.truncate(0);

            expect(storage.length).to.be(0);
        });

        it('truncates after the given document number', function() {
            storage = createStorage();
            storage.open();

            for (let i = 1; i <= 10; i++) {
                storage.write({ foo: i });
            }
            storage.close();
            storage.open();

            storage.truncate(6);

            expect(storage.length).to.be(6);

            let documents = storage.readRange(1);
            let i = 1;
            for (let doc of documents) {
                expect(doc).to.eql({ foo: i++ });
            }
            expect(i).to.be(7);
        });

        it('truncates using a negative document number relative to end', function() {
            storage = createStorage();
            storage.open();

            for (let i = 1; i <= 10; i++) {
                storage.write({ foo: i });
            }
            storage.close();
            storage.open();

            storage.truncate(-4); // keep all but last 4: positions 1..6

            expect(storage.length).to.be(6);
            expect(storage.read(6)).to.eql({ foo: 6 });
        });

        it('truncates after the given document number on each partition', function() {
            storage = createStorage({
                partitioner: (doc, number) => 'part-' + (parseInt((number - 1) / 4) % 4)
            });
            storage.open();

            for (let i = 1; i <= 10; i++) {
                storage.write({foo: i});
            }

            storage.close();
            storage.open();

            storage.truncate(6);

            expect(storage.length).to.be(6);

            let documents = storage.readRange(1);
            let i = 1;
            for (let doc of documents) {
                expect(doc).to.eql({ foo: i++ });
            }
            expect(i).to.be(7);
        });

        it('truncates secondary indexes correctly', function(done) {
            storage = createStorage();
            storage.open();
            storage.once('opened', () => {
                let index = storage.ensureIndex('foobar', (doc) => doc.foo % 2 === 0);

                for (let i = 1; i <= 10; i++) {
                    storage.write({foo: i});
                }
                storage.close();
                storage.open();  // scan already done → opens synchronously, indexes also opened

                storage.truncate(6);

                expect(storage.length).to.be(6);
                // Secondary indexes are not eagerly re-opened on open(); open explicitly before use.
                index.open();
                expect(index.length).to.be(3);

                let documents = storage.readRange(1, -1, index);
                let i = 2;
                for (let doc of documents) {
                    expect(doc).to.eql({ foo: i });
                    i += 2;
                }
                expect(i).to.be(8);
                done();
            });
        });

        it('keeps truncated secondary indexes closed', function() {
            storage = createStorage();
            storage.open();
            let index = storage.ensureIndex('foobar', (doc) => doc.foo % 2 === 0);

            for (let i = 1; i <= 10; i++) {
                storage.write({foo: i});
            }

            storage.close();

            storage.truncate(6);

            expect(index.isOpen()).to.be(false);
            index.open();
            expect(index.length).to.be(3);
        });

        it('repairs stale secondary index when opened after a primary index truncation', function() {
            // Simulate the case where checkTornWrites() truncated the primary index before
            // secondary indexes were loaded (e.g. after LOCK_RECLAIM on an unclean shutdown).
            storage = createStorage();
            storage.open();
            // Write 10 documents and ensure a secondary index (matches even-numbered foo)
            const totalDocuments = 10;
            const truncateAt = 6; // simulated truncation point
            const expectedSecondaryCount = Math.floor(truncateAt / 2); // even numbers in 1..truncateAt
            storage.ensureIndex('foobar', (doc) => doc.foo % 2 === 0);
            for (let i = 1; i <= totalDocuments; i++) {
                storage.write({foo: i});
            }
            storage.flush();
            storage.close();

            // Re-open and truncate primary index directly (simulating checkTornWrites running
            // before secondary indexes are loaded)
            storage = createStorage();
            storage.open();
            storage.index.truncate(truncateAt); // truncate primary index without going through full truncate()
            // Close without touching secondary index on disk
            storage.index.flush();
            storage.close();

            // Re-open: openIndex() should detect the stale secondary index and repair it
            storage = createStorage();
            storage.open();
            const repairedIndex = storage.openIndex('foobar');
            expect(repairedIndex.length).to.be(expectedSecondaryCount); // only entries 2,4,6 are still valid
        });
    });

    describe('checkTornWrites', function() {

        it('auto-repairs primary index when it is lagging behind partition data', function() {
            storage = createStorage();
            storage.open();

            for (let i = 1; i <= 5; i++) {
                storage.write({ foo: i });
            }
            storage.flush();

            // Simulate: partition was flushed but index was only partially flushed (3 of 5 entries)
            storage.index.truncate(3);
            storage.index.flush();

            storage.checkTornWrites();

            // After auto-repair, all 5 documents should be accessible via primary index.
            expect(storage.index.length).to.be(5);
            for (let i = 1; i <= 5; i++) {
                expect(storage.read(i)).to.eql({ foo: i });
            }
        });

        it('does not reindex when the index is up to date', function() {
            storage = createStorage();
            storage.open();

            for (let i = 1; i <= 5; i++) {
                storage.write({ foo: i });
            }
            storage.flush();

            const lengthBefore = storage.index.length;

            storage.checkTornWrites();

            expect(storage.index.length).to.be(lengthBefore);
        });

        it('does not reindex when torn write is present and index is up to date', function(done) {
            storage = createStorage();
            storage.open();

            for (let i = 1; i <= 5; i++) {
                storage.write({ foo: i });
            }
            storage.flush();
            storage.close();

            // Simulate torn write: truncate partition file to remove last document's footer (8 bytes)
            const partitionName = path.join(dataDirectory, 'storage');
            const fd = fs.openSync(partitionName, 'r+');
            const stat = fs.fstatSync(fd);
            fs.ftruncateSync(fd, stat.size - 8);
            fs.closeSync(fd);

            storage = createStorage();
            storage.once('opened', () => {
                storage.checkTornWrites();

                // Doc5 was torn and removed; index should now have exactly 4 entries.
                expect(storage.index.length).to.be(4);
                done();
            });
            storage.open();
        });

        it('auto-repairs primary index when both torn write and index lag are present', function(done) {
            storage = createStorage();
            storage.open();

            for (let i = 1; i <= 5; i++) {
                storage.write({ foo: i });
            }
            storage.flush();
            storage.close();

            // Simulate torn write on last doc AND a lagging index (only 3 of 5 entries flushed)
            const partitionName = path.join(dataDirectory, 'storage');
            const fd = fs.openSync(partitionName, 'r+');
            const stat = fs.fstatSync(fd);
            fs.ftruncateSync(fd, stat.size - 8); // remove DOCUMENT_FOOTER_SIZE (8) bytes
            fs.closeSync(fd);

            // Re-open and truncate index to 3 to simulate index lag
            storage = createStorage();
            storage.once('opened', () => {
                storage.index.truncate(3);
                storage.index.flush();
                storage.close();

                storage = createStorage();
                storage.once('opened', () => {
                    storage.checkTornWrites();

                    // After torn write removal: doc5 is gone. Auto-repair rebuilds the missing entry
                    // for doc4, leaving the index with 4 entries for docs 1-4.
                    expect(storage.index.length).to.be(4);
                    for (let i = 1; i <= 4; i++) {
                        expect(storage.read(i)).to.eql({ foo: i });
                    }
                    done();
                });
                storage.open();
            });
            storage.open();
        });


        it('removes index entries for documents that never reached the partition', function(done) {
            storage = createStorage();
            storage.open();
            for (let i = 1; i <= 4; i++) {
                storage.write({ foo: i });
            }
            storage.close();
            const partitionName = path.join(dataDirectory, 'storage');
            const sizeBefore = fs.statSync(partitionName).size;

            storage = createStorage();
            storage.once('opened', () => {
                storage.write({ foo: 5 });
                storage.close();
                // The index was written back, but the last document was lost completely: no torn write in the partition
                fs.truncateSync(partitionName, sizeBefore);

                storage = createStorage();
                storage.once('opened', () => {
                    expect(storage.index.length).to.be(5);
                    storage.checkTornWrites();
                    expect(storage.index.length).to.be(4);
                    done();
                });
                storage.open();
            });
            storage.open();
        });
    });

    describe('reindex', function() {

        it('rebuilds primary index from scratch when called with 0', function() {
            storage = createStorage();
            storage.open();

            for (let i = 1; i <= 5; i++) {
                storage.write({ foo: i });
            }
            storage.flush();

            // Simulate index corruption: truncate to empty
            storage.index.truncate(0);
            storage.index.flush();

            storage.reindex(0);

            expect(storage.index.length).to.be(5);
            for (let i = 1; i <= 5; i++) {
                expect(storage.read(i)).to.eql({ foo: i });
            }
        });

        it('rebuilds primary index from a given position', function() {
            storage = createStorage();
            storage.open();

            for (let i = 1; i <= 5; i++) {
                storage.write({ foo: i });
            }
            storage.flush();

            // Simulate partial index loss: truncate to 3 entries
            storage.index.truncate(3);
            storage.index.flush();

            storage.reindex(3);

            expect(storage.index.length).to.be(5);
            for (let i = 1; i <= 5; i++) {
                expect(storage.read(i)).to.eql({ foo: i });
            }
        });

        it('rebuilds primary index across multiple partitions', function() {
            storage = createStorage({ partitioner: (doc, number) => 'part-' + ((number - 1) % 3) });
            storage.open();

            for (let i = 1; i <= 9; i++) {
                storage.write({ foo: i });
            }
            storage.flush();

            storage.index.truncate(4);
            storage.index.flush();

            storage.reindex(4);

            expect(storage.index.length).to.be(9);
            for (let i = 1; i <= 9; i++) {
                expect(storage.read(i)).to.eql({ foo: i });
            }
        });

        it('rebuilds loaded secondary indexes from given position', function() {
            storage = createStorage();
            storage.open();

            storage.ensureIndex('evens', doc => doc.foo % 2 === 0);
            for (let i = 1; i <= 6; i++) {
                storage.write({ foo: i });
            }
            storage.flush();

            // Truncate both primary and secondary indexes to 3 entries
            storage.index.truncate(3);
            storage.index.flush();
            const secIndex = storage.secondaryIndexes['evens'].index;
            secIndex.truncate(1); // keep only entry for foo=2
            secIndex.flush();

            storage.reindex(3);

            // Primary should have all 6 entries
            expect(storage.index.length).to.be(6);
            // Secondary should have entries for foo=2, foo=4, foo=6 (3 total)
            expect(secIndex.length).to.be(3);
            // Verify documents accessible via secondary index
            expect(storage.read(1, secIndex)).to.eql({ foo: 2 });
            expect(storage.read(2, secIndex)).to.eql({ foo: 4 });
            expect(storage.read(3, secIndex)).to.eql({ foo: 6 });
        });

        it('rebuilds all secondary indexes from scratch when called with 0', function() {
            storage = createStorage();
            storage.open();

            storage.ensureIndex('odds', doc => doc.foo % 2 !== 0);
            for (let i = 1; i <= 6; i++) {
                storage.write({ foo: i });
            }
            storage.flush();

            const secIndex = storage.secondaryIndexes['odds'].index;
            secIndex.truncate(0);
            secIndex.flush();
            storage.index.truncate(0);
            storage.index.flush();

            storage.reindex(0);

            expect(storage.index.length).to.be(6);
            expect(secIndex.length).to.be(3); // foo=1, foo=3, foo=5
        });

        it('opens partitions that are not yet open when called directly after open()', function(done) {
            // Session 1: write data and corrupt the index
            storage = createStorage();
            storage.open();
            for (let i = 1; i <= 5; i++) {
                storage.write({ foo: i });
            }
            storage.flush();
            storage.index.truncate(3);
            storage.index.flush();
            storage.close();

            // Session 2: open without writing — partitions are lazily opened, so they are
            // NOT open yet when reindex() is called directly after open()
            storage = createStorage();
            storage.once('opened', () => {
                storage.reindex(3);

                expect(storage.index.length).to.be(5);
                for (let i = 1; i <= 5; i++) {
                    expect(storage.read(i)).to.eql({ foo: i });
                }
                done();
            });
            storage.open();
        });

    });

    describe('open (ready event)', function() {

        it('emits ready event after opening', function(done) {
            storage = createStorage();
            storage.once('opened', done);
            storage.open();
        });

        it('emits ready event after auto-repairing a lagging primary index', function(done) {
            // Simulate a crashed writer: write data, partially flush index, but leave the lock
            // file in place (do NOT call close(), which would remove the lock).
            const crashedStorage = new Storage({ dataDirectory });
            crashedStorage.open();
            for (let i = 1; i <= 5; i++) {
                crashedStorage.write({ foo: i });
            }
            crashedStorage.flush();
            crashedStorage.index.truncate(3);
            crashedStorage.index.flush();
            // Close just the file handles to avoid fd conflicts, but leave the lock file in place
            // so LOCK_RECLAIM knows it needs to run checkTornWrites().
            crashedStorage.index.close();
            crashedStorage.forEachPartition(partition => partition.close());
            // (crashedStorage.locked remains true; lock file on disk is NOT removed)

            // Reopen with LOCK_RECLAIM — detects the orphaned lock, defers checkTornWrites()
            // until the async partition scan completes, then emits 'ready' after repair.
            const repairedStorage = new Storage({ dataDirectory, lock: LOCK_RECLAIM });
            refs.push(repairedStorage);
            repairedStorage.once('opened', () => {
                // Index should be fully repaired by the time 'ready' fires
                expect(repairedStorage.index.length).to.be(5);
                done();
            });
            repairedStorage.open();
            // Prevent afterEach from trying to remove the now-gone lock file
            crashedStorage.storageLock.held = false;
        });

        it('adds new documents to the secondary indexes found on open before anybody opens them', function(done) {
            storage = createStorage();
            storage.open();
            storage.ensureIndex('foo', { type: 'foo' });
            storage.write({ type: 'foo' });
            storage.close();
            storage = createStorage();
            storage.once('opened', () => {
                storage.write({ type: 'foo' });
                storage.write({ type: 'bar' });
                expect(storage.openIndex('foo').length).to.be(2);
                done();
            });
            storage.open();
        });

        function checkpointed(storage) {
            return new Promise((resolve, reject) => storage.checkpoint(error => error ? reject(error) : resolve()));
        }

        it('rebuilds the index entries after the last checkpoint, also of secondary indexes nobody opened', async function() {
            const crashedStorage = new Storage({ dataDirectory });
            crashedStorage.open();
            const index = crashedStorage.ensureIndex('foo', { type: 'foo' });
            for (let i = 1; i <= 3; i++) {
                crashedStorage.write({ type: 'foo', i });
            }
            await checkpointed(crashedStorage);
            expect(crashedStorage.storageLock.readCheckpoint()).to.be(3);
            for (let i = 4; i <= 5; i++) {
                crashedStorage.write({ type: 'foo', i });
            }
            crashedStorage.flush();
            // Simulate a power loss that kept the primary index, but lost the secondary entries after the checkpoint
            index.truncate(3);
            index.close();
            crashedStorage.index.close();
            crashedStorage.forEachPartition(partition => partition.close());

            const repairedStorage = new Storage({ dataDirectory, lock: LOCK_RECLAIM });
            refs.push(repairedStorage);
            const opened = new Promise(resolve => repairedStorage.once('opened', resolve));
            repairedStorage.open();
            crashedStorage.storageLock.held = false;
            await opened;
            expect(repairedStorage.openIndex('foo').length).to.be(5);
            // The rebuilt entries are only on disk with the next checkpoint
            expect(repairedStorage.storageLock.readCheckpoint()).to.be(3);
            await checkpointed(repairedStorage);
            expect(repairedStorage.storageLock.readCheckpoint()).to.be(5);
        });

        it('records a checkpoint every checkpointInterval', function(done) {
            storage = createStorage({ checkpointInterval: 10 });
            storage.open(() => {
                storage.write({ foo: 'bar' });
                const recorded = setInterval(() => {
                    if (storage.storageLock.readCheckpoint() === 1) {
                        clearInterval(recorded);
                        done();
                    }
                }, 5);
            });
        });

        it('records a checkpoint only on open with checkpointInterval 0', function(done) {
            storage = createStorage({ checkpointInterval: 0 });
            storage.open(() => {
                expect(storage.checkpointTimer).to.be(undefined);
                done();
            });
        });

        it('rejects an invalid checkpointInterval', function() {
            expect(() => createStorage({ checkpointInterval: -1 })).to.throwError(/checkpointInterval/);
            expect(() => createStorage({ checkpointInterval: 1.5 })).to.throwError(/checkpointInterval/);
        });

        it('records the checkpoint only after the changed indexes were synced', function(done) {
            storage = createStorage();
            storage.open();
            storage.ensureIndex('foo', { type: 'foo' });
            storage.write({ type: 'foo' });
            storage.write({ type: 'bar' });
            const synced = spyOnSyncs();
            const indexSyncs = () => synced.map(fileName => path.basename(fileName));
            const finish = error => {
                synced.restore();
                done(error);
            };
            storage.checkpoint(error => {
                if (error) return finish(error);
                expect(indexSyncs().sort()).to.eql(['storage.foo.index', 'storage.index']);
                expect(storage.storageLock.readCheckpoint()).to.be(2);
                expect(storage.index.modified).to.be(false);
                synced.length = 0;
                storage.checkpoint(error => {
                    // Nothing changed since, but the checkpoint file itself is written synchronously
                    if (!error) expect(synced).to.eql([]);
                    finish(error);
                });
            });
        });

        it('emits a failed checkpoint as error without a callback', function(done) {
            storage = createStorage();
            storage.open(() => {
                storage.write({ foo: 'bar' });
                storage.storageLock.writeCheckpoint = () => { throw new Error('disk full'); };
                storage.once('error', error => {
                    expect(error.message).to.be('disk full');
                    done();
                });
                storage.checkpoint();
            });
        });

        it('records no checkpoint when the storage was closed while the indexes were synced', function(done) {
            storage = createStorage();
            storage.open();
            storage.write({ foo: 'bar' });
            const lockDirectory = storage.storageLock.directory;
            storage.checkpoint(error => {
                expect(error).to.be(null);
                expect(fs.existsSync(lockDirectory)).to.be(false);
                done();
            });
            storage.close();
        });

        it('lowers the checkpoint when the storage is truncated or reindexed before it', async function() {
            storage = createStorage();
            await new Promise(resolve => storage.open(resolve));
            for (let i = 1; i <= 5; i++) {
                storage.write({ foo: i });
            }
            await checkpointed(storage);
            expect(storage.storageLock.readCheckpoint()).to.be(5);
            storage.truncate(3);
            expect(storage.storageLock.readCheckpoint()).to.be(3);
            storage.reindex(2);
            expect(storage.storageLock.readCheckpoint()).to.be(2);
            storage.truncate(4);
            expect(storage.storageLock.readCheckpoint()).to.be(2);
        });

        it('records no checkpoint when the storage was truncated while the indexes were synced', function(done) {
            storage = createStorage();
            storage.open(() => {
                for (let i = 1; i <= 5; i++) {
                    storage.write({ foo: i });
                }
                storage.checkpoint(error => {
                    expect(error).to.be(null);
                    expect(storage.storageLock.readCheckpoint()).to.be(0);
                    done();
                });
                storage.truncate(3);
                storage.write({ foo: 'rewritten' });
            });
        });

        it('syncs the indexes changed since the last checkpoint on close, even when one was deleted', function() {
            storage = createStorage({ syncInterval: 1000 });
            storage.open();
            storage.ensureIndex('foo', { type: 'foo' });
            storage.ensureIndex('bar', { type: 'bar' });
            storage.write({ type: 'foo' });
            storage.write({ type: 'bar' });
            storage.flush();
            // Sync the new files, so that only the changed indexes are left for close
            storage.syncScheduler.run();
            storage.openIndex('bar').modified = false;
            const fooIndex = storage.openIndex('foo');
            fooIndex.close();
            fsSync.unlinkSync(fooIndex.fileName);
            const synced = [];
            const originalSync = FileHandlePool.prototype.sync;
            FileHandlePool.prototype.sync = function(target, callback) {
                if (!callback) synced.push(path.basename(target.fileName));
                return originalSync.call(this, target, callback);
            };
            try {
                storage.close();
            } finally {
                FileHandlePool.prototype.sync = originalSync;
            }
            expect(synced).to.contain('storage.index');
            expect(synced).not.to.contain('storage.bar.index');
            expect(synced).to.contain('storage.foo.index');
            expect(storage.locked).to.be(false);
        });

        it('does not sync the indexes on close without a sync configuration', function() {
            storage = createStorage();
            storage.open();
            storage.write({ type: 'foo' });
            const synced = [];
            const originalSync = FileHandlePool.prototype.sync;
            FileHandlePool.prototype.sync = function(target, callback) {
                if (!callback) synced.push(path.basename(target.fileName));
                return originalSync.call(this, target, callback);
            };
            try {
                storage.close();
            } finally {
                FileHandlePool.prototype.sync = originalSync;
            }
            expect(synced).not.to.contain('storage.index');
        });

    });

    describe('matches', function() {

        it('returns true if no matcher specified', function() {
            expect(matches({ foo: 'bar' })).to.be(true);
        });

        it('returns false if no document specified', function() {
            expect(matches()).to.be(false);
        });

        it('works with object matchers', function() {
            expect(matches({ foo: 'foo', bar: { baz: 'baz', quux: 'quux' } }, { foo: 'foo', bar: { baz: 'baz' } })).to.be(true);
            expect(matches({ foo: 'foo', bar: { baz: 'baz2', quux: 'quux' } }, { foo: 'foo', bar: { baz: 'baz' } })).to.be(false);
        });

        it('works with function matchers', function() {
            expect(matches({ foo: 'foo', bar: { baz: 'baz', quux: 'quux' } }, (doc) => doc.foo === 'foo')).to.be(true);
            expect(matches({ foo: 'foo2', bar: { baz: 'baz', quux: 'quux' } }, (doc) => doc.foo === 'foo')).to.be(false);
        });

    });

    describe('forEachDocument', function() {

        it('does nothing when called on empty storage', function(done) {
            storage = createStorage();
            storage.open();

            storage.forEachDocument((doc) => expect(this).to.be(false));
            setTimeout(done, 1);
        });

    });

    it('works with compression applied in serializer', function() {
        const dictionary = Buffer.from('"metadata":{"committedAt":,"commitId":,"commitVersion":,"streamVersion":{"stream":"Event-0f0da93d-260a-4ffd-94a0-126bd67ee8ff","payload":{"type":,"metadata":{"occuredAt":');
        storage = createStorage({ serializer: {
            serialize: (doc) => {
                return zlib.deflateRawSync(Buffer.from(JSON.stringify(doc)), { dictionary }).toString('binary');
                //return lz4.encode(Buffer.from(JSON.stringify(doc))).toString('binary');
            },
            deserialize: (string) => {
                return JSON.parse(zlib.inflateRawSync(Buffer.from(string, 'binary'), { dictionary }).toString());
                //return JSON.parse(lz4.decode(Buffer.from(string, 'binary')));
            }
        }});
        storage.open();

        const doc = {"stream":"Event-0f0da93d-260a-4ffd-94a0-126bd67ee8ff","payload":{"type":"DomainEvent","payload":{"type":"EventCreated","payload":{"eventIdentifier":"0f0da93d-260a-4ffd-94a0-126bd67ee8ff","name":"testi"}},"metadata":{"occuredAt":1482764928713,"aggregateId":"0f0da93d-260a-4ffd-94a0-126bd67ee8ff","version":0,"type":"EventCreated","correlationId":"9242b72b-03a0-4078-ae62-f37af7cb1b39"}},"metadata":{"committedAt":1482764928715,"commitId":1,"commitVersion":0,"streamVersion":0}};
        storage.write(doc);
        storage.write(doc);
        expect(storage.read(1)).to.be.eql(doc);
        expect(storage.read(2)).to.be.eql(doc);
    });

    describe('concurrency', function() {

        it('allows multiple writers to different partitions', function () {
            // t.b.d. - only possible if there is no storage global index
        });

        it('allows only a single writer', function(){
            let storage2 = createStorage();
            storage2.open();
            expect(() => {
                storage = createStorage();
                storage.open();
            }).to.throwError(e => e instanceof StorageLockedError);
            storage2.close();
        });

        function leaveLock(storageInstance, owner) {
            fs.mkdirSync(storageInstance.lockFile);
            if (owner) {
                const pidNamespace = (() => { try { return fs.readlinkSync('/proc/self/ns/pid'); } catch (e) { return null; } })();
                fs.writeFileSync(path.join(storageInstance.lockFile, 'owner.lock'), JSON.stringify(Object.assign({
                    hostname: os.hostname(), pidNamespace, lockedAt: new Date().toISOString()
                }, owner)));
            }
        }

        function deadPid() {
            return spawnSync(process.execPath, ['-e', '']).pid;
        }

        it('records the lock owner', function() {
            storage = createStorage();
            storage.open();
            const owner = storage.readLockOwner();
            expect(owner.pid).to.be(process.pid);
            expect(owner.hostname).to.be(os.hostname());
            expect(owner.lockedAt).to.be.a('string');
        });

        it('reclaims the lock of a process that is gone and repairs the storage', function(done) {
            const crashedStorage = createStorage();
            crashedStorage.open();
            for (let i = 1; i <= 5; i++) {
                crashedStorage.write({ foo: i });
            }
            crashedStorage.flush();
            crashedStorage.index.truncate(3);
            crashedStorage.index.flush();
            crashedStorage.close();
            leaveLock(crashedStorage, { pid: deadPid() });

            storage = createStorage();
            storage.once('opened', () => {
                expect(storage.index.length).to.be(5);
                expect(storage.readLockOwner().pid).to.be(process.pid);
                done();
            });
            storage.open();
        });

        it('does not treat lock files as partitions', function(done) {
            storage = createStorage();
            storage.open();
            storage.write({ foo: 'bar' });
            storage.flush();
            const reader = createReader();
            expect(reader.storageFilesFilter('storage.lock')).to.be(false);
            expect(reader.storageFilesFilter('storage.lock/owner.lock')).to.be(false);
            reader.open();
            reader.once('opened', () => {
                const partitionNames = [];
                reader.forEachPartition(partition => partitionNames.push(partition.name));
                expect(partitionNames).to.eql(['storage']);
                done();
            });
        });

        it('releases write lock after closing', function(){
            const storage2 = createStorage();
            storage2.open();
            storage2.close();
            expect(() => {
                storage = createStorage();
                storage.open();
            }).to.not.throwError();
        });

        it('allows multiple readers for one storage', function () {
            storage = createStorage();
            storage.open();
            for (let i = 1; i <= 10; i++) {
                storage.write({foo: i});
            }
            storage.flush();

            let reader1 = createReader();
            reader1.open();
            expect(reader1.length).to.be(storage.length);

            let reader2 = createReader();
            reader2.open();
            expect(reader2.length).to.be(storage.length);

            reader1.close();
            reader2.close();
        });

    });

    describe('ReadOnly', function(){

        it('triggers event when writer appends', function(done){
            storage = createStorage({ syncOnFlush: true });
            storage.open();
            for (let i = 1; i <= 10; i++) {
                storage.write({foo: i});
            }
            storage.flush();

            let reader = createReader();
            reader.open();
            reader.on('wrote', (doc, entry, position) => {
                expect(entry.number).to.be(11);
                expect(position).to.be(11);
                expect(doc).to.eql({foo: 11});
            });
            reader.on('index-add', (name, position, doc) => {
                expect(name).to.be('_all');
                expect(position).to.be(11);
                expect(doc).to.eql({foo: 11});
                reader.close();
                done();
            });
            expect(reader.length).to.be(storage.length);

            storage.write({ foo: 11 });
            storage.flush();
        });

        it('delivers runtime appends to many new partitions without crashing', function(done){
            // on Windows a long write streak can lead to losing file watch events, so we check for robustness against that
            const RACE_CONDITION_WRITES = 100;
            const RACE_CONDITION_TIMEOUT_MS = 1800;
            storage = createStorage({
                syncOnFlush: true,
                indexOptions: { flushDelay: 0 },
                partitioner: (document) => document.type
            });
            storage.open();

            let received = 0;
            const timer = setTimeout(() => {
                reader.close();
                done(new Error(`Timeout while waiting for ${RACE_CONDITION_WRITES} appends, got ${received}`));
            }, RACE_CONDITION_TIMEOUT_MS);

            let reader = createReader();
            reader.open();
            reader.on('error', (error) => {
                clearTimeout(timer);
                reader.close();
                done(error);
            });
            reader.on('wrote', (doc, entry) => {
                received++;
                expect(doc).to.eql({ foo: entry.number, type: `p-${entry.number}` });
                expect(entry.partition in reader.partitions).to.be(true);
                if (received === RACE_CONDITION_WRITES) {
                    clearTimeout(timer);
                    reader.close();
                    done();
                }
            });

            for (let i = 1; i <= RACE_CONDITION_WRITES; i++) {
                storage.write({ foo: i, type: `p-${i}` });
            }
            storage.flush();
        });

        it('updates secondary indexes when writer appends', function(done){
            storage = createStorage({ syncOnFlush: true });
            storage.open();
            storage.ensureIndex('foo', doc => doc.type === 'foo');
            for (let i = 1; i <= 10; i++) {
                storage.write({foo: i, type: i % 2 ? 'foo' : 'bar'});
            }
            storage.flush();

            let reader = createReader();
            reader.open();
            reader.openIndex('foo');
            reader.on('index-add', (name, position, doc) => {
                if (name === '_all') {
                    return;
                }
                expect(name).to.be('foo');
                expect(position).to.be(6);
                expect(doc).to.eql({foo: 11, type: 'foo'});
                reader.close();
                done();
            });
            expect(reader.length).to.be(storage.length);

            storage.write({ foo: 11, type: 'foo' });
            storage.flush();
        });

        it('triggers event when writer truncates', function(done){
            storage = createStorage({ syncOnFlush: true });
            storage.open();
            for (let i = 1; i <= 10; i++) {
                storage.write({foo: i});
            }
            storage.flush();

            let reader = createReader();
            reader.open();
            reader.on('truncate', (prevLength, newLength) => {
                expect(prevLength).to.be(10);
                expect(newLength).to.be(4);
                reader.close();
                done();
            });
            expect(reader.length).to.be(storage.length);

            storage.truncate(4);
        });

        it('does not trigger truncate for secondary indexes', function(done){
            storage = createStorage({ syncOnFlush: true });
            storage.open();
            storage.ensureIndex('foo', doc => doc.type === 'foo');
            for (let i = 1; i <= 10; i++) {
                storage.write({foo: i, type: i > 5 ? 'foo' : 'bar'});
            }
            storage.flush();

            let reader = createReader();
            reader.open();
            reader.on('truncate', (prevLength, newLength) => {
                expect(prevLength).to.be(10);
                expect(newLength).to.be(4);
                setTimeout(() => {
                    reader.close();
                    done();
                }, 5);
            });
            expect(reader.length).to.be(storage.length);

            storage.truncate(4);
        });

        it('recognizes new indexes created by writer', function(done){
            storage = createStorage({ syncOnFlush: true, partitioner:  (document, number) => document.type });
            storage.open();

            let reader = createReader();
            reader.open();
            reader.once('index-created', (name) => {
                expect(name).to.be('one');
                expect(reader.secondaryIndexes[name]).to.be(undefined);
                reader.close();
                done();
            });

            storage.ensureIndex('one', doc => doc.type === 'one');
            storage.flush();
        });

        it('recognizes new indexes created in different directory by writer', function(done){
            storage = createStorage({ indexDirectory: dataDirectory + '/indexes', syncOnFlush: true, partitioner:  (document, number) => document.type });
            storage.open();

            let reader = createReader( { indexDirectory: dataDirectory + '/indexes' });
            reader.open();
            reader.once('index-created', (name) => {
                expect(name).to.be('one');
                expect(reader.secondaryIndexes[name]).to.be(undefined);
                reader.close();
                done();
            });

            storage.ensureIndex('one', doc => doc.type === 'one');
            storage.flush();
        });

        it('ignores new indexes created by other storage', function(done){
            storage = createStorage();
            storage.open();
            storage.close();

            storage = new Storage('other-storage', { dataDirectory, syncOnFlush: true, partitioner:  (document, number) => document.type });
            storage.open();

            let reader = createReader();
            reader.open();
            reader.on('index-created', (name) => {
                expect(this).to.be(false);
                reader.close();
            });

            storage.write({ foo: 1, type: 'one' });
            storage.ensureIndex('one', doc => doc.type === 'one');
            storage.flush();
            setTimeout(() => {
                reader.close();
                done();
            }, 5);
        });

        it('recognizes new partitions created by writer', function(done){
            storage = createStorage({ syncOnFlush: true, partitioner:  (document, number) => document.type });
            storage.open();

            let reader = createReader();
            reader.open();
            reader.on('partition-created', (id) => {
                expect(reader.getPartition(id).name.substr(-3)).to.be('one');
                reader.close();
                done();
            });

            storage.write({ foo: 1, type: 'one' });
            storage.flush();
        });

        it('ignores new partitions created by other storage', function(done){
            storage = createStorage();
            storage.open();
            storage.close();

            storage = new Storage('other-storage', { dataDirectory, syncOnFlush: true, partitioner:  (document, number) => document.type });
            storage.open();

            let reader = createReader();
            reader.open();
            reader.on('partition-created', (name) => {
                expect(this).to.be(false);
                reader.close();
            });

            storage.write({ foo: 1, type: 'one' });
            storage.flush();
            setTimeout(() => {
                reader.close();
                done();
            }, 5);
        });

        it('delivers a runtime append into a not-yet-registered partition without crashing', function(done){
            // Reproduces the race where the index 'append' watch event arrives before the
            // partition-creation watch event has registered the new partition. We simulate the
            // pending partition-creation event by disabling the storage-file watch path, forcing
            // the index-append path to register the partition on demand.
            storage = createStorage({ syncOnFlush: true, partitioner: (document) => document.type });
            storage.open();

            let reader = createReader();
            reader.onStorageFileChanged = () => {};
            reader.open();
            reader.on('wrote', (doc, entry, position) => {
                expect(doc).to.eql({ foo: 1, type: 'one' });
                expect(entry.partition in reader.partitions).to.be(true);
                reader.close();
                done();
            });

            storage.write({ foo: 1, type: 'one' });
            storage.flush();
        });

        it('emits appends in index order when an earlier one waits for its partition', function(done){
            storage = createStorage({ syncOnFlush: true, partitioner: (document) => document.type });
            storage.open();
            storage.write({ foo: 1, type: 'known' });
            storage.flush();

            let reader = createReader();
            reader.onStorageFileChanged = () => {};
            reader.open();
            const positions = [];
            reader.on('index-add', (name, position) => {
                positions.push(position);
                if (positions.length === 3) {
                    reader.close();
                    expect(positions).to.eql([2, 3, 4]);
                    done();
                }
            });

            storage.write({ foo: 2, type: 'new' });
            storage.flush();
            reader.index.onChange();
            storage.write({ foo: 3, type: 'known' });
            storage.write({ foo: 4, type: 'known' });
            storage.flush();
            reader.index.onChange();
        });

        it('waits for the document when its index entry is flushed first', function(done){
            storage = createStorage();
            storage.open();
            storage.write({ foo: 1 });
            storage.flush();

            let reader = createReader();
            reader.open();
            let documentFlushed = false;
            reader.on('index-add', (name, position, doc) => {
                expect(documentFlushed).to.be(true);
                expect(position).to.be(2);
                expect(doc).to.eql({ foo: 2 });
                reader.close();
                done();
            });

            storage.write({ foo: 2 });
            storage.index.flush();
            reader.index.onChange();
            documentFlushed = true;
            storage.flush();
        });

        it('emits the replacement of an entry that was truncated while waiting for its document', function(done){
            storage = createStorage();
            storage.open();
            storage.write({ foo: 1 });
            storage.flush();

            let reader = createReader();
            reader.open();
            const added = [];
            reader.on('index-add', (name, position, doc) => {
                added.push([position, doc.foo]);
                if (added.length === 2) {
                    reader.close();
                    expect(added).to.eql([[1, 'replaced'], [2, 'new']]);
                    done();
                }
            });

            storage.write({ foo: 2 });
            storage.index.flush();
            reader.index.onChange();
            storage.truncate(0);
            reader.index.onChange();
            storage.write({ foo: 'replaced' });
            storage.write({ foo: 'new' });
            storage.flush();
        });

        it('reads a document whose partition watch event is still pending', function(done){
            storage = createStorage();
            storage.open();
            storage.write({ foo: 1 });
            storage.flush();

            let reader = createReader();
            reader.on('opened', () => {
                expect(reader.read(1)).to.eql({ foo: 1 });
                storage.write({ foo: 2 });
                storage.flush();
                reader.index.onChange();

                expect(reader.read(2)).to.eql({ foo: 2 });
                reader.close();
                done();
            });
            reader.open();
        });

        it('can be opened and closed multiple times', function(){
            storage = createStorage();
            storage.open();

            let reader = createReader();
            reader.open();
            expect(reader.open()).to.be(true);
            reader.close();
            reader.close();
        });

        it('partitions are opened only once', function(done){
            storage = createStorage({ syncOnFlush: true, partitioner:  (document, number) => document.type });
            storage.open();

            let reader = createReader();
            reader.open();
            reader.on('partition-created', (id) => {
                const partitionInstance = reader.getPartition(id);
                expect(reader.getPartition(id)).to.be(partitionInstance);
                reader.close();
                done();
            });

            storage.getPartition('');
        });
    });

    describe('preCommit', function() {

        it('calls the hook before writing with the document and partition metadata', function() {
            storage = createStorage({ metadata: { allowedRoles: ['admin'] } });
            storage.open();

            let hookDocument, hookMetadata;
            storage.preCommit((document, partitionMetadata) => {
                hookDocument = document;
                hookMetadata = partitionMetadata;
            });

            storage.write({ foo: 'bar' });

            expect(hookDocument).to.eql({ foo: 'bar' });
            expect(hookMetadata.allowedRoles).to.eql(['admin']);
        });

        it('aborts the write when the hook throws', function() {
            storage = createStorage();
            storage.open();

            storage.preCommit(() => {
                throw new Error('not allowed');
            });

            expect(() => storage.write({ foo: 'bar' })).to.throwError(/not allowed/);
            expect(storage.length).to.be(0);
        });

        it('allows writes when the hook does not throw', function() {
            storage = createStorage({ metadata: { allowedRoles: ['admin'] } });
            storage.open();

            const globalContext = { authorizedRoles: ['admin', 'user'] };
            storage.preCommit((document, partitionMetadata) => {
                if (!partitionMetadata.allowedRoles.some(role => globalContext.authorizedRoles.includes(role))) {
                    throw new Error('Not allowed');
                }
            });

            expect(storage.write({ foo: 'bar' })).to.be(1);
        });

        it('uses per-partition metadata when config.metadata is a function', function() {
            storage = createStorage({
                partitioner: (doc) => doc.type,
                metadata: (partitionName) => ({ allowedRoles: partitionName === 'admin' ? ['admin'] : ['user'] })
            });
            storage.open();

            const calls = [];
            storage.preCommit((document, partitionMetadata) => {
                calls.push({ document, metadata: partitionMetadata });
            });

            storage.write({ foo: 1, type: 'admin' });
            storage.write({ foo: 2, type: 'user' });

            expect(calls.length).to.be(2);
            expect(calls[0].metadata.allowedRoles).to.eql(['admin']);
            expect(calls[1].metadata.allowedRoles).to.eql(['user']);
        });

    });

    describe('preRead', function() {

        it('calls the hook before reading with the position and partition metadata', function() {
            storage = createStorage({ metadata: { allowedRoles: ['admin'] } });
            storage.open();
            storage.write({ foo: 'bar' });

            let hookPosition, hookMetadata;
            storage.preRead((position, partitionMetadata) => {
                hookPosition = position;
                hookMetadata = partitionMetadata;
            });

            const result = storage.read(1);

            expect(result).to.eql({ foo: 'bar' });
            expect(typeof hookPosition).to.be('number');
            expect(hookMetadata.allowedRoles).to.eql(['admin']);
        });

        it('aborts the read when the hook throws', function() {
            storage = createStorage();
            storage.open();
            storage.write({ foo: 'bar' });

            storage.preRead(() => {
                throw new Error('read not allowed');
            });

            expect(() => storage.read(1)).to.throwError(/read not allowed/);
        });

        it('calls the hook for each document in a range read', function() {
            storage = createStorage({ metadata: { allowedRoles: ['user'] } });
            storage.open();

            for (let i = 1; i <= 3; i++) {
                storage.write({ foo: i });
            }

            const hookCalls = [];
            storage.preRead((position, partitionMetadata) => {
                hookCalls.push({ position, metadata: partitionMetadata });
            });

            const docs = Array.from(storage.readRange(1, 3));
            expect(docs.length).to.be(3);
            expect(hookCalls.length).to.be(3);
            expect(hookCalls[0].metadata.allowedRoles).to.eql(['user']);
        });

    });

    describe('matcherProperties (fast discriminant lookup)', function() {

        it('indexes documents into the correct secondary index using the fast path', function() {
            storage = createStorage({ matcherProperties: ['stream'] });
            storage.open();
            const ordersIndex = storage.ensureIndex('orders', { stream: 'orders' });
            const usersIndex  = storage.ensureIndex('users',  { stream: 'users'  });

            for (let i = 1; i <= 4; i++) {
                storage.write({ stream: 'orders', foo: i });
            }
            for (let i = 1; i <= 2; i++) {
                storage.write({ stream: 'users', foo: i });
            }

            expect(ordersIndex.length).to.be(4);
            expect(usersIndex.length).to.be(2);
        });

        it('does not index a document into an index whose stream value does not match', function() {
            storage = createStorage({ matcherProperties: ['stream'] });
            storage.open();
            const ordersIndex = storage.ensureIndex('orders', { stream: 'orders' });

            storage.write({ stream: 'users', foo: 1 });

            expect(ordersIndex.length).to.be(0);
        });

        it('fast path correctly post-filters multi-property matchers', function() {
            storage = createStorage({ matcherProperties: ['stream'] });
            storage.open();
            // Registered under stream='orders' (first discriminant), but also requires type='PlaceOrder'
            const placeOrderIndex = storage.ensureIndex('place-orders', { stream: 'orders', type: 'PlaceOrder' });

            storage.write({ stream: 'orders', type: 'PlaceOrder', foo: 1 });
            storage.write({ stream: 'orders', type: 'CancelOrder', foo: 2 });
            storage.write({ stream: 'users',  type: 'PlaceOrder', foo: 3 });

            expect(placeOrderIndex.length).to.be(1);
        });

        it('supports dot-notation paths for nested properties', function() {
            storage = createStorage({ matcherProperties: ['payload.type'] });
            storage.open();
            const createdIndex = storage.ensureIndex('created', { payload: { type: 'Created' } });

            storage.write({ payload: { type: 'Created' }, foo: 1 });
            storage.write({ payload: { type: 'Updated' }, foo: 2 });

            expect(createdIndex.length).to.be(1);
        });

        it('falls back to full scan when matcherProperties is empty', function() {
            storage = createStorage({ matcherProperties: [] });
            storage.open();
            const fooIndex = storage.ensureIndex('foo', { type: 'Foo' });

            storage.write({ type: 'Foo', foo: 1 });
            storage.write({ type: 'Bar', foo: 2 });

            expect(fooIndex.length).to.be(1);
        });

        it('handles function matchers via the fallback path', function() {
            storage = createStorage({ matcherProperties: ['stream'] });
            storage.open();
            const evenIndex = storage.ensureIndex('even', (doc) => doc.foo % 2 === 0);

            for (let i = 1; i <= 6; i++) {
                storage.write({ stream: 'orders', foo: i });
            }

            expect(evenIndex.length).to.be(3);
        });

        it('handles object matchers without a discriminant property via unclassified path', function() {
            // 'type' is not in matcherProperties here, so it goes into unclassified bucket
            storage = createStorage({ matcherProperties: ['stream'] });
            storage.open();
            const fooIndex = storage.ensureIndex('foo', { type: 'Foo' });

            storage.write({ stream: 'orders', type: 'Foo', foo: 1 });
            storage.write({ stream: 'orders', type: 'Bar', foo: 2 });

            expect(fooIndex.length).to.be(1);
        });

        it('removeSecondaryIndex removes index from write path', function() {
            storage = createStorage({ matcherProperties: ['stream'] });
            storage.open();
            storage.ensureIndex('orders', { stream: 'orders' });

            storage.write({ stream: 'orders', foo: 1 });
            expect(storage.secondaryIndexes['orders'].index.length).to.be(1);

            storage.removeSecondaryIndex('orders');
            expect(storage.secondaryIndexes['orders']).to.be(undefined);
        });

        it('removeSecondaryIndex is a no-op for unknown index names', function() {
            storage = createStorage();
            storage.open();
            expect(() => storage.removeSecondaryIndex('nonexistent')).to.not.throwError();
        });

    });

    describe('file handle pools', function() {

        it('defaults index handle limit to 1024', function() {
            storage = createStorage();
            expect(storage.indexHandlePool.maxOpen).to.be(1024);
        });

        it('closes the LRU partition when the limit is reached', function() {
            // 3 partitions but cap to 2 simultaneous fds
            storage = createStorage({
                partitioner: (doc) => 'p' + doc.p,
                maxOpenPartitions: 2
            });
            storage.open();

            storage.write({ p: 0, foo: 1 });
            storage.write({ p: 1, foo: 2 });
            storage.write({ p: 2, foo: 3 });

            // After 3 writes the LRU pool held at most 2 simultaneous fds.
            const openCount = Object.values(storage.partitions)
                .filter(part => part.hasFileHandle()).length;
            expect(openCount).to.be(2);
            expect(storage.partitionHandlePool.openCount).to.be(2);
        });

        it('can still read from an evicted (closed) partition', function() {
            storage = createStorage({
                partitioner: (doc) => 'p' + doc.p,
                maxOpenPartitions: 1
            });
            storage.open();

            storage.write({ p: 0, foo: 'a' });
            storage.write({ p: 1, foo: 'b' });
            storage.flush();

            // With maxOpenPartitions=1, reading p0 should reopen it (evicting p1 first)
            expect(storage.read(1)).to.eql({ p: 0, foo: 'a' });
            // After reading p0 the LRU pool should hold exactly 1 entry (p0)
            expect(storage.partitionHandlePool.openCount).to.be(1);
            const openAfterP0 = Object.values(storage.partitions).filter(p => p.hasFileHandle());
            expect(openAfterP0.length).to.be(1);

            expect(storage.read(2)).to.eql({ p: 1, foo: 'b' });
            // After reading p1, p1 is now MRU and only p1 should be open
            expect(storage.partitionHandlePool.openCount).to.be(1);
            const openAfterP1 = Object.values(storage.partitions).filter(p => p.hasFileHandle());
            expect(openAfterP1.length).to.be(1);
        });

        it('setting maxOpenPartitions to 0 disables the limit', function() {
            storage = createStorage({
                partitioner: (doc) => 'p' + doc.p,
                maxOpenPartitions: 0
            });
            storage.open();

            for (let i = 0; i < 5; i++) {
                storage.write({ p: i, foo: i });
            }

            const openCount = Object.values(storage.partitions)
                .filter(part => part.hasFileHandle()).length;
            expect(openCount).to.be(5);
        });

        it('reopens an evicted secondary index handle on demand', function() {
            storage = createStorage({ maxOpenIndexes: 1 });
            storage.open();

            const foo = storage.ensureIndex('foo', doc => doc.type === 'foo');
            const bar = storage.ensureIndex('bar', doc => doc.type === 'bar');

            storage.write({ type: 'foo', foo: 1 });
            storage.write({ type: 'foo', foo: 2 });
            storage.write({ type: 'bar', foo: 3 });
            storage.flush();

            foo.close();
            bar.close();
            foo.open();
            bar.open();

            expect(storage.indexHandlePool.openCount).to.be(1);
            expect(foo.isOpen()).to.be(true);
            expect(bar.isOpen()).to.be(true);
            expect(foo.hasFileHandle()).to.be(false);
            expect(bar.hasFileHandle()).to.be(true);

            expect(storage.read(1, foo)).to.eql({ type: 'foo', foo: 1 });
            expect(storage.indexHandlePool.openCount).to.be(1);
            expect(foo.hasFileHandle()).to.be(true);
            expect(bar.hasFileHandle()).to.be(false);
        });

    });

});
