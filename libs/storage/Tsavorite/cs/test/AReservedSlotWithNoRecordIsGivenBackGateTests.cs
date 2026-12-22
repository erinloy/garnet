// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Garnet.test;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test
{
    using StructAllocator = SpanByteAllocator<StoreFunctions<KeyStruct.Comparer, SpanByteRecordTriggers>>;
    using StructStoreFunctions = StoreFunctions<KeyStruct.Comparer, SpanByteRecordTriggers>;

    /// <summary>
    /// A write reserves its key's slot (the tag with no address) before it knows whether it writes. One that then declines, as an insert-if-absent of a
    /// key held elsewhere does, left the slot reserved for the life of the index: no scrub or compaction took it, and every count called it a live entry
    /// (Ziltch 12-22: about 5.5M of the router's 9.2M index slots and 5.8M of the mesh's 6.9M held no record). The scrub and the compaction give it back.
    /// A write that still holds the slot retries: its head CAS is refused when the slot is empty, and when another tag has taken it since.
    /// </summary>
    [TestFixture]
    internal class AReservedSlotWithNoRecordIsGivenBackGateTests : TestBase
    {
        private const int Declined = 4000, Kept = 500;

        private TsavoriteKV<StructStoreFunctions, StructAllocator> store;
        private IDevice log;

        /// <summary>The shared Functions asserts a pending read's value against its key; these reads judge their own outputs.</summary>
        private class Quiet : Functions
        {
            public override void ReadCompletionCallback(ref DiskLogRecord diskLogRecord, ref InputStruct input, ref OutputStruct output, Empty ctx, Status status, RecordMetadata recordMetadata) { }
        }

        /// <summary>An update of a key the store does not hold declines, as an insert-if-absent does once a cold tier answers that it holds the key.</summary>
        private sealed class Declines : Quiet
        {
            public override bool NeedInitialUpdate<TKey>(TKey key, ref InputStruct input, ref OutputStruct output, ref RMWInfo rmwInfo) => false;
        }

        [TearDown]
        public void TearDown()
        {
            if (store != null)
                store.tagFoundBeforeReadForTest = null;
            store?.Dispose(); store = null;
            log?.Dispose(); log = null;
            OnTearDown();
        }

        private void Open(long indexSize)
        {
            DeleteDirectory(MethodTestDir, wait: true);
            log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "reserved.log"), deleteOnClose: true);
            store = new(new KVSettings { IndexSize = indexSize, LogDevice = log, PageSize = 1L << 12, LogMemorySize = 1L << 20, SegmentSize = 1L << 22 }
                , StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance)
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
        }

        private static KeyStruct Key(int i) => new() { kfield1 = i, kfield2 = i };

        private static void Write(BasicContext<KeyStruct, InputStruct, OutputStruct, Empty, Quiet, StructStoreFunctions, StructAllocator> context, KeyStruct key, long value)
        {
            var v = new ValueStruct { vfield1 = key.kfield1, vfield2 = value };
            _ = context.Upsert(key, SpanByte.FromPinnedVariable(ref v), Empty.Default);
        }

        private static long Read(BasicContext<KeyStruct, InputStruct, OutputStruct, Empty, Quiet, StructStoreFunctions, StructAllocator> context, KeyStruct key)
        {
            InputStruct input = default;
            OutputStruct output = default;
            return context.Read(key, ref input, ref output).Found ? output.value.vfield2 : -1;
        }

        private void Decline(int from, int count)
        {
            using var session = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Declines>(new Declines());
            InputStruct input = default;
            for (var i = from; i < from + count; i++)
                ClassicAssert.IsTrue(session.BasicContext.RMW(Key(i), ref input).NotFound, $"CONTROL: the update of key {i} declined");
        }

        private (long Entries, long Needed) Count()
        {
            var step = store.CountOverflowReached(0, store.IndexSize);
            ClassicAssert.IsTrue(step.Done && !step.Refused);
            return (step.Entries, step.Needed);
        }

        private unsafe long Reserved()
        {
            long reserved = 0;
            var version = store.resizeInfo.version;
            for (var bucket = 0L; bucket < store.state[version].size; bucket++)
                for (var b = store.state[version].tableAligned + bucket; ;)
                {
                    for (var slot = 0; slot < Constants.kOverflowBucketIndex; slot++)
                    {
                        var entry = new HashBucketEntry { word = b->bucket_entries[slot] };
                        if (entry.word != 0 && !entry.Tentative && entry.Address == LogAddress.kTempInvalidAddress) reserved++;
                    }
                    var next = b->bucket_entries[Constants.kOverflowBucketIndex] & LogAddress.kAddressBitMask;
                    if (next == 0) break;
                    b = (HashBucket*)store.overflowBucketsAllocator.GetPhysicalAddress(next);
                }
            return reserved;
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("Index")]
        public void A_scrub_gives_back_the_slots_of_writes_that_declined()
        {
            Open(1L << 12);
            using var session = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Quiet>(new Quiet());
            for (var i = 0; i < Kept; i++) Write(session.BasicContext, Key(i), i);
            var kept = Count();
            Decline(Kept, Declined);
            var reserved = Reserved();
            ClassicAssert.Greater(reserved, Declined * 3 / 4, "CONTROL: a write that declined leaves its slot reserved, with no record");
            ClassicAssert.AreEqual(kept.Entries, Count().Entries, "a reserved slot is no live entry");
            ClassicAssert.AreEqual(kept.Needed, Count().Needed, "and needs no overflow bucket");

            var step = store.ScrubEntriesBelowBegin(0, store.IndexSize);
            ClassicAssert.AreEqual((reserved, reserved, 0L), (step.Cleared, step.ReservedCleared, step.Lost), "MUTANT (a scrub that leaves a reserved slot alone): it clears none");
            ClassicAssert.AreEqual(0, Reserved());
            ClassicAssert.AreEqual(kept.Entries, step.Standing, "every slot that names a record stands");
            for (var i = 0; i < Kept; i++) ClassicAssert.AreEqual(i, Read(session.BasicContext, Key(i)), $"key {i} reads as before");
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("Index")]
        public async Task A_compaction_carries_no_reserved_slot()
        {
            Open(1L << 12);
            using var session = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Quiet>(new Quiet());
            for (var i = 0; i < Kept; i++) Write(session.BasicContext, Key(i), i);
            Decline(Kept, Declined);
            var (before, needed) = (store.OverflowBucketCount, Count().Needed);
            session.Dispose();

            var compaction = await store.CompactOverflowAsync();
            TestContext.Progress.WriteLine($"{before} overflow buckets, {needed} needed: {compaction}");
            ClassicAssert.IsTrue(compaction.Compacted, compaction.Refusal);
            ClassicAssert.AreEqual(0, Reserved(), "MUTANT (a compaction that keeps a reserved slot): the packed table carries them all");
            ClassicAssert.Less(store.OverflowBucketCount, before / 4, "and the buckets they filled are given back");
            using var after = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Quiet>(new Quiet());
            for (var i = 0; i < Kept; i++) ClassicAssert.AreEqual(i, Read(after.BasicContext, Key(i)), $"key {i} reads as before");
        }

        /// <summary>The race a scrub of reserved slots makes likelier: the slot is emptied under a write that holds it, and another key's tag takes it
        /// before that write reads the slot again. MUTANT (a head CAS that looks at the word alone): it replaces the other tag's entry, and that key is lost.</summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("Index")]
        public unsafe void A_write_whose_slot_another_tag_took_retries_and_takes_nothing_from_it()
        {
            Open(64);   // one bucket, so both tags share it
            using var session = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Quiet>(new Quiet());
            var (mine, theirs) = (Key(1), Key(2));
            var tag = HashBucketEntry.GetTag(store.storeFunctions.GetKeyHashCode64(mine));
            for (var i = 3; HashBucketEntry.GetTag(store.storeFunctions.GetKeyHashCode64(theirs)) == tag; i++) theirs = Key(i);
            Write(session.BasicContext, theirs, 22);
            HashEntryInfo held = new(store.storeFunctions.GetKeyHashCode64(theirs));
            ClassicAssert.IsTrue(store.FindTag(ref held), "CONTROL: the other key is in the index");
            var (heldAt, heldSlot) = ((nint)held.bucket, held.slot);

            var raced = 0;
            store.tagFoundBeforeReadForTest = hei =>
            {
                if (hei.tag != tag || raced++ != 0) return;
                ClassicAssert.AreEqual(LogAddress.kTempInvalidAddress, hei.Address, "CONTROL: the write holds a reserved slot");
                // the scrub empties it, and the other key's entry lands in it
                hei.bucket->bucket_entries[hei.slot] = ((HashBucket*)heldAt)->bucket_entries[heldSlot];
                ((HashBucket*)heldAt)->bucket_entries[heldSlot] = 0;
            };
            Write(session.BasicContext, mine, 11);
            store.tagFoundBeforeReadForTest = null;

            ClassicAssert.AreEqual(22, Read(session.BasicContext, theirs), "the other key stands (MUTANT: its entry was replaced, and the key is lost)");
            ClassicAssert.AreEqual(11, Read(session.BasicContext, mine), "and the write landed under its own tag");
            ClassicAssert.AreEqual(2, raced, "after going round once more");
            ClassicAssert.AreEqual(1, store.ZeroCasRefusals.Upsert, "and the refused CAS is counted");
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("Index")]
        public void Writers_beside_a_scrub_lose_no_key()
        {
            const int Writers = 4, Each = 20000;
            Open(1L << 12);
            using var stop = new CancellationTokenSource();
            long cleared = 0;
            var scrub = Task.Run(() =>
            {
                while (!stop.IsCancellationRequested)
                    for (long at = 0; ;)
                    {
                        var step = store.ScrubEntriesBelowBegin(at, 8);
                        cleared += step.ReservedCleared;
                        if (step.Done) break;
                        at = step.Next;
                    }
            });
            var writers = new Task[Writers];
            for (var w = 0; w < Writers; w++)
            {
                var first = 1 + w * 1_000_000;
                writers[w] = Task.Run(() =>
                {
                    using var session = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Quiet>(new Quiet());
                    using var declines = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Declines>(new Declines());
                    InputStruct input = default;
                    for (var i = first; i < first + Each; i++)
                    {
                        _ = declines.BasicContext.RMW(Key(i + 500_000), ref input);
                        Write(session.BasicContext, Key(i), i);
                    }
                });
            }
            Task.WaitAll(writers);
            stop.Cancel();
            scrub.Wait();
            TestContext.Progress.WriteLine($"{cleared} reserved slots cleared beside {Writers * Each} inserts");
            ClassicAssert.Greater(cleared, Writers * Each / 100, "CONTROL: the scrub took reserved slots while the writers ran");

            using var reader = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Quiet>(new Quiet());
            InputStruct ask = default;
            OutputStruct answer = default;
            var lost = 0;
            for (var w = 0; w < Writers; w++)
                for (var i = 1 + w * 1_000_000; i < 1 + w * 1_000_000 + Each; i++)
                {
                    var status = reader.BasicContext.Read(Key(i), ref ask, ref answer);
                    if (status.IsPending)
                    {
                        _ = reader.BasicContext.CompletePendingWithOutputs(out var outputs, wait: true);
                        (status, answer) = GetSinglePendingResult(outputs);
                    }
                    if (!status.Found || answer.value.vfield2 != i) lost++;
                }
            ClassicAssert.AreEqual(0, lost, "every key written beside the scrub reads back");
        }
    }
}
