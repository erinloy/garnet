// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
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
    /// A conditional copy finds or makes its key's tag, and the live index scrub empties that slot before the copy's head CAS: the tag was reserved
    /// and holds no record yet, or its record lies below the begin address. The CAS is refused, the search again finds no tag, and the retry kept
    /// the entry it had read first, so it lost forever (Ziltch, 2026-12-25: a router's projector stood 14,064 s in one insert and every
    /// session behind it waited). An insert now makes the tag again; a carry, whose record no read can reach any more, ends without a copy.
    /// </summary>
    [TestFixture]
    internal unsafe class ACopyWhoseTagWasClearedEndsGateTests : TestBase
    {
        private TsavoriteKV<StructStoreFunctions, StructAllocator> store;
        private ClientSession<KeyStruct, InputStruct, OutputStruct, Empty, Functions, StructStoreFunctions, StructAllocator> session;
        private IDevice log;

        [SetUp]
        public void Setup()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "clearedtag.log"), deleteOnClose: true);
            // one bucket, so two keys sharing a tag share a chain
            store = new(new KVSettings { IndexSize = 64, LogDevice = log, PageSize = 1L << 16, LogMemorySize = 1L << 20, SegmentSize = 1L << 22 }
                , StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance)
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
            session = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Functions>(new Functions());
        }

        [TearDown]
        public void TearDown()
        {
            if (store != null)
                store.copyBeforeCasForTest = null;
            session?.Dispose(); session = null;
            store?.Dispose(); store = null;
            log?.Dispose(); log = null;
            OnTearDown();
        }

        /// <summary>The router's: a key's first record, its tag reserved and nothing hung from it, and the scrub passes.</summary>
        [Test]
        [Category("TsavoriteKV")]
        public void An_insert_whose_reserved_tag_the_scrub_cleared_makes_it_again_and_lands()
        {
            var (key, other) = KeysOfOneTag();
            Upsert(other, 30);
            store.Log.ShiftBeginAddress(store.Log.TailAddress);
            _ = store.ScrubEntriesBelowBegin(0, 1);
            ClassicAssert.IsFalse(HasTag(key), "CONTROL: the insert starts with no tag, so it reserves one");

            var (status, cleared) = InsertWhileTheScrubPasses(key, 2);
            ClassicAssert.AreEqual(1, cleared, "CONTROL: the scrub took the reserved slot from under the insert");
            ClassicAssert.IsTrue(status.Record.Copied, "the insert landed");
            ClassicAssert.AreEqual(2L, ReadV(key));
        }

        [Test]
        [Category("TsavoriteKV")]
        public void An_insert_whose_tag_named_a_record_below_begin_makes_it_again_and_lands()
        {
            var (key, other) = KeysOfOneTag();
            Upsert(other, 30);
            store.Log.ShiftBeginAddress(store.Log.TailAddress);
            ClassicAssert.IsTrue(HasTag(key), "CONTROL: the tag stands, over a record that was cut");

            var (status, cleared) = InsertWhileTheScrubPasses(key, 2);
            ClassicAssert.AreEqual(1, cleared, "CONTROL: the scrub took the slot from under the insert");
            ClassicAssert.IsTrue(status.Record.Copied, "the insert landed");
            ClassicAssert.AreEqual(2L, ReadV(key));
        }

        /// <summary>The same insert after its search went to the device: it goes on from there with no tag at all.</summary>
        [Test]
        [Category("TsavoriteKV")]
        public void An_insert_whose_tag_was_cleared_while_it_read_the_device_lands()
        {
            var (key, other) = KeysOfOneTag();
            Upsert(other, 30);
            store.Log.FlushAndEvict(wait: true);
            var status = Within10Seconds(() =>
            {
                using var s = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Functions>(new Functions());
                var value = new ValueStruct { vfield1 = 2, vfield2 = 0 };
                var asked = s.BasicContext.ConditionalInsert(key, SpanByte.FromPinnedVariable(ref value), store.Log.BeginAddress);
                ClassicAssert.IsTrue(asked.IsPending, "CONTROL: the shared chain goes on at the device");
                ClearTag(key);
                _ = s.BasicContext.CompletePendingWithOutputs(out var completed, wait: true);
                using (completed)
                    while (completed.Next())
                        asked = completed.Current.Status;
                return asked;
            });
            ClassicAssert.IsTrue(status.Record.Copied, "the insert landed");
            ClassicAssert.AreEqual(2L, ReadV(key));
        }

        /// <summary>A carry makes no tag: a record whose tag is gone is one no read reaches, and a carry of it would bring back a dropped key.</summary>
        [Test]
        [Category("TsavoriteKV")]
        public void A_carry_whose_tag_was_cleared_ends_with_nothing_written()
        {
            var (key, _) = KeysOfOneTag();
            Upsert(key, 1);
            var at = Head(key);
            var before = store.CompactionSourcesWithoutTag;
            var tries = 0;
            store.copyBeforeCasForTest = _ => { if (tries++ == 0) ClearTag(key); };
            var status = Within10Seconds(() =>
            {
                using var s = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Functions>(new Functions());
                var value = new ValueStruct { vfield1 = 1, vfield2 = 0 };
                return s.BasicContext.CarryIfNewest(key, SpanByte.FromPinnedVariable(ref value), tombstone: false, at);
            });
            store.copyBeforeCasForTest = null;
            ClassicAssert.AreEqual(1, tries, "one try, and no second");
            ClassicAssert.IsFalse(status.Record.Copied, "nothing was carried");
            ClassicAssert.IsFalse(HasTag(key), "and no tag was made");
            ClassicAssert.AreEqual(1, store.CompactionSourcesWithoutTag - before, "it is counted");
        }

        private (Status Status, long Cleared) InsertWhileTheScrubPasses(KeyStruct key, int v)
        {
            long cleared = 0;
            var tries = 0;
            store.copyBeforeCasForTest = _ =>
            {
                if (tries++ == 0)
                    cleared = Task.Run(() => store.ScrubEntriesBelowBegin(0, 1).Cleared).GetAwaiter().GetResult();
            };
            var status = Within10Seconds(() =>
            {
                using var s = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Functions>(new Functions());
                var value = new ValueStruct { vfield1 = v, vfield2 = 0 };
                return s.BasicContext.ConditionalInsert(key, SpanByte.FromPinnedVariable(ref value), store.Log.TailAddress);
            });
            store.copyBeforeCasForTest = null;
            ClassicAssert.AreEqual(2, tries, "the second try lands");
            return (status, cleared);
        }

        // A copy that never ends is let go by an exception from the seam, so the store can be closed and the next test runs.
        private Status Within10Seconds(Func<Status> copy)
        {
            var run = Task.Run(copy);
            if (run.Wait(10_000))
                return run.Result;
            store.copyBeforeCasForTest = _ => throw new OperationCanceledException("the gate lets the copy go");
            try { run.Wait(10_000); } catch (AggregateException) { }
            throw new AssertionException("the copy did not end in 10 s (MUTANT: it retries on the slot it read first, which is empty now)");
        }

        private (KeyStruct Key, KeyStruct Other) KeysOfOneTag()
        {
            var key = new KeyStruct { kfield1 = 1, kfield2 = 1 };
            var tag = HashBucketEntry.GetTag(store.storeFunctions.GetKeyHashCode64(key));
            for (var k = 2; ; k++)
            {
                var other = new KeyStruct { kfield1 = k, kfield2 = 1 };
                if (HashBucketEntry.GetTag(store.storeFunctions.GetKeyHashCode64(other)) == tag)
                    return (key, other);
            }
        }

        private bool HasTag(KeyStruct key)
        {
            HashEntryInfo hei = new(store.storeFunctions.GetKeyHashCode64(key));
            return store.FindTag(ref hei);
        }

        private long Head(KeyStruct key)
        {
            HashEntryInfo hei = new(store.storeFunctions.GetKeyHashCode64(key));
            ClassicAssert.IsTrue(store.FindTag(ref hei), "CONTROL: the key's tag is in the index");
            return hei.Address;
        }

        private void ClearTag(KeyStruct key)
        {
            HashEntryInfo hei = new(store.storeFunctions.GetKeyHashCode64(key));
            ClassicAssert.IsTrue(store.FindTag(ref hei), "CONTROL: the key's tag is in the index");
            hei.bucket->bucket_entries[hei.slot] = 0;
        }

        private long ReadV(KeyStruct key)
        {
            InputStruct input = default;
            OutputStruct output = default;
            var status = session.BasicContext.Read(key, ref input, ref output);
            ClassicAssert.IsTrue(status.Found, "the key is found");
            return output.value.vfield1;
        }

        private void Upsert(KeyStruct key, int v)
        {
            var value = new ValueStruct { vfield1 = v, vfield2 = 0 };
            _ = session.BasicContext.Upsert(key, SpanByte.FromPinnedVariable(ref value), Empty.Default);
        }
    }
}
