// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using System.Runtime.InteropServices;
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
    /// F2's one-scan pass (frontier 12-02, rg #149514): a store's cold pass walks its window once, and per record asks JudgeNewest (move it cold?)
    /// or CarryIfNewest (keep it hot?). Both run the walk lookup compaction runs. A record with a newer record of its own key, or whose key has no
    /// index entry, goes nowhere; a newer write to a DIFFERENT key on the same tag does not make it stale; and JudgeNewest never reads the device.
    /// </summary>
    [TestFixture]
    internal class AOneScanPassJudgesAndCarriesOnlyTheNewestTests : TestBase
    {
        private TsavoriteKV<StructStoreFunctions, StructAllocator> store;
        private ClientSession<KeyStruct, InputStruct, OutputStruct, Empty, QuietFunctions, StructStoreFunctions, StructAllocator> session;
        private BasicContext<KeyStruct, InputStruct, OutputStruct, Empty, QuietFunctions, StructStoreFunctions, StructAllocator> bContext;
        private IDevice log;

        [SetUp]
        public void Setup()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "onescan.log"), deleteOnClose: true);
            store = new(new KVSettings { IndexSize = 1L << 13, LogDevice = log, PageSize = MinKvLogPageSize, LogMemorySize = 1L << 20, SegmentSize = 1L << 22 }
                , StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance)
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
            session = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, QuietFunctions>(new QuietFunctions());
            bContext = session.BasicContext;
        }

        [TearDown]
        public void TearDown()
        {
            session?.Dispose(); session = null;
            store?.Dispose(); store = null;
            log?.Dispose(); log = null;
            OnTearDown();
        }

        private static KeyStruct Key(long i) => new() { kfield1 = 1_000 + i, kfield2 = 2_000 + i };

        private long Write(KeyStruct key, long v)
        {
            var value = new ValueStruct { vfield1 = v, vfield2 = -v };
            var at = store.Log.TailAddress;
            _ = bContext.Upsert(key, SpanByte.FromPinnedVariable(ref value), Empty.Default);
            return at;
        }

        private (bool Found, long V) Read(KeyStruct key)
        {
            InputStruct input = default;
            OutputStruct output = default;
            var status = bContext.Read(key, ref input, ref output, Empty.Default);
            if (status.IsPending)
            {
                _ = bContext.CompletePendingWithOutputs(out var outputs, wait: true);
                (status, output) = GetSinglePendingResult(outputs);
            }
            return (status.Found, output.value.vfield1);
        }

        private static bool IsKey(ReadOnlySpan<byte> recordKey, KeyStruct key) => recordKey.SequenceEqual(MemoryMarshal.AsBytes(new ReadOnlySpan<KeyStruct>(in key)));

        // The pass's own loop: one scan; the record of the key at the address is judged, or carried, where the scan holds it.
        private (NewestVerdict Verdict, bool Carried) AtRecord(KeyStruct key, long address, bool carry)
        {
            using var iter = store.Log.Scan(store.Log.BeginAddress, store.Log.TailAddress);
            while (iter.GetNext())
            {
                if (iter.CurrentAddress != address || !IsKey(iter.Key, key)) continue;
                var source = iter as ISourceLogRecord;
                if (!carry) return (bContext.JudgeNewest(in source, iter.CurrentAddress, iter.NextAddress), false);
                var tail = store.Log.TailAddress;
                var status = bContext.CarryIfNewest(in source, iter.CurrentAddress, iter.NextAddress);
                if (status.IsPending) _ = bContext.CompletePending(wait: true);
                return (default, store.Log.TailAddress > tail);
            }
            Assert.Fail($"CONTROL: the scan met the record at {address}");
            return default;
        }

        // A key on the same tag and bucket as the given one: its tag search finds that key's entry.
        private KeyStruct KeyOnTheSameTagAs(KeyStruct of)
        {
            HashEntryInfo mine = new(store.storeFunctions.GetKeyHashCode64(of));
            ClassicAssert.IsTrue(store.FindTag(ref mine), "CONTROL: the key has a tag");
            for (long i = 1; i < 200_000_000; i++)
            {
                var other = Key(1_000_000 + i);
                HashEntryInfo theirs = new(store.storeFunctions.GetKeyHashCode64(other));
                if (theirs.tag == mine.tag && store.FindTag(ref theirs) && theirs.Address == mine.Address) return other;
            }
            Assert.Fail("no key on the same tag in the range searched");
            return default;
        }

        [Test]
        [Category("TsavoriteKV"), Category("Compaction")]
        public void The_newest_record_of_a_key_is_judged_newest_and_carried()
        {
            var key = Key(1);
            var at = Write(key, 11);
            ClassicAssert.AreEqual(NewestVerdict.Newest, AtRecord(key, at, carry: false).Verdict);
            ClassicAssert.IsTrue(AtRecord(key, at, carry: true).Carried, "carried to the tail");
            ClassicAssert.AreEqual((true, 11L), Read(key));
        }

        [Test]
        [Category("TsavoriteKV"), Category("Compaction")]
        public void A_record_with_a_newer_record_of_its_key_is_superseded_and_not_carried()
        {
            var key = Key(2);
            var old = Write(key, 21);
            store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);   // else the rewrite updates the record in place: no newer record
            ClassicAssert.AreNotEqual(old, Write(key, 22), "CONTROL: the rewrite appended a record of its own");
            ClassicAssert.AreEqual(NewestVerdict.Superseded, AtRecord(key, old, carry: false).Verdict);
            ClassicAssert.IsFalse(AtRecord(key, old, carry: true).Carried, "the older record is not carried over the newer");
            ClassicAssert.AreEqual((true, 22L), Read(key), "the newer value still answers");
        }

        [Test]
        [Category("TsavoriteKV"), Category("Compaction")]
        public void A_record_whose_key_has_no_tag_is_untagged_and_not_carried()
        {
            var key = Key(3);
            var at = Write(key, 31);
            HashEntryInfo hei = new(store.storeFunctions.GetKeyHashCode64(key));
            ClassicAssert.IsTrue(store.FindTag(ref hei), "CONTROL: the key had a tag");
            ClassicAssert.IsTrue(hei.TryElide(), "the tag is removed, as a delete that need not keep its tombstone leaves it");
            ClassicAssert.AreEqual(NewestVerdict.Untagged, AtRecord(key, at, carry: false).Verdict);
            ClassicAssert.IsFalse(AtRecord(key, at, carry: true).Carried, "carrying would re-tag it and answer a deleted value");
            ClassicAssert.IsFalse(Read(key).Found, "the key stays unreachable");
        }

        [Test]
        [Category("TsavoriteKV"), Category("Compaction")]
        public void A_newer_write_to_another_key_on_the_same_tag_leaves_the_record_newest()
        {
            var key = Key(4);
            var at = Write(key, 41);
            var neighbour = KeyOnTheSameTagAs(key);
            _ = Write(neighbour, 99);
            ClassicAssert.AreEqual(NewestVerdict.Newest, AtRecord(key, at, carry: false).Verdict, "the chain head moved, but not for this key");
            ClassicAssert.IsTrue(AtRecord(key, at, carry: true).Carried);
            ClassicAssert.AreEqual((true, 41L), Read(key));
            ClassicAssert.AreEqual((true, 99L), Read(neighbour));
        }

        // The pass's bytes form: the scan handed the record out as bytes, and the carry runs after the scan let go of the epoch.
        private bool CarriedFromBytes(KeyStruct key, long address, long v)
        {
            var value = new ValueStruct { vfield1 = v, vfield2 = -v };
            var tail = store.Log.TailAddress;
            var status = bContext.CarryIfNewest(key, MemoryMarshal.AsBytes(MemoryMarshal.CreateReadOnlySpan(ref value, 1)), tombstone: false, address);
            if (status.IsPending) _ = bContext.CompletePending(wait: true);
            return store.Log.TailAddress > tail;
        }

        [Test]
        [Category("TsavoriteKV"), Category("Compaction")]
        public void From_bytes_only_the_newest_tagged_record_is_carried()
        {
            var newest = Key(6);
            var at = Write(newest, 61);
            ClassicAssert.IsTrue(CarriedFromBytes(newest, at, 61), "the newest record is carried");
            ClassicAssert.AreEqual((true, 61L), Read(newest));

            var superseded = Key(7);
            var old = Write(superseded, 71);
            store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
            ClassicAssert.AreNotEqual(old, Write(superseded, 72), "CONTROL: the rewrite appended a record of its own");
            ClassicAssert.IsFalse(CarriedFromBytes(superseded, old, 71), "an older record is not carried over its key's newer one");
            ClassicAssert.AreEqual((true, 72L), Read(superseded));

            var untagged = Key(8);
            var gone = Write(untagged, 81);
            HashEntryInfo hei = new(store.storeFunctions.GetKeyHashCode64(untagged));
            ClassicAssert.IsTrue(store.FindTag(ref hei) && hei.TryElide(), "CONTROL: the tag is removed");
            ClassicAssert.IsFalse(CarriedFromBytes(untagged, gone, 81), "an untagged key is not re-tagged by a carry");
            ClassicAssert.IsFalse(Read(untagged).Found);
        }

        [Test]
        [Category("TsavoriteKV"), Category("Compaction")]
        public void A_walk_that_would_leave_memory_is_judged_unsure_and_reads_nothing()
        {
            var key = Key(5);
            var at = Write(key, 51);
            var neighbour = KeyOnTheSameTagAs(key);
            _ = Write(neighbour, 52);
            store.Log.FlushAndEvict(wait: true);   // the chain head (the neighbour's record) is now on the device
            var unsure = store.JudgedUnsure;
            ClassicAssert.AreEqual(NewestVerdict.Unsure, AtRecord(key, at, carry: false).Verdict);
            ClassicAssert.AreEqual(1, store.JudgedUnsure - unsure, "counted");
            ClassicAssert.IsTrue(AtRecord(key, at, carry: true).Carried, "the carry reads the chain and finds no newer record of this key");
            ClassicAssert.AreEqual((true, 51L), Read(key));
        }
    }
}
