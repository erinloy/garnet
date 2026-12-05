// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using Garnet.test;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test
{
    using Image = AnIndexImageKeptByItsDirtyChainsEqualsAWholeCopyGateTests.Image;
    using StructAllocator = SpanByteAllocator<StoreFunctions<KeyStruct.Comparer, SpanByteRecordTriggers>>;
    using StructStoreFunctions = StoreFunctions<KeyStruct.Comparer, SpanByteRecordTriggers>;

    /// <summary>
    /// AN INDEX IMAGE KILLED MID-TAKE OPENS AS A TAKE IT HELD (rg 11-20, plan:unit/a-cold-chunk-index-opens-without-reading-its-table, step 2).
    ///
    /// <para>A take writes its changed chains to a redo file, then into the image in place, then the header of its parity. Here a store
    /// takes a whole image, is written to, and takes a partial one that is killed at one step. The image is then opened as a boot would
    /// open it. A kill before the redo is flushed must leave the take before it; a kill after must leave this take. Either way the file
    /// must equal, chain for chain, a whole copy of the table at that take, and its header must name that take. A whole take killed
    /// mid-way must leave no take at all, never a mixed table.</para>
    /// </summary>
    [TestFixture]
    internal class AnIndexImageKilledMidTakeOpensAsATakeItHeldGateTests : TestBase
    {
        private const int Keys = 3_000;

        sealed class Killed(string step) : Exception($"killed at {step}");

        private TsavoriteKV<StructStoreFunctions, StructAllocator> Open(IDevice device)
            => new(new KVSettings { IndexSize = 1L << 12, LogDevice = device, PageSize = 1L << 12, LogMemorySize = 1L << 16, SegmentSize = 1L << 22,
                                    CheckpointDir = MethodTestDir },
                StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance),
                (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));

        private static void Upsert(TsavoriteKV<StructStoreFunctions, StructAllocator> store, int from, int count, int value)
        {
            using var s = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Functions>(new Functions());
            for (var i = from; i < from + count; i++)
            {
                var key = new KeyStruct { kfield1 = i, kfield2 = i + 1 };
                var v = new ValueStruct { vfield1 = value, vfield2 = i };
                _ = s.BasicContext.Upsert(key, SpanByte.FromPinnedVariable(ref v), Empty.Default);
            }
        }

        /// <summary>The whole table as it stands, copied as a whole take copies it.</summary>
        private static Image WholeNow(TsavoriteKV<StructStoreFunctions, StructAllocator> store, int sector)
        {
            var whole = new Image();
            _ = store.CopyWholeTable(whole, sector);
            return whole;
        }

        /// <summary>The chains of the file image that differ from <paramref name="whole"/>.</summary>
        private static List<string> FileDifferences(IndexImageFile file, Image whole)
        {
            var differ = new List<string>();
            Span<long> words = stackalloc long[Constants.kEntriesPerBucket];
            for (long j = 0; j < whole.MainBuckets && differ.Count < 5; j++)
            {
                var offset = (ulong)j * IndexImageFile.BucketBytes;
                for (var depth = 0; ; depth++)
                {
                    var w = whole.Buckets[offset];
                    file.ReadBucket(offset, words);
                    var same = true;
                    for (var e = 0; e < Constants.kEntriesPerBucket; e++)
                        if (words[e] != w[e]) { differ.Add($"chain {j} bucket {depth} slot {e}: file {words[e]:x} whole {w[e]:x}"); same = false; break; }
                    var next = w[Constants.kOverflowBucketIndex] & (long)LogAddress.kAddressBitMask;
                    if (!same || next == 0) break;
                    offset = whole.AlignedMainBytes + (ulong)next * IndexImageFile.BucketBytes;
                }
            }
            return differ;
        }

        [SetUp]
        public void Setup() { DeleteDirectory(MethodTestDir); _ = Directory.CreateDirectory(MethodTestDir); }

        [TearDown]
        public void TearDown() => OnTearDown();

        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public void A_partial_take_killed_at_a_step_opens_as_the_take_before_it_or_as_itself(
            [Values("none", "redo-torn", "redo-flushed", "applied-half", "applied")] string killAt)
        {
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "image.log"));
            using var store = Open(device);
            store.TracksDirtyChains = true;
            var sector = (int)device.SectorSize;
            var path = Path.Join(MethodTestDir, "ht.img");

            Image before, after;
            using (var file = IndexImageFile.Open(path))
            {
                Upsert(store, 0, Keys, 1);
                var first = file.Take(store, store.Log.TailAddress, sector);
                ClassicAssert.IsTrue(first.Whole, "the first take into an empty file is whole");
                before = WholeNow(store, sector);

                Upsert(store, 0, Keys / 3, 2);           // rewrites some chains
                Upsert(store, Keys, Keys / 3, 3);         // and adds keys, so some chains grow overflow buckets
                file.KillAt = step => { if (step == killAt) throw new Killed(step); };
                try
                {
                    var second = file.Take(store, store.Log.TailAddress, sector);
                    ClassicAssert.IsFalse(second.Whole, "the second take patches the first");
                    ClassicAssert.AreEqual("none", killAt, "the kill step was never reached");
                }
                catch (Killed) { }
                after = WholeNow(store, sector);
            }

            using var reopened = IndexImageFile.Open(path);
            var survived = killAt is "none" or "redo-flushed" or "applied-half" or "applied";
            ClassicAssert.IsTrue(reopened.Current.HasValue, "the image names no take");
            ClassicAssert.AreEqual(survived ? 2 : 1, reopened.Current.Value.Take, $"killed at {killAt}: the take the image opened at");
            var differ = FileDifferences(reopened, survived ? after : before);
            ClassicAssert.AreEqual(0, differ.Count, $"killed at {killAt}: chains that differ from the whole copy of that take: " + string.Join("; ", differ));
        }

        /// <summary>mesh broker 12-05: each partial take copied its entries into a redo record, a large-object array every checkpoint
        /// (310 MB in 20 s). The redo is written from the entries in place, and its hash is the one a reader checks over the whole record.</summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public void A_partial_take_copies_no_entry_and_its_redo_hash_is_the_whole_records()
        {
            var rng = new Random(7);
            foreach (var (a, b) in new[] { (0, 0), (112, 0), (112, 72), (112, 72 * 33), (2, 1), (112, 5) })
            {
                var (left, right) = (new byte[a], new byte[b]);
                rng.NextBytes(left); rng.NextBytes(right);
                ClassicAssert.AreEqual(Utility.HashBytes([.. left, .. right]), IndexImageFile.HashOfTwo(left, right), $"hash of {a} + {b} bytes");
            }
            Assert.Throws<ArgumentException>(() => IndexImageFile.HashOfTwo(new byte[3], new byte[2]));

            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "image.log"));
            using var store = Open(device);
            store.TracksDirtyChains = true;
            var sector = (int)device.SectorSize;
            using var file = IndexImageFile.Open(Path.Join(MethodTestDir, "ht.img"));
            Upsert(store, 0, Keys, 1);
            _ = file.Take(store, store.Log.TailAddress, sector);
            Upsert(store, 0, Keys, 2);
            _ = file.Take(store, store.Log.TailAddress, sector);   // warm: the entries buffer has grown to a take of every chain
            Upsert(store, 0, Keys, 3);
            var allocated = GC.GetAllocatedBytesForCurrentThread();
            var take = file.Take(store, store.Log.TailAddress, sector);
            allocated = GC.GetAllocatedBytesForCurrentThread() - allocated;
            ClassicAssert.IsFalse(take.Whole, "CONTROL: a partial take");
            var entries = take.Buckets * IndexImageFile.EntryBytes;
            ClassicAssert.Greater(take.Buckets, 32, "CONTROL: the rewrite marked the chains of every key");
            ClassicAssert.Less(allocated, entries / 2, $"a partial take allocated {allocated:N0} B; its entries alone are over {entries:N0} B");
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public void A_whole_take_killed_before_its_flush_opens_as_no_take([Values("whole-written", "whole-flushed")] string killAt)
        {
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "image.log"));
            using var store = Open(device);
            store.TracksDirtyChains = true;
            var sector = (int)device.SectorSize;
            var path = Path.Join(MethodTestDir, "ht.img");
            using (var file = IndexImageFile.Open(path))
            {
                Upsert(store, 0, Keys, 1);
                _ = file.Take(store, store.Log.TailAddress, sector);
                Upsert(store, 0, Keys / 3, 2);
                store.MarkImageWhole();                 // as after a grow: the next take is whole
                file.KillAt = step => { if (step == killAt) throw new Killed(step); };
                Assert.Throws<Killed>(() => file.Take(store, store.Log.TailAddress, sector));
            }
            using var reopened = IndexImageFile.Open(path);
            ClassicAssert.IsFalse(reopened.Current.HasValue, $"killed at {killAt}: a whole take cut short must leave no take, not a mixed table");
        }
    }
}
