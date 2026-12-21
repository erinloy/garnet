// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.IO;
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
    /// AN INDEX IMAGE TAKE PAST ITS REDO CAP IS WHOLE (SPARK 12-10).
    ///
    /// <para>A partial take writes a redo of 72 B per marked chain, one span written and one array read back. SPARK marked so many
    /// chains between checkpoints that the redo's length passed int and every take threw OverflowException, four in a row, so its
    /// store could not persist. Here the cap is set to 100 chains' worth: 8 writes leave a take partial, writes that mark every chain
    /// make the next take whole, and the kept image still equals a whole copy.</para>
    /// </summary>
    [TestFixture]
    internal class AnIndexImageTakePastItsRedoCapIsWholeGateTests : TestBase
    {
        private const int Chains = 1 << 10;

        [SetUp]
        public void Setup() { DeleteDirectory(MethodTestDir); _ = Directory.CreateDirectory(MethodTestDir); }

        [TearDown]
        public void TearDown() => OnTearDown();

        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public void A_take_that_marked_more_than_its_image_holds_is_whole()
        {
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "image.log"));
            using var store = new TsavoriteKV<StructStoreFunctions, StructAllocator>(
                new KVSettings { IndexSize = Chains * 64L, LogDevice = device, PageSize = 1L << 12, LogMemorySize = 1L << 20, SegmentSize = 1L << 22, CheckpointDir = MethodTestDir },
                StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance),
                (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
            store.TracksDirtyChains = true;
            store.IndexImageMaxRedoBytes = 100 * IndexImageFile.EntryBytes;
            var sector = (int)device.SectorSize;
            using var s = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Functions>(new Functions());

            void Write(int from, int count)
            {
                for (var i = from; i < from + count; i++)
                {
                    var k = new KeyStruct { kfield1 = i, kfield2 = i + 1 };
                    var v = new ValueStruct { vfield1 = i, vfield2 = i };
                    _ = s.BasicContext.Upsert(k, SpanByte.FromPinnedVariable(ref v), Empty.Default);
                }
            }

            var kept = new AnIndexImageKeptByItsDirtyChainsEqualsAWholeCopyGateTests.Image();
            ClassicAssert.IsTrue(store.CopyDirtyChains(kept, sector).Whole, "the first take after arming copies every chain");

            Write(0, 8);
            var few = store.CopyDirtyChains(kept, sector);
            ClassicAssert.IsFalse(few.Whole, $"8 writes marked {few.Chains} chain(s) of {Chains}, yet the take was whole: nothing here would tell a partial take from a whole one");

            Write(1_000, Chains * 16);
            var many = store.CopyDirtyChains(kept, sector);
            ClassicAssert.IsTrue(many.Whole, $"{Chains * 16:N0} writes marked nearly every chain and the take stayed partial ({many.Chains:N0} chains): its redo outgrows the image it patches");
            ClassicAssert.AreEqual(Chains, many.Chains, "a whole take copies every chain");

            var whole = new AnIndexImageKeptByItsDirtyChainsEqualsAWholeCopyGateTests.Image();
            store.MarkImageWhole();
            _ = store.CopyDirtyChains(whole, sector);
            var differ = AnIndexImageKeptByItsDirtyChainsEqualsAWholeCopyGateTests.Differences(kept, whole);
            ClassicAssert.AreEqual(0, differ.Count, "chains stale in the kept image: " + string.Join("; ", differ.GetRange(0, System.Math.Min(5, differ.Count))));
        }

        /// <summary>rg 12-21 (mesh broker): a redo holds one entry per BUCKET, and a chain is its main bucket and all its overflow. The broker's
        /// table of 262,144 main buckets over 23M overflow ones went partial on a chain count, reached the hard cap at 29,826,104 entries and
        /// threw at every partial take (12:02, 12:06, 12:12Z), failing each checkpoint and log budget pass. Here 16 main buckets hold ~40
        /// buckets a chain: 4 writes mark at most 4 chains (288 B by chains, under a 100-entry cap) but ~160 buckets, so the take is whole.
        /// MUTANT (chains counted): partial.</summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public void A_take_whose_few_marked_chains_hold_more_buckets_than_its_cap_is_whole()
        {
            const int Main = 16;
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "chains.log"));
            using var store = new TsavoriteKV<StructStoreFunctions, StructAllocator>(
                new KVSettings { IndexSize = Main * 64L, LogDevice = device, PageSize = 1L << 12, LogMemorySize = 1L << 20, SegmentSize = 1L << 22, CheckpointDir = MethodTestDir },
                StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance),
                (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
            store.TracksDirtyChains = true;
            store.IndexImageMaxRedoBytes = 100 * IndexImageFile.EntryBytes;
            var sector = (int)device.SectorSize;
            using var s = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Functions>(new Functions());
            void Write(int from, int count)
            {
                for (var i = from; i < from + count; i++)
                {
                    var k = new KeyStruct { kfield1 = i, kfield2 = i + 1 };
                    var v = new ValueStruct { vfield1 = i, vfield2 = i };
                    _ = s.BasicContext.Upsert(k, SpanByte.FromPinnedVariable(ref v), Empty.Default);
                }
            }

            Write(0, Main * 7 * 40);   // ~40 buckets a chain
            var kept = new AnIndexImageKeptByItsDirtyChainsEqualsAWholeCopyGateTests.Image();
            ClassicAssert.IsTrue(store.CopyDirtyChains(kept, sector).Whole, "the first take after arming copies every chain");

            Write(100_000, 4);
            var few = store.CopyDirtyChains(kept, sector);
            ClassicAssert.IsTrue(few.Whole, $"4 writes marked at most 4 chains, but their ~{few.Buckets:N0} buckets pass a 100-entry redo: the take must be whole");

            var whole = new AnIndexImageKeptByItsDirtyChainsEqualsAWholeCopyGateTests.Image();
            store.MarkImageWhole();
            _ = store.CopyDirtyChains(whole, sector);
            ClassicAssert.AreEqual(0, AnIndexImageKeptByItsDirtyChainsEqualsAWholeCopyGateTests.Differences(kept, whole).Count, "the kept image equals a whole copy");
        }

        /// <summary>rg 12-21 (mesh broker 17:24Z): a partial take of millions of scattered buckets faulted a page in from disk for nearly each one and
        /// held a checkpoint for minutes. Past a share of the table (here a floor of 32 buckets, and a sixteenth of the table), the take is whole:
        /// 8 writes stay partial, writes marking most chains go whole under a redo cap they do not reach. MUTANT (no share rule): partial.</summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public void A_take_marking_more_than_its_share_of_the_table_is_whole()
        {
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "share.log"));
            using var store = new TsavoriteKV<StructStoreFunctions, StructAllocator>(
                new KVSettings { IndexSize = Chains * 64L, LogDevice = device, PageSize = 1L << 12, LogMemorySize = 1L << 20, SegmentSize = 1L << 22, CheckpointDir = MethodTestDir },
                StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance),
                (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
            store.TracksDirtyChains = true;
            store.IndexImageWholeShareFloor = 32;
            var sector = (int)device.SectorSize;
            using var s = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Functions>(new Functions());
            void Write(int from, int count)
            {
                for (var i = from; i < from + count; i++)
                {
                    var k = new KeyStruct { kfield1 = i, kfield2 = i + 1 };
                    var v = new ValueStruct { vfield1 = i, vfield2 = i };
                    _ = s.BasicContext.Upsert(k, SpanByte.FromPinnedVariable(ref v), Empty.Default);
                }
            }

            var kept = new AnIndexImageKeptByItsDirtyChainsEqualsAWholeCopyGateTests.Image();
            ClassicAssert.IsTrue(store.CopyDirtyChains(kept, sector).Whole, "the first take after arming copies every chain");
            Write(0, 8);
            var few = store.CopyDirtyChains(kept, sector);
            ClassicAssert.IsFalse(few.Whole, $"CONTROL: 8 writes marked {few.Chains} chain(s), under the share: partial");
            Write(1_000, Chains * 4);
            var many = store.CopyDirtyChains(kept, sector);
            ClassicAssert.IsTrue(many.Whole, $"{Chains * 4:N0} writes marked more buckets than a sixteenth of the table: the take must be whole, not a scattered patch");

            var whole = new AnIndexImageKeptByItsDirtyChainsEqualsAWholeCopyGateTests.Image();
            store.MarkImageWhole();
            _ = store.CopyDirtyChains(whole, sector);
            ClassicAssert.AreEqual(0, AnIndexImageKeptByItsDirtyChainsEqualsAWholeCopyGateTests.Differences(kept, whole).Count, "the kept image equals a whole copy");
        }
    }
}
