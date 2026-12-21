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
    /// A WHOLE INDEX IMAGE TAKE WRITES IN ADDRESS ORDER (rg 12-21, mesh broker).
    ///
    /// <para>A whole take walked chain by chain, so the image's position jumped between the main table and the overflow region at nearly
    /// every bucket; each jump flushed the file's buffer, ~56M buckets became tens of millions of 64 B writes and a checkpoint took 429 s.
    /// Here 16 main buckets hold ~40 buckets a chain: the whole take's offsets never go back (MUTANT, chain order: they go back at every
    /// chain), and its image equals a chain walk's.</para>
    /// </summary>
    [TestFixture]
    internal class AWholeIndexImageTakeWritesInAddressOrderGateTests : TestBase
    {
        [SetUp]
        public void Setup() { DeleteDirectory(MethodTestDir); _ = Directory.CreateDirectory(MethodTestDir); }

        [TearDown]
        public void TearDown() => OnTearDown();

        private sealed unsafe class Ordered : IIndexImageSink
        {
            public readonly AnIndexImageKeptByItsDirtyChainsEqualsAWholeCopyGateTests.Image Image = new();
            private ulong last;
            public long Back, Buckets;
            public void Begin(bool whole, long mainBuckets, ulong alignedMainBytes) => ((IIndexImageSink)Image).Begin(whole, mainBuckets, alignedMainBytes);
            public void Bucket(ulong offset, HashBucket* bucket)
            {
                if (Buckets++ > 0 && offset < last) Back++;
                last = offset;
                ((IIndexImageSink)Image).Bucket(offset, bucket);
            }
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public void A_whole_take_writes_its_buckets_in_offset_order_and_equals_a_chain_walk()
        {
            const int Main = 16;
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "order.log"));
            using var store = new TsavoriteKV<StructStoreFunctions, StructAllocator>(
                new KVSettings { IndexSize = Main * 64L, LogDevice = device, PageSize = 1L << 12, LogMemorySize = 1L << 20, SegmentSize = 1L << 22, CheckpointDir = MethodTestDir },
                StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance),
                (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
            store.TracksDirtyChains = true;
            var sector = (int)device.SectorSize;
            using var s = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Functions>(new Functions());
            for (var i = 0; i < Main * 7 * 40; i++)
            {
                var k = new KeyStruct { kfield1 = i, kfield2 = i + 1 };
                var v = new ValueStruct { vfield1 = i, vfield2 = i };
                _ = s.BasicContext.Upsert(k, SpanByte.FromPinnedVariable(ref v), Empty.Default);
            }

            var take = new Ordered();
            var copy = store.CopyDirtyChains(take, sector);
            ClassicAssert.IsTrue(copy.Whole, "CONTROL: the first take after arming is whole");
            ClassicAssert.Greater(copy.Buckets, Main * 10, "CONTROL: the chains hold overflow buckets, so a chain walk would jump");
            ClassicAssert.AreEqual(0, take.Back, $"{take.Back:N0} of {take.Buckets:N0} bucket writes went back in the file: each is a seek that flushes the image's buffer");

            var walk = new AnIndexImageKeptByItsDirtyChainsEqualsAWholeCopyGateTests.Image();
            _ = store.CopyWholeTable(walk, sector);
            var differ = AnIndexImageKeptByItsDirtyChainsEqualsAWholeCopyGateTests.Differences(take.Image, walk);
            ClassicAssert.AreEqual(0, differ.Count, "the address-order take equals a chain walk: " + string.Join("; ", differ.GetRange(0, System.Math.Min(5, differ.Count))));
        }
    }
}
