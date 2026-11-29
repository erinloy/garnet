// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Collections.Generic;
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
    /// A READ-CACHE EVICTION NEVER LEAVES A LINK WHILE THE INDEX IS RESHAPED (rg 11-20).
    ///
    /// <para>The dirty-chains gate's seed 3 met a read-cache link below ClosedUntilAddress after its close completed: an eviction
    /// that unlinked nothing. A read-cache eviction is an epoch drain action, not a transaction, so the resize's full barrier
    /// (no transaction in flight) does not hold it out while the barrier moves entries between buckets. Readers and writers
    /// churn the read cache while ONE reshaping operation runs over and over, and a checkpoint walk of the whole table follows each
    /// one. Pack, trim and grow run with session operations parked (the cell quiesces them; with sessions live the online grow hangs,
    /// vision 11-23), so what races the barrier here is the eviction an epoch drain still owes. No walk may meet a link its eviction left, and the store must count no missed eviction. The control, with no
    /// reshaping, says the churn alone leaves none.</para>
    /// </summary>
    [TestFixture]
    internal class AReadCacheEvictionNeverLeavesALinkWhileTheIndexIsReshapedGateTests : TestBase
    {
        private const int Keys = 6_000, Writers = 3, Readers = 3;

        private TsavoriteKV<StructStoreFunctions, StructAllocator> Open(IDevice device)
            => new(new KVSettings { IndexSize = 1L << 12, LogDevice = device, PageSize = 1L << 12, LogMemorySize = 1L << 16, SegmentSize = 1L << 22,
                                    CheckpointDir = MethodTestDir, ReadCacheEnabled = true, ReadCacheMemorySize = 1L << 15, ReadCachePageSize = 1L << 12 },
                StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance),
                (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));

        private static KeyStruct Key(int i) => new() { kfield1 = i, kfield2 = i + 1 };

        private sealed unsafe class Count : IIndexImageSink
        {
            public long Buckets;
            public void Begin(bool whole, long mainBuckets, ulong alignedMainBytes) { }
            public void Bucket(ulong offset, HashBucket* bucket) => Buckets++;
        }

        [SetUp]
        public void Setup() { DeleteDirectory(MethodTestDir); _ = Directory.CreateDirectory(MethodTestDir); }

        [TearDown]
        public void TearDown() => OnTearDown();

        [Test]
        [Category("TsavoriteKV")]
        [Category("ReadCache")]
        public async Task A_checkpoint_walk_meets_no_link_an_eviction_left([Values("none", "scrub", "pack", "trim", "grow")] string reshape)
        {
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "evict.log"));
            using var store = Open(device);
            var sector = (int)device.SectorSize;
            long rounds = 0, walks = 0, reshaped = 0;
            var quiet = new StoreToItself();   // pack, trim and grow run with the store to itself, as the cell quiesces them; the scrub does not

            using (var stop = new CancellationTokenSource(System.TimeSpan.FromSeconds(4)))
            {
                var workers = new List<Task>();
                for (var w = 0; w < Writers; w++)
                {
                    var rnd = new System.Random(100 + w);
                    workers.Add(Task.Run(() =>
                    {
                        using var s = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Functions>(new Functions());
                        while (!stop.IsCancellationRequested)
                        {
                            if (!quiet.Enter()) continue;
                            try
                            {
                                var i = rnd.Next(Keys);
                                if (rnd.Next(5) == 0) _ = s.BasicContext.Delete(Key(i));
                                else
                                {
                                    var v = new ValueStruct { vfield1 = i, vfield2 = rnd.Next() };
                                    _ = s.BasicContext.Upsert(Key(i), SpanByte.FromPinnedVariable(ref v), Empty.Default);
                                }
                            }
                            finally { quiet.Exit(); }
                        }
                        _ = s.BasicContext.CompletePending(true);
                    }));
                }
                for (var r = 0; r < Readers; r++)
                {
                    var rnd = new System.Random(150 + r);
                    workers.Add(Task.Run(() =>
                    {
                        using var s = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Functions>(new AReadCachePromotionUnderCheckpointsKeepsEveryChainTests.Quiet());
                        while (!stop.IsCancellationRequested)
                        {
                            if (!quiet.Enter()) continue;
                            try
                            {
                                InputStruct input = default;
                                OutputStruct output = default;
                                if (s.BasicContext.Read(Key(rnd.Next(Keys)), ref input, ref output, Empty.Default).IsPending)
                                    _ = s.BasicContext.CompletePending(true);
                            }
                            finally { quiet.Exit(); }
                        }
                    }));
                }

                for (; !stop.IsCancellationRequested; rounds++)
                {
                    switch (reshape)
                    {
                        case "scrub":
                            store.Log.ShiftBeginAddress(store.Log.HeadAddress, snapToPageStart: true);
                            for (long from = 0; ;)
                            {
                                var step = store.ScrubEntriesBelowBegin(from, 1L << 20);
                                if (step.Refused || step.Done) break;
                                from = step.Next;
                            }
                            reshaped++;
                            break;
                        case "pack":
                            await quiet.Alone(async () => _ = await store.PackOverflowStepAsync(0, long.MaxValue, store.OverflowHighWater / 2));
                            reshaped++;
                            break;
                        case "trim":
                            await quiet.Alone(async () => _ = await store.TrimOverflowAsync(store.OverflowHighWater / 2));
                            reshaped++;
                            break;
                        case "grow" when store.IndexSize < 1L << 16:
                            await quiet.Alone(async () => { if (await store.GrowIndexAsync()) reshaped++; });
                            break;
                    }
                    _ = store.CopyWholeTable(new Count(), sector);   // the checkpoint walk: SkipReadCacheBucket over every bucket
                    walks++;
                    await Task.Delay(5);
                }
                await Task.WhenAll(workers);
            }

            _ = store.CopyWholeTable(new Count(), sector);
            TestContext.Progress.WriteLine($"{reshape}: rounds {rounds}, reshaped {reshaped}, walks {walks}, missed evictions {store.ReadCacheMissedEvictions}");
            ClassicAssert.AreEqual(0, store.ReadCacheMissedEvictions, $"{reshape}: a read-cache eviction left a link in a chain");
            if (reshape != "none") ClassicAssert.Greater(reshaped, 0, $"{reshape}: the reshaping never ran, so this proved nothing");
        }
    }
}