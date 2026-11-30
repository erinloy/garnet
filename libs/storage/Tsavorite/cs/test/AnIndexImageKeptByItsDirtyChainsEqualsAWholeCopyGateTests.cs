// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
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
    /// AN INDEX IMAGE KEPT BY ITS DIRTY CHAINS EQUALS A WHOLE COPY (rg 11-20, plan:unit/a-cold-chunk-index-opens-without-reading-its-table).
    ///
    /// <para>The mesh broker's chunk store reads its whole 451 MB index file at every open. The cure keeps that image current in place:
    /// every bucket write marks its chain, and a take copies only the marked chains. That holds only if EVERY bucket write marks. Here
    /// writers upsert and delete over a table small enough that every chain has overflow buckets, readers fill and evict the read cache,
    /// and the log's begin moves so lookups reclaim entries and the scrub clears them; overflow packs and trims run, and the table grows
    /// once. Meanwhile takes copy the marked chains into one image. When the churn stops, one last take, and then the image must equal a
    /// whole copy of the table, chain for chain. A write site that does not mark leaves its chain stale in the image, and this goes red.</para>
    /// </summary>
    [TestFixture]
    internal class AnIndexImageKeptByItsDirtyChainsEqualsAWholeCopyGateTests : TestBase
    {
        private const int Keys = 6_000, Writers = 3, Readers = 2;

        private TsavoriteKV<StructStoreFunctions, StructAllocator> Open(IDevice device)
            => new(new KVSettings { IndexSize = 1L << 12, LogDevice = device, PageSize = 1L << 12, LogMemorySize = 1L << 16, SegmentSize = 1L << 22,
                                    CheckpointDir = MethodTestDir, ReadCacheEnabled = true, ReadCacheMemorySize = 1L << 15, ReadCachePageSize = 1L << 12 },
                StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance),
                (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));

        private static KeyStruct Key(int i) => new() { kfield1 = i, kfield2 = i + 1 };

        /// <summary>The image as a file would hold it: each bucket's eight words at its offset.</summary>
        internal sealed unsafe class Image : IIndexImageSink
        {
            public readonly Dictionary<ulong, long[]> Buckets = [];
            public long MainBuckets;
            public ulong AlignedMainBytes;

            public void Begin(bool whole, long mainBuckets, ulong alignedMainBytes)
            {
                if (whole) Buckets.Clear();
                (MainBuckets, AlignedMainBytes) = (mainBuckets, alignedMainBytes);
            }

            public void Bucket(ulong offset, HashBucket* bucket)
            {
                var words = new long[Constants.kEntriesPerBucket];
                for (var i = 0; i < words.Length; i++) words[i] = bucket->bucket_entries[i];
                Buckets[offset] = words;
            }
        }

        /// <summary>The chains of <paramref name="kept"/> that differ from <paramref name="whole"/>, walked from each main bucket.</summary>
        internal static List<string> Differences(Image kept, Image whole)
        {
            var differ = new List<string>();
            ClassicAssert.AreEqual(whole.MainBuckets, kept.MainBuckets, "the kept image is of another table");
            for (long j = 0; j < whole.MainBuckets; j++)
            {
                var offset = (ulong)j * Constants.kEntriesPerBucket * sizeof(long);
                for (var depth = 0; ; depth++)
                {
                    var w = whole.Buckets[offset];
                    if (!kept.Buckets.TryGetValue(offset, out var k)) { differ.Add($"chain {j} bucket {depth}: absent from the kept image"); break; }
                    for (var e = 0; e < Constants.kEntriesPerBucket; e++)
                        if (k[e] != w[e]) { differ.Add($"chain {j} bucket {depth} slot {e}: kept {k[e]:x} whole {w[e]:x}"); break; }
                    var next = w[Constants.kOverflowBucketIndex] & (long)LogAddress.kAddressBitMask;
                    if (next == 0 || k[Constants.kOverflowBucketIndex] != w[Constants.kOverflowBucketIndex]) break;
                    offset = whole.AlignedMainBytes + (ulong)next * Constants.kEntriesPerBucket * sizeof(long);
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
        public async Task An_image_kept_by_dirty_chains_equals_a_whole_copy_after_churn([Values(1, 2, 3)] int seed)
        {
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "image.log"));
            using var store = Open(device);
            store.TracksDirtyChains = true;
            var kept = new Image();
            var quiet = new StoreToItself();
            var sector = (int)device.SectorSize;
            long takes = 0, partial = 0, chainsCopied = 0, chainsOffered = 0, scrubbed = 0, grown = 0;

            using (var stop = new CancellationTokenSource(TimeSpan.FromSeconds(3)))
            {
                var workers = new List<Task>();
                for (var w = 0; w < Writers; w++)
                {
                    var rnd = new Random(seed * 100 + w);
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
                    var rnd = new Random(seed * 100 + 50 + r);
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

                var maintenance = new Random(seed);
                for (var round = 0; !stop.IsCancellationRequested; round++)
                {
                    var copy = store.CopyDirtyChains(kept, sector);
                    takes++;
                    if (!copy.Whole) { partial++; chainsCopied += copy.Chains; chainsOffered += kept.MainBuckets; }
                    switch (maintenance.Next(6))
                    {
                        case 0:
                            store.Log.ShiftBeginAddress(store.Log.HeadAddress, snapToPageStart: true);
                            for (long from = 0; ;)
                            {
                                var step = store.ScrubEntriesBelowBegin(from, 1L << 20);
                                if (step.Refused) break;
                                scrubbed += step.Cleared;
                                if (step.Done) break;
                                from = step.Next;
                            }
                            break;
                        case 1:
                            await quiet.Alone(async () => _ = await store.PackOverflowStepAsync(0, long.MaxValue, store.OverflowHighWater / 2));
                            break;
                        case 2:
                            await quiet.Alone(async () => _ = await store.TrimOverflowAsync(store.OverflowHighWater / 2));
                            break;
                        case 3 when grown == 0 && round > 3:
                            await quiet.Alone(async () => { if (await store.GrowIndexAsync()) grown++; });
                            break;
                    }
                    await Task.Delay(10);
                }
                await Task.WhenAll(workers);
            }

            var last = store.CopyDirtyChains(kept, sector);
            var whole = new Image();
            store.MarkImageWhole();
            var all = store.CopyDirtyChains(whole, sector);
            ClassicAssert.IsTrue(all.Whole, "the comparison copy must be whole");

            var differ = Differences(kept, whole);
            TestContext.Progress.WriteLine($"takes {takes} ({partial} partial, {chainsCopied:N0} of {chainsOffered:N0} chains offered copied), last copied {last.Chains:N0}, " +
                                           $"scrubbed {scrubbed:N0}, grown {grown}, dirty reuses {store.OverflowDirtyReuses:N0}, chains {whole.MainBuckets:N0}, buckets {all.Buckets:N0}, differing {differ.Count}");
            ClassicAssert.AreEqual(0, differ.Count, "chains stale in the kept image: " + string.Join("; ", differ.GetRange(0, Math.Min(5, differ.Count))));
            ClassicAssert.Greater(partial, 0, "no take copied only its marked chains, so this proved nothing about the marks");
            ClassicAssert.Less(chainsCopied, chainsOffered, "every partial take copied every chain: the marks are not what limits a take");
            ClassicAssert.Greater(all.Buckets, all.Chains, "no chain had an overflow bucket, so overflow links went unexercised");
            ClassicAssert.Greater(quiet.Held, 0, "no pack, trim or grow ran, so the marks of a reshaped table went unexercised");
        }
    }
}
