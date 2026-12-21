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
    /// AN INDEX IMAGE TAKE LETS THE EPOCH MOVE (rg 12-21, mesh broker).
    ///
    /// <para>A whole take of the broker's index (262,144 chains over ~23M overflow buckets, ~1.5 GB) held one epoch protection for its
    /// whole write. A flushed page is freed by an epoch action, so none was freed while the take ran: every writer parked in
    /// WaitToAllocate and the projection wedged within a minute of each boot. Here a take of 4,096 chains pauses at its first bucket
    /// while another thread bumps the epoch with an action; that action must run before the take's last bucket. MUTANT (one protection
    /// for the whole take): the action runs only after the take returns.</para>
    /// </summary>
    [TestFixture]
    internal class AnIndexImageTakeLetsTheEpochMoveGateTests : TestBase
    {
        private const int Chains = 1 << 12;

        [SetUp]
        public void Setup() { DeleteDirectory(MethodTestDir); _ = Directory.CreateDirectory(MethodTestDir); }

        [TearDown]
        public void TearDown() => OnTearDown();

        private sealed unsafe class BumpingSink(LightEpoch epoch) : IIndexImageSink
        {
            private long buckets;
            public readonly ManualResetEventSlim Drained = new();
            public bool DrainedBeforeLast;
            public long Buckets => buckets;

            public void Begin(bool whole, long mainBuckets, ulong alignedMainBytes) { }

            public void Bucket(ulong offset, HashBucket* bucket)
            {
                if (++buckets == 1)
                    Task.Run(() =>
                    {
                        epoch.Resume();
                        try { epoch.BumpCurrentEpoch(() => Drained.Set()); }
                        finally { epoch.Suspend(); }
                    }).Wait();
                DrainedBeforeLast = Drained.IsSet;
            }
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public void An_epoch_action_queued_during_a_whole_take_runs_before_the_take_ends()
        {
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "epoch.log"));
            using var store = new TsavoriteKV<StructStoreFunctions, StructAllocator>(
                new KVSettings { IndexSize = Chains * 64L, LogDevice = device, PageSize = 1L << 12, LogMemorySize = 1L << 20, SegmentSize = 1L << 22, CheckpointDir = MethodTestDir },
                StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance),
                (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
            store.TracksDirtyChains = true;

            var sink = new BumpingSink(store.epoch);
            var take = store.CopyDirtyChains(sink, (int)device.SectorSize);
            ClassicAssert.IsTrue(take.Whole, "CONTROL: the first take after arming is whole");
            ClassicAssert.AreEqual(Chains, take.Chains, "CONTROL: a whole take copies every chain, past the refresh interval");
            ClassicAssert.IsTrue(sink.DrainedBeforeLast,
                $"an epoch action queued at the first of {sink.Buckets:N0} buckets had not run by the last: the take held one protection throughout, so no flushed page could be freed while it wrote");
        }
    }
}
