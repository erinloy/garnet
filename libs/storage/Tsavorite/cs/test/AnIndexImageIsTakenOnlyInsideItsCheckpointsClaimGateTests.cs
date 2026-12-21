// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.IO;
using System.Threading;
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
    /// AN INDEX IMAGE IS TAKEN ONLY INSIDE ITS CHECKPOINT'S CLAIM (ziltch 11-30, echo #144318: a cell died with an AccessViolation in
    /// IndexImageFile.Take). The take walks the table and the overflow allocator; an overflow compaction, pack or halving frees them, and those
    /// run as state machines on the same driver. The take ran BEFORE the checkpoint registered, so it could run beside one. Now it runs only
    /// once the checkpoint holds the driver's slot: while another machine holds it, the checkpoint is refused and no take runs.
    /// </summary>
    [TestFixture]
    internal class AnIndexImageIsTakenOnlyInsideItsCheckpointsClaimGateTests : TestBase
    {
        /// <summary>A machine that holds the driver at its first transition until released.</summary>
        private sealed class Holder : IStateMachine
        {
            public readonly ManualResetEventSlim Entered = new(), Release = new();
            private int _steps;
            public SystemState NextState(SystemState current) => Interlocked.Increment(ref _steps) == 1
                ? SystemState.Make(Phase.PREPARE, current.Version) : SystemState.Make(Phase.REST, current.Version);
            public void GlobalBeforeEnteringState(SystemState next, StateMachineDriver driver)
            {
                if (next.Phase != Phase.PREPARE) return;
                Entered.Set();
                Release.Wait();
            }
            public void GlobalAfterEnteringState(SystemState next, StateMachineDriver driver) { }
        }

        [Test]
        public void A_checkpoint_refused_while_another_machine_runs_takes_no_image()
        {

            DeleteDirectory(MethodTestDir, wait: true);
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "hlog.log"), deleteOnClose: true);
            using var store = new TsavoriteKV<StructStoreFunctions, StructAllocator>(
                new KVSettings { IndexSize = 1L << 12, LogDevice = device, PageSize = 1L << 12, LogMemorySize = 1L << 16, CheckpointDir = MethodTestDir },
                StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance),
                (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
            store.TracksDirtyChains = true;
            store.IndexImage = IndexImageFile.Open(Path.Join(MethodTestDir, "index.img"));

            var holder = new Holder();
            ClassicAssert.IsTrue(store.stateMachineDriver.Register(holder), "premise: the holder takes the driver");
            ClassicAssert.IsTrue(holder.Entered.Wait(10_000), "premise: the holder is running");
            try
            {
                ClassicAssert.IsFalse(store.TryInitiateHybridLogCheckpoint(out _, CheckpointType.FoldOver), "premise: the driver is held");
                ClassicAssert.IsFalse(store.TryInitiateFullCheckpoint(out _, CheckpointType.FoldOver), "premise: the driver is held");
                ClassicAssert.AreEqual(default(DirtyChainsCopy), store.LastIndexImageTake,
                    "MUTANT (the take before the register): a checkpoint the driver refused walked the table beside the machine that holds it");
            }
            finally { holder.Release.Set(); }
            store.stateMachineDriver.CompleteAsync().Wait();

            var (taken, _) = store.TakeHybridLogCheckpointAsync(CheckpointType.FoldOver).GetAwaiter().GetResult();
            ClassicAssert.IsTrue(taken, "CONTROL: with the driver free the checkpoint registers");
            ClassicAssert.AreNotEqual(default(DirtyChainsCopy), store.LastIndexImageTake, "CONTROL: a registered checkpoint takes its image");
        }
    
        /// <summary>A stop's checkpoint is on a deadline: a whole take (the first after an open from the index, or after a swap) is left to
        /// the next checkpoint, and a take of only the dirty chains is not deferred (echo #144441: a 2^20 stop took 25.2 s against 15 s).</summary>
        [Test]
        public void A_deadline_defers_a_whole_take_and_not_a_dirty_one()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "hlog.log"), deleteOnClose: true);
            using var store = new TsavoriteKV<StructStoreFunctions, StructAllocator>(
                new KVSettings { IndexSize = 1L << 12, LogDevice = device, PageSize = 1L << 12, LogMemorySize = 1L << 16, CheckpointDir = MethodTestDir },
                StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance),
                (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
            store.TracksDirtyChains = true;
            store.IndexImage = IndexImageFile.Open(Path.Join(MethodTestDir, "index.img"));

            store.IndexImageDefersWholeTake = true;
            ClassicAssert.IsTrue(store.TakeHybridLogCheckpointAsync(CheckpointType.FoldOver).GetAwaiter().GetResult().success, "premise: the checkpoint lands");
            ClassicAssert.AreEqual(default(DirtyChainsCopy), store.LastIndexImageTake, "THE MEASURE: a deadline's checkpoint took the whole table");
            ClassicAssert.AreEqual(1, store.IndexImageWholeTakesDeferred, "the deferral is counted");
            ClassicAssert.IsNull(store.IndexImage.Current, "the image holds no take, so a recovery reads the index");

            store.IndexImageDefersWholeTake = false;
            ClassicAssert.IsTrue(store.TakeHybridLogCheckpointAsync(CheckpointType.FoldOver).GetAwaiter().GetResult().success);
            ClassicAssert.IsTrue(store.LastIndexImageTake.Whole, "CONTROL: with no deadline the first take is whole");

            store.IndexImageDefersWholeTake = true;
            ClassicAssert.IsTrue(store.TakeHybridLogCheckpointAsync(CheckpointType.FoldOver).GetAwaiter().GetResult().success);
            ClassicAssert.IsFalse(store.LastIndexImageTake.Whole, "a dirty take still runs under a deadline");
            ClassicAssert.AreEqual(1, store.IndexImageWholeTakesDeferred, "only the whole take was deferred");
        }

        /// <summary>rg 12-21 (mesh broker 17:58Z): a stop's last take counted past its redo cap and was whole: it cleared the image's header, began
        /// a 7 GB write inside the stop's 90 s and was killed, and the next open replayed 75 GB from an index 2.4 h old. A take its count makes
        /// whole (here: past its share of a 64-bucket table) is deferred under a deadline as one the table's identity makes whole is, and the
        /// image keeps the take it held. MUTANT (only identity defers): the deadline's checkpoint takes the table whole.</summary>
        [Test]
        public void A_deadline_defers_a_take_its_count_makes_whole_and_the_image_keeps_its_take()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "hlog.log"), deleteOnClose: true);
            using var store = new TsavoriteKV<StructStoreFunctions, StructAllocator>(
                new KVSettings { IndexSize = 1L << 12, LogDevice = device, PageSize = 1L << 12, LogMemorySize = 1L << 16, CheckpointDir = MethodTestDir },
                StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance),
                (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
            store.TracksDirtyChains = true;
            store.IndexImageWholeShareFloor = 4;
            store.IndexImage = IndexImageFile.Open(Path.Join(MethodTestDir, "index.img"));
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
            bool Checkpoint() => store.TakeHybridLogCheckpointAsync(CheckpointType.FoldOver).GetAwaiter().GetResult().success;

            ClassicAssert.IsTrue(Checkpoint(), "premise: the first checkpoint lands");
            ClassicAssert.IsTrue(store.LastIndexImageTake.Whole, "CONTROL: the first take is whole");
            Write(0, 1);
            ClassicAssert.IsTrue(Checkpoint());
            ClassicAssert.IsFalse(store.LastIndexImageTake.Whole, "CONTROL: one write marks one chain, under the share: a partial take");
            var held = store.IndexImage.Current!.Value.Take;

            Write(1_000, 600);   // most of the 64 chains: past a sixteenth of the table
            store.IndexImageDefersWholeTake = true;
            ClassicAssert.IsTrue(Checkpoint(), "the deadline's checkpoint lands without its take");
            ClassicAssert.AreEqual(1, store.IndexImageWholeTakesDeferred, "the take its count made whole was deferred, and counted");
            ClassicAssert.IsFalse(store.LastIndexImageTake.Whole, "no whole take ran under the deadline. MUTANT (only identity defers): whole");
            ClassicAssert.AreEqual(held, store.IndexImage.Current!.Value.Take, "the image keeps the take it held: a kill here opens from it");

            store.IndexImageDefersWholeTake = false;
            ClassicAssert.IsTrue(Checkpoint());
            ClassicAssert.IsTrue(store.LastIndexImageTake.Whole, "CONTROL: the marks were kept, so with no deadline the same take runs, whole");
            ClassicAssert.Greater(store.IndexImage.Current!.Value.Take, held, "and the image names it");
        }
    }
}
