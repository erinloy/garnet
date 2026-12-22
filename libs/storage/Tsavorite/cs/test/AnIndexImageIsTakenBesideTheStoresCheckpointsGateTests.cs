// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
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
    /// AN INDEX IMAGE IS TAKEN BESIDE THE STORE'S CHECKPOINTS (ziltch rg 12-22, mesh broker). A take of a 7 GB table ran inside its checkpoint and
    /// every durable write waited for it, over ten minutes at a time. <c>TakeIndexImageBeside</c> copies with no state machine held: log
    /// checkpoints run beside it, and what the claim used to promise is kept another way. A checkpoint covers a take only when it began after
    /// the take ended; no index checkpoint begins beside it; a resize waits at its barrier until the copy has seen it and stopped; a stop ends it.
    /// </summary>
    [TestFixture]
    internal class AnIndexImageIsTakenBesideTheStoresCheckpointsGateTests : TestBase
    {
        const int Keys = 40_000;   // ~10 per bucket of 4,096: chains spill, and a whole copy looks at the phase many times
        static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

        [SetUp]
        public void Setup() { DeleteDirectory(MethodTestDir); _ = Directory.CreateDirectory(MethodTestDir); }

        [TearDown]
        public void TearDown() => OnTearDown();

        string ImagePath => Path.Join(MethodTestDir, "beside.img");
        IDevice Device() => Devices.CreateLogDevice(Path.Join(MethodTestDir, "hlog.log"), deleteOnClose: false);

        TsavoriteKV<StructStoreFunctions, StructAllocator> Open(IDevice device)
        {
            var store = new TsavoriteKV<StructStoreFunctions, StructAllocator>(
                new() { IndexSize = 1L << 18, LogDevice = device, LogMemorySize = 1L << 20, PageSize = 1L << 16, CheckpointDir = MethodTestDir, NativeHashIndex = true },
                StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance),
                (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
            store.IndexImage = IndexImageFile.Open(ImagePath);
            store.IndexImageCommitIsTheCallers = true;
            return store;
        }

        static KeyStruct Key(int i) => new() { kfield1 = i, kfield2 = i + 1 };

        static void Upsert(TsavoriteKV<StructStoreFunctions, StructAllocator> store, int from, int count)
        {
            using var session = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Functions>(new Functions());
            for (var i = from; i < from + count; i++)
            {
                var v = new ValueStruct { vfield1 = i, vfield2 = i + 1 };
                _ = session.BasicContext.Upsert(Key(i), SpanByte.FromPinnedVariable(ref v), Empty.Default);
            }
            _ = session.BasicContext.CompletePending(true);
        }

        static int Missing(TsavoriteKV<StructStoreFunctions, StructAllocator> store, int count)
        {
            using var session = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Functions>(new Functions());
            var missing = 0;
            for (var i = 0; i < count; i++)
            {
                InputStruct input = default;
                OutputStruct output = default;
                var status = session.BasicContext.Read(Key(i), ref input, ref output, Empty.Default);
                if (status.IsPending)
                {
                    _ = session.BasicContext.CompletePendingWithOutputs(out var outputs, wait: true);
                    using (outputs) { _ = outputs.Next(); (status, output) = (outputs.Current.Status, outputs.Current.Output); }
                }
                if (!status.Found || output.value.vfield1 != i) missing++;
            }
            return missing;
        }

        /// <summary>A take held between two chains until <see cref="Release"/>, its epoch moving as a long copy's does.</summary>
        sealed class Held(TsavoriteKV<StructStoreFunctions, StructAllocator> store, CancellationToken stop = default)
        {
            public readonly ManualResetEventSlim Entered = new(), Release = new();
            int looks;

            public Task<bool> Start()
            {
                store.IndexImageBetweenChainsForTest = () =>
                {
                    if (Interlocked.Increment(ref looks) != 3) return;   // the copy has begun and has chains left
                    Entered.Set();
                    while (!Release.IsSet) { store.epoch.ProtectAndDrain(); _ = Thread.Yield(); }
                };
                var take = Task.Run(() => store.TakeIndexImageBeside(stop));
                ClassicAssert.IsTrue(Entered.Wait(Bound), "premise: the take is between two chains");
                return take;
            }
        }

        static async Task<Guid> LogCheckpoint(TsavoriteKV<StructStoreFunctions, StructAllocator> store, bool indexImage = false)
        {
            var (ok, token) = await store.TakeHybridLogCheckpointAsync(CheckpointType.FoldOver, indexImage: indexImage).AsTask().WaitAsync(Bound);
            ClassicAssert.IsTrue(ok, "a log checkpoint completes");
            return token;
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public async Task Log_checkpoints_run_beside_a_take_and_only_one_that_began_after_it_names_it()
        {
            const int Total = Keys + (Keys / 2);
            using (var device = Device())
            using (var store = Open(device))
            {
                store.TracksDirtyChains = true;
                Upsert(store, 0, Keys);
                var held = new Held(store);
                var take = held.Start();
                try
                {
                    Upsert(store, Keys / 2, Keys);   // rewrites chains the copy has passed and chains it has not, and adds keys
                    var beside = await LogCheckpoint(store, indexImage: true);
                    ClassicAssert.IsFalse(take.IsCompleted, "THE MEASURE: the checkpoint completed while the take still copied");
                    ClassicAssert.IsFalse(store.CommitIndexImage(beside), "a take still copying is named by nothing");
                    ClassicAssert.IsFalse((await store.TakeFullCheckpointAsync(CheckpointType.FoldOver)).success, "a full checkpoint keeps the take's clean census: refused");
                    ClassicAssert.IsFalse(store.TryInitiateIndexCheckpoint(out _), "an index checkpoint too");
                    ClassicAssert.IsFalse(store.TakeIndexImageBeside(), "one take at a time");
                    held.Release.Set();
                    ClassicAssert.IsTrue(await take.WaitAsync(Bound));
                    ClassicAssert.IsFalse(store.CommitIndexImage(beside), "a checkpoint that ended before the take did does not cover it");
                }
                finally { held.Release.Set(); }
                ClassicAssert.IsNull(store.IndexImage.Current, "premise: nothing is named yet");
                var after = await LogCheckpoint(store);
                ClassicAssert.IsTrue(store.CommitIndexImage(after), "a checkpoint that began after the take covers it");
                ClassicAssert.AreEqual(1, store.IndexImage.Current.Value.Take);
            }
            using var reopenedDevice = Device();
            using var reopened = Open(reopenedDevice);
            _ = await reopened.RecoverAsync();
            ClassicAssert.IsTrue(reopened.LastRecoveryOpenedImage, $"the open read the image ({reopened.LastImageRefusal})");
            ClassicAssert.AreEqual(0, Missing(reopened, Total), "every key written before, during and after the copy reads back");
        }

        sealed class AtPhase(Phase phase, Action act) : IStateMachineCallback
        {
            int acted;
            public void BeforeEnteringState(SystemState next) { if (next.Phase == phase && Interlocked.Exchange(ref acted, 1) == 0) act(); }
        }

        /// <summary>The checkpoint begins first, the take ends second, the checkpoint lands last: it may end before the take's last address, so
        /// naming the take under it would open an index past its log. MUTANT (any checkpoint that lands after the take covers it): red.</summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public async Task A_checkpoint_that_began_before_the_take_ended_never_names_it()
        {
            using var device = Device();
            using var store = Open(device);
            store.TracksDirtyChains = true;
            Upsert(store, 0, Keys);
            var held = new Held(store);
            var take = held.Start();
            var ended = false;
            store.stateMachineDriver.UnsafeRegisterCallback(new AtPhase(Phase.WAIT_FLUSH, () => { held.Release.Set(); ended = take.Wait(Bound); }));
            var spanning = await LogCheckpoint(store);
            ClassicAssert.IsTrue(ended && await take, "premise: the take ended inside the checkpoint");
            ClassicAssert.IsNotNull(store.IndexImage.Pending, "premise: the take waits to be named");
            ClassicAssert.IsFalse(store.CommitIndexImage(spanning), "THE MEASURE: the checkpoint that spans the take's end does not name it");
            ClassicAssert.IsTrue(store.CommitIndexImage(await LogCheckpoint(store)), "CONTROL: the next one does");
        }

        /// <summary>A resize frees the table the copy walks. It waits at its barrier while the copy holds the epoch, and the copy stops at its
        /// next look. MUTANT (no look): the copy reads a freed table.</summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public async Task A_resize_ends_a_take_beside_it_and_the_next_take_is_whole()
        {
            using var device = Device();
            using var store = Open(device);
            store.TracksDirtyChains = true;
            Upsert(store, 0, Keys);
            Task<IndexOverflowCompaction> compaction = null;
            var looks = 0;
            store.IndexImageBetweenChainsForTest = () =>
            {
                if (Interlocked.Increment(ref looks) != 3) return;
                compaction = Task.Run(store.CompactOverflowAsync);
                var until = Environment.TickCount64 + (long)Bound.TotalMilliseconds;
                while (store.stateMachineDriver.SystemState.Phase != Phase.PREPARE_GROW && Environment.TickCount64 < until) _ = Thread.Yield();   // the epoch held: the barrier waits for this thread
                ClassicAssert.IsFalse(compaction.IsCompleted, "the resize waits for the copy to let its epoch go");
            };
            var refused = Assert.Throws<TsavoriteException>(() => store.TakeIndexImageBeside());
            StringAssert.Contains("the table began to change under it", refused.Message);
            ClassicAssert.IsTrue((await compaction.WaitAsync(Bound)).Compacted, "the resize ran");
            store.IndexImageBetweenChainsForTest = null;
            ClassicAssert.IsNull(store.IndexImage.Pending, "a take that stopped is not pending");
            ClassicAssert.IsTrue(store.TakeIndexImageBeside(), "the next take runs");
            ClassicAssert.IsTrue(store.LastIndexImageTake.Whole, "and copies every chain");
            ClassicAssert.IsTrue(store.CommitIndexImage(await LogCheckpoint(store)));
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public async Task A_stop_ends_a_take_between_two_chains_and_the_image_keeps_the_one_it_held()
        {
            using (var device = Device())
            using (var store = Open(device))
            {
                store.TracksDirtyChains = true;
                Upsert(store, 0, Keys);
                ClassicAssert.IsTrue(store.TakeIndexImageBeside());
                ClassicAssert.IsTrue(store.CommitIndexImage(await LogCheckpoint(store)), "premise: the image holds a take");
                var held = store.IndexImage.Current;
                Upsert(store, 0, Keys);
                store.IndexImageWholeShareFloor = 1;   // every chain is dirty: this take is whole, on the other side
                using var stop = new CancellationTokenSource();
                var looks = 0;
                store.IndexImageBetweenChainsForTest = () => { if (Interlocked.Increment(ref looks) == 3) stop.Cancel(); };
                Assert.Throws<OperationCanceledException>(() => store.TakeIndexImageBeside(stop.Token));
                store.IndexImageBetweenChainsForTest = null;
                ClassicAssert.IsFalse(store.IndexImageTakeRuns);
                ClassicAssert.AreEqual(held, store.IndexImage.Current, "the image keeps its take");
                _ = await LogCheckpoint(store);
            }
            using var reopenedDevice = Device();
            using var reopened = Open(reopenedDevice);
            _ = await reopened.RecoverAsync();
            ClassicAssert.IsTrue(reopened.LastRecoveryOpenedImage, $"the open read the take the stop left standing ({reopened.LastImageRefusal})");
            ClassicAssert.AreEqual(0, Missing(reopened, Keys));
        }
    }
}
