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
    /// A compaction copies a window's live records to the tail and then moves BeginAddress past the window. A read that found its key's chain before the copy
    /// met the old address below the new BeginAddress and answered NotFound for a key that never left the store (Ziltch 12-23: a level-0 fingerprint bucket
    /// read absent under a hot pass and was written again without its entries, so the keys they named read absent for as long as their run stood).
    /// Such a read is made again from the key's hash entry.
    /// </summary>
    [TestFixture]
    internal class AReadUnderACompactionFindsTheMovedRecordGateTests : TestBase
    {
        private const int Keys = 2000;

        private TsavoriteKV<StructStoreFunctions, StructAllocator> store;
        private IDevice log;

        /// <summary>The shared Functions asserts a pending read's value against its key; these reads judge their own outputs.</summary>
        private class Quiet : Functions
        {
            public override void ReadCompletionCallback(ref DiskLogRecord diskLogRecord, ref InputStruct input, ref OutputStruct output, Empty ctx, Status status, RecordMetadata recordMetadata) { }
        }

        [SetUp]
        public void SetUp()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "moved.log"), deleteOnClose: true);
            store = new(new KVSettings { IndexSize = 1L << 14, LogDevice = log, PageSize = 1L << 12, LogMemorySize = 1L << 15, SegmentSize = 1L << 22 }
                , StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance)
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
        }

        [TearDown]
        public void TearDown()
        {
            ReadsBelowBegin.AnswersAMovedChainForTest = false;
            store?.Dispose(); store = null;
            log?.Dispose(); log = null;
            OnTearDown();
        }

        private static KeyStruct Key(int i) => new() { kfield1 = i, kfield2 = i };

        private void Fill()
        {
            using var session = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Quiet>(new Quiet());
            for (var i = 0; i < Keys; i++)
            {
                var v = new ValueStruct { vfield1 = i, vfield2 = i };
                _ = session.BasicContext.Upsert(Key(i), SpanByte.FromPinnedVariable(ref v), Empty.Default);
            }
            store.Log.FlushAndEvict(wait: true);
        }

        private void Compact()
        {
            using var session = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Quiet>(new Quiet());
            _ = session.Compact(store.Log.SafeReadOnlyAddress, CompactionType.Lookup);
        }

        private static long Completed(BasicContext<KeyStruct, InputStruct, OutputStruct, Empty, Quiet, StructStoreFunctions, StructAllocator> context, out int answers)
        {
            _ = context.CompletePendingWithOutputs(out var completed, wait: true);
            (answers, var value) = (0, -1L);
            using (completed)
                while (completed.Next())
                {
                    answers++;
                    if (completed.Current.Status.Found) value = completed.Current.Output.value.vfield2;
                }
            return value;
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("Compaction")]
        public void A_read_waiting_on_the_device_while_its_record_moves_is_answered([Values] bool mutant, [Values] bool movedToDisk)
        {
            Fill();
            ReadsBelowBegin.AnswersAMovedChainForTest = mutant;
            using var session = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Quiet>(new Quiet());
            var (found, again) = (0, ReadsBelowBegin.ReadAgain);
            for (var i = 0; i < 20; i++)
            {
                InputStruct input = default;
                OutputStruct output = default;
                ClassicAssert.IsTrue(session.BasicContext.Read(Key(i), ref input, ref output).IsPending, "CONTROL: the record is on the device");
                var begin = store.Log.BeginAddress;
                Compact();
                ClassicAssert.Greater(store.Log.BeginAddress, begin, "CONTROL: the compaction moved BeginAddress while the read waited");
                if (movedToDisk) store.Log.FlushAndEvict(wait: true);
                if (Completed(session.BasicContext, out var answers) == i) found++;
                ClassicAssert.AreEqual(1, answers, "a read made again is answered once");
                store.Log.FlushAndEvict(wait: true);
            }
            ClassicAssert.AreEqual(mutant ? 0 : 20, found, "MUTANT (the moved chain's end is the answer): every one of them reads absent");
            ClassicAssert.AreEqual(mutant ? 0 : 20, ReadsBelowBegin.ReadAgain - again);

            InputStruct none = default;
            OutputStruct never = default;
            ClassicAssert.IsTrue(session.BasicContext.Read(Key(Keys + 1), ref none, ref never).NotFound, "a key never written stays absent");
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("Compaction")]
        public async Task Readers_beside_compactions_never_miss_a_live_key()
        {
            Fill();
            using var stop = new CancellationTokenSource();
            long reads = 0, absent = 0;
            var readers = new Task[4];
            for (var r = 0; r < readers.Length; r++)
            {
                var random = new Random(r);
                readers[r] = Task.Factory.StartNew(() =>
                {
                    using var session = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Quiet>(new Quiet());
                    while (!stop.IsCancellationRequested)
                    {
                        InputStruct input = default;
                        OutputStruct output = default;
                        var key = random.Next(Keys);
                        var status = session.BasicContext.Read(Key(key), ref input, ref output);
                        var value = status.IsPending ? Completed(session.BasicContext, out _) : status.Found ? output.value.vfield2 : -1;
                        _ = Interlocked.Increment(ref reads);
                        if (value != key) _ = Interlocked.Increment(ref absent);
                    }
                }, TaskCreationOptions.LongRunning);
            }
            var again = ReadsBelowBegin.ReadAgain;
            for (var round = 0; round < 60; round++) Compact();
            stop.Cancel();
            await Task.WhenAll(readers);
            TestContext.Progress.WriteLine($"{reads} reads beside 60 compactions, {ReadsBelowBegin.ReadAgain - again} made again, {absent} absent");
            ClassicAssert.Greater(ReadsBelowBegin.ReadAgain - again, 0, "CONTROL: compactions moved chains under reads");
            ClassicAssert.AreEqual(0, absent, "no reader missed a live key");
        }
    }
}
