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
    /// Ziltch plan:unit/a-record-dropped-in-its-window-leaves-the-read-cache-too (frontier #101287): a cold window drops a record by moving
    /// begin past it, with no tombstone, so nothing invalidated a read-cache copy of it: the key still read its dropped value, and the scrub
    /// skipped every read-cache-headed entry, so the slot stood until the read cache evicted. The scrub now clears an entry whose copies sit
    /// on a main-log chain below begin. Mutant: skip read-cache entries again (the copies still read, ReadCacheCleared is 0).
    /// </summary>
    [TestFixture]
    internal class ADroppedRecordsReadCacheCopyLeavesWithItsEntryTests : TestBase
    {
        private const int Keys = 2000;

        private TsavoriteKV<StructStoreFunctions, StructAllocator> store;
        private IDevice log;

        private sealed class Quiet : Functions
        {
            public override void ReadCompletionCallback(ref DiskLogRecord diskLogRecord, ref InputStruct input, ref OutputStruct output, Empty ctx, Status status, RecordMetadata recordMetadata) { }
        }

        [SetUp]
        public void Setup()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "rcdrop.log"), deleteOnClose: true);
            store = new(new KVSettings { IndexSize = 1L << 16, LogDevice = log, PageSize = 1L << 12, LogMemorySize = 1L << 20, SegmentSize = 1L << 22,
                                         ReadCacheEnabled = true, ReadCacheMemorySize = 1L << 22, ReadCachePageSize = 1L << 12 }
                , StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance)
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
        }

        [TearDown]
        public void TearDown()
        {
            store?.Dispose(); store = null;
            log?.Dispose(); log = null;
            OnTearDown();
        }

        private static KeyStruct Key(int i) => new() { kfield1 = i, kfield2 = i };

        private static (bool Found, long Value) Read(BasicContext<KeyStruct, InputStruct, OutputStruct, Empty, Quiet, StructStoreFunctions, StructAllocator> context, int i)
        {
            InputStruct input = default;
            OutputStruct output = default;
            var status = context.Read(Key(i), ref input, ref output);
            if (status.IsPending)
            {
                _ = context.CompletePendingWithOutputs(out var outputs, wait: true);
                (status, output) = GetSinglePendingResult(outputs);
            }
            return (status.Found, status.Found ? output.value.vfield2 : -1);
        }

        private static void Write(BasicContext<KeyStruct, InputStruct, OutputStruct, Empty, Quiet, StructStoreFunctions, StructAllocator> context, int i)
        {
            var value = new ValueStruct { vfield1 = i, vfield2 = i * 10 };
            _ = context.Upsert(Key(i), SpanByte.FromPinnedVariable(ref value), Empty.Default);
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("ReadCache")]
        public void A_scrub_clears_the_read_cache_copies_of_records_below_begin_and_keeps_the_rest()
        {
            using var session = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Quiet>(new Quiet());
            var context = session.BasicContext;
            for (var i = 0; i < Keys / 2; i++) Write(context, i);
            var begin = store.Log.TailAddress;
            for (var i = Keys / 2; i < Keys; i++) Write(context, i);
            store.Log.FlushAndEvict(wait: true);
            for (var i = 0; i < Keys; i++)
                ClassicAssert.AreEqual((true, (long)i * 10), Read(context, i), $"CONTROL: key {i} reads from disk and is copied to the read cache");

            store.Log.ShiftBeginAddress(begin);   // the window drops the first half in place: no tombstone, no copy carried
            var copies = 0;
            for (var i = 0; i < Keys / 2; i++) if (Read(context, i).Found) copies++;
            ClassicAssert.Greater(copies, 0, "CONTROL (the defect): a dropped record still reads from its read-cache copy");

            long cleared = 0, readCacheCleared = 0, at = 0;
            while (true)
            {
                var step = store.ScrubEntriesBelowBegin(at, 64);
                ClassicAssert.IsFalse(step.Refused);
                (cleared, readCacheCleared, at) = (cleared + step.Cleared, readCacheCleared + step.ReadCacheCleared, step.Next);
                if (step.Done) break;
            }

            ClassicAssert.Greater(readCacheCleared, 0, "the scrub clears entries headed by copies of dropped records");
            ClassicAssert.LessOrEqual(readCacheCleared, cleared);
            for (var i = 0; i < Keys / 2; i++)
                ClassicAssert.AreEqual((false, -1L), Read(context, i), $"dropped key {i} reads absent once its entry is cleared");
            for (var i = Keys / 2; i < Keys; i++)
                ClassicAssert.AreEqual((true, (long)i * 10), Read(context, i), $"CONTROL: key {i} above begin keeps its value");
            ClassicAssert.AreEqual(0, store.ScrubEntriesBelowBegin(0, store.IndexSize).Cleared, "a second pass finds nothing to clear");
        }
    }
}
