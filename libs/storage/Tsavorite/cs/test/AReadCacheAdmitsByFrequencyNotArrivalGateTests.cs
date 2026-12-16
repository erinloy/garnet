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
    /// Ziltch broker 12-15: the read cache (a FIFO log with a second chance on a hit in its oldest fraction) re-read its cold answers at
    /// 256 MiB-2 GiB of reuse distance against a 512 MiB cache, so a loop over a working set past the cache's size hit almost nothing: every
    /// record aged out before its next read. TinyLFU admission (ReadCacheAdmission.cs) keeps a copy out unless its frequency beats the head's
    /// victim, so the cache holds a fixed share of the loop, and a one-off scan cannot flush a hot set. Each test runs both arms on one
    /// workload; the FIFO arm (no sketch: SetReadCacheAdmission(null), the cache as it was) is the MUTANT and must measure the failure.
    /// </summary>
    [TestFixture]
    internal class AReadCacheAdmitsByFrequencyNotArrivalGateTests : TestBase
    {
        private const long CacheBytes = 1L << 20, PageBytes = 1L << 14;

        private TsavoriteKV<StructStoreFunctions, StructAllocator> store;
        private ClientSession<KeyStruct, InputStruct, OutputStruct, Empty, Functions, StructStoreFunctions, StructAllocator> session;
        private IDevice log;

        private void Open(bool admits, bool window = true)
        {
            DeleteDirectory(MethodTestDir, wait: true);
            log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "admission.log"), deleteOnClose: true);
            store = new(new KVSettings { IndexSize = 1L << 16, LogDevice = log, PageSize = 1L << 16, LogMemorySize = 1L << 20, SegmentSize = 1L << 22,
                                         ReadCacheEnabled = true, ReadCacheMemorySize = CacheBytes, ReadCachePageSize = PageBytes }
                , StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance)
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
            session = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Functions>(new Functions());
            MeasureRecordBytes();
            // the sketch at a word a record the cache holds, as a band sizes it (one word per BytesPerSketchWord of cache)
            store.SetReadCacheAdmission(admits ? new ReadCacheFrequencySketch(Capacity() * sizeof(long), window) : null);
        }

        private void Close()
        {
            session?.Dispose(); session = null;
            store?.Dispose(); store = null;
            log?.Dispose(); log = null;
        }

        [TearDown]
        public void TearDown()
        {
            Close();
            OnTearDown();
        }

        // Records the cache holds: its bytes over one record's, measured by the first offers into the empty cache (keys no loop asks).
        private long Capacity() => CacheBytes / recordBytes;

        private long recordBytes;

        private void MeasureRecordBytes()
        {
            var from = store.readcacheBase.GetTailAddress();
            for (var k = 0; k < 256; k++)
            {
                var key = new KeyStruct { kfield1 = k, kfield2 = 2 };
                var value = new ValueStruct { vfield1 = k, vfield2 = 0 };
                ClassicAssert.IsTrue(session.BasicContext.ConditionalInsertReadCache(key, SpanByte.FromPinnedVariable(ref value), store.Log.TailAddress), "PREMISE: an empty cache takes the offer");
            }
            recordBytes = (store.readcacheBase.GetTailAddress() - from) / 256;
            ClassicAssert.Greater(recordBytes, 0);
        }

        // A key the main log never held: a miss is a cold read, answered by offering its value, as a store's runs answer one.
        private bool Get(int k)
        {
            var key = new KeyStruct { kfield1 = k, kfield2 = 1 };
            InputStruct input = default;
            OutputStruct output = default;
            var status = session.BasicContext.Read(key, ref input, ref output);
            if (status.IsPending)
                _ = session.BasicContext.CompletePending(wait: true);
            if (status.Found)
            {
                ClassicAssert.AreEqual(k, output.value.vfield1, "a hit serves the key's own value");
                return true;
            }
            var value = new ValueStruct { vfield1 = k, vfield2 = 0 };
            _ = session.BasicContext.ConditionalInsertReadCache(key, SpanByte.FromPinnedVariable(ref value), store.Log.TailAddress);
            return false;
        }

        private (long Hits, long Reads) Loop(int from, int keys, int passes)
        {
            long hits = 0, reads = 0;
            for (var pass = 0; pass < passes; pass++)
                for (var k = from; k < from + keys; k++, reads++)
                    if (Get(k))
                        hits++;
            return (hits, reads);
        }

        private (double Rate, long Keys, long Capacity) LoopHitRate(bool admits, int timesTheCache)
        {
            Open(admits);
            try
            {
                var keys = (int)(Capacity() * timesTheCache);
                _ = Loop(0, keys, 4);   // fills the cache and lets the sketch see every key
                var (hits, reads) = Loop(0, keys, 6);
                ClassicAssert.Greater(reads - hits, 2 * Capacity(), "PREMISE: the loop offered more than the cache holds (it turned over)");
                return ((double)hits / reads, keys, Capacity());
            }
            finally
            {
                Close();
            }
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("ReadCache")]
        public void A_loop_over_a_working_set_past_the_cache_hits_by_admission_where_the_fifo_misses([Values(2, 4)] int timesTheCache)
        {
            var (fifo, keys, capacity) = LoopHitRate(admits: false, timesTheCache);
            var (tinyLfu, _, _) = LoopHitRate(admits: true, timesTheCache);
            TestContext.Progress.WriteLine($"loop of {keys:N0} keys ({timesTheCache}x a cache of ~{capacity:N0} records): FIFO hit rate {fifo:P1}, TinyLFU {tinyLfu:P1}");
            ClassicAssert.Less(fifo, 0.05, $"MUTANT (FIFO): a loop past the cache ages every record out before its next read ({fifo:P1})");
            ClassicAssert.Greater(tinyLfu, 0.5 / timesTheCache,
                $"admission keeps a fixed share of the loop: at least half its share of the working set ({tinyLfu:P1} at {timesTheCache}x; FIFO {fifo:P1})");
        }

        /// <summary>rg 12-16 (Ziltch broker, after the aging fix): 76% of copies refused while 16.8M device re-reads came back within 32 MiB of a
        /// 256 MiB cache. A hot set saturates its counters, so every head victim stands at the top and no newcomer passes it by two. W-TinyLFU's
        /// window admits a key refused once and asked again while the window still names it. MUTANT: the sketch with no window (TinyLFU as it was).</summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("ReadCache")]
        public void A_key_re_read_soon_after_its_refusal_is_admitted_over_a_saturated_hot_set([Values] bool window)
        {
            Open(admits: true, window);
            var hot = (int)Capacity();
            _ = Loop(0, hot, 12);   // a hot set the size of the cache, read until its counters saturate
            var refused = store.ReadCacheAdmissions.Refused;
            const int Newcomers = 200;
            long held = 0;
            for (var k = 2_000_000; k < 2_000_000 + Newcomers; k++)
            {
                _ = Get(k);   // first sight: refused
                _ = Get(k);   // asked again at once
                if (Get(k))
                    held++;
            }
            ClassicAssert.Greater(store.ReadCacheAdmissions.Refused, refused, "PREMISE: the cache was full and admission refused the newcomers' first copies");
            TestContext.Progress.WriteLine($"{(window ? "W-TinyLFU" : "TinyLFU")}: {held} of {Newcomers} newcomers held on their third read; window admits {store.ReadCacheAdmitsWindow}");
            if (window)
                ClassicAssert.GreaterOrEqual(held, Newcomers * 9 / 10, $"a key refused and asked again at once is admitted by the window ({held} of {Newcomers})");
            else
                ClassicAssert.Less(held, Newcomers / 10, $"MUTANT (no window): a saturated hot set refuses every newcomer however soon it is asked again ({held} of {Newcomers})");
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("ReadCache")]
        public void A_one_off_scan_of_ten_caches_does_not_flush_a_hot_set([Values] bool admits)
        {
            Open(admits);
            var hot = (int)(Capacity() / 4);
            _ = Loop(0, hot, 8);   // a hot set, a quarter of the cache, read again and again
            var (hotHits, hotReads) = Loop(0, hot, 1);
            ClassicAssert.AreEqual(hotReads, hotHits, "PREMISE: the hot set is held");

            var scan = (int)(Capacity() * 10);
            var (scanHits, _) = Loop(1_000_000, scan, 1);   // ten caches of keys read once each
            ClassicAssert.AreEqual(0, scanHits, "PREMISE: the scan's keys are each read once");
            if (admits)
                ClassicAssert.Greater(store.ReadCacheAdmissions.Refused, 0, "PREMISE: the cache filled and admission judged the scan's copies");
            else
                ClassicAssert.Greater(store.readcacheBase.GetTailAddress(), 2 * CacheBytes, "PREMISE: the scan turned the cache over");

            var (after, reads) = Loop(0, hot, 1);
            var rate = (double)after / reads;
            TestContext.Progress.WriteLine($"{(admits ? "TinyLFU" : "FIFO")}: hot set of {hot:N0} after a scan of {scan:N0}: {rate:P1} hit");
            if (admits)
                ClassicAssert.GreaterOrEqual(rate, 0.95, $"the scan did not flush the hot set ({after:N0} of {reads:N0} hit)");
            else
                ClassicAssert.Less(rate, 0.05, $"MUTANT (FIFO): the scan flushed the hot set ({after:N0} of {reads:N0} hit)");
        }
    }
}
