// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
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
    /// Ziltch 12-27: a writer with no free page stands in WaitToAllocate until the size tracker's resizer frees one. The resizer waited on the
    /// threadpool; with every worker held by such writers it had been signalled and stood in the pool's queue, so the site answered nothing until
    /// the pool grew. Here every worker of the pool is held for the test's length and a writer on its own thread turns many times the budget's pages.
    /// </summary>
    [TestFixture]
    [NonParallelizable]
    internal class ALogTrimsItselfWhenThePoolIsFullTests : TestBase
    {
        private const int PageBits = 12, Pages = 64, BudgetPages = 16, PagesWritten = 400;

        [SetUp]
        public void Setup() { DeleteDirectory(MethodTestDir); _ = Directory.CreateDirectory(MethodTestDir); }

        [TearDown]
        public void TearDown() => OnTearDown();

        [Test]
        [Category("TsavoriteKV")]
        public void A_writer_past_the_budget_goes_on_while_no_pool_thread_is_free()
        {
            using var device = new NullDevice();   // its writes complete on the caller's thread, so only the resizer could want the pool
            var store = new TsavoriteKV<StructStoreFunctions, StructAllocator>(
                new() { IndexSize = 1L << 16, LogDevice = device, LogMemorySize = (long)Pages << PageBits, PageSize = 1L << PageBits, CheckpointDir = MethodTestDir },
                StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance),
                (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
            var budget = (long)BudgetPages << PageBits;
            var tracker = new LogSizeTracker<StructStoreFunctions, StructAllocator>(store.Log, budget, budget / 8, budget / 16, logger: null);
            store.Log.SetLogSizeTracker(tracker);
            tracker.Start(CancellationToken.None);
            Thread.Sleep(200);   // the resizer stands in its wait before the pool is filled

            ThreadPool.GetMaxThreads(out var maxWorkers, out var maxIo);
            using var release = new ManualResetEventSlim();
            int held = 0, asked = 3 * Environment.ProcessorCount;   // more than the cap: the test host holds some of the workers itself
            ClassicAssert.IsTrue(ThreadPool.SetMaxThreads(Environment.ProcessorCount, maxIo), "the pool takes its cap");
            Exception fault = null;
            var writer = new Thread(() =>
            {
                try
                {
                    using var session = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Functions>(new Functions());
                    for (var i = 0; store.Log.TailAddress < (long)PagesWritten << PageBits; i++)
                    {
                        var key = new KeyStruct { kfield1 = i, kfield2 = i + 1 };
                        var v = new ValueStruct { vfield1 = i, vfield2 = i + 1 };
                        _ = session.BasicContext.Upsert(key, SpanByte.FromPinnedVariable(ref v), Empty.Default);
                    }
                }
                catch (Exception e) { fault = e; }
            })
            { IsBackground = true };
            bool done;
            try
            {
                for (var i = 0; i < asked; i++) _ = ThreadPool.UnsafeQueueUserWorkItem(_ => { _ = Interlocked.Increment(ref held); release.Wait(); }, null);
                for (int was = -1, tries = 0; tries < 60 && (was != Volatile.Read(ref held) || was <= 0); tries++) { was = Volatile.Read(ref held); Thread.Sleep(1000); }
                ClassicAssert.Greater(asked, Volatile.Read(ref held), "control: some of what the pool was asked finds no thread, so none is free");
                writer.Start();
                done = writer.Join(TimeSpan.FromSeconds(20));
                TestContext.Progress.WriteLine($"full pool: done {done}, tail page {store.Log.TailAddress >> PageBits}, allocated {store.Log.AllocatedPageCount}");
            }
            finally
            {
                release.Set();
                _ = ThreadPool.SetMaxThreads(maxWorkers, maxIo);
            }

            ClassicAssert.IsTrue(writer.Join(TimeSpan.FromSeconds(60)), "control: with the pool free again the writer ends either way");
            ClassicAssert.IsNull(fault, fault?.ToString());
            ClassicAssert.IsTrue(done, "the writer waited for a page that only a pool thread would have freed");
            tracker.Stop(wait: true);
            store.Dispose();
        }
    }
}
