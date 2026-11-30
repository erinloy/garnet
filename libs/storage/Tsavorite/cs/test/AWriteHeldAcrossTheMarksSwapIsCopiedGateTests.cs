// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.IO;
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
    using Image = AnIndexImageKeptByItsDirtyChainsEqualsAWholeCopyGateTests.Image;

    /// <summary>
    /// A WRITE HELD ACROSS THE MARKS' SWAP IS COPIED (ziltch 11-30, plan:unit/an-index-image-take-never-misses-a-marked-chain). After a grow the
    /// first take is whole and swaps the dirty marks for an array of the new size. An op that read the old array (FindTag) and writes its bucket
    /// after the take copied that chain marks the old array, which no take reads: the image keeps the chain's old word, a key recovery loses.
    /// The take now waits out every op that may hold the old array before it copies. Here one op is held between its find and its CAS while
    /// the take runs on another thread, so the order is fixed, not raced.
    /// </summary>
    [TestFixture]
    internal class AWriteHeldAcrossTheMarksSwapIsCopiedGateTests : TestBase
    {
        private static KeyStruct Key(int i) => new() { kfield1 = i, kfield2 = i + 1 };

        [Test]
        public unsafe void A_cas_by_an_op_that_read_the_old_marks_is_in_the_next_take()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "hlog.log"), deleteOnClose: true);
            using var store = new TsavoriteKV<StructStoreFunctions, StructAllocator>(
                new KVSettings { IndexSize = 1L << 12, LogDevice = device, PageSize = 1L << 12, LogMemorySize = 1L << 20, CheckpointDir = MethodTestDir },
                StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance),
                (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
            store.TracksDirtyChains = true;
            using (var s = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Functions>(new Functions()))
                for (var i = 0; i < 200; i++)
                {
                    var v = new ValueStruct { vfield1 = i, vfield2 = i };
                    _ = s.BasicContext.Upsert(Key(i), SpanByte.FromPinnedVariable(ref v), Empty.Default);
                }

            var key = Key(7);
            HashEntryInfo Find()
            {
                var hei = new HashEntryInfo(store.GetKeyHash(key));
                ClassicAssert.IsTrue(store.FindTag(ref hei), "premise: the key's tag stands");
                return hei;
            }
            var kept = new Image();
            _ = store.CopyDirtyChains(kept, 512);
            ClassicAssert.IsTrue(store.GrowIndexAsync().GetAwaiter().GetResult(), "premise: the table grows");

            store.epoch.Resume();
            var held = Find();   // reads the marks before the swap
            var moved = held.Address + 8;   // a word the image has not seen; only the words are compared
            var take = Task.Run(() => store.CopyDirtyChains(kept, 512));
            var tookWhileHeld = take.Wait(2_000);   // the old order: the whole take finishes while the op still holds the old marks
            ClassicAssert.IsTrue(held.TryCAS(moved), "premise: the held op's CAS lands");
            store.epoch.Suspend();
            ClassicAssert.IsTrue(take.Wait(30_000), "the take finishes once the held op leaves");
            ClassicAssert.IsTrue(take.Result.Whole, "premise: the first take after a grow is whole");

            _ = store.CopyDirtyChains(kept, 512);
            var whole = new Image();
            store.MarkImageWhole();
            _ = store.CopyDirtyChains(whole, 512);
            var differ = AnIndexImageKeptByItsDirtyChainsEqualsAWholeCopyGateTests.Differences(kept, whole);
            ClassicAssert.AreEqual(0, differ.Count, $"THE MEASURE (the take {(tookWhileHeld ? "ran beside" : "waited for")} the held op): " + string.Join("; ", differ));
            ClassicAssert.IsFalse(tookWhileHeld, "the whole take finished while an op that read the old marks was still writing");
        }
    }
}
