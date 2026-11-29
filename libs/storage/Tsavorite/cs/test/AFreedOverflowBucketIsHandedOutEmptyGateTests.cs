// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;

namespace Tsavorite.test
{
    /// <summary>
    /// A FREED OVERFLOW BUCKET IS HANDED OUT EMPTY (ziltch 11-29). A trim frees every unreached bucket below its line into the
    /// allocator's free list as it stands, and FindOrCreateTag links whatever Allocate returns. A bucket that still held a former chain's
    /// words then resurrected them: read-cache addresses whose pages had closed, met by the next clean checkpoint copy as
    /// ReadCacheChainLostException (the churn gate, red about one run in three until this). The allocator clears a reused record and
    /// counts it; a fresh record is already zero.
    /// </summary>
    [TestFixture]
    internal class AFreedOverflowBucketIsHandedOutEmptyGateTests
    {
        [Test]
        [Category("TsavoriteKV")]
        public unsafe void A_bucket_freed_with_words_in_it_comes_back_from_the_free_list_zeroed([Values(false, true)] bool native)
        {
            using var allocator = new MallocFixedPageSize<HashBucket>(native: native);
            var first = allocator.Allocate();
            var b = (HashBucket*)allocator.GetPhysicalAddress(first);
            for (var slot = 0; slot < Constants.kEntriesPerBucket; slot++) b->bucket_entries[slot] = 0x7000_0000_0000L + slot + 1;
            allocator.Free(first);

            var again = allocator.Allocate();
            ClassicAssert.AreEqual(first, again, "CONTROL: the free list hands back the freed bucket");
            var reused = (HashBucket*)allocator.GetPhysicalAddress(again);
            for (var slot = 0; slot < Constants.kEntriesPerBucket; slot++)
                ClassicAssert.AreEqual(0L, reused->bucket_entries[slot], $"MUTANT: slot {slot} of a reused bucket kept its former word");
            ClassicAssert.AreEqual(1L, allocator.DirtyReuses, "the reuse of a bucket that held words is counted");

            allocator.Free(again);
            _ = allocator.Allocate();
            ClassicAssert.AreEqual(1L, allocator.DirtyReuses, "an empty bucket's reuse is not counted");
        }
    }
}
