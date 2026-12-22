// Copyright (c) Microsoft Corporation. Licensed under the MIT license.

using System;
using System.Threading;

namespace Tsavorite.core
{
    /// <summary>One bounded step of a live index scrub: entries it cleared, CASes it lost to a writer (skipped, never waited on),
    /// the bucket the next step starts at, whether the table is done, whether the step was refused (an index resize in flight), and the
    /// main-log entries it passed at or above begin: summed over a pass, the hash chains standing.
    /// <see cref="ReadCacheCleared"/> counts, of <see cref="Cleared"/>, entries headed by read-cache copies whose main-log chain lies below begin;
    /// <see cref="ReservedCleared"/> counts, of it, slots a write reserved for its key's tag and left with no record.</summary>
    public readonly record struct IndexScrubStep(long Cleared, long Lost, long Next, bool Done, bool Refused, long Standing = 0, long ReadCacheCleared = 0, long ReservedCleared = 0);

    public partial class TsavoriteKV<TStoreFunctions, TAllocator> : TsavoriteBase
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        /// <summary>
        /// LIVE INDEX GC, one bounded step: clears every main-log hash entry below the log's BeginAddress in buckets
        /// [<paramref name="from"/>, <paramref name="from"/> + <paramref name="buckets"/>) and their overflow buckets. Such an entry
        /// names no record a read can reach (FindRecord answers not-found below begin), so clearing it changes no read; an insert
        /// that passes one already clears it lazily (FindTagOrFreeInternal) - this is that same CAS, done eagerly, so the table's
        /// live entries follow the log's begin. A CAS that loses to a writer skips the entry. The caller holds the cursor
        /// (<see cref="IndexScrubStep.Next"/>), so a kill resumes at the last step it kept. Epoch-protected for the step, so an index
        /// resize cannot swap the table under it; refused while one is in flight. Tentative entries are left alone. A read-cache-headed entry
        /// whose main-log chain starts below begin is cleared too: its copies are of records a window dropped, and would still be read.
        /// So is a reserved slot (a tag with no address, left by a write that then declined): a write still holding it retries, for its head
        /// CAS is refused once the slot is empty or another tag's (<see cref="HashEntryInfo"/>.TryCAS).
        /// </summary>
        public unsafe IndexScrubStep ScrubEntriesBelowBegin(long from, long buckets)
        {
            var protect = !epoch.ThisInstanceProtected();
            if (protect) epoch.Resume();
            try
            {
                var phase = stateMachineDriver.SystemState.Phase;
                if (resizeInfo.status != ResizeOperationStatus.DONE || phase == Phase.PREPARE_GROW || phase == Phase.IN_PROGRESS_GROW)
                    return new(0, 0, from, false, true);
                var version = resizeInfo.version;
                var tableSize = state[version].size;
                var begin = hlogBase.BeginAddress;
                var end = Math.Min(tableSize, Math.Max(from, 0) + buckets);
                long cleared = 0, lost = 0, standing = 0, readCacheCleared = 0, reservedCleared = 0;
                for (var bucket = Math.Max(from, 0); bucket < end; bucket++)
                {
                    var b = state[version].tableAligned + bucket;
                    while (true)
                    {
                        for (var slot = 0; slot < Constants.kOverflowBucketIndex; slot++)
                        {
                            HashBucketEntry entry = default;
                            entry.word = b->bucket_entries[slot];
                            if (entry.word == 0 || entry.Tentative)
                                continue;
                            var head = entry.IsReadCache ? MainLogUnderReadCache(entry.word) : entry.Address;
                            if (head < 0)
                                continue;   // a copy the read cache is evicting, or copies with no main-log record (cold answers): left to eviction
                            if (head >= begin) { standing++; continue; }
                            // Latch-free read cache: the entry is the only structural CAS (CASRecordIntoChain), so an insert under the copies moves the word.
                            if (Interlocked.CompareExchange(ref b->bucket_entries[slot], 0, entry.word) == entry.word)
                            { cleared++; MarkChainDirty(bucket); if (entry.IsReadCache) readCacheCleared++; else if (head == LogAddress.kTempInvalidAddress) reservedCleared++; }
                            else lost++;
                        }
                        var overflow = b->bucket_entries[Constants.kOverflowBucketIndex] & LogAddress.kAddressBitMask;
                        if (overflow == 0) break;
                        b = (HashBucket*)overflowBucketsAllocator.GetPhysicalAddress(overflow);
                    }
                }
                return new(cleared, lost, end, end >= tableSize, false, standing, readCacheCleared, reservedCleared);
            }
            finally
            {
                if (protect) epoch.Suspend();
            }
        }

        // The main-log address a read-cache prefix ends on, or -1 when a link is at or below the read cache's head (an eviction owns it) or
        // the chain holds no main-log record. Called under the epoch, so no read-cache page above its head is freed under the walk.
        private long MainLogUnderReadCache(long word)
        {
            var link = word & LogAddress.kAddressBitMask;   // the read-cache bit is inside the address bits
            while (LogAddress.IsReadCache(link))
            {
                if (LogAddress.AbsoluteAddress(link) < readcacheBase.HeadAddress)
                    return -1;
                link = LogRecord.GetInfo(readcacheBase.GetPhysicalAddress(link)).PreviousAddress;
            }
            return link <= LogAddress.kTempInvalidAddress ? -1 : link;
        }
    }
}
