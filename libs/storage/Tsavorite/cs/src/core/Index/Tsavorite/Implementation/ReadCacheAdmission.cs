// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Threading;

namespace Tsavorite.core
{
    /// <summary>
    /// TinyLFU's frequency sketch (Einziger, Friedman and Manes, "TinyLFU: A Highly Efficient Cache Admission Policy", 2017): a count-min
    /// sketch of 4-bit counters, sixteen to a word, four counters a key. Fixed-size: its bytes are set at construction and never grow with
    /// the keys seen. Aging is the paper's reset: after <see cref="SampleSize"/> increments every counter is halved, so a key's estimate
    /// is its recent frequency. The halving is done inline by the increment that crosses the sample (no timer, no thread).
    /// Concurrent increments race benignly: a lost one under-counts by one, and a reset racing an increment may halve it.
    /// </summary>
    public sealed class ReadCacheFrequencySketch
    {
        private const long ResetMask = 0x7777_7777_7777_7777L;
        private static readonly ulong[] Seeds = [0x9E3779B97F4A7C15UL, 0xC2B2AE3D27D4EB4FUL, 0x165667B19E3779F9UL, 0xD6E8FEB86659FD93UL];

        private readonly long[] table;
        private readonly int indexShift;

        // W-TinyLFU's window, as a FIFO log can hold it (rg 12-16, Ziltch broker: 76% of copies refused while 16.8M device re-reads came back
        // within 32 MiB of a 256 MiB cache). A saturated hot set holds every head victim at 15, and a candidate must pass it by two, so a key
        // re-read in a burst never got in before its counters could agree. The window remembers the keys just refused, direct-mapped by hash
        // (a quarter word a sketch word: ~0.8% of a band's bytes); a key refused and asked again while its slot still names it is admitted by
        // recency. A slot is overwritten by the next refusal that maps to it, so the window ages with no timer and no sweep.
        private readonly long[] window;
        private readonly int windowShift;
        private long size;
        private int resetting;
        private long resets;

        /// <summary>A sketch of at most <paramref name="bytes"/> (rounded down to a power of two words, at least one), and its window of a
        /// quarter as many words; <paramref name="window"/> false keeps no window (plain TinyLFU, the arm a gate measures against).</summary>
        public ReadCacheFrequencySketch(long bytes, bool window = true)
        {
            var words = (long)BitOperations.RoundUpToPowerOf2((ulong)Math.Max(8, bytes) / 8 + 1) >> 1;
            words = Math.Clamp(words, 1, 1L << 30);
            table = new long[words];
            indexShift = 64 - BitOperations.Log2((ulong)words);
            var windowWords = window ? Math.Max(1, words >> 2) : 0;
            this.window = new long[windowWords];
            windowShift = windowWords == 0 ? 0 : 64 - BitOperations.Log2((ulong)windowWords);
            SampleSize = 10 * words;   // the paper's W: ten increments a word (one word ~ one cached record at the band's sizing)
        }

        /// <summary>The bytes this sketch holds, fixed for its life.</summary>
        public long Bytes => ((long)table.Length + window.Length) * sizeof(long);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int WindowSlot(long hash) => windowShift == 64 ? 0 : (int)(((ulong)hash * 0x9E3779B97F4A7C15UL) >> windowShift);

        // 0 marks an empty slot, so a key whose hash is 0 is remembered as 1 (a collision costs one admission, never a wrong read)
        private static long WindowMark(long hash) => hash == 0 ? 1 : hash;

        /// <summary>Remembers a key the cache just refused, so its next ask while the slot still names it is admitted by recency.</summary>
        public void NoteRefused(long hash)
        {
            if (window.Length != 0)
                Volatile.Write(ref window[WindowSlot(hash)], WindowMark(hash));
        }

        /// <summary>Whether the key was refused recently and its slot still names it; a true takes the slot, so one refusal admits once.</summary>
        public bool TakeRecentlyRefused(long hash)
        {
            if (window.Length == 0)
                return false;
            ref var slot = ref window[WindowSlot(hash)];
            var mark = WindowMark(hash);
            return Volatile.Read(ref slot) == mark && Interlocked.CompareExchange(ref slot, 0, mark) == mark;
        }

        /// <summary>Increments between two halvings of every counter.</summary>
        public long SampleSize { get; }

        /// <summary>Halvings done.</summary>
        public long Resets => Interlocked.Read(ref resets);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private (int Index, int Shift) Slot(long hash, int row)
        {
            var h = ((ulong)hash ^ (ulong)row) * Seeds[row];
            h ^= h >> 29;
            var index = indexShift == 64 ? 0 : (int)(h >> indexShift);
            return (index, (int)(h & 15) << 2);
        }

        /// <summary>The key's estimated recent frequency: the least of its four counters (0..15).</summary>
        public int Frequency(long hash)
        {
            var least = 15;
            for (var row = 0; row < 4; row++)
            {
                var (index, shift) = Slot(hash, row);
                least = Math.Min(least, (int)((Volatile.Read(ref table[index]) >>> shift) & 15));
            }
            return least;
        }

        /// <summary>Counts one access of the key and returns its estimate after it.</summary>
        public int Increment(long hash)
        {
            for (var row = 0; row < 4; row++)
            {
                var (index, shift) = Slot(hash, row);
                ref var word = ref table[index];
                for (var seen = Volatile.Read(ref word); ((seen >>> shift) & 15) < 15;)
                {
                    var was = Interlocked.CompareExchange(ref word, seen + (1L << shift), seen);
                    if (was == seen) break;
                    seen = was;
                }
            }
            // EVERY ACCESS IS IN THE SAMPLE, a saturated key's too (the paper's W counts accesses). Counting only increments that moved a
            // counter froze the cache (rg 12-16, nightly c13ca84b3e): a B+-tree page read ~200 times in its key range saturates at 15 in 15 reads,
            // so a sweep's whole sample was ~15 increments a page; the sample (81,920) was never reached, nothing was ever halved, every
            // victim stayed at 15, no candidate could pass 15 + 1, and the store refused 242,931 of 243,682 copies with 0 beats and 0 resets.
            if (Interlocked.Increment(ref size) >= SampleSize)
                Reset();
            return Frequency(hash);
        }

        // Every counter halved, and the sample with it: one thread does it, the others go on counting.
        private void Reset()
        {
            if (Interlocked.CompareExchange(ref resetting, 1, 0) != 0)
                return;
            try
            {
                if (Interlocked.Read(ref size) < SampleSize)
                    return;
                for (var i = 0; i < table.Length; i++)
                {
                    for (var seen = Volatile.Read(ref table[i]); ;)
                    {
                        var was = Interlocked.CompareExchange(ref table[i], (seen >>> 1) & ResetMask, seen);
                        if (was == seen) break;
                        seen = was;
                    }
                }
                _ = Interlocked.Exchange(ref size, Interlocked.Read(ref size) / 2);
                _ = Interlocked.Increment(ref resets);
            }
            finally
            {
                Volatile.Write(ref resetting, 0);
            }
        }
    }

    public unsafe partial class TsavoriteKV<TStoreFunctions, TAllocator> : TsavoriteBase
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        /// <summary>The read cache's admission (TinyLFU over its FIFO log); null admits every copy, the FIFO it was.</summary>
        ReadCacheFrequencySketch readCacheAdmission;

        long readCacheAdmitsRoom, readCacheAdmitsBeat, readCacheAdmitsRefused, readCacheAdmitsNoVictim, readCacheAdmitsWindow, readCacheVictimCursor;

        /// <summary>Copies admitted by the window: refused once, asked again while the window still named them (W-TinyLFU's recency arm).</summary>
        public long ReadCacheAdmitsWindow => Interlocked.Read(ref readCacheAdmitsWindow);

        /// <summary>The read cache admits a device or cold copy only while it has room or the copy's frequency beats a victim's at its head by more than one read
        /// (the record the next page turn evicts). A hit is counted in the sketch; a second chance is a hit and is never refused. The sketch's
        /// bytes are its owner's to count (a band counts them against its target). Null: every copy is admitted, a FIFO.</summary>
        public void SetReadCacheAdmission(ReadCacheFrequencySketch sketch) => readCacheAdmission = sketch;

        /// <summary>The admission this read cache uses, or null for none.</summary>
        public ReadCacheFrequencySketch ReadCacheAdmission => readCacheAdmission;

        /// <summary>Read-cache copies by admission: admitted with room to spare (no eviction), admitted by beating the head's victim, refused,
        /// and admitted because no victim could be read at the head (counted, never silent).</summary>
        public (long Room, long Beat, long Refused, long NoVictim) ReadCacheAdmissions =>
            (Interlocked.Read(ref readCacheAdmitsRoom), Interlocked.Read(ref readCacheAdmitsBeat), Interlocked.Read(ref readCacheAdmitsRefused), Interlocked.Read(ref readCacheAdmitsNoVictim));

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        void NoteReadCacheHit(long keyHash) => readCacheAdmission?.Increment(keyHash);

        /// <summary>A device or cold copy to the read cache, if admitted. Called under the epoch, as every copy is.</summary>
        internal bool TryAdmitToReadCache<TInput, TOutput, TContext, TSessionFunctionsWrapper, TSourceLogRecord>(in TSourceLogRecord inputLogRecord, TSessionFunctionsWrapper sessionFunctions,
                                        ref OperationState<TInput, TOutput, TContext> operationState, ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
            where TSourceLogRecord : ISourceLogRecord
            => AdmitToReadCache(stackCtx.hei.hash) && TryCopyToReadCache(in inputLogRecord, sessionFunctions, ref operationState, ref stackCtx);

        bool AdmitToReadCache(long keyHash)
        {
            if (readCacheAdmission is not { } sketch)
                return true;
            var candidate = sketch.Increment(keyHash);
            // Room: the tail's page is not yet the one whose turn evicts the head, so a copy displaces nothing.
            var head = readcacheBase.HeadAddress;
            if (readcacheBase.GetPage(readcacheBase.GetTailAddress()) - readcacheBase.GetPage(head) + 1 < readcacheBase.MaxAllocatedPageCount)
            {
                _ = Interlocked.Increment(ref readCacheAdmitsRoom);
                return true;
            }
            if (sketch.TakeRecentlyRefused(keyHash))
            {
                _ = Interlocked.Increment(ref readCacheAdmitsWindow);
                return true;
            }
            if (!TryReadCacheVictim(head, out var victimHash))
            {
                _ = Interlocked.Increment(ref readCacheAdmitsNoVictim);
                return true;
            }
            // By more than one: a loop reads every key once a pass, so a victim not yet read this pass trails the candidate just counted by
            // exactly one; a strict "greater" admitted every such candidate and churned the cache (12-15 gate: 0.3% hits on a 4x loop).
            if (candidate > sketch.Frequency(victimHash) + AdmissionMargin)
            {
                _ = Interlocked.Increment(ref readCacheAdmitsBeat);
                return true;
            }
            _ = Interlocked.Increment(ref readCacheAdmitsRefused);
            sketch.NoteRefused(keyHash);
            return false;
        }

        /// <summary>How far a candidate's frequency must pass the victim's beyond equal: one read's worth (see AdmitToReadCache).</summary>
        internal const int AdmissionMargin = 1;

        /// <summary>Words of the head page's start bitmap a victim search reads before it gives up.</summary>
        internal const int VictimSearchWords = 16;

        // A live record on the head page (the next to be evicted), found from a rotating word of the page's start bitmap. Under the epoch the
        // head page stays open while this reads it, though HeadAddress may move past it.
        bool TryReadCacheVictim(long head, out long victimHash)
        {
            victimHash = 0;
            var page = readcacheBase.GetPage(head);
            var pageStart = page << readcacheBase.LogPageSizeBits;
            var firstWord = (long)readcacheBase.GetPageIndexForPage(page) * readCacheStartWordsPerPage;
            var headSlot = (head - pageStart) >> 3;
            var from = headSlot >> 6;
            var words = readCacheStartWordsPerPage - from;
            if (words <= 0)
                return false;
            var start = from + (long)((ulong)Interlocked.Increment(ref readCacheVictimCursor) % (ulong)words);
            for (var n = 0; n < Math.Min(VictimSearchWords, words); n++)
            {
                var w = from + (start - from + n) % words;
                var bits = (ulong)Volatile.Read(ref readCacheStarts[firstWord + w]);
                if (w == from)
                    bits &= ulong.MaxValue << (int)(headSlot & 63);
                while (bits != 0)
                {
                    var bit = BitOperations.TrailingZeroCount(bits);
                    bits &= bits - 1;
                    var address = pageStart + ((w << 6) + bit << 3);
                    var logRecord = new LogRecord(readcacheBase.GetPhysicalAddress(address));
                    var info = logRecord.Info;
                    // a promoted hit's old copy (Invalid) and a copy in no chain are not what the turn takes from a key
                    if (info.IsNull || info.Invalid || info.PreviousAddress == LogAddress.kTempInvalidAddress)
                        continue;
                    victimHash = storeFunctions.GetKeyHashCode64(logRecord);
                    return true;
                }
            }
            return false;
        }
    }
}
