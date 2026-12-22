// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Threading;

namespace Tsavorite.core
{
    /// <summary>Where <see cref="TsavoriteKV{TStoreFunctions, TAllocator}.CopyDirtyChains"/> puts the buckets it copies: each at its offset in
    /// the index checkpoint's file layout (a main bucket at its index times 64, an overflow bucket after the sector-aligned main table at its
    /// logical address times 64), already fixed as a clean index checkpoint writes it.</summary>
    internal unsafe interface IIndexImageSink
    {
        /// <summary>Called once before any bucket: <paramref name="whole"/> says every chain follows (the image is rewritten, not patched).</summary>
        void Begin(bool whole, long mainBuckets, ulong alignedMainBytes);

        void Bucket(ulong offset, HashBucket* bucket);
    }

    /// <summary>The census of one <see cref="TsavoriteKV{TStoreFunctions, TAllocator}.CopyDirtyChains"/>: whether it copied every chain,
    /// how many chains and buckets it copied, and the clean census of what it copied.</summary>
    public readonly record struct DirtyChainsCopy(bool Whole, long Chains, long Buckets, CleanIndexCheckpointCensus Census, bool Deferred = false, long OverflowBuckets = 0, long Tail = 0);

    public partial class TsavoriteBase
    {
        // rg 11-20 (plan:unit/a-cold-chunk-index-opens-without-reading-its-table): the mesh broker's chunk store read its whole 451 MB
        // ht.dat at every open. An index image kept current in place is written by the chains that changed since it was last written, so
        // every write to a bucket marks its CHAIN: one bit per main bucket stands for that bucket and every overflow bucket linked under it.
        // Null when the store does not keep an image: a mark is then one null check.
        internal long[] dirtyChains;

        // The table the last copy was taken from. A copy over a different table (a grow, a halving or an overflow compaction swapped the
        // version) copies every chain, so no mark has to survive the swap.
        internal int imageVersion = -1;
        internal long imageSize;
        internal nint imageTable;

        /// <summary>Whether bucket writes mark their chains for an index image kept in place. Arming it makes the next copy whole.</summary>
        public bool TracksDirtyChains
        {
            get => Volatile.Read(ref dirtyChains) is not null;
            set
            {
                if (!value) { Volatile.Write(ref dirtyChains, null); imageVersion = -1; return; }
                if (dirtyChains is null) { imageVersion = -1; Volatile.Write(ref dirtyChains, NewDirtyChains()); }
            }
        }

        internal long[] NewDirtyChains() => new long[(state[resizeInfo.version].size + 63) >> 6];

        /// <summary>Marks the chain under main bucket <paramref name="bucketIndex"/> written: the next copy writes it.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void MarkChainDirty(long bucketIndex) => MarkChainDirty(dirtyChains, bucketIndex);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static void MarkChainDirty(long[] dirty, long bucketIndex)
        {
            if (dirty is null) return;
            var word = bucketIndex >> 6;
            if ((ulong)word >= (ulong)dirty.Length) return;   // an index from a table since swapped: the copy after the swap is whole
            var bit = 1L << (int)(bucketIndex & 63);
            if ((Volatile.Read(ref dirty[word]) & bit) == 0)
                _ = Interlocked.Or(ref dirty[word], bit);
        }

        /// <summary>The table changed shape: the next copy is whole.</summary>
        internal void MarkImageWhole() => imageVersion = -1;
    }

    public partial class TsavoriteKV<TStoreFunctions, TAllocator> : TsavoriteBase
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        /// <summary>A checkpoint first brings the store's <see cref="TsavoriteBase.IndexImage"/> current, so the image ends at or below the
        /// checkpoint's final address and a recovery from that checkpoint may open from it. Copies only the chains written since the last take.</summary>
        /// <summary>What the last checkpoint's image take copied.</summary>
        public DirtyChainsCopy LastIndexImageTake { get; private set; }

        /// <summary>Set by a caller whose checkpoint is on a deadline (a stop): a take that would copy the whole table is left to the next
        /// checkpoint. The image keeps its older take, which pairs with a later checkpoint and replays further, or none, and recovery reads the index.</summary>
        public bool IndexImageDefersWholeTake { get; set; }

        /// <summary>The largest redo a partial take is let write, counted 72 B a marked chain; above it the take is whole. Half the
        /// <see cref="IndexImageFile.HardRedoBytes"/> one redo can hold, so chains with overflow buckets still fit.</summary>
        public long IndexImageMaxRedoBytes { get; set; } = IndexImageFile.HardRedoBytes / 2;

        /// <summary>How many whole takes a deadline deferred.</summary>
        public long IndexImageWholeTakesDeferred { get; private set; }

        unsafe bool IndexImageTakeIsWhole() { var v = resizeInfo.version; var t = state[v]; return imageVersion != v || imageSize != t.size || imageTable != (nint)t.tableAligned; }

        void TakeIndexImage()
        {
            if (IndexImage is not { } image) return;
            if (IndexImageTakeRuns) return;   // one runs beside this checkpoint: it is left to its work, and a later checkpoint covers it
            if (IndexImageDefersWholeTake && IndexImageTakeIsWhole()) { IndexImageWholeTakesDeferred++; return; }
            TakeInto(image);
        }

        void TakeInto(IndexImageFile image)
        {
            lock (image)
            {
                lock (indexImageCover) (indexImageCoveredFirst, indexImageCoveredLast, indexImageTaken) = (Guid.Empty, Guid.Empty, 0);   // a new take is covered by no log checkpoint yet
                var copy = image.Take(this, Log.TailAddress, sectorSize);
                if (copy.Deferred) { IndexImageWholeTakesDeferred++; return; }
                LastIndexImageTake = copy;
                lock (indexImageCover) indexImageTaken = image.Pending?.Take ?? 0;
            }
        }

        /// <summary>An index checkpoint, alone or in a full one, and an image take keep one clean census, so neither begins beside the other.</summary>
        bool TakeIndexImageForIndex(bool withImage)
        {
            if (IndexImageTakeRuns) return false;
            if (withImage) TakeIndexImage();
            LogCheckpointBegins();
            return true;
        }

        int indexImageTakeRuns;
        CancellationToken indexImageTakeStop;

        /// <summary>A take runs beside the store's other work (<see cref="TakeIndexImageBeside"/>).</summary>
        public bool IndexImageTakeRuns => Volatile.Read(ref indexImageTakeRuns) != 0;

        /// <summary>A test's seam: called between two chains of a take, its epoch held.</summary>
        internal Action IndexImageBetweenChainsForTest { get; set; }

        /// <summary>
        /// Brings the image current beside the store's other work: log checkpoints begin, land and are waited for while it copies (ziltch rg
        /// 12-22, mesh broker: a 7 GB take inside its checkpoint held every durable write for over ten minutes). The take is pending when this
        /// returns true; a log checkpoint that begins after that covers it, and <see cref="CommitIndexImage"/> names it.
        /// <para>False, nothing taken: the store has no image, a state machine runs, or a take does. No index checkpoint begins while it runs.
        /// A resize may: the copy holds the epoch from one look at the phase to the next, so a resize waits at its barrier until the copy has
        /// seen it and stopped, and this throws; so does <paramref name="stop"/>. The image keeps the take it held, and the next one is whole.</para>
        /// </summary>
        public bool TakeIndexImageBeside(CancellationToken stop = default)
        {
            if (IndexImage is not { } image) return false;
            // the driver is held for the look alone: no index checkpoint runs now, and from here each one sees the take and is refused
            if (!stateMachineDriver.WhileIdle(() => Interlocked.CompareExchange(ref indexImageTakeRuns, 1, 0) == 0)) return false;
            try
            {
                indexImageTakeStop = stop;
                TakeInto(image);
                return true;
            }
            finally
            {
                indexImageTakeStop = default;
                Volatile.Write(ref indexImageTakeRuns, 0);
            }
        }

        /// <summary>Set by a caller that recovers to a point it records itself (a position naming the log checkpoint), later than this
        /// store's own log checkpoint commit: the image's take then waits for that caller's <see cref="CommitIndexImage"/>. Unset, the
        /// take is committed as the log checkpoint's metadata is, which is the point a recovery of the newest log checkpoint opens.</summary>
        public bool IndexImageCommitIsTheCallers { get; set; }

        // The first and the newest log checkpoint that BEGAN after the pending take was written down: each ends past the take. One that began
        // while the take still copied may end before it, so it covers nothing (indexImageTaken: the finished take, indexImageTakenAtBegin: the one
        // finished when the running checkpoint began). Under
        // a lock of their own: a commit holds the image's for as long as it writes (mesh 12-22: tens of seconds), and no log checkpoint waits for that.
        readonly object indexImageCover = new();
        Guid indexImageCoveredFirst, indexImageCoveredLast;
        long indexImageTaken, indexImageTakenAtBegin;

        void LogCheckpointBegins() { lock (indexImageCover) indexImageTakenAtBegin = indexImageTaken; }

        void LogCheckpointLanded(Guid logToken)
        {
            if (IndexImage is not { } image) return;
            lock (indexImageCover)
            {
                if (indexImageTaken == 0 || indexImageTakenAtBegin != indexImageTaken) return;
                if (indexImageCoveredFirst == Guid.Empty) indexImageCoveredFirst = logToken;
                indexImageCoveredLast = logToken;
            }
            if (!IndexImageCommitIsTheCallers) _ = CommitIndexImage(logToken);
        }

        /// <summary>Makes the image's pending take current (<see cref="IndexImageFile.Commit"/>), told that a recovery now opens the log
        /// checkpoint <paramref name="durableLogToken"/>. Nothing happens, and false is answered, unless that checkpoint landed after
        /// the pending take was written down: a take is never named ahead of the log a recovery would read. <paramref name="stop"/> ends it part
        /// way, as <see cref="IndexImageFile.Commit"/> says.</summary>
        public bool CommitIndexImage(Guid durableLogToken, CancellationToken stop = default)
        {
            if (IndexImage is not { } image || durableLogToken == Guid.Empty || IndexImageTakeRuns) return false;
            lock (image)
            {
                lock (indexImageCover) if (durableLogToken != indexImageCoveredFirst && durableLogToken != indexImageCoveredLast) return false;
                return image.Commit(stop);
            }
        }

        /// <summary>
        /// Copies into <paramref name="sink"/> every chain written since the last copy (every chain the first time, after arming, or after
        /// the table was swapped), each bucket fixed as a clean index checkpoint writes it. A mark is taken by exchanging its word with zero
        /// before the chain is copied, so a write that marks after the exchange is copied by this copy or the next one, never lost; a copy
        /// is as fuzzy as a full index checkpoint's and is paired with a log replay from before it the same way.
        /// <para>Not to run beside an index checkpoint: both keep the clean census.</para>
        /// </summary>
        internal unsafe DirtyChainsCopy CopyDirtyChains(IIndexImageSink sink, int sectorSize)
        {
            var dirty = Volatile.Read(ref dirtyChains) ?? throw new InvalidOperationException("CopyDirtyChains needs TracksDirtyChains armed");
            var protect = !epoch.ThisInstanceProtected();
            if (protect) epoch.Resume();
            try
            {
                var version = resizeInfo.version;
                var table = state[version];
                if (protect) StillTheTableAfterRefresh(version, table.tableAligned);   // a take beside a resize already at its barrier reads nothing
                var whole = imageVersion != version || imageSize != table.size || imageTable != (nint)table.tableAligned;
                if (whole && dirty.Length != (table.size + 63) >> 6)
                {
                    // a writer that read the old array before this swap marks into it: wait out every such op, so its write lands before the copy reads its chain
                    Volatile.Write(ref dirtyChains, dirty = NewDirtyChains());
                    var drained = 0;
                    epoch.BumpCurrentEpoch(() => Volatile.Write(ref drained, 1));
                    while (Volatile.Read(ref drained) == 0) { epoch.ProtectAndDrain(); Thread.Yield(); }
                    if (protect) StillTheTableAfterRefresh(version, table.tableAligned);
                }
                var sector = (ulong)sectorSize;
                var mainBytes = (ulong)(table.size * sizeof(HashBucket));
                var alignedMainBytes = (mainBytes + (sector - 1)) & ~(sector - 1);
                // a partial take whose redo (72 B a marked chain, more for its overflow buckets) would pass IndexImageMaxRedoBytes is taken
                // whole: a redo is one span and is read back as one array (SPARK 12-10: 4 checkpoints in a row threw OverflowException at
                // entryCount * EntryBytes past int, so its store could not persist)
                // rg 12-21 (mesh broker): a redo holds one entry per BUCKET, and a marked chain is its main bucket and every overflow bucket after
                // it. Counting chains let a take of 262,144 main buckets over 23M overflow ones go partial, reach the cap at 29,826,104 entries,
                // throw (after growing a 2 GB entries buffer), fail the checkpoint and the log budget pass with it, and repeat at every partial take
                // (12:02, 12:06, 12:12Z). So the marked chains' buckets are counted (a walk of their links, which the copy walks anyway), and a
                // take whose redo would pass the cap is whole.
                if (!whole)
                {
                    var cap = IndexImageMaxRedoBytes / IndexImageFile.EntryBytes;
                    var share = IndexImageWholeShareFloor > 0 ? Math.Max(IndexImageWholeShareFloor, (table.size + overflowBucketsAllocator.GetMaxValidAddress()) / IndexImageWholeShareDivisor) : long.MaxValue;
                    long marked = 0, counted = 0;
                    for (var w = 0; w < dirty.Length && !whole; w++)
                    {
                        var bits = (ulong)Volatile.Read(ref dirty[w]);
                        while (bits != 0 && !whole)
                        {
                            var j = ((long)w << 6) + BitOperations.TrailingZeroCount(bits);
                            bits &= bits - 1;
                            if (j >= table.size) continue;
                            marked += ChainBuckets(table.tableAligned, j);
                            whole = marked > cap || marked > share;
                            if ((++counted & RefreshMask) == 0 && protect) StillTheTableAfterRefresh(version, table.tableAligned);
                        }
                    }
                }
                // rg 12-21 (mesh broker 17:58Z): a stop's last take counted past its redo cap, so it was whole: it cleared the image's header and
                // began a 7 GB write inside the stop's 90 s, was killed, and the next open found "the image holds no take" and replayed 75 GB
                // from an index 2.4 h old (262 s). The deferral (echo #144441) saw only a whole take the table's identity makes. A take the
                // count makes whole under a deadline is not begun either: no mark is taken, the image keeps its last take.
                if (whole && IndexImageDefersWholeTake) return new(true, 0, 0, default, Deferred: true);
                sink.Begin(whole, table.size, alignedMainBytes);
                var fix = CheckpointFix(clean: true);
                BeginCleanCheckpoint(armed: true);
                long chains = 0, buckets = 0;
                if (whole)
                {
                    for (var w = 0; w < dirty.Length; w++) _ = Interlocked.Exchange(ref dirty[w], 0);
                    buckets = CopyWholeInAddressOrder(table.tableAligned, table.size, alignedMainBytes, fix, sink, version, protect);
                    chains = table.size;
                    (imageVersion, imageSize, imageTable) = (version, table.size, (nint)table.tableAligned);
                }
                else
                {
                    for (var w = 0; w < dirty.Length; w++)
                    {
                        if (Volatile.Read(ref dirty[w]) == 0) continue;
                        var bits = Interlocked.Exchange(ref dirty[w], 0);
                        while (bits != 0)
                        {
                            var j = ((long)w << 6) + BitOperations.TrailingZeroCount(bits);
                            bits &= bits - 1;
                            if (j >= table.size) continue;
                            buckets += CopyChain(table.tableAligned, j, alignedMainBytes, fix, sink);
                            if ((++chains & RefreshMask) == 0 && protect) StillTheTableAfterRefresh(version, table.tableAligned);
                        }
                    }
                }
                // read under the epoch the copy still holds: a resize after it may give overflow buckets back
                return new(whole, chains, buckets, EndCleanCheckpoint(), OverflowBuckets: OverflowBucketCount, Tail: hlogBase.GetTailAddress());
            }
            finally
            {
                if (protect) epoch.Suspend();
            }
        }

        /// <summary>Copies every chain into <paramref name="sink"/> as a whole take would, taking no mark and leaving the next take as it was:
        /// what an image must equal, for a gate.</summary>
        internal unsafe DirtyChainsCopy CopyWholeTable(IIndexImageSink sink, int sectorSize)
        {
            var protect = !epoch.ThisInstanceProtected();
            if (protect) epoch.Resume();
            try
            {
                var table = state[resizeInfo.version];
                var sector = (ulong)sectorSize;
                var alignedMainBytes = ((ulong)(table.size * sizeof(HashBucket)) + (sector - 1)) & ~(sector - 1);
                sink.Begin(true, table.size, alignedMainBytes);
                var fix = CheckpointFix(clean: true);
                BeginCleanCheckpoint(armed: true);
                long buckets = 0;
                for (long j = 0; j < table.size; j++) buckets += CopyChain(table.tableAligned, j, alignedMainBytes, fix, sink);
                return new(true, table.size, buckets, EndCleanCheckpoint());
            }
            finally
            {
                if (protect) epoch.Suspend();
            }
        }

        // rg 12-21 (mesh broker): a whole take of 262,144 chains over ~23M overflow buckets (~1.5 GB) held one epoch protection for its whole
        // write. Pages flushed meanwhile could not be freed (their release waits on every thread's epoch), so every writer parked in
        // WaitToAllocate and the projection wedged within a minute of each boot. A take now refreshes its epoch every 1,024 chains: a chain
        // is copied under protection, and nothing ties one chain's copy to the next (a write after a chain's copy marks it for the next take).
        const long RefreshMask = 1023;

        /// <summary>Refreshes this thread's epoch between two chains, then refuses to read on if a table swap or an overflow barrier began:
        /// those run at the grow barrier, which only waits for sessions that see its phase, so a take that let it start must stop reading the
        /// table now. The next take is whole (the image's table is forgotten), and this one fails as a take that threw always did.</summary>
        unsafe void StillTheTableAfterRefresh(int version, HashBucket* tableAligned)
        {
            IndexImageBetweenChainsForTest?.Invoke();
            epoch.ProtectAndDrain();
            var phase = stateMachineDriver.SystemState.Phase;
            var stopped = indexImageTakeStop.IsCancellationRequested;
            if (!stopped && resizeInfo.version == version && state[version].tableAligned == tableAligned && phase != Phase.PREPARE_GROW && phase != Phase.IN_PROGRESS_GROW)
                return;
            imageVersion = -1;
            if (stopped) throw new OperationCanceledException("an index image take was stopped between chains; the image keeps the take it held", indexImageTakeStop);
            throw new TsavoriteException($"an index image take stopped between chains: the table began to change under it (phase {phase}); the next take is whole");
        }

        // rg 12-21 (mesh broker): a whole take walked chain by chain, its main bucket then each overflow bucket at its allocation address, so the
        // image's position jumped between the main table and the overflow region at nearly every bucket, and each jump flushed the file's write
        // buffer: ~56M buckets became tens of millions of 64 B writes, a 429 s checkpoint, the store disk at 100 %. A whole take now writes the
        // main table in order, marking the overflow buckets its chains reach, then the marked overflow buckets in address order: two sequential
        // runs. A link to a bucket allocated after the take began (past the allocator's count when it started) or not reached is cut in the copy:
        // only an insert since the take began fills such a bucket, the log replay paired with every take re-inserts it, and its write marked the
        // chain for the next take.
        unsafe long CopyWholeInAddressOrder(HashBucket* table, long size, ulong alignedMainBytes, FixCheckpointBuckets fix, IIndexImageSink sink, int version, bool protect)
        {
            const long Mask = (long)LogAddress.kAddressBitMask;
            long max = overflowBucketsAllocator.GetMaxValidAddress();
            var reached = new ulong[(max >> 6) + 1];
            HashBucket copy = default;
            long buckets = 0;
            for (long j = 0; j < size; j++)
            {
                var live = table + j;
                copy = *live;
                fix(&copy, live, 1);
                var next = copy.bucket_entries[Constants.kOverflowBucketIndex] & Mask;
                if (next >= max) copy.bucket_entries[Constants.kOverflowBucketIndex] &= ~Mask;
                sink.Bucket((ulong)j * (ulong)sizeof(HashBucket), &copy);
                buckets++;
                while (next != 0 && next < max)
                {
                    reached[next >> 6] |= 1UL << (int)(next & 63);
                    next = ((HashBucket*)overflowBucketsAllocator.GetPhysicalAddress(next))->bucket_entries[Constants.kOverflowBucketIndex] & Mask;
                }
                if (((j + 1) & RefreshMask) == 0 && protect) StillTheTableAfterRefresh(version, table);
            }
            long seen = 0;
            for (long w = 0; w < reached.Length; w++)
            {
                for (var bits = reached[w]; bits != 0; bits &= bits - 1)
                {
                    var a = (w << 6) + BitOperations.TrailingZeroCount(bits);
                    var live = (HashBucket*)overflowBucketsAllocator.GetPhysicalAddress(a);
                    copy = *live;
                    fix(&copy, live, 1);
                    var link = copy.bucket_entries[Constants.kOverflowBucketIndex] & Mask;
                    if (link != 0 && (link >= max || (reached[link >> 6] & (1UL << (int)(link & 63))) == 0)) copy.bucket_entries[Constants.kOverflowBucketIndex] &= ~Mask;
                    sink.Bucket(alignedMainBytes + (ulong)a * (ulong)sizeof(HashBucket), &copy);
                    buckets++;
                    if ((++seen & RefreshMask) == 0 && protect) StillTheTableAfterRefresh(version, table);
                }
            }
            return buckets;
        }

        // rg 12-21 (mesh broker 17:24Z, after a boot whose 3 GB replay marked millions of chains): a partial take patching millions of buckets
        // scattered over a 5 GB image faults a page in from disk for nearly each one, even through a map, and held a checkpoint for minutes. Past
        // a share of the table's buckets a whole take, two sequential runs, is the cheaper write. The floor keeps small tables partial.
        /// <summary>A partial take of more marked buckets than this, and than the table's buckets over <see cref="IndexImageWholeShareDivisor"/>, is
        /// taken whole; 0 turns the rule off.</summary>
        public long IndexImageWholeShareFloor { get; set; } = 1L << 20;

        internal const long IndexImageWholeShareDivisor = 16;

        /// <summary>How many buckets chain <paramref name="j"/> holds: its main bucket and each overflow bucket its links reach.</summary>
        unsafe long ChainBuckets(HashBucket* table, long j)
        {
            var live = table + j;
            for (long n = 1; ; n++)
            {
                var next = live->bucket_entries[Constants.kOverflowBucketIndex] & (long)LogAddress.kAddressBitMask;
                if (next == 0) return n;
                live = (HashBucket*)overflowBucketsAllocator.GetPhysicalAddress(next);
            }
        }

        unsafe long CopyChain(HashBucket* table, long j, ulong alignedMainBytes, FixCheckpointBuckets fix, IIndexImageSink sink)
        {
            HashBucket copy = default;
            var live = table + j;
            var offset = (ulong)j * (ulong)sizeof(HashBucket);
            long n = 0;
            while (true)
            {
                copy = *live;
                fix(&copy, live, 1);
                sink.Bucket(offset, &copy);
                n++;
                var next = copy.bucket_entries[Constants.kOverflowBucketIndex] & (long)LogAddress.kAddressBitMask;   // the link this copy wrote
                if (next == 0) return n;
                live = (HashBucket*)overflowBucketsAllocator.GetPhysicalAddress(next);
                offset = alignedMainBytes + (ulong)next * (ulong)sizeof(HashBucket);
            }
        }
    }
}
