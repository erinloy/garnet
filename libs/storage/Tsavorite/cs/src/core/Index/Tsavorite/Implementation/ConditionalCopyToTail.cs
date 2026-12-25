// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Threading;

namespace Tsavorite.core
{
    using static LogAddress;

    public unsafe partial class TsavoriteKV<TStoreFunctions, TAllocator> : TsavoriteBase
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        long compactionSourcesWithoutTag;

        /// <summary>Records a lookup compaction met whose key has no hash-index entry: unreachable by any read, so dropped and never linked.</summary>
        public long CompactionSourcesWithoutTag => Interlocked.Read(ref compactionSourcesWithoutTag);

        long copiesFromEvictedSourcesDropped;

        /// <summary>In-memory copies (ReadFromImmutable) dropped on a retry because their source page left memory under the epoch refresh
        /// (keystone 11-24: the re-search read the closed source, and its key threw NullReferenceException on a chunk store under swaps).</summary>
        public long CopiesFromEvictedSourcesDropped => Interlocked.Read(ref copiesFromEvictedSourcesDropped);

        /// <summary>Gate seams: the next conditional copy loses its insert once, then runs <see cref="conditionalCopyRetryForTest"/> before
        /// re-searching; <see cref="conditionalCopyEvictedCheckOffForTest"/> is the mutant that re-searches an evicted source.</summary>
        internal bool conditionalCopyLosesOnceForTest, conditionalCopyEvictedCheckOffForTest;
        internal Action conditionalCopyRetryForTest;
        internal int conditionalCopySearchedEvictedForTest;   // test-only, not interlocked: the mutant's searches of an evicted source (single-threaded gate)

        long compactionCarriedPastLostLinks;

        /// <summary>Records a lookup compaction carried to the tail because its liveness walk met a lost link
        /// (<see cref="TsavoriteRecordLostException"/>) above them.</summary>
        public long CompactionCarriedPastLostLinks => Interlocked.Read(ref compactionCarriedPastLostLinks);

        /// <summary>Called once for each record carried past a lost link, on the compacting session's thread, before the carry is
        /// written. A throw from it fails the compaction as the lost link used to.</summary>
        public CompactionCarriedPastLostLink OnCompactionCarriedPastLostLink { get; set; }

        /// <summary>A conditional insert's liveness walk lost its chain: it reads as "not found above", so the source is carried (rg 11-17,
        /// prod webfrontend's log-budget pass failed on one lost link every time; echo #90162: carried, never dropped, always named).</summary>
        internal void NoteCarriedPastLostLink(ReadOnlySpan<byte> key, long sourceAddress, TsavoriteRecordLostException lost)
        {
            _ = Interlocked.Increment(ref compactionCarriedPastLostLinks);
            OnCompactionCarriedPastLostLink?.Invoke(key, sourceAddress, lost);
        }

        /// <summary>
        /// Copy a record to the tail of the log after caller has verified it does not exist within a specified range.
        /// </summary>
        /// <param name="sessionFunctions">Callback functions.</param>
        /// <param name="operationState">pending context created when the operation goes pending.</param>
        /// <param name="srcLogRecord">key of the record.</param>
        /// <param name="stackCtx">Contains information about the call context, record metadata, and so on</param>
        /// <param name="wantIO">Whether to do IO if the search must go below HeadAddress. ReadFromImmutable, for example,
        ///     is just an optimization to avoid future IOs, so if we need an IO here we just defer them to the next Read().</param>
        /// <param name="maxAddress">Maximum address for determining liveness, records after this address are not considered when checking validity.</param>
        /// <returns></returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private OperationStatus ConditionalCopyToTail<TInput, TOutput, TContext, TSessionFunctionsWrapper, TSourceLogRecord>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationState<TInput, TOutput, TContext> operationState, long keyHash, in TSourceLogRecord srcLogRecord,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, bool wantIO = true, long maxAddress = long.MaxValue)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
            where TSourceLogRecord : ISourceLogRecord
        {
            var callerHasEphemeralLock = stackCtx.recSrc.HasEphemeralSLock;

            // We are called by one of ReadFromImmutable, CompactionConditionalCopyToTail, or ContinuePendingConditionalCopyToTail;
            // these have already searched to see if the record is present above minAddress, and stackCtx is set up for the first try.
            // minAddress is the stackCtx.recSrc.LatestLogicalAddress; by the time we get here, any IO below that has been done due to
            // PrepareConditionalCopyToTailIO, which then went to ContinuePendingConditionalCopyToTail, which evaluated whether the
            // record was found at that level.
            while (true)
            {
                // ConditionalCopyToTail is different from the usual procedures, in that if we find a source record we don't lock--we exit with success.
                // So we only lock for tag-chain stability during search.
                if (callerHasEphemeralLock || TryEphemeralSLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, out var status))
                {
                    try
                    {
                        if (conditionalCopyLosesOnceForTest)
                            (conditionalCopyLosesOnceForTest, status) = (false, OperationStatus.RETRY_NOW);
                        else
                            status = TryCopyToTail(in srcLogRecord, sessionFunctions, ref operationState, ref stackCtx);
                    }
                    finally
                    {
                        stackCtx.HandleNewRecordOnException(this);
                        if (!callerHasEphemeralLock)
                            EphemeralSUnlock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx);
                    }
                }

                // If we're here we failed TryCopyToTail, probably a failed CAS due to another record insertion.
                if (GivesUpWhenTailBusy(status, ref operationState))
                    return OperationStatus.CANCELED;
                if (!HandleImmediateRetryStatus(status, sessionFunctions, ref operationState))
                    return status;

                // HandleImmediateRetryStatus may have refreshed the epoch which means HeadAddress etc. may have changed. Re-traverse from the tail to the highest
                // point we just searched (which may have gone below HeadAddress). +1 to LatestLogicalAddress because we have examined that already. Use stackCtx2 to
                // preserve stacKCtx, both for retrying the Insert if needed and for preserving the caller's lock status, etc.
                var minAddress = stackCtx.recSrc.LatestLogicalAddress + 1;
                OperationStackContext<TStoreFunctions, TAllocator> stackCtx2 = new(stackCtx.hei.hash);
                bool needIO;
                conditionalCopyRetryForTest?.Invoke();
                do
                {
                    // An in-memory source (ReadFromImmutable) is valid only while its page is above HeadAddress; the retry above may have
                    // refreshed the epoch and let it close, so it is dropped here, before the search reads its key (best effort copy).
                    if (!wantIO && stackCtx.recSrc.LogicalAddress < hlogBase.HeadAddress)
                    {
                        if (!conditionalCopyEvictedCheckOffForTest)
                        {
                            _ = Interlocked.Increment(ref copiesFromEvictedSourcesDropped);
                            return OperationStatus.SUCCESS;
                        }
                        conditionalCopySearchedEvictedForTest++;
                    }
                    if (TryFindRecordInMainLogForConditionalOperation<TSourceLogRecord, TInput, TOutput, TContext, TSessionFunctionsWrapper>(
                            sessionFunctions, srcLogRecord, ref stackCtx2, stackCtx.recSrc.LogicalAddress, minAddress, maxAddress, out status, out needIO))
                        return OperationStatus.SUCCESS;
                    if (GivesUpWhenTailBusy(status, ref operationState))
                        return OperationStatus.CANCELED;
                    if (TagIsGone(ref status, ref operationState, sessionFunctions, ref stackCtx2))
                        return OperationStatus.SUCCESS;
                }
                while (HandleImmediateNonPendingRetryStatus<TInput, TOutput, TContext, TSessionFunctionsWrapper>(status, sessionFunctions));

                // The search above read the entry again; the bound is judged against the begin address read after it.
                if (BoundWasCut(ref operationState))
                    return OperationStatus.CANCELED;

                // Issue IO if necessary and desired (for ReadFromImmutable, it isn't; just exit in that case), else loop back up and retry the insert.
                if (!wantIO)
                {
                    // Caller (e.g. ReadFromImmutable) called this to keep read-hot records in memory. That's already failed, so give up and we'll read it when we have to.
                    if (stackCtx.recSrc.LogicalAddress < hlogBase.HeadAddress)
                        return OperationStatus.SUCCESS;
                }
                else if (needIO)
                    return PrepareIOForConditionalOperation(sessionFunctions, ref operationState, keyHash, in srcLogRecord, ref stackCtx2, minAddress, maxAddress);

                // Retry on the entry the search just read. The lost CAS left stackCtx.hei on the old head, so a retry from it could only lose
                // again, under one epoch, forever: no fold-over flushed and every writer waited in WaitToAllocate (dev mesh 11-13, three wedges).
                // A search that ended without that entry must not come here: it was the same loop again (router 12-25, TagIsGone).
                if (status != OperationStatus.SUCCESS)
                    throw new TsavoriteException($"ConditionalCopyToTail: the search after a lost CAS ended {status}, with no hash entry to retry on");
                stackCtx.hei = stackCtx2.hei;
                stackCtx.recSrc.LatestLogicalAddress = stackCtx2.recSrc.LatestLogicalAddress;
            }
        }

        /// <summary>
        /// NOTFOUND after a conditional copy's search: the key's tag left the index since the copy found or made it. The live scrub takes a slot whose
        /// record lies below the begin address, and one a writer reserved and has hung nothing from yet; a lazy reclaim takes the first kind.
        /// An insert makes the tag again and searches again on the live entry, because another session may have appended under it meanwhile.
        /// A carry ends (true), counted: no read starts anywhere but the tag, so the record it would copy is one no read reaches.
        /// Before 2026-12-25 the retry kept the entry it had read first and lost its CAS against an empty slot forever.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TagIsGone<TInput, TOutput, TContext, TSessionFunctionsWrapper>(ref OperationStatus status, ref OperationState<TInput, TOutput, TContext> operationState,
                TSessionFunctionsWrapper sessionFunctions, ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            if (status != OperationStatus.NOTFOUND)
                return false;
            if ((operationState.operationFlags & OperationState<TInput, TOutput, TContext>.kMakesItsTag) == 0)
            {
                _ = Interlocked.Increment(ref compactionSourcesWithoutTag);
                return true;
            }
            _ = Interlocked.Increment(ref insertTagsMadeAgain);
            if (sessionFunctions.Ctx.phase == Phase.IN_PROGRESS_GROW)
                SplitBuckets(stackCtx.hei.hash);
            FindOrCreateTag(ref stackCtx.hei, hlogBase.BeginAddress);
            status = OperationStatus.RETRY_NOW;
            return false;
        }

        long insertTagsMadeAgain;

        /// <summary>Conditional inserts whose key's tag was cleared under them, and that made it again: each was an endless retry before 2026-12-25.</summary>
        public long InsertTagsMadeAgain => Interlocked.Read(ref insertTagsMadeAgain);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal Status CompactionConditionalCopyToTail<TInput, TOutput, TContext, TSessionFunctionsWrapper, TSourceLogRecord>(
                TSessionFunctionsWrapper sessionFunctions, in TSourceLogRecord srcLogRecord, long currentAddress, long minAddress, long maxAddress = long.MaxValue, bool createTag = false,
                bool givesUpWhenTailBusy = false, long uncutSince = 0)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
            where TSourceLogRecord : ISourceLogRecord
        {
            Debug.Assert(epoch.ThisInstanceProtected(), "This is called only from Compaction or ConditionalInsert so the epoch should be protected");
            OperationState<TInput, TOutput, TContext> operationState = default;
            operationState.uncutSince = uncutSince;
            if (givesUpWhenTailBusy)
                operationState.operationFlags |= OperationState<TInput, TOutput, TContext>.kGivesUpWhenTailBusy;
            if (createTag)
                operationState.operationFlags |= OperationState<TInput, TOutput, TContext>.kMakesItsTag;   // it holds across a pend, as the bound does
            // Plumb the source logical address so PostCopyToTail can name per-flush snapshot files
            // (used by RangeIndex's BfTree compaction path).
            operationState.originalAddress = currentAddress;

            var keyHash = storeFunctions.GetKeyHashCode64(srcLogRecord);
            OperationStackContext<TStoreFunctions, TAllocator> stackCtx = new(keyHash);
            OperationStatus status;
            bool needIO;
            while (true)
            {
                do
                {
                    if (TryFindRecordInMainLogForConditionalOperation<TSourceLogRecord, TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, srcLogRecord, ref stackCtx, currentAddress, minAddress, maxAddress, out status, out needIO))
                        return Status.CreateFound();
                    if (GivesUpWhenTailBusy(status, ref operationState))
                        return new(StatusCode.Canceled);
                }
                while (sessionFunctions.Store.HandleImmediateNonPendingRetryStatus<TInput, TOutput, TContext, TSessionFunctionsWrapper>(status, sessionFunctions));

                // NOTFOUND has one writer: the key's tag has no index entry, and the search left no bucket to link a record into.
                // F2's copy from a cold store creates the tag, as an Upsert of a new key does, and searches again on the live entry,
                // because another session may have appended under it meanwhile.
                if (status != OperationStatus.NOTFOUND)
                    break;
                // Compaction meets it too (rg 2026-10-12, a broker store: a valid first-version record above BeginAddress whose key had
                // no tag): no read starts anywhere but the tag, so the record is unreachable and there is nothing to carry. Counted, not linked.
                if (!createTag)
                {
                    _ = Interlocked.Increment(ref compactionSourcesWithoutTag);
                    return Status.CreateNotFound();
                }
                if (sessionFunctions.Ctx.phase == Phase.IN_PROGRESS_GROW)
                    SplitBuckets(stackCtx.hei.hash);
                FindOrCreateTag(ref stackCtx.hei, hlogBase.BeginAddress);
            }

            if (BoundWasCut(ref operationState))
                return new(StatusCode.Canceled);
            if (needIO)
                status = PrepareIOForConditionalOperation(sessionFunctions, ref operationState, keyHash, in srcLogRecord, ref stackCtx, minAddress, maxAddress);
            else
                status = ConditionalCopyToTail(sessionFunctions, ref operationState, keyHash, in srcLogRecord, ref stackCtx, maxAddress: maxAddress);
            return HandleOperationStatus(sessionFunctions.Ctx, ref operationState, status, out _);
        }

        /// <summary>F2's one-scan pass (frontier 12-02): the walk <see cref="CompactionConditionalCopyToTail"/> makes, answering what it found and copying
        /// nothing. Newest: no record of this key above <paramref name="currentAddress"/> in memory. Superseded: one is. Untagged: the key has no index
        /// entry, so no read reaches the record. Unsure: the walk left memory; it reads nothing, and its caller treats the record as newest.</summary>
        internal NewestVerdict JudgeNewest<TInput, TOutput, TContext, TSessionFunctionsWrapper, TSourceLogRecord>(
                TSessionFunctionsWrapper sessionFunctions, in TSourceLogRecord srcLogRecord, long currentAddress, long untilAddress)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
            where TSourceLogRecord : ISourceLogRecord
        {
            OperationStackContext<TStoreFunctions, TAllocator> stackCtx = new(storeFunctions.GetKeyHashCode64(srcLogRecord));
            OperationStatus status;
            bool needIO;
            do
            {
                if (TryFindRecordInMainLogForConditionalOperation<TSourceLogRecord, TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, srcLogRecord, ref stackCtx, currentAddress, untilAddress, long.MaxValue, out status, out needIO))
                    return NewestVerdict.Superseded;
            }
            while (sessionFunctions.Store.HandleImmediateNonPendingRetryStatus<TInput, TOutput, TContext, TSessionFunctionsWrapper>(status, sessionFunctions));
            if (status == OperationStatus.NOTFOUND) return NewestVerdict.Untagged;
            if (needIO) { _ = Interlocked.Increment(ref judgedUnsure); return NewestVerdict.Unsure; }
            return NewestVerdict.Newest;
        }

        long judgedUnsure;
        /// <summary>Records <see cref="JudgeNewest"/> answered Unsure, life to date: each a walk that would have left memory (a read it did not make).</summary>
        public long JudgedUnsure => Interlocked.Read(ref judgedUnsure);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal OperationStatus PrepareIOForConditionalOperation<TInput, TOutput, TContext, TSessionFunctionsWrapper, TSourceLogRecord>(
                                        TSessionFunctionsWrapper sessionFunctions,
                                        ref OperationState<TInput, TOutput, TContext> operationState, long keyHash, in TSourceLogRecord srcLogRecord,
                                        ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, long minAddress, long maxAddress, OperationType opType = OperationType.CONDITIONAL_INSERT)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
            where TSourceLogRecord : ISourceLogRecord
        {
            // If a re-pend has already moved a populated pendingState onto operationState.pendingOp, reuse it; otherwise rent a
            // fresh op. The pendingState carries the conditional-op-only payload (keyHash, requestKey, diskLogRecord, min/maxAddress).
            var op = operationState.pendingOp ?? sessionFunctions.Ctx.RentPendingIoContext();
            ref var pendingState = ref op.pendingState;
            pendingState.CopyKey(srcLogRecord, hlogBase.bufferPool, sessionFunctions);
            pendingState.type = opType;
            pendingState.keyHash = keyHash;
            pendingState.minAddress = minAddress;
            pendingState.maxAddress = maxAddress;

            operationState.pendingOp = op;
            operationState.initialEntryAddress = kInvalidAddress;
            operationState.initialLatestLogicalAddress = stackCtx.recSrc.LatestLogicalAddress;
            operationState.logicalAddress = stackCtx.recSrc.LogicalAddress;

            // Transfer the log record to the pendingState. We do not want to dispose memory log records; those objects are still alive in the log.
            if (!pendingState.diskLogRecord.IsSet)
                pendingState.CopyFrom(in srcLogRecord, hlogBase.bufferPool, hlogBase.transientObjectIdMap);
            return OperationStatus.RECORD_ON_DISK;
        }
    }
}