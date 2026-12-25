// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Diagnostics;

namespace Tsavorite.core
{
    public unsafe partial class TsavoriteKV<TStoreFunctions, TAllocator> : TsavoriteBase
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        /// <summary>
        /// Continue a pending read operation. Computes 'output' from 'input' and value corresponding to 'key'
        /// obtained from disk. Optionally, it copies the value to tail to serve future read/write requests quickly.
        /// </summary>
        /// <param name="request">Async response from disk.</param>
        /// <param name="operationState">Pending context corresponding to operation.</param>
        /// <param name="sessionFunctions">Callback functions.</param>
        /// <returns>
        /// <list type = "table" >
        ///     <listheader>
        ///     <term>Value</term>
        ///     <term>Description</term>
        ///     </listheader>
        ///     <item>
        ///     <term>SUCCESS</term>
        ///     <term>The output has been computed and stored in 'output'.</term>
        ///     </item>
        /// </list>
        /// </returns>
        internal OperationStatus ContinuePendingRead<TInput, TOutput, TContext, TSessionFunctionsWrapper>(AsyncIOContext request,
                                                        ref OperationState<TInput, TOutput, TContext> operationState,
                                                        ref PendingState<TInput, TOutput, TContext> pendingState,
                                                        TSessionFunctionsWrapper sessionFunctions)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            if (request.logicalAddress < hlogBase.BeginAddress || request.logicalAddress < pendingState.minAddress)
            {
                if (request.logicalAddress < hlogBase.BeginAddress && request.logicalAddress != LogAddress.kInvalidAddress)
                {
                    if (BeginMovedUnder(in operationState, in pendingState))
                    {
                        ReadsBelowBegin.RecordReadAgain();   // truncated while the read was pending: a compaction may have copied the record to the tail first
                        return ReissuePendingRead(ref operationState, ref pendingState, sessionFunctions);
                    }
                    ReadsBelowBegin.Record();
                }
                goto NotFound;
            }

            if (operationState.IsReadAtAddress && !operationState.IsNoKey && !storeFunctions.KeysEqual(pendingState.DiskLogRecord, pendingState.requestKey))
                goto NotFound;

            // AN UNDELIVERED PENDING READ IS ABSENT, AND IT IS COUNTED. The stackCtx line below hashes the record's
            // KEY, and nothing above verified the completed read actually produced a record - the only prior checks
            // are the two logicalAddress bounds tests. A read that completes without one was therefore DEREFERENCED
            // rather than refused: NullReferenceException out of DiskLogRecord.Key, unhandled, killing the process.
            // Measured 2026-09-12 on ziltch-webfrontend - two hours down, the NRE raised from the BOOT projection.
            //
            // ABSENT is the ruled answer, not a fallback. Erin, 2026-09-12: future re-derives will be impractically
            // large, so go-forward solutions must assume ancient log history is permanently gone - and a read of gone
            // log returns ABSENT, never an error. A record that cannot be delivered IS gone, whatever range its
            // address sits in. Crashing is the one answer that ruling excludes.
            //
            // AND IT IS COUNTED, WHICH IS WHAT SEPARATES THIS FROM A SILENT FALLBACK. Absent-and-silent would hide
            // exactly the data loss worth naming: a cell that boots clean and a cell that boots having dropped part
            // of its state would look identical. The counter names the address, so "how much of this store is gone"
            // is a number a reader can ask for rather than an inference from a cell that stopped.
            // AND IT ASKS WHETHER THE KEY CAN BE RESOLVED, NOT MERELY WHETHER THE RECORD IS SET. @ziltch2, 2026-09-12:
            // "the guard at :58 is in the wrong place regardless - it tests IsSet then reads the key at :65 through a
            // map it never checked." Exactly right, and it is why the first version of this guard was inert: IsSet
            // tests physicalAddress != 0, while the line below resolves an OVERFLOW key through objectIdMap. Measured
            // on ziltch-webfrontend: the guard PASSED and :65 still threw, three boots running.
            // A record whose key cannot be resolved cannot answer this read AT ALL, so it is UNDELIVERABLE - and by the
            // 2026-09-12 ruling a read of gone log returns ABSENT, never an error. Counted, so it is absent-and-named
            // rather than absent-and-silent.
            if (!pendingState.DiskLogRecord.IsSet || !pendingState.DiskLogRecord.CanResolveKey)
            {
                if (BeginMovedUnder(in operationState, in pendingState))
                {
                    ReadsBelowBegin.RecordReadAgain();   // truncated under the device read, so nothing came back
                    return ReissuePendingRead(ref operationState, ref pendingState, sessionFunctions);
                }
                UndeliveredPendingReads.Record(request.logicalAddress);
                goto NotFound;
            }

            SpinWaitUntilClosed(request.logicalAddress);
            OperationStackContext<TStoreFunctions, TAllocator> stackCtx = new(storeFunctions.GetKeyHashCode64(pendingState.DiskLogRecord));

            while (true)
            {
                if (!FindTagAndTryEphemeralSLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, out var status))
                {
                    Debug.Assert(status != OperationStatus.NOTFOUND, "Expected to FindTag in InternalContinuePendingRead");
                    if (HandleImmediateRetryStatus<TInput, TOutput, TContext, TSessionFunctionsWrapper>(status, sessionFunctions, ref operationState))
                        continue;
                    return status;
                }

                stackCtx.SetRecordSourceToHashEntry(hlogBase);

                try
                {
                    // During the pending operation, a record for the key may have been added to the log or readcache. Don't look for this if we are reading at address (rather than key).
                    LogRecord memoryRecord = default;
                    if (!operationState.IsReadAtAddress)
                    {
                        if (TryFindRecordInMemory(pendingState.DiskLogRecord, ref stackCtx, ref operationState))
                        {
                            memoryRecord = stackCtx.recSrc.CreateLogRecord();
                            if (memoryRecord.Info.Tombstone)
                                return operationState.TombstoneNotFound;

                            // V threads cannot access V+1 records. Use the latest logical address rather than the traced address (logicalAddress) per comments in AcquireCPRLatchRMW.
                            if (sessionFunctions.Ctx.phase == Phase.PREPARE && IsEntryVersionNew(ref stackCtx.hei.entry))
                                return OperationStatus.CPR_SHIFT_DETECTED; // Pivot thread; retry
                        }
                        else
                        {
                            // We didn't find a record for the key in memory, but if recSrc.LogicalAddress (which is the .PreviousAddress of the lowest record
                            // above InitialLatestLogicalAddress we could reach) is > InitialLatestLogicalAddress, then it means InitialLatestLogicalAddress is
                            // now below HeadAddress and there is at least one record below HeadAddress but above InitialLatestLogicalAddress. Reissue the Read(),
                            // using the LogicalAddress we just found as minAddress. We will either find an in-memory version of the key that was added after the
                            // TryFindRecordInMemory we just did, or do IO and find the record we just found or one above it. Read() updates InitialLatestLogicalAddress
                            // if we do IO, in which case the next time we come to CompletePendingRead we will only search for a newer version of the key in any records
                            // added after our just-completed TryFindRecordInMemory.
                            if (stackCtx.recSrc.LogicalAddress > operationState.initialLatestLogicalAddress
                                && (!pendingState.HasMinAddress || stackCtx.recSrc.LogicalAddress >= pendingState.minAddress))
                            {
                                return ReissuePendingRead(ref operationState, ref pendingState, sessionFunctions);
                            }
                        }
                    }

                    ReadInfo readInfo = new()
                    {
                        Version = sessionFunctions.Ctx.version,
                        Address = request.logicalAddress,
                        IsFromPending = true,
                    };
                    operationState.logicalAddress = request.logicalAddress;

                    if (!memoryRecord.IsSet && pendingState.diskLogRecord.Info.Tombstone)
                    {
                        if (operationState.IsReadAtAddress)
                        {
                            // Be consistent with InternalReadAtAddress and return the tombstoned record we retrieved from disk.
                            _ = sessionFunctions.Reader(in pendingState.diskLogRecord, ref pendingState.input.Get(), ref pendingState.output, ref readInfo);
                        }
                        else if (operationState.readCopyOptions.CopyFrom != ReadCopyFrom.None && operationState.readCopyOptions.CopyTo == ReadCopyTo.ReadCache
                                && !stackCtx.recSrc.HasReadCacheSrc)
                        {
                            // The read cache keeps the tombstone the device read found, as it keeps a live record: the next read of this deleted key is answered in memory.
                            _ = TryAdmitToReadCache(in pendingState.diskLogRecord, sessionFunctions, ref operationState, ref stackCtx);
                        }
                        return operationState.TombstoneNotFound;
                    }

                    var success = false;
                    if (stackCtx.recSrc.HasMainLogSrc && stackCtx.recSrc.LogicalAddress >= hlogBase.ReadOnlyAddress)
                    {
                        // If this succeeds, we don't need to copy to tail or readcache, so return success.
                        if (sessionFunctions.Reader(in memoryRecord, ref pendingState.input.Get(), ref pendingState.output, ref readInfo))
                        {
                            operationState.logicalAddress = stackCtx.recSrc.LogicalAddress;
                            return OperationStatus.SUCCESS;
                        }
                    }
                    else if (memoryRecord.IsSet)
                    {
                        // This may be in the immutable region, which means it may be an updated version of the record.
                        success = sessionFunctions.Reader(in memoryRecord, ref pendingState.input.Get(), ref pendingState.output, ref readInfo);
                    }
                    else // Not found in memory so return the disk copy.
                        success = sessionFunctions.Reader(in pendingState.diskLogRecord, ref pendingState.input.Get(), ref pendingState.output, ref readInfo);

                    if (!success)
                    {
                        if (readInfo.Action == ReadAction.CancelOperation)
                            return OperationStatus.CANCELED;
                        if (readInfo.Action == ReadAction.Expire)
                            return OperationStatusUtils.AdvancedOpCode(OperationStatus.NOTFOUND, StatusCode.Expired);
                        if (readInfo.Action == ReadAction.WrongType)
                            return OperationStatusUtils.AdvancedOpCode(OperationStatus.NOTFOUND, StatusCode.WrongType);
                        goto NotFound;
                    }

                    // See if we are copying to read cache or tail of log. If we already found the record in memory, we're done.
                    if (operationState.readCopyOptions.CopyFrom != ReadCopyFrom.None && !memoryRecord.IsSet)
                    {
                        // status is already OperationStatus.SUCCESS here: FindTagAndTryEphemeralSLock (at the top of the loop) returns true
                        // only after TryEphemeralSLock has set status to SUCCESS, and nothing below changes it before this point.
                        if (operationState.readCopyOptions.CopyTo == ReadCopyTo.MainLog)
                        {
                            // Plumb source logical address so PostCopyToTail can name per-flush snapshot files.
                            operationState.originalAddress = request.logicalAddress;
                            status = ConditionalCopyToTail(sessionFunctions, ref operationState, pendingState.keyHash, in pendingState.diskLogRecord, ref stackCtx);
                        }
                        else if (operationState.readCopyOptions.CopyTo == ReadCopyTo.ReadCache && !stackCtx.recSrc.HasReadCacheSrc
                                && TryAdmitToReadCache(in pendingState.diskLogRecord, sessionFunctions, ref operationState, ref stackCtx))
                            status |= OperationStatus.COPIED_RECORD_TO_READ_CACHE;
                    }
                    else
                    {
                        return OperationStatus.SUCCESS;
                    }
                }
                finally
                {
                    stackCtx.HandleNewRecordOnException(this);
                    EphemeralSUnlock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx);
                }

                // Must do this *after* Unlocking. Status was set by InternalTryCopyToTail.
                if (!HandleImmediateRetryStatus(status, sessionFunctions, ref operationState))
                    return status;
            } // end while (true)

        NotFound:
            return OperationStatus.NOTFOUND;
        }

        // A read of a key, not of an address, whose chain was found before BeginAddress last moved.
        private bool BeginMovedUnder<TInput, TOutput, TContext>(in OperationState<TInput, TOutput, TContext> operationState, in PendingState<TInput, TOutput, TContext> pendingState)
            => !operationState.IsReadAtAddress && hlogBase.BeginAddress != pendingState.beginAddress && !ReadsBelowBegin.AnswersAMovedChainForTest;

        // Re-issues InternalRead for a pending read whose chain is no longer the key's. If it goes pending again, CreatePendingReadContext needs a fresh op
        // to hold the pendingState (the current op is being drained). Rent a fresh op and MOVE the populated pendingState to it so the heap-owning fields
        // (requestKey, input, diskLogRecord) transfer without re-allocation. Clear this pendingState so the drain does not double-dispose.
        //
        // We set newOp.pendingState but NOT newOp.baseOperationState here: the pendingState must be in place BEFORE the InternalRead call so
        // CreatePendingReadContext finds a populated pendingState (and the call can read newOp.pendingState.input/etc. by ref). The baseOperationState,
        // by contrast, is snapshotted by HandleOperationStatus's RECORD_ON_DISK branch AFTER the Internal call has mutated operationState
        // (logicalAddress, initialEntryAddress, initialLatestLogicalAddress). Setting it here would just be overwritten with a stale value.
        private OperationStatus ReissuePendingRead<TInput, TOutput, TContext, TSessionFunctionsWrapper>(ref OperationState<TInput, TOutput, TContext> operationState,
                                                ref PendingState<TInput, TOutput, TContext> pendingState, TSessionFunctionsWrapper sessionFunctions)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            var newOp = sessionFunctions.Ctx.RentPendingIoContext();
            newOp.pendingState = pendingState;
            pendingState = default;
            operationState.pendingOp = newOp;

            OperationStatus internalStatus;
            do
            {
                internalStatus = InternalRead(newOp.pendingState.requestKey, newOp.pendingState.keyHash, ref newOp.pendingState.input.Get(), ref newOp.pendingState.output,
                    newOp.pendingState.userContext, ref operationState, sessionFunctions, isFromPending: true);
            }
            while (HandleImmediateRetryStatus(internalStatus, sessionFunctions, ref operationState));

            // If the re-issued read did NOT go pending (it succeeded in-memory or returned NOTFOUND), move the pendingState back to the caller's pendingState
            // so the completion callback / completedOutputs.TransferFrom can read its key/input/output. Return the unused fresh op to the pool. For
            // RECORD_ON_DISK (which HandleOperationStatus already consumed via newOp), newOp's pendingState now lives on a different in-flight op, so
            // there's nothing to move back.
            if (internalStatus != OperationStatus.RECORD_ON_DISK)
            {
                pendingState = newOp.pendingState;
                newOp.pendingState = default;
                operationState.pendingOp = null;
                sessionFunctions.Ctx.ReturnPendingIoContext(newOp);
            }
            return internalStatus;
        }

        /// <summary>
        /// Continue a pending RMW operation with the record retrieved from disk.
        /// </summary>
        /// <param name="request">record read from the disk.</param>
        /// <param name="operationState">internal context for the pending RMW operation</param>
        /// <param name="sessionFunctions">Callback functions.</param>
        /// <returns>
        /// <list type="table">
        ///     <listheader>
        ///     <term>Value</term>
        ///     <term>Description</term>
        ///     </listheader>
        ///     <item>
        ///     <term>SUCCESS</term>
        ///     <term>The value has been successfully updated(or inserted).</term>
        ///     </item>
        ///     <item>
        ///     <term>RECORD_ON_DISK</term>
        ///     <term>We need to issue an IO to continue.</term>
        ///     </item>
        /// </list>
        /// </returns>
        internal OperationStatus ContinuePendingRMW<TInput, TOutput, TContext, TSessionFunctionsWrapper>(AsyncIOContext request,
                                                ref OperationState<TInput, TOutput, TContext> operationState,
                                                ref PendingState<TInput, TOutput, TContext> pendingState,
                                                TSessionFunctionsWrapper sessionFunctions)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            var keyFound = request.logicalAddress >= hlogBase.BeginAddress && request.logicalAddress >= pendingState.minAddress;
            if (keyFound)
                SpinWaitUntilClosed(request.logicalAddress);

            RMWInfo rmwInfo = new()
            {
                Version = sessionFunctions.Ctx.version,
                SessionID = sessionFunctions.Ctx.sessionID
            };

            OperationStatus status;

            while (true)
            {
                OperationStackContext<TStoreFunctions, TAllocator> stackCtx = new(pendingState.keyHash);
                if (!FindOrCreateTagAndTryEphemeralXLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, out status))
                    goto CheckRetry;

                try
                {
                    // During the pending operation a record for the key may have been added to the log. If so, break and go through the full InternalRMW sequence;
                    // the record in 'request' is stale. We only lock for tag-chain stability during search.
                    if (TryFindRecordForPendingOperation(pendingState.requestKey, ref stackCtx, out status, ref operationState))
                    {
                        if (status != OperationStatus.SUCCESS)
                            goto CheckRetry;
                        break;
                    }

                    // We didn't find a record for the key in memory, but if recSrc.LogicalAddress (which is the .PreviousAddress of the lowest record
                    // above InitialLatestLogicalAddress we could reach) is > InitialLatestLogicalAddress, then it means InitialLatestLogicalAddress is
                    // now below HeadAddress and there is at least one record below HeadAddress but above InitialLatestLogicalAddress. We must do InternalRMW.
                    if (stackCtx.recSrc.LogicalAddress > operationState.initialLatestLogicalAddress)
                    {
                        Debug.Assert(operationState.initialLatestLogicalAddress < hlogBase.HeadAddress, "Failed to search all in-memory records");
                        break;
                    }

                    // Here, the input data for 'doingCU' comes from the request, so populate the RecordSource copy from that.
                    stackCtx.recSrc.LogicalAddress = request.logicalAddress;
                    status = CreateNewRecordRMW(pendingState.requestKey, in pendingState.diskLogRecord, ref pendingState.input.Get(), ref pendingState.output,
                                                ref operationState, sessionFunctions, ref stackCtx, doingCU: keyFound && !pendingState.diskLogRecord.Info.Tombstone, ref rmwInfo);
                }
                finally
                {
                    stackCtx.HandleNewRecordOnException(this);
                    try
                    {
                        sessionFunctions.PostRMWOperation(pendingState.requestKey, ref pendingState.input.Get(), ref rmwInfo, epoch);
                    }
                    finally
                    {
                        EphemeralXUnlock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx);
                    }
                }

                // Must do this *after* Unlocking.
            CheckRetry:
                if (!HandleImmediateRetryStatus(status, sessionFunctions, ref operationState))
                    return status;
            } // end while (true)

            // Unfortunately, InternalRMW will go through the lookup process again. But we're only here in the case another record was added or we went below
            // HeadAddress, and this should be rare. If the re-issued InternalRMW goes pending again, we move the pendingState to a fresh op so the heap-owning fields
            // transfer cleanly (the current op is mid-drain; clearing this pendingState avoids double-dispose).
            //
            // We set newOp.pendingState but NOT newOp.baseOperationState here: the pendingState must be in place BEFORE the InternalRMW call
            // so CreatePendingRMWContext finds a populated pendingState (and the call can read newOp.pendingState.input/etc. by ref). The
            // baseOperationState, by contrast, is snapshotted by HandleOperationStatus's RECORD_ON_DISK branch AFTER the
            // Internal call has mutated operationState (logicalAddress, initialEntryAddress, initialLatestLogicalAddress).
            // Setting it here would just be overwritten with a stale value.
            var newOp = sessionFunctions.Ctx.RentPendingIoContext();
            newOp.pendingState = pendingState;
            pendingState = default;
            operationState.pendingOp = newOp;
            do
                status = InternalRMW(newOp.pendingState.requestKey, newOp.pendingState.keyHash, ref newOp.pendingState.input.Get(), ref newOp.pendingState.output, ref newOp.pendingState.userContext, ref operationState, sessionFunctions);
            while (HandleImmediateRetryStatus(status, sessionFunctions, ref operationState));

            // If the re-issued RMW did NOT go pending again (it succeeded in-memory), move the pendingState back to the caller's pendingState so
            // the completion callback / completedOutputs.TransferFrom can read its key/input/output. Return the unused fresh op
            // to the pool. For RECORD_ON_DISK (which HandleOperationStatus already consumed via newOp), newOp's pendingState now lives
            // on a different in-flight op, so there's nothing to move back.
            if (status != OperationStatus.RECORD_ON_DISK)
            {
                pendingState = newOp.pendingState;
                newOp.pendingState = default;
                operationState.pendingOp = null;
                sessionFunctions.Ctx.ReturnPendingIoContext(newOp);
            }
            return status;
        }

        /// <summary>
        /// Continue a pending CONDITIONAL_INSERT operation with the record retrieved from disk, checking whether a record for this key was
        /// added since we went pending; in that case this operation must be adjusted to use current data.
        /// </summary>
        /// <param name="request">record read from the disk.</param>
        /// <param name="operationState">internal context for the pending RMW operation</param>
        /// <param name="sessionFunctions">Callback functions.</param>
        /// <returns>
        /// <list type="table">
        ///     <listheader>
        ///     <term>Value</term>
        ///     <term>Description</term>
        ///     </listheader>
        ///     <item>
        ///     <term>SUCCESS</term>
        ///     <term>The value has been successfully inserted, or was found above the specified address.</term>
        ///     </item>
        ///     <item>
        ///     <term>RECORD_ON_DISK</term>
        ///     <term>We need to issue an IO to continue.</term>
        ///     </item>
        /// </list>
        /// </returns>
        internal OperationStatus ContinuePendingConditionalCopyToTail<TInput, TOutput, TContext, TSessionFunctionsWrapper>(AsyncIOContext request,
                                                ref OperationState<TInput, TOutput, TContext> operationState,
                                                ref PendingState<TInput, TOutput, TContext> pendingState,
                                                TSessionFunctionsWrapper sessionFunctions)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // If the key was found at or above minAddress, do nothing.
            // If we're here we know the key matches because AllocatorBase.AsyncGetFromDiskCallback skips colliding keys by following the .PreviousAddress chain.
            if (request.logicalAddress >= pendingState.minAddress)
                return OperationStatus.SUCCESS;

            // Prepare to copy to tail. Use data from pendingState, not request; we're only made it to this line if the key was not found, and thus the request was not populated.
            OperationStackContext<TStoreFunctions, TAllocator> stackCtx = new(pendingState.keyHash);

            // See if the record was added above the highest address we checked before issuing the IO.
            var minAddress = operationState.initialLatestLogicalAddress + 1;
            OperationStatus internalStatus;
            do
            {
                if (TryFindRecordInMainLogForConditionalOperation<ConditionallyHoistedKey, TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, pendingState.requestKey, ref stackCtx,
                        currentAddress: request.logicalAddress, minAddress, pendingState.maxAddress, out internalStatus, out var needIO))
                    return OperationStatus.SUCCESS;
                if (GivesUpWhenTailBusy(internalStatus, ref operationState))
                    return OperationStatus.CANCELED;
                if (TagIsGone(ref internalStatus, ref operationState, sessionFunctions, ref stackCtx))
                    return OperationStatus.SUCCESS;
                if (!OperationStatusUtils.IsRetry(internalStatus) && BoundWasCut(ref operationState))
                    return OperationStatus.CANCELED;
                if (!OperationStatusUtils.IsRetry(internalStatus))
                {
                    // Plumb source logical address so PostCopyToTail can name per-flush snapshot files.
                    // request.logicalAddress is the actual disk-resolved source (AsyncGetFromDiskCallback
                    // walks the chain to skip colliding keys).
                    operationState.originalAddress = request.logicalAddress;
                    if (needIO)
                    {
                        // We need a fresh op to carry the pendingState for the next IO (this op is mid-drain). Move the pendingState.
                        //
                        // We set newOp.pendingState but NOT newOp.baseOperationState here: the pendingState must be in place BEFORE the
                        // PrepareIOForConditionalOperation call so it finds a populated pendingState (and reads its requestKey /
                        // diskLogRecord). The baseOperationState, by contrast, is snapshotted by HandleOperationStatus's
                        // RECORD_ON_DISK branch AFTER the prepare call has mutated operationState (originalAddress,
                        // initialLatestLogicalAddress, logicalAddress). Setting it here would just be overwritten with a stale value.
                        var newOp = sessionFunctions.Ctx.RentPendingIoContext();
                        newOp.pendingState = pendingState;
                        pendingState = default;
                        operationState.pendingOp = newOp;
                        // HeadAddress may have risen above minAddress; if so, we need IO.
                        internalStatus = PrepareIOForConditionalOperation(sessionFunctions, ref operationState, newOp.pendingState.keyHash, in newOp.pendingState.diskLogRecord, ref stackCtx, minAddress, newOp.pendingState.maxAddress);
                    }
                    else
                    {
                        internalStatus = ConditionalCopyToTail(sessionFunctions, ref operationState, pendingState.keyHash, in pendingState.diskLogRecord, ref stackCtx);
                    }
                }
            }
            while (sessionFunctions.Store.HandleImmediateNonPendingRetryStatus<TInput, TOutput, TContext, TSessionFunctionsWrapper>(internalStatus, sessionFunctions));
            return internalStatus;
        }

        /// <summary>
        /// Continue a pending CONDITIONAL_SCAN_PUSH operation with the record retrieved from disk, checking whether a record for this key was
        /// added since we went pending; in that case this operation "fails" as it finds the record.
        /// </summary>
        /// <param name="request">record read from the disk.</param>
        /// <param name="operationState">internal context for the pending RMW operation</param>
        /// <param name="sessionFunctions">Callback functions.</param>
        /// <returns>
        /// <list type="table">
        ///     <listheader>
        ///     <term>Value</term>
        ///     <term>Description</term>
        ///     </listheader>
        ///     <item>
        ///     <term>SUCCESS</term>
        ///     <term>The value has been successfully inserted, or was found above the specified address.</term>
        ///     </item>
        ///     <item>
        ///     <term>RECORD_ON_DISK</term>
        ///     <term>We need to issue an IO to continue.</term>
        ///     </item>
        /// </list>
        /// </returns>
        internal OperationStatus ContinuePendingConditionalScanPush<TInput, TOutput, TContext, TSessionFunctionsWrapper>(AsyncIOContext request,
                                                ref OperationState<TInput, TOutput, TContext> operationState,
                                                ref PendingState<TInput, TOutput, TContext> pendingState,
                                                TSessionFunctionsWrapper sessionFunctions)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // If the key was found at or above minAddress, do nothing; we'll push it when we get to it. If we flagged the iteration to stop, do nothing.
            // If we're here we know the key matches because AllocatorBase.AsyncGetFromDiskCallback skips colliding keys by following the .PreviousAddress chain.
            if (request.logicalAddress >= pendingState.minAddress)
            {
                _ = System.Threading.Interlocked.Increment(ref hlogBase.scanSuperseded);
                return OperationStatus.SUCCESS;
            }
            if (pendingState.scanCursorState.stop)
                return OperationStatus.SUCCESS;

            // Prepare to push to caller's iterator functions. Use data from pendingState, not request; we're only made it to this line if the key was not found,
            // and thus the request was not populated. The new minAddress should be the highest logicalAddress we previously saw, because we need to make sure the
            // record was not added to the log after we initialized the pending IO.
            _ = hlogBase.ConditionalScanPush<TInput, TOutput, TContext, TSessionFunctionsWrapper, DiskLogRecord>(sessionFunctions, pendingState.scanCursorState,
                in pendingState.diskLogRecord, originalAddress: operationState.originalAddress, currentAddress: request.logicalAddress,
                minAddress: operationState.initialLatestLogicalAddress + 1, maxAddress: pendingState.maxAddress, afterIo: true);

            // ConditionalScanPush has already called HandleOperationStatus, so return SUCCESS here.
            return OperationStatus.SUCCESS;
        }
    }
}