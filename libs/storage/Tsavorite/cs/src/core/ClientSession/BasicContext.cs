// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;

namespace Tsavorite.core
{
    /// <summary>
    /// Basic Tsavorite Context implementation.
    /// </summary>
    public readonly struct BasicContext<TKey, TInput, TOutput, TContext, TFunctions, TStoreFunctions, TAllocator>
        : ITsavoriteContext<TKey, TInput, TOutput, TContext, TFunctions, TStoreFunctions, TAllocator>
        where TKey : IKey
#if NET9_0_OR_GREATER
            , allows ref struct
#endif
        where TFunctions : ISessionFunctions<TInput, TOutput, TContext>
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        readonly ClientSession<TKey, TInput, TOutput, TContext, TFunctions, TStoreFunctions, TAllocator> clientSession;
        internal readonly SessionFunctionsWrapper<TKey, TInput, TOutput, TContext, TFunctions, BasicSessionLocker<TStoreFunctions, TAllocator>, TStoreFunctions, TAllocator> sessionFunctions;

        /// <inheritdoc/>
        public bool IsNull => clientSession is null;

        private TsavoriteKV<TStoreFunctions, TAllocator> store => clientSession.store;

        internal BasicContext(ClientSession<TKey, TInput, TOutput, TContext, TFunctions, TStoreFunctions, TAllocator> clientSession)
        {
            this.clientSession = clientSession;
            sessionFunctions = new(clientSession);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void UnsafeResumeThread()
            => clientSession.UnsafeResumeThread(sessionFunctions);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void UnsafeSuspendThread()
            => clientSession.UnsafeSuspendThread();

        #region ITsavoriteContext

        /// <inheritdoc/>
        public ClientSession<TKey, TInput, TOutput, TContext, TFunctions, TStoreFunctions, TAllocator> Session => clientSession;

        /// <inheritdoc/>
        public long GetKeyHash<TOpKey>(TOpKey key)
            where TOpKey : IKey
#if NET9_0_OR_GREATER
                , allows ref struct
#endif
            => clientSession.store.GetKeyHash(key);

        /// <inheritdoc/>
        public bool CompletePending(bool wait = false, bool spinWaitForCommit = false)
            => clientSession.CompletePending(sessionFunctions, wait, spinWaitForCommit);

        /// <inheritdoc/>
        public bool CompletePendingWithOutputs(out CompletedOutputIterator<TInput, TOutput, TContext> completedOutputs, bool wait = false, bool spinWaitForCommit = false)
            => clientSession.CompletePendingWithOutputs(sessionFunctions, out completedOutputs, wait, spinWaitForCommit);

        /// <summary>Completes pending operations with outputs, waiting at most <paramref name="waitBound"/> for their I/O. Returns false when
        /// the bound passed with an operation still pending: its device completion never arrived. The session still holds that operation,
        /// and its Dispose would wait for it forever, so the caller abandons the session.</summary>
        public bool CompletePendingWithOutputs(out CompletedOutputIterator<TInput, TOutput, TContext> completedOutputs, System.TimeSpan waitBound)
            => clientSession.CompletePendingWithOutputsWithin(sessionFunctions, out completedOutputs, waitBound);

        /// <inheritdoc/>
        public ValueTask CompletePendingAsync(bool waitForCommit = false, CancellationToken token = default)
            => clientSession.CompletePendingAsync(sessionFunctions, waitForCommit, token);

        /// <inheritdoc/>
        public ValueTask<CompletedOutputIterator<TInput, TOutput, TContext>> CompletePendingWithOutputsAsync(bool waitForCommit = false, CancellationToken token = default)
            => clientSession.CompletePendingWithOutputsAsync(sessionFunctions, waitForCommit, token);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status Read(TKey key, ref TInput input, ref TOutput output, TContext userContext = default)
        {
            UnsafeResumeThread();
            try
            {
                return clientSession.store.ContextRead(key, ref input, ref output, userContext, sessionFunctions);
            }
            finally
            {
                UnsafeSuspendThread();
            }
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void ReadWithPrefetch<TBatch>(ref TBatch batch, TContext userContext = default)
            where TBatch : IReadArgBatch<TKey, TInput, TOutput>
#if NET9_0_OR_GREATER
            , allows ref struct
#endif
        {
            UnsafeResumeThread();
            try
            {
                clientSession.store.ContextReadWithPrefetch<TKey, TBatch, TInput, TOutput, TContext, SessionFunctionsWrapper<TKey, TInput, TOutput, TContext, TFunctions, BasicSessionLocker<TStoreFunctions, TAllocator>, TStoreFunctions, TAllocator>>(ref batch, userContext, sessionFunctions);
            }
            finally
            {
                UnsafeSuspendThread();
            }
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status Read(TKey key, ref TInput input, ref TOutput output, ref ReadOptions readOptions, TContext userContext = default)
            => Read(key, ref input, ref output, ref readOptions, out _, userContext);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status Read(TKey key, ref TOutput output, TContext userContext = default)
        {
            TInput input = default;
            return Read(key, ref input, ref output, userContext);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status Read(TKey key, ref TOutput output, ref ReadOptions readOptions, TContext userContext = default)
        {
            TInput input = default;
            return Read(key, ref input, ref output, ref readOptions, userContext);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public (Status status, TOutput output) Read(TKey key, TContext userContext = default)
        {
            TInput input = default;
            TOutput output = default;
            return (Read(key, ref input, ref output, userContext), output);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public (Status status, TOutput output) Read(TKey key, ref ReadOptions readOptions, TContext userContext = default)
        {
            TInput input = default;
            TOutput output = default;
            return (Read(key, ref input, ref output, ref readOptions, userContext), output);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status Read(TKey key, ref TInput input, ref TOutput output, ref ReadOptions readOptions, out RecordMetadata recordMetadata, TContext userContext = default)
        {
            UnsafeResumeThread();
            try
            {
                return store.ContextRead(key, ref input, ref output, ref readOptions, out recordMetadata, userContext, sessionFunctions);
            }
            finally
            {
                UnsafeSuspendThread();
            }
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status ReadAtAddress(long address, ref TInput input, ref TOutput output, ref ReadOptions readOptions, out RecordMetadata recordMetadata, TContext userContext = default)
        {
            UnsafeResumeThread();
            try
            {
                return store.ContextReadAtAddress<EmptyKey, TInput, TOutput, TContext, SessionFunctionsWrapper<TKey, TInput, TOutput, TContext, TFunctions, BasicSessionLocker<TStoreFunctions, TAllocator>, TStoreFunctions, TAllocator>>(address, ref input, ref output, ref readOptions, out recordMetadata, userContext, sessionFunctions);
            }
            finally
            {
                UnsafeSuspendThread();
            }
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status ReadAtAddress(long address, TKey key, ref TInput input, ref TOutput output, ref ReadOptions readOptions, out RecordMetadata recordMetadata, TContext userContext = default)
        {
            UnsafeResumeThread();
            try
            {
                return store.ContextReadAtAddress(address, key, ref input, ref output, ref readOptions, out recordMetadata, userContext, sessionFunctions);
            }
            finally
            {
                UnsafeSuspendThread();
            }
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status Upsert(TKey key, ReadOnlySpan<byte> desiredValue, TContext userContext = default)
        {
            TInput input = default;
            TOutput output = default;
            return Upsert(key, store.storeFunctions.GetKeyHashCode64(key), ref input, desiredValue, ref output, userContext);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status Upsert(TKey key, ReadOnlySpan<byte> desiredValue, ref UpsertOptions upsertOptions, TContext userContext = default)
        {
            TInput input = default;
            TOutput output = default;
            return Upsert(key, upsertOptions.KeyHash ?? store.storeFunctions.GetKeyHashCode64(key), ref input, desiredValue, ref output, userContext);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status Upsert(TKey key, ref TInput input, ReadOnlySpan<byte> desiredValue, ref TOutput output, TContext userContext = default)
            => Upsert(key, store.storeFunctions.GetKeyHashCode64(key), ref input, desiredValue, ref output, userContext);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status Upsert(TKey key, ref TInput input, ReadOnlySpan<byte> desiredValue, ref TOutput output, ref UpsertOptions upsertOptions, TContext userContext = default)
            => Upsert(key, upsertOptions.KeyHash ?? store.storeFunctions.GetKeyHashCode64(key), ref input, desiredValue, ref output, userContext);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private Status Upsert(TKey key, long keyHash, ref TInput input, ReadOnlySpan<byte> desiredValue, ref TOutput output, TContext userContext = default)
        {
            UnsafeResumeThread();
            try
            {
                return store.ContextUpsert(key, keyHash, ref input, srcStringValue: desiredValue, ref output, out _, userContext, sessionFunctions);
            }
            finally
            {
                UnsafeSuspendThread();
            }
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status Upsert(TKey key, ref TInput input, ReadOnlySpan<byte> desiredValue, ref TOutput output, ref UpsertOptions upsertOptions, out RecordMetadata recordMetadata, TContext userContext = default)
        {
            var keyHash = upsertOptions.KeyHash ?? store.storeFunctions.GetKeyHashCode64(key);
            UnsafeResumeThread();
            try
            {
                return store.ContextUpsert(key, keyHash, ref input, srcStringValue: desiredValue, ref output, out recordMetadata, userContext, sessionFunctions);
            }
            finally
            {
                UnsafeSuspendThread();
            }
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status Upsert(TKey key, IHeapObject desiredValue, TContext userContext = default)
        {
            TInput input = default;
            TOutput output = default;
            return Upsert(key, store.storeFunctions.GetKeyHashCode64(key), ref input, desiredValue, ref output, userContext);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status Upsert(TKey key, IHeapObject desiredValue, ref UpsertOptions upsertOptions, TContext userContext = default)
        {
            TInput input = default;
            TOutput output = default;
            return Upsert(key, upsertOptions.KeyHash ?? store.storeFunctions.GetKeyHashCode64(key), ref input, desiredValue, ref output, userContext);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status Upsert(TKey key, ref TInput input, IHeapObject desiredValue, ref TOutput output, TContext userContext = default)
            => Upsert(key, store.storeFunctions.GetKeyHashCode64(key), ref input, desiredValue, ref output, userContext);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status Upsert(TKey key, ref TInput input, IHeapObject desiredValue, ref TOutput output, ref UpsertOptions upsertOptions, TContext userContext = default)
            => Upsert(key, upsertOptions.KeyHash ?? store.storeFunctions.GetKeyHashCode64(key), ref input, desiredValue, ref output, userContext);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private Status Upsert(TKey key, long keyHash, ref TInput input, IHeapObject desiredValue, ref TOutput output, TContext userContext = default)
        {
            UnsafeResumeThread();
            try
            {
                return store.ContextUpsert(key, keyHash, ref input, srcObjectValue: desiredValue, ref output, out _, userContext, sessionFunctions);
            }
            finally
            {
                UnsafeSuspendThread();
            }
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status Upsert(TKey key, ref TInput input, IHeapObject desiredValue, ref TOutput output, ref UpsertOptions upsertOptions, out RecordMetadata recordMetadata, TContext userContext = default)
        {
            var keyHash = upsertOptions.KeyHash ?? store.storeFunctions.GetKeyHashCode64(key);
            UnsafeResumeThread();
            try
            {
                return store.ContextUpsert(key, keyHash, ref input, srcObjectValue: desiredValue, ref output, out recordMetadata, userContext, sessionFunctions);
            }
            finally
            {
                UnsafeSuspendThread();
            }
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status Upsert<TSourceLogRecord>(in TSourceLogRecord diskLogRecord)
            where TSourceLogRecord : ISourceLogRecord
            => Upsert(diskLogRecord, in diskLogRecord);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status Upsert<TOpKey, TSourceLogRecord>(TOpKey key, in TSourceLogRecord diskLogRecord)
            where TOpKey : IKey
#if NET9_0_OR_GREATER
                , allows ref struct
#endif
            where TSourceLogRecord : ISourceLogRecord
        {
            TInput input = default;
            TOutput output = default;
            UpsertOptions upsertOptions = default;
            return Upsert(key, ref input, in diskLogRecord, ref output, ref upsertOptions);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status Upsert<TOpKey, TSourceLogRecord>(TOpKey key, ref TInput input, in TSourceLogRecord diskLogRecord)
            where TOpKey : IKey
#if NET9_0_OR_GREATER
                , allows ref struct
#endif
            where TSourceLogRecord : ISourceLogRecord
        {
            TOutput output = default;
            UpsertOptions upsertOptions = default;
            return Upsert(key, ref input, in diskLogRecord, ref output, ref upsertOptions);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status Upsert<TSourceLogRecord>(ref TInput input, in TSourceLogRecord inputLogRecord, ref TOutput output, ref UpsertOptions upsertOptions, TContext userContext = default)
            where TSourceLogRecord : ISourceLogRecord
            => Upsert(inputLogRecord, ref input, in inputLogRecord, ref output, ref upsertOptions, userContext);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status Upsert<TOpKey, TSourceLogRecord>(TOpKey key, ref TInput input, in TSourceLogRecord inputLogRecord, ref TOutput output, ref UpsertOptions upsertOptions, TContext userContext = default)
            where TOpKey : IKey
#if NET9_0_OR_GREATER
                , allows ref struct
#endif
            where TSourceLogRecord : ISourceLogRecord
        {
            var keyHash = upsertOptions.KeyHash ?? store.storeFunctions.GetKeyHashCode64(key);

            UnsafeResumeThread();
            try
            {
                return store.ContextUpsert(key, keyHash, ref input, inputLogRecord: in inputLogRecord, ref output, out _, userContext, sessionFunctions);
            }
            finally
            {
                UnsafeSuspendThread();
            }
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status RMW(TKey key, ref TInput input, ref TOutput output, TContext userContext = default)
            => RMW(key, store.storeFunctions.GetKeyHashCode64(key), ref input, ref output, out _, userContext);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status RMW(TKey key, ref TInput input, ref TOutput output, ref RMWOptions rmwOptions, TContext userContext = default)
            => RMW(key, rmwOptions.KeyHash ?? store.storeFunctions.GetKeyHashCode64(key), ref input, ref output, rmwOptions.InitialIORecordSize, out _, userContext);

        /// <inheritdoc/>
        public Status RMW(TKey key, ref TInput input, ref TOutput output, out RecordMetadata recordMetadata, TContext userContext = default)
            => RMW(key, store.storeFunctions.GetKeyHashCode64(key), ref input, ref output, out recordMetadata, userContext);

        /// <inheritdoc/>
        public Status RMW(TKey key, ref TInput input, ref TOutput output, ref RMWOptions rmwOptions, out RecordMetadata recordMetadata, TContext userContext = default)
        {
            var keyHash = rmwOptions.KeyHash ?? store.storeFunctions.GetKeyHashCode64(key);
            return RMW(key, keyHash, ref input, ref output, rmwOptions.InitialIORecordSize, out recordMetadata, userContext);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private Status RMW(TKey key, long keyHash, ref TInput input, ref TOutput output, out RecordMetadata recordMetadata, TContext userContext = default)
        {
            UnsafeResumeThread();
            try
            {
                return store.ContextRMW(key, keyHash, ref input, ref output, out recordMetadata, userContext, sessionFunctions);
            }
            finally
            {
                UnsafeSuspendThread();
            }
        }

        /// <summary>
        /// RMW path that carries a per-operation <c>initialIORecordSize</c> override (from <see cref="RMWOptions.InitialIORecordSize"/>).
        /// The no-options overloads call the variant without this parameter to keep the hot path free of any RMWOptions handling.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private Status RMW(TKey key, long keyHash, ref TInput input, ref TOutput output, int initialIORecordSize, out RecordMetadata recordMetadata, TContext userContext = default)
        {
            UnsafeResumeThread();
            try
            {
                return store.ContextRMW(key, keyHash, ref input, ref output, initialIORecordSize, out recordMetadata, userContext, sessionFunctions);
            }
            finally
            {
                UnsafeSuspendThread();
            }
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status RMW(TKey key, ref TInput input, TContext userContext = default)
        {
            TOutput output = default;
            return RMW(key, ref input, ref output, userContext);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status RMW(TKey key, ref TInput input, ref RMWOptions rmwOptions, TContext userContext = default)
        {
            TOutput output = default;
            return RMW(key, ref input, ref output, ref rmwOptions, userContext);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status Delete(TKey key, TContext userContext = default)
            => Delete(key, store.storeFunctions.GetKeyHashCode64(key), userContext);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Status Delete(TKey key, ref DeleteOptions deleteOptions, TContext userContext = default)
            => Delete(key, deleteOptions.KeyHash ?? store.storeFunctions.GetKeyHashCode64(key), userContext, deleteOptions.TombstoneNeedNotBeKept);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private Status Delete(TKey key, long keyHash, TContext userContext = default, bool tombstoneNeedNotBeKept = false)
        {
            UnsafeResumeThread();
            try
            {
                return store.ContextDelete<TKey, TInput, TOutput, TContext, SessionFunctionsWrapper<TKey, TInput, TOutput, TContext, TFunctions, BasicSessionLocker<TStoreFunctions, TAllocator>, TStoreFunctions, TAllocator>>(key, keyHash, userContext, sessionFunctions, tombstoneNeedNotBeKept);
            }
            finally
            {
                UnsafeSuspendThread();
            }
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void ResetModified(TKey key) => clientSession.ResetModified(sessionFunctions, key);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool IsModified(TKey key) => clientSession.IsModified(sessionFunctions, key);

        /// <inheritdoc/>
        public void Refresh() => clientSession.Refresh(sessionFunctions);

        #endregion ITsavoriteContext

        /// <summary>
        /// Copy key and value to tail, succeed only if key is known to not exist in between expectedLogicalAddress and tail.
        /// </summary>
        /// <param name="srcLogRecord"></param>
        /// <param name="currentAddress">LogicalAddress of the record to be copied</param>
        /// <param name="untilAddress">Lower-bound address (addresses are searched from tail (high) to head (low); do not search for "future records" earlier than this)</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal Status CompactionCopyToTail<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, long currentAddress, long untilAddress, bool createTag = false)
            where TSourceLogRecord : ISourceLogRecord
        {
            UnsafeResumeThread();
            try
            {
                return store.CompactionConditionalCopyToTail<TInput, TOutput, TContext, SessionFunctionsWrapper<TKey, TInput, TOutput, TContext, TFunctions,
                        BasicSessionLocker<TStoreFunctions, TAllocator>, TStoreFunctions, TAllocator>, TSourceLogRecord>(
                    sessionFunctions, in srcLogRecord, currentAddress, untilAddress, createTag: createTag);
            }
            finally
            {
                UnsafeSuspendThread();
            }
        }

        /// <summary>F2's one-scan pass: carry <paramref name="srcLogRecord"/> (a scan iterator's record at <paramref name="currentAddress"/>) to the tail only if
        /// no newer record of its key exists; an untagged key is not carried (unreachable, as compaction drops it). Lookup compaction's own call.</summary>
        public Status CarryIfNewest<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, long currentAddress, long untilAddress)
            where TSourceLogRecord : ISourceLogRecord
            => CompactionCopyToTail(in srcLogRecord, currentAddress, untilAddress, createTag: false);

        /// <summary>F2's one-scan pass: the same walk as <see cref="CarryIfNewest"/> (records at or above <paramref name="untilAddress"/>, the scan's NextAddress),
        /// copying nothing and never going to the device.</summary>
        public NewestVerdict JudgeNewest<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, long currentAddress, long untilAddress)
            where TSourceLogRecord : ISourceLogRecord
        {
            UnsafeResumeThread();
            try
            {
                return store.JudgeNewest<TInput, TOutput, TContext, SessionFunctionsWrapper<TKey, TInput, TOutput, TContext, TFunctions,
                        BasicSessionLocker<TStoreFunctions, TAllocator>, TStoreFunctions, TAllocator>, TSourceLogRecord>(sessionFunctions, in srcLogRecord, currentAddress, untilAddress);
            }
            finally { UnsafeSuspendThread(); }
        }

        /// <summary>
        /// F2's cold-to-hot copy: append <paramref name="srcLogRecord"/> at the tail only if this log holds no record for its key above
        /// <paramref name="expectedAddress"/> - the address the key's chain started at when the caller decided to read elsewhere
        /// (<see cref="LogAddress.kInvalidAddress"/> when it had none). Status.Record.Copied says it was appended; Found without Copied means a newer record is already here and nothing was.
        /// May go pending when the chain reaches below HeadAddress; complete it like any other operation.
        /// </summary>
        public Status ConditionalInsert<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, long expectedAddress)
            where TSourceLogRecord : ISourceLogRecord
            => CompactionCopyToTail(in srcLogRecord, expectedAddress, expectedAddress + 1, createTag: true);

        /// <summary>
        /// F2's copy from a cold store, from bytes: append (<paramref name="key"/>, <paramref name="value"/>) at the tail only if this log holds no record
        /// for the key, live or tombstone, at or above <paramref name="sinceAddress"/> - the TailAddress the caller read before it looked elsewhere
        /// (<see cref="LogAddress.kInvalidAddress"/>: no record for the key anywhere in this log). Status.Record.Copied says it was appended; Found without
        /// Copied means a record is there and nothing was written. No session function runs. May go pending when the key's chain reaches below
        /// HeadAddress; complete it with CompletePendingWithOutputs.
        /// </summary>
        public Status ConditionalInsert(TKey key, ReadOnlySpan<byte> value, long sinceAddress)
            => ConditionalInsertBytes(key, value, tombstone: false, sinceAddress);

        /// <summary>
        /// The same insert as <see cref="ConditionalInsert(TKey, ReadOnlySpan{byte}, long)"/>, for a copy whose source keeps the record (a cache warm):
        /// with <paramref name="givesUpWhenTailBusy"/>, a busy tail (RETRY_LATER, or no page to allocate) ends it Canceled, nothing written,
        /// instead of retrying in place or waiting on a flush. Counted in <see cref="TsavoriteKV{TStoreFunctions, TAllocator}.ConditionalInsertsGaveUpTailBusy"/>.
        /// </summary>
        public Status ConditionalInsert(TKey key, ReadOnlySpan<byte> value, long sinceAddress, bool givesUpWhenTailBusy)
            => ConditionalInsertBytes(key, value, tombstone: false, sinceAddress, givesUpWhenTailBusy);

        /// <summary>
        /// The same insert as <see cref="ConditionalInsert(TKey, ReadOnlySpan{byte}, long)"/>, for a caller whose answer came from a store this log's
        /// records move to: <paramref name="uncutSince"/> is the TailAddress it read before it looked there. If the log's BeginAddress has passed it,
        /// a record written since may have moved out unseen, so the insert ends Canceled, nothing written, and the caller asks again.
        /// Counted in <see cref="TsavoriteKV{TStoreFunctions, TAllocator}.ConditionalInsertsBoundCut"/>.
        /// </summary>
        public Status ConditionalInsertUncut(TKey key, ReadOnlySpan<byte> value, long sinceAddress, long uncutSince)
            => ConditionalInsertBytes(key, value, tombstone: false, sinceAddress, uncutSince: uncutSince);

        /// <summary><see cref="ConditionalInsertUncut(TKey, ReadOnlySpan{byte}, long, long)"/> whose record carries <paramref name="etag"/>.</summary>
        public Status ConditionalInsertUncut(TKey key, ReadOnlySpan<byte> value, long sinceAddress, long uncutSince, long etag)
            => ConditionalInsertBytes(key, value, tombstone: false, sinceAddress, uncutSince: uncutSince, etag: etag);

        /// <summary>The same test as <see cref="ConditionalInsert(TKey, ReadOnlySpan{byte}, long)"/>, appending a tombstone for the key.</summary>
        public Status ConditionalInsertTombstone(TKey key, long sinceAddress)
            => ConditionalInsertBytes(key, default, tombstone: true, sinceAddress);

        /// <summary>
        /// F2's read of a cold store: put (<paramref name="key"/>, <paramref name="value"/>) into this store's read cache only if the read cache holds
        /// no record of the key and this log holds none, live or tombstone, at or above <paramref name="sinceAddress"/> - the TailAddress the caller
        /// read before its read of this log missed. Never pending, never appended to the log; false when the read cache is off or it did not land.
        /// A write of the key invalidates the copy as it does any read-cache record.
        /// </summary>
        public bool ConditionalInsertReadCache(TKey key, ReadOnlySpan<byte> value, long sinceAddress)
            => ConditionalInsertReadCacheBytes(key, value, tombstone: false, sinceAddress);

        /// <summary>The same test as <see cref="ConditionalInsertReadCache(TKey, ReadOnlySpan{byte}, long)"/>, caching the key's absence as a read-cache
        /// tombstone: the next read of the key ends at it, as at a tombstone a device read found.</summary>
        public bool ConditionalInsertReadCacheTombstone(TKey key, long sinceAddress)
            => ConditionalInsertReadCacheBytes(key, default, tombstone: true, sinceAddress);

        /// <summary>Ziltch ADR-0147 s.3.4: drop the key's read-cache copy (another node changed it); true when one was there. Unlike an insert it
        /// is not best effort, so a caller holding this store's epoch (the Resume would nest) is refused by exception, never skipped.</summary>
        public bool InvalidateReadCache(TKey key)
        {
            if (store.epoch.ThisInstanceProtected())
                throw new InvalidOperationException("InvalidateReadCache was called under this store's epoch; a notice must not be dropped, so it is refused loudly");
            UnsafeResumeThread();
            try
            {
                return store.InvalidateReadCacheBytes<TKey, TInput, TOutput, TContext, SessionFunctionsWrapper<TKey, TInput, TOutput, TContext, TFunctions,
                        BasicSessionLocker<TStoreFunctions, TAllocator>, TStoreFunctions, TAllocator>>(sessionFunctions, key);
            }
            finally
            {
                UnsafeSuspendThread();
            }
        }

        private bool ConditionalInsertReadCacheBytes(TKey key, ReadOnlySpan<byte> value, bool tombstone, long sinceAddress)
        {
            // LightEpoch is not re-entrant: a Resume on a thread that already holds this store's epoch claims a second table slot, the
            // Suspend frees only that one, and the first stays held at its old epoch for good. No drain action runs again, the read cache's
            // ClosedUntilAddress stops, and every reader that meets an evicted record spins. A caller continuing inline under an operation
            // of this store is refused: the insert is best effort.
            if (store.epoch.ThisInstanceProtected())
                return store.RefuseReadCacheInsertUnderEpoch();
            UnsafeResumeThread();
            try
            {
                return store.ConditionalInsertReadCacheBytes<TKey, TInput, TOutput, TContext, SessionFunctionsWrapper<TKey, TInput, TOutput, TContext, TFunctions,
                        BasicSessionLocker<TStoreFunctions, TAllocator>, TStoreFunctions, TAllocator>>(sessionFunctions, key, value, tombstone, sinceAddress);
            }
            finally
            {
                UnsafeSuspendThread();
            }
        }

        /// <summary>F2's one-scan pass: <see cref="CarryIfNewest"/> from the bytes a scan handed out for the record at <paramref name="recordAddress"/>
        /// (<paramref name="value"/> ignored for a tombstone). Not under this store's epoch; may go pending like any compaction carry.</summary>
        public Status CarryIfNewest(TKey key, ReadOnlySpan<byte> value, bool tombstone, long recordAddress)
        {
            if (store.epoch.ThisInstanceProtected())
                return store.RefuseConditionalInsertUnderEpoch();
            UnsafeResumeThread();
            try
            {
                return store.CarryIfNewestBytes<TKey, TInput, TOutput, TContext, SessionFunctionsWrapper<TKey, TInput, TOutput, TContext, TFunctions,
                        BasicSessionLocker<TStoreFunctions, TAllocator>, TStoreFunctions, TAllocator>>(sessionFunctions, key, value, tombstone, recordAddress);
            }
            finally
            {
                UnsafeSuspendThread();
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private Status ConditionalInsertBytes(TKey key, ReadOnlySpan<byte> value, bool tombstone, long sinceAddress, bool givesUpWhenTailBusy = false, long uncutSince = 0, long etag = LogRecord.NoETag)
        {
            // The same refusal as the read-cache insert above: under this store's epoch the Resume would nest (mesh 11-12 wedge).
            if (store.epoch.ThisInstanceProtected())
                return store.RefuseConditionalInsertUnderEpoch();
            UnsafeResumeThread();
            try
            {
                return store.ConditionalInsertBytes<TKey, TInput, TOutput, TContext, SessionFunctionsWrapper<TKey, TInput, TOutput, TContext, TFunctions,
                        BasicSessionLocker<TStoreFunctions, TAllocator>, TStoreFunctions, TAllocator>>(sessionFunctions, key, value, tombstone, sinceAddress, givesUpWhenTailBusy, uncutSince, etag);
            }
            finally
            {
                UnsafeSuspendThread();
            }
        }

        /// <summary>
        /// Push a scan record to client if key is known to not exist in between expectedLogicalAddress and tail.
        /// </summary>
        /// <param name="scanCursorState">Scan cursor tracking state, from the session on which this scan was initiated</param>
        /// <param name="srcLogRecord"></param>
        /// <param name="currentAddress">LogicalAddress of the record to be copied</param>
        /// <param name="untilAddress">Lower-bound address (addresses are searched from tail (high) to head (low); do not search for "future records" earlier than this)</param>
        /// <param name="maxAddress">Maximum address for determining liveness, records after this address are not considered when checking validity.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal Status ConditionalScanPush<TSourceLogRecord>(ScanCursorState scanCursorState, in TSourceLogRecord srcLogRecord, long currentAddress, long untilAddress, long maxAddress)
            where TSourceLogRecord : ISourceLogRecord
        {
            UnsafeResumeThread();
            try
            {
                return store.hlogBase.ConditionalScanPush<TInput, TOutput, TContext, SessionFunctionsWrapper<TKey, TInput, TOutput, TContext, TFunctions, BasicSessionLocker<TStoreFunctions, TAllocator>, TStoreFunctions, TAllocator>, TSourceLogRecord>(
                        sessionFunctions, scanCursorState, in srcLogRecord, currentAddress, currentAddress, untilAddress, maxAddress);
            }
            finally
            {
                UnsafeSuspendThread();
            }
        }

        /// <summary>
        /// Checks whether specified record is present in memory (between max(fromAddress, HeadAddress) and tail), including tombstones.
        /// </summary>
        /// <param name="key">Key of the record.</param>
        /// <param name="logicalAddress">Logical address of record, if found</param>
        /// <param name="fromAddress">Look until this address; if less than HeadAddress, then HeadAddress is used</param>
        /// <returns>Status</returns>
        public Status ContainsKeyInMemory(TKey key, out long logicalAddress, long fromAddress = -1)   // TODO: remove when we remove tempkv/tempdb in iterators
        {
            UnsafeResumeThread();
            try
            {
                return store.InternalContainsKeyInMemory<TKey, TInput, TOutput, TContext, SessionFunctionsWrapper<TKey, TInput, TOutput, TContext, TFunctions, BasicSessionLocker<TStoreFunctions, TAllocator>, TStoreFunctions, TAllocator>>(
                        key, sessionFunctions, out logicalAddress, fromAddress);
            }
            finally
            {
                UnsafeSuspendThread();
            }
        }

        /// <summary>
        /// Where a read of <paramref name="key"/> would first leave memory, answered from memory alone (no device read is issued).
        /// </summary>
        /// <param name="key">Key of the record.</param>
        /// <param name="logicalAddress">Found: the record's address in memory. NotFound: the address its chain goes on at below the
        /// head, the first device read a point read would issue; 0 when no device read would be.</param>
        /// <returns>Status</returns>
        public Status ChainAddressBelowMemory(TKey key, out long logicalAddress)
        {
            UnsafeResumeThread();
            try
            {
                return store.InternalChainAddressBelowMemory<TKey, TInput, TOutput, TContext, SessionFunctionsWrapper<TKey, TInput, TOutput, TContext, TFunctions, BasicSessionLocker<TStoreFunctions, TAllocator>, TStoreFunctions, TAllocator>>(
                        key, sessionFunctions, out logicalAddress);
            }
            finally
            {
                UnsafeSuspendThread();
            }
        }
    }
}