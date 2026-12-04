// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Runtime.CompilerServices;

namespace Tsavorite.core
{
    public unsafe partial class TsavoriteKV<TStoreFunctions, TAllocator> : TsavoriteBase
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        /// <summary>
        /// F2's copy from a cold store, from bytes: append (key, value) or the key's tombstone at the tail only if this log holds no record
        /// for the key at or above <paramref name="sinceAddress"/>. The bound is INCLUSIVE: a caller passes the TailAddress it read before it
        /// looked elsewhere, and the next record is written exactly there. With <paramref name="uncutSince"/>, an insert that finds the log's
        /// BeginAddress past it ends Canceled, nothing written: a record written since may have left this log, and no search here can see it.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal Status ConditionalInsertBytes<TKey, TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                TKey key, ReadOnlySpan<byte> value, bool tombstone, long sinceAddress, bool givesUpWhenTailBusy = false, long uncutSince = 0, long etag = LogRecord.NoETag)
            where TKey : IKey
#if NET9_0_OR_GREATER
                , allows ref struct
#endif
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            var buffer = ConditionalInsertImage(key, value, tombstone, sinceAddress, out _, etag);
            try
            {
                var image = new LogRecord((long)buffer.GetValidPointer());

                // The record form's bound is exclusive (it is the source's own address); one below an aligned address names no record.
                var source = new TransientSourceLogRecord(DiskLogRecord.CreateFromTransientLogRecord(in image));
                return CompactionConditionalCopyToTail<TInput, TOutput, TContext, TSessionFunctionsWrapper, TransientSourceLogRecord>(
                        sessionFunctions, in source, currentAddress: sinceAddress > 0 ? sinceAddress - 1 : 0, minAddress: sinceAddress, createTag: true,
                        givesUpWhenTailBusy: givesUpWhenTailBusy, uncutSince: uncutSince);
            }
            finally
            {
                buffer.Return();   // always this call's: a pending operation holds its own copy of the record and of the key
            }
        }

        /// <summary>F2's one-scan pass (frontier 12-02): the record at <paramref name="recordAddress"/>, as bytes a scan handed out, carried to the tail
        /// only if it is still its key's newest: lookup compaction's own test (no newer record above it, and an untagged key is not carried).</summary>
        internal Status CarryIfNewestBytes<TKey, TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                TKey key, ReadOnlySpan<byte> value, bool tombstone, long recordAddress)
            where TKey : IKey
#if NET9_0_OR_GREATER
                , allows ref struct
#endif
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            var buffer = ConditionalInsertImage(key, value, tombstone, recordAddress, out _);
            try
            {
                var image = new LogRecord((long)buffer.GetValidPointer());
                var source = new TransientSourceLogRecord(DiskLogRecord.CreateFromTransientLogRecord(in image));
                return CompactionConditionalCopyToTail<TInput, TOutput, TContext, TSessionFunctionsWrapper, TransientSourceLogRecord>(
                        sessionFunctions, in source, currentAddress: recordAddress, minAddress: recordAddress + 1, createTag: false);
            }
            finally
            {
                buffer.Return();
            }
        }

        // The record image both conditional inserts copy from: a SOURCE, all inline whatever this store's allocator; the copy sizes its destination again.
        private SectorAlignedMemory ConditionalInsertImage<TKey>(TKey key, ReadOnlySpan<byte> value, bool tombstone, long sinceAddress, out RecordSizeInfo sizeInfo, long etag = LogRecord.NoETag)
            where TKey : IKey
#if NET9_0_OR_GREATER
                , allows ref struct
#endif
        {
            var keyLength = key.KeyBytes.Length;
            if (keyLength == 0 || keyLength > LogSettings.MaxInlineKeySizeLimit)
                throw new TsavoriteException($"ConditionalInsert: key length {keyLength} is outside 1..{LogSettings.MaxInlineKeySizeLimit}");
            if (value.Length > LogSettings.MaxInlineValueSizeLimit)
                throw new TsavoriteException($"ConditionalInsert: value length {value.Length} exceeds {LogSettings.MaxInlineValueSizeLimit}");
            if (sinceAddress < 0)
                throw new TsavoriteException($"ConditionalInsert: sinceAddress {sinceAddress} is not an address");

            sizeInfo = new RecordSizeInfo
            {
                FieldInfo = new() { KeySize = keyLength, ValueSize = value.Length, ExtendedNamespaceSize = RecordNamespace.GetExtendedNamespaceSize(in key), HasETag = etag != LogRecord.NoETag }
            };
            sizeInfo.SetKeyIsInline();
            sizeInfo.MaxInlineValueSize = int.MaxValue;
            sizeInfo.SetValueIsInline();
            sizeInfo.CalculateSizes(keyLength, value.Length);

            var buffer = hlogBase.bufferPool.Get(sizeInfo.AllocatedInlineRecordSize);
            var image = new LogRecord((long)buffer.GetValidPointer());
            image.InfoRef = RecordInfo.InitialValid;
            image.InitializeRecord(key, in sizeInfo);
            // The caller's stamp rides the image, so the copy at the tail carries it (a writer's result landed over a cold answer is a write).
            if (!image.TrySetValueSpanAndPrepareOptionals(value, in sizeInfo) || (etag != LogRecord.NoETag && !image.TrySetETag(etag)))
            {
                buffer.Return();
                throw new TsavoriteException("ConditionalInsert: the record image did not take its value");
            }
            if (tombstone)
                image.InfoRef.SetTombstone();
            return buffer;
        }
    }
}
