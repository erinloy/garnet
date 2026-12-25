// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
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
    /// A READ LED TO A HEADER NO STORE WRITES FAILS, NAMING IT. IT NEVER ANSWERS THE KEY AS ABSENT, OR AS IT WAS.
    ///
    /// <para>Key 0 is written twice, R1 then R2, and both leave memory. The device hands back R2's header as a torn write leaves it: all
    /// zeros, or with its key marked as not inline, which a <see cref="SpanByteAllocator{TStoreFunctions}"/> never writes. The hash index led the
    /// read there, so a record stood there. Followed instead, a zero header's previous link ends the chain and the key reads as not found
    /// (Ziltch, 2026-12-25), and a torn key's link answers R1, the value before.</para>
    ///
    /// <para>The control is a header that a store does write: R2 marked invalid is a record a writer gave up, and its link to R1 is followed.</para>
    /// </summary>
    [TestFixture]
    internal class AHeaderNoStoreWritesFailsTheReadOfItsKeyTests : TestBase
    {
        private const int Records = 700;

        public enum Damage { Zeroed, KeyNotInline, Invalid }

        /// <summary>A device that serves every read. Once armed, the header at <see cref="Address"/> comes back with its <see cref="Damage"/>.</summary>
        private sealed class TornHeaderDevice(IDevice underlying, Damage damage) : StorageDeviceBase(underlying.FileName, underlying.SectorSize, underlying.Capacity)
        {
            private const long KeyIsInlineMask = 1L;

            public volatile bool Armed;
            public long Address;
            public int Damaged;

            public override void Initialize(long segmentSize, LightEpoch epoch = null, bool omitSegmentIdFromFilename = false)
            {
                base.Initialize(segmentSize, epoch, omitSegmentIdFromFilename);
                underlying.Initialize(segmentSize, epoch, omitSegmentIdFromFilename);
            }

            public override void RemoveSegmentAsync(int segment, AsyncCallback callback, IAsyncResult result)
                => underlying.RemoveSegmentAsync(segment, callback, result);

            public override void WriteAsync(IntPtr sourceAddress, int segmentId, ulong destinationAddress, uint numBytesToWrite, DeviceIOCompletionCallback callback, object context)
                => underlying.WriteAsync(sourceAddress, segmentId, destinationAddress, numBytesToWrite, callback, context);

            public override void ReadAsync(int segmentId, ulong sourceAddress, IntPtr destinationAddress, uint readLength, DeviceIOCompletionCallback callback, object context)
                => underlying.ReadAsync(segmentId, sourceAddress, destinationAddress, readLength, (errorCode, numBytes, ctx) =>
                {
                    var at = Address - (segmentId * SegmentSize) - (long)sourceAddress;
                    if (Armed && errorCode == 0 && at >= 0 && at + RecordInfo.Size + RecordDataHeader.Size <= numBytes)
                    {
                        Tear(destinationAddress + (nint)at);
                        _ = Interlocked.Increment(ref Damaged);
                    }
                    callback(errorCode, numBytes, ctx);
                }, context);

            private void Tear(IntPtr header)
            {
                switch (damage)
                {
                    case Damage.Zeroed:
                        Marshal.WriteInt64(header, 0);
                        Marshal.WriteInt64(header, RecordInfo.Size, 0);
                        break;
                    case Damage.KeyNotInline:
                        Marshal.WriteInt64(header, RecordInfo.Size, Marshal.ReadInt64(header, RecordInfo.Size) & ~KeyIsInlineMask);
                        break;
                    default:
                        var word = Marshal.ReadInt64(header);
                        Unsafe.As<long, RecordInfo>(ref word).SetInvalid();
                        Marshal.WriteInt64(header, word);
                        break;
                }
            }

            public override void Dispose() => underlying.Dispose();
        }

        /// <summary>The shared <see cref="Functions"/> asserts Found in its completion callback; these reads may not find.</summary>
        private sealed class QuietReadFunctions : Functions
        {
            public override void ReadCompletionCallback(ref DiskLogRecord diskLogRecord, ref InputStruct input, ref OutputStruct output, Empty ctx, Status status, RecordMetadata recordMetadata) { }
        }

        [Test]
        [Category("TsavoriteKV")]
        public void A_header_no_store_writes_fails_the_read_and_one_a_writer_gave_up_is_passed([Values] Damage damage)
        {
            DeleteDirectory(MethodTestDir);
            var device = new TornHeaderDevice(Devices.CreateLogDevice(Path.Join(MethodTestDir, "torn.log"), deleteOnClose: true), damage);
            var store = new TsavoriteKV<StructStoreFunctions, StructAllocator>(
                new()
                {
                    IndexSize = 1L << 26,
                    LogDevice = device,
                    LogMemorySize = 1L << 15,
                    PageSize = MinKvLogPageSize,
                }, StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance),
                (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
            var session = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, QuietReadFunctions>(new QuietReadFunctions());
            try
            {
                var bContext = session.BasicContext;
                void Write(int k, int v)
                {
                    var key = new KeyStruct { kfield1 = k, kfield2 = k + 1 };
                    var value = new ValueStruct { vfield1 = v, vfield2 = v + 1 };
                    _ = bContext.Upsert(key, SpanByte.FromPinnedVariable(ref value), Empty.Default);
                }
                (Status status, OutputStruct output, long address) Read(int k)
                {
                    var key = new KeyStruct { kfield1 = k, kfield2 = k + 1 };
                    InputStruct input = default;
                    OutputStruct output = default;
                    var status = bContext.Read(key, ref input, ref output, Empty.Default);
                    ClassicAssert.IsTrue(status.IsPending, $"the control: key {k} has left memory, or no device read is under test");
                    _ = bContext.CompletePendingWithOutputs(out var outputs, wait: true);
                    (status, output) = GetSinglePendingResult(outputs, out var metadata);
                    return (status, output, metadata.Address);
                }

                Write(0, 7);                            // R1
                for (var i = 1; i < Records; i++)
                    Write(i, i);
                Write(0, 8);                            // R2: its previous-address link is R1
                for (var i = Records; i < 3 * Records; i++)
                    Write(i, i);
                _ = bContext.CompletePending(true);

                var (whole, newest, r2) = Read(0);
                ClassicAssert.IsTrue(whole.Found && newest.value.vfield1 == 8, "the control: key 0 reads R2's value before the device is armed");
                (device.Address, device.Armed) = (r2, true);

                if (damage == Damage.Invalid)
                {
                    var (passed, before, _) = Read(0);
                    ClassicAssert.IsTrue(passed.Found && before.value.vfield1 == 7, "the control: a record its writer gave up is passed, and its link leads to R1");
                }
                else
                {
                    var lost = Assert.Catch<TsavoriteRecordLostException>(() => _ = Read(0), "MUTANT (the link of a torn header is followed): the read answers not found, or R1");
                    ClassicAssert.AreEqual((r2, LogAddress.kInvalidAddress), (lost.Address, lost.LinkedFrom), "it names the record, and that the hash index led to it");
                }
                ClassicAssert.GreaterOrEqual(device.Damaged, 1, "the control: the device handed R2 back damaged");

                var (other, untouched, _) = Read(1);
                ClassicAssert.IsTrue(other.Found && untouched.value.vfield1 == 1, "the control: every other key reads on");
            }
            finally
            {
                device.Armed = false;
                session.Dispose();
                store.Dispose();
                device.Dispose();
                DeleteDirectory(MethodTestDir);
            }
        }
    }
}
