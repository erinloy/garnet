// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Buffers.Binary;
using System.IO;
using System.Runtime.InteropServices;
using System.Threading;

namespace Tsavorite.core
{
    /// <summary>What an index image's header says of the take it holds: the take's number, the table it copied, the overflow buckets it
    /// names, the log address a recovery replays from, the clean census of what it copied, and the log's tail when the copy ended: a log
    /// checkpoint pairs with the image only when its final address is at or past that tail.</summary>
    public readonly record struct IndexImageHeader(long Take, long MainBuckets, ulong AlignedMainBytes, long OverflowBuckets, long StartAddress,
                                                   CleanIndexCheckpointCensus Census, long FinalAddress = 0);

    /// <summary>
    /// AN INDEX IMAGE KEPT CURRENT IN PLACE (rg 11-20, plan:unit/a-cold-chunk-index-opens-without-reading-its-table, step 2).
    ///
    /// <para>The image is one file: a header of two slots, then the table in the index checkpoint's layout. A take copies the chains marked
    /// since the last take. A partial take is first written whole to a redo file and flushed, then written into the image in place, then the
    /// header slot of its parity is written and flushed. A kill anywhere leaves either the last take's image with a torn or stale redo (the
    /// redo's hash or its take number refuses it), or a complete redo that <see cref="Open"/> applies again: an apply writes the same bytes
    /// at the same offsets, so applying twice is applying once. A whole take (the first, or after the table was swapped) writes the image
    /// directly behind a header that names no take, so a kill mid-way leaves no image at all, never a mixed one.</para>
    ///
    /// <para>A TAKE IS PENDING UNTIL ITS LOG CHECKPOINT IS DURABLE (rg 12-21). A recovery opens from a take only when the log checkpoint
    /// it recovers ends at or past the take (<c>ImageThatPairs</c>). A take was applied and named before that checkpoint existed, so a
    /// kill inside any checkpoint left an image past the newest log checkpoint, and every such open read the index checkpoint instead
    /// (mesh broker 19:16Z and 20:01Z: index_image_opens refused, 7.6 GB of ht.dat read, 0.84 then 2.82 GB replayed). <see cref="Take"/>
    /// now only writes the take down (a partial take's redo; a whole take's other side) and <see cref="Commit"/> applies and names it
    /// once the caller's recovery point names a log checkpoint that covers it. A kill before the commit leaves the take before it,
    /// which that recovery point still pairs with; <see cref="PairWith"/> at the open finishes a take whose checkpoint did land.</para>
    /// </summary>
    public sealed unsafe class IndexImageFile : IIndexImageSink, IDisposable
    {
        internal const int HeaderBytes = 4096, SlotBytes = 512, BucketBytes = Constants.kEntriesPerBucket * sizeof(long), EntryBytes = 8 + BucketBytes;
        /// <summary>The most one redo holds: it is one span when written and one array when read back.</summary>
        internal const long HardRedoBytes = int.MaxValue - 4096;
        const ulong HeaderMagic = 0x3147_4D49_5844_4E49, RedoMagic = 0x3147_4D49_4F44_4552;   // "INDXIMG1", "REDOIMG1"
        const int HeaderFields = 12;

        // rg 12-21 (plan:unit/a-kill-during-an-index-image-take-opens-from-the-take-before-it): the image has two sides. A whole take
        // wrote the one body in place after clearing its header, so a kill during it left no take, and the next open replayed the log
        // from an index checkpoint hours old (mesh broker 18:03Z: 261,939 ms; 15:01Z: 88 GB). A whole take now writes the side that does
        // not hold the current take and names itself only once it is whole and flushed: a kill at any instant opens from a whole take.
        readonly FileStream[] sides = new FileStream[2];
        readonly FileStream redo;
        int side;            // the side that holds the current take (0 while the image holds none)
        FileStream image;    // the side read or written now: the current side, or the other while a whole take is copied into it
        IndexImageHeader? current;
        long lastTake;
        IndexImageHeader? pending;   // written down by Take, not yet applied or (a partial take) named: see Commit
        bool pendingWhole;
        int pendingSide;             // the side a pending whole take was copied into

        // the take being copied
        bool whole;
        long mainBuckets;
        ulong alignedMainBytes;
        // a partial take's entries live only while the take runs: a managed buffer kept its high-water mark for the process's life
        // (mesh broker 12-06: 75.5 MB of gen2, 2^20 entries), and a fresh one each take was a large-object array per checkpoint
        byte* entries;
        long entriesCapacity;
        int entryCount;

        /// <summary>A test's kill: called at each named step of a take; a throw there leaves the files as a kill at that step would.</summary>
        internal Action<string> KillAt;

        // rg 12-23: an open that may write nothing to its store still opens its table from the image. Every file is opened to read, a side or a
        // redo that does not exist is null, and PairWith decides in memory (PairToRead).
        readonly bool readOnly;

        IndexImageFile(string path, bool readOnly)
        {
            if (this.readOnly = readOnly)
            {
                image = sides[0] = ToRead(path);
                sides[1] = ToRead(path + ".b");
                redo = ToRead(path + ".redo");
                return;
            }
            sides[0] = new FileStream(path, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.Read, 1 << 16, FileOptions.RandomAccess);
            sides[1] = new FileStream(path + ".b", FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.Read, 1 << 16, FileOptions.RandomAccess);
            image = sides[0];
            redo = new FileStream(path + ".redo", FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.Read, 1, FileOptions.None);
        }

        static FileStream ToRead(string path) => !File.Exists(path) ? null
            : new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, 1 << 16, FileOptions.RandomAccess);

        /// <summary>The take the image holds, or null when it holds none (never written, or its first whole take was cut).</summary>
        public IndexImageHeader? Current => current;

        /// <summary>The take written down and waiting for <see cref="Commit"/>, or null.</summary>
        public IndexImageHeader? Pending => pending;

        /// <summary>Takes dropped because the next take began before they were committed: that take copies a dropped patch's chains
        /// again, and is whole after a dropped whole take.</summary>
        public long TakesDropped { get; private set; }

        /// <summary>The path of the side that holds the current take, whose table starts at <see cref="HeaderBytes"/>.</summary>
        public string Path => sides[side]?.Name;

        /// <summary>Opens the image at <paramref name="path"/>: its newest named take is <see cref="Current"/> until <see cref="PairWith"/> decides.
        /// <paramref name="readOnly"/> creates and writes no file: for a store opened to be read, which takes no image.</summary>
        public static IndexImageFile Open(string path, bool readOnly = false)
        {
            var file = new IndexImageFile(path, readOnly);
            try
            {
                var (a, b) = (ReadHeader(file.sides[0]), ReadHeader(file.sides[1]));
                file.side = b is { } inB && (a is not { } inA || inB.Take > inA.Take) ? 1 : 0;   // the newer whole take, whichever side holds it
                file.image = file.sides[file.side];
                file.current = file.side == 1 ? b : a;
                file.lastTake = Math.Max(a?.Take ?? 0, b?.Take ?? 0);
                return file;   // nothing is applied or given back here: which take stands is decided against the log a recovery opens (PairWith)
            }
            catch
            {
                file.Dispose();
                throw;
            }
        }

        /// <summary>
        /// Copies the chains marked since the last take and writes them down as the pending take; <see cref="Commit"/> makes it current.
        /// Returns what the copy took.
        /// <paramref name="startAddress"/> is the log address from which a recovery from this image replays: at or before the address the
        /// log had reached when the copy began, as an index checkpoint's start address is.
        /// </summary>
        public DirtyChainsCopy Take<TStoreFunctions, TAllocator>(TsavoriteKV<TStoreFunctions, TAllocator> store, long startAddress, int sectorSize)
            where TStoreFunctions : IStoreFunctions
            where TAllocator : IAllocator<TStoreFunctions>
        {
            // a take never committed (its checkpoint did not become a recovery point): the marks of the chains it copied went with it. A
            // patch's chains are marked again, so this copy takes them with what was written since and costs what changed; a whole
            // take has no marks to give back, so this copy is whole too
            if (pending is not null)
            {
                if (pendingWhole) store.MarkImageWhole();
                else
                    for (var i = 0; i < entryCount; i++)
                        if (BinaryPrimitives.ReadUInt64LittleEndian(new ReadOnlySpan<byte>(entries + (long)i * EntryBytes, 8)) is var offset && offset < alignedMainBytes)
                            store.MarkChainDirty((long)(offset / BucketBytes));   // a chain is marked by its main bucket
                DropPending();
            }
            if (current is null) store.MarkImageWhole();   // the file holds no take: no partial copy can patch it
            entryCount = 0;
            if (readOnly) throw new InvalidOperationException($"the index image at {Path} was opened to be read: it takes nothing");
            var take = Math.Max(current?.Take ?? 0, lastTake) + 1;   // never reused, so a redo left from before a whole take matches none
            var kept = false;
            try
            {
                var copy = store.CopyDirtyChains(this, sectorSize);
                if (copy.Deferred) return copy;   // nothing was begun: the image keeps its last take, the table its marks
                var header = new IndexImageHeader(take, mainBuckets, alignedMainBytes, copy.OverflowBuckets, startAddress, copy.Census, copy.Tail);
                if (copy.Whole) WriteWhole(header);
                else WritePartial(header);
                (pending, pendingWhole, lastTake, kept) = (header, copy.Whole, take, !copy.Whole);   // a partial take's entries wait for Commit
                return copy;
            }
            catch
            {
                // the copy took (zeroed) the marks of every chain it reached before the throw, and nothing else holds them: a later partial
                // take would leave those chains stale in the image, so the next take copies every chain
                store.MarkImageWhole();
                throw;
            }
            finally { if (!kept) FreeEntries(); image = sides[side]; }   // a whole take that threw leaves the side it wrote unnamed
        }

        bool applyFailed;   // a commit's patch threw part way: the current side is mixed until its redo is applied whole

        /// <summary>Makes the pending take current: a partial take is patched into the image and named, a whole take's older side gives
        /// its name up. Called once the caller's recovery point names a log checkpoint that ends at or past the take, never before:
        /// a recovery that opens an older log refuses an image past it. False when no take is pending.
        /// <para><paramref name="stop"/> ends a patch between two buckets and this throws: the take stays pending, and its redo, whole on disk
        /// since the take, is applied by the next commit or open, as after a kill (ziltch rg 12-22, mesh broker: a stop waited over 40 s behind
        /// a patch of 4.5 million buckets, and was killed).</para></summary>
        public bool Commit(CancellationToken stop = default)
        {
            if (pending is not { } p) return false;
            if (pendingWhole)
            {
                if (pendingSide != side)
                {
                    // one take on one side: the older gives its name up. A kill before this leaves two named takes, and an open takes the newer the log covers.
                    KillAt?.Invoke("whole-named");
                    WriteSlots(sides[side], null);
                    side = pendingSide;
                }
                image = sides[side];
            }
            else
            {
                image = sides[side];
                applyFailed = true;
                Apply(new ReadOnlySpan<byte>(entries, checked(entryCount * EntryBytes)), half: KillAt is not null, stop);
                KillAt?.Invoke("applied");
                WriteSlots(image, p);
                applyFailed = false;
                FreeEntries();
            }
            (current, pending) = (p, null);
            return true;
        }

        void DropPending()
        {
            if (pendingWhole) WriteSlots(sides[pendingSide], null);
            else
            {
                if (applyFailed) WriteSlots(sides[side], null);   // patched part way and its redo goes below: this side names no take
                redo.SetLength(0);
                redo.Flush(flushToDisk: true);
                FreeEntries();
            }
            (pending, applyFailed) = (null, false);
            TakesDropped++;
        }

        /// <summary>Decides which take stands for a recovery whose log checkpoint ends at <paramref name="logFinal"/>: the newest named
        /// take that log covers, then the redo's take if it is whole, next, and covered (its checkpoint landed and the kill came before
        /// its commit finished).
        /// <para>A take past that log is of a history this recovery drops, and it gives its name up here, for good. Refused and left named
        /// (as it was until rg 12-21), it stood again at a later open: the next life's log grows past its final address along another
        /// history, and a life that names no take of its own (a stop defers a whole take) leaves it the newest the log "covers", a table
        /// whose entries name the dropped history's addresses. A redo that is not applied here goes the same way.</para></summary>
        internal void PairWith(long logFinal)
        {
            if (readOnly) { PairToRead(logFinal); return; }
            IndexImageHeader?[] named = [ReadHeader(sides[0]), ReadHeader(sides[1])];
            PastTheLog = null;
            for (var i = 0; i < 2; i++)
                if (named[i] is { } past && past.FinalAddress > logFinal) { WriteSlots(sides[i], null); (named[i], PastTheLog) = (null, past); TakesPastTheLog++; }
            var newer = named[1] is { } inB && (named[0] is not { } inA || inB.Take > inA.Take) ? 1 : 0;
            var stands = named[newer] is not null ? newer : named[1 - newer] is not null ? 1 - newer : -1;
            (side, current) = stands < 0 ? (0, null) : (stands, named[stands]);
            image = sides[side];
            if (stands >= 0 && sides[1 - side] is { Length: > 0 } lost) { lost.SetLength(0); lost.Flush(flushToDisk: true); }
            // the redo of the take that stands, or of one before it, is inert (no take is ever numbered twice) and is left as it is: an
            // open that changes nothing writes nothing. Any other redo is of a take this history does not hold, and goes
            if (redo.Length > 0 && (stands < 0 || RedoAt(logFinal) == Redo.Dead)) { redo.SetLength(0); redo.Flush(flushToDisk: true); }
        }

        /// <summary><see cref="PairWith"/> with nothing written: the newest named take the log covers stands, and one past the log is passed over,
        /// not un-named. A redo after it that the log covers may be patched in part way (a kill inside <see cref="Commit"/>) and only a
        /// writer may finish it, so then no take stands and <see cref="UnfinishedTake"/> names it.</summary>
        void PairToRead(long logFinal)
        {
            (current, PastTheLog, UnfinishedTake) = (null, null, null);
            for (var i = 0; i < 2; i++)
            {
                if (ReadHeader(sides[i]) is not { } named) continue;
                if (named.FinalAddress > logFinal) PastTheLog = named;
                else if (current is not { } held || named.Take > held.Take) (side, image, current) = (i, sides[i], named);
            }
            const int Prefix = 16 + HeaderFields * 8;
            if (current is not { } now || redo is not { Length: >= Prefix }) return;
            var prefix = new byte[Prefix];
            redo.Position = 0;
            redo.ReadExactly(prefix);
            if (BinaryPrimitives.ReadUInt64LittleEndian(prefix) != RedoMagic) return;
            var next = ReadHeaderFields(prefix.AsSpan(8));
            if (next.Take > now.Take && next.FinalAddress <= logFinal) (current, UnfinishedTake) = (null, next.Take);
        }

        /// <summary>The take whose patch a read-only open found written down and may not finish, for the refusal's reason; else null.</summary>
        public long? UnfinishedTake { get; private set; }

        /// <summary>Takes that gave their name up at an open because they ended past the log it recovered.</summary>
        public long TakesPastTheLog { get; private set; }

        /// <summary>The take the last <see cref="PairWith"/> un-named for ending past its log, for the refusal's reason; else null.</summary>
        public IndexImageHeader? PastTheLog { get; private set; }

        enum Redo { Applied, Inert, Dead }

        void FreeEntries()
        {
            NativeMemory.Free(entries);
            entries = null;   // a pointer cannot be a tuple element (CS0306)
            entriesCapacity = 0;
        }

        void IIndexImageSink.Begin(bool whole, long mainBuckets, ulong alignedMainBytes)
        {
            (this.whole, this.mainBuckets, this.alignedMainBytes) = (whole, mainBuckets, alignedMainBytes);
            image = sides[side];
            if (!whole) return;
            redo.SetLength(0);   // a redo patches the take before it; none comes before a whole take
            redo.Flush(flushToDisk: true);
            if (current is not null) image = sides[1 - side];   // the take before it stays whole on its side until this one is named
            WriteSlots(image, null);    // the side written names no take until the whole copy is written and flushed
        }

        // ziltch rg 12-22 (mesh broker): an overflow bucket no chain reaches is not in a whole take, and a seek past it flushed the file's
        // buffer: 17M of them among 91M made 12,000 writes a second of 154 B, a checkpoint of over 10 minutes. Nothing reads such a bucket, so a
        // gap up to this is written as zeros and the take stays one sequential run.
        internal const int GapFillBytes = 1 << 20;
        static readonly byte[] zeros = new byte[1 << 16];

        /// <summary>Seeks the whole takes of this file made: each flushes its write buffer.</summary>
        internal long WholeTakeSeeks { get; private set; }

        void WholeTo(long position)
        {
            var gap = position - image.Position;
            if (gap == 0) return;
            if (gap < 0 || gap > GapFillBytes || image.Position < HeaderBytes) { WholeTakeSeeks++; SeekImage(position); return; }
            for (; gap > 0; gap -= zeros.Length) image.Write(zeros, 0, (int)Math.Min(gap, zeros.Length));
        }

        void IIndexImageSink.Bucket(ulong offset, HashBucket* bucket)
        {
            if (whole)
            {
                WholeTo(HeaderBytes + (long)offset);
                image.Write(new ReadOnlySpan<byte>(bucket, BucketBytes));
                return;
            }
            if ((entryCount + 1L) * EntryBytes > HardRedoBytes)
                throw new InvalidOperationException($"a partial index image take reached {entryCount:N0} buckets, past the {HardRedoBytes:N0} B one redo holds; the next take is whole");
            if ((entryCount + 1L) * EntryBytes > entriesCapacity)
            {
                var grown = Math.Max(EntryBytes * 64L, entriesCapacity * 2);
                entries = (byte*)NativeMemory.Realloc(entries, (nuint)grown);
                entriesCapacity = grown;
            }
            var at = new Span<byte>(entries + (long)entryCount++ * EntryBytes, EntryBytes);
            BinaryPrimitives.WriteUInt64LittleEndian(at, offset);
            new ReadOnlySpan<byte>(bucket, BucketBytes).CopyTo(at[8..]);
        }

        void WriteWhole(IndexImageHeader header)
        {
            KillAt?.Invoke("whole-written");
            image.Flush(flushToDisk: true);
            KillAt?.Invoke("whole-flushed");
            WriteSlots(image, header);   // named on the side it was copied into; the side holding the current take keeps its name until Commit
            pendingSide = ReferenceEquals(image, sides[side]) ? side : 1 - side;
        }

        void WritePartial(IndexImageHeader header)
        {
            // the redo: magic, header, count, entries, hash of all that came before it. Written from the entries in place: a record copy of
            // them was a large-object array every checkpoint (mesh broker 12-05: 310 MB in 20 s)
            const int Prefix = 16 + HeaderFields * 8;
            var entriesSpan = new ReadOnlySpan<byte>(entries, checked(entryCount * EntryBytes));
            Span<byte> prefix = stackalloc byte[Prefix];
            BinaryPrimitives.WriteUInt64LittleEndian(prefix, RedoMagic);
            WriteHeaderFields(prefix[8..], header);
            BinaryPrimitives.WriteInt64LittleEndian(prefix[(8 + HeaderFields * 8)..], entryCount);
            Span<byte> hash = stackalloc byte[8];
            BinaryPrimitives.WriteInt64LittleEndian(hash, HashOfTwo(prefix, entriesSpan));

            redo.Position = 0;
            if (KillAt is not null)
            {
                redo.Write(prefix);
                redo.Write(entriesSpan[..(entriesSpan.Length / 2)]);   // a kill mid-write leaves a torn redo: its hash refuses it
                redo.Flush(flushToDisk: true);
                KillAt("redo-torn");
                redo.Position = 0;
            }
            redo.Write(prefix);
            redo.Write(entriesSpan);
            redo.Write(hash);
            redo.SetLength(Prefix + entriesSpan.Length + 8);
            redo.Flush(flushToDisk: true);
            KillAt?.Invoke("redo-flushed");   // the image is untouched: Commit patches it once the take's log checkpoint is durable
        }

        /// <summary><see cref="Utility.HashBytes"/> of <paramref name="a"/> then <paramref name="b"/> as one span, with neither copied;
        /// <paramref name="a"/> is of even length, so the two-byte steps fall where they would over the joined bytes.</summary>
        internal static long HashOfTwo(ReadOnlySpan<byte> a, ReadOnlySpan<byte> b)
        {
            if ((a.Length & 1) != 0) throw new ArgumentException("the first part must be of even length", nameof(a));
            const ulong magicno = 40343;
            var hashState = Step(Step((ulong)(a.Length + b.Length), a), b);
            return (long)Utility.Rotr64(magicno * hashState, 4);

            static ulong Step(ulong hashState, ReadOnlySpan<byte> part)
            {
                foreach (var c in System.Runtime.InteropServices.MemoryMarshal.Cast<byte, ushort>(part)) hashState = magicno * hashState + c;
                return (part.Length & 1) > 0 ? magicno * hashState + part[^1] : hashState;
            }
        }

        // rg 12-21 (mesh broker): a partial take patched its buckets in through the FileStream, one seek and so one write a bucket wherever two
        // were not adjacent: millions of 64 B writes, minutes in Apply, and a stop that timed out and killed the broker mid-take (15:32Z). The
        // patch is now copied into a writable map of the image (a memcpy a bucket; the OS writes back each dirty page once) and flushed once.
        // The live table maps the same file copy-on-write, and every view of one file sees the same pages, as a WriteFile's did.
        unsafe void Apply(ReadOnlySpan<byte> applied, bool half = false, CancellationToken stop = default)
        {
            var (count, stopped) = (applied.Length / EntryBytes, false);
            if (count == 0) return;
            long end = 0;
            for (var i = 0; i < count; i++) end = Math.Max(end, (long)BinaryPrimitives.ReadUInt64LittleEndian(applied.Slice(i * EntryBytes, 8)));
            end += HeaderBytes + BucketBytes;
            image.Flush();   // the stream's buffered bytes reach the file before the map reads it
            if (image.Length < end) image.SetLength(end);
            using (var map = System.IO.MemoryMappedFiles.MemoryMappedFile.CreateFromFile(image, null, 0, System.IO.MemoryMappedFiles.MemoryMappedFileAccess.ReadWrite,
                       HandleInheritability.None, leaveOpen: true))
            using (var view = map.CreateViewAccessor(0, 0, System.IO.MemoryMappedFiles.MemoryMappedFileAccess.ReadWrite))
            {
                byte* at = null;
                view.SafeMemoryMappedViewHandle.AcquirePointer(ref at);
                try
                {
                    at += view.PointerOffset;
                    // in offset order: the pages fault in ascending, so the OS reads ahead and writes back runs, not one page a bucket
                    var order = System.Buffers.ArrayPool<(ulong Offset, int At)>.Shared.Rent(count);
                    try
                    {
                        for (var o = 0; o < count; o++) order[o] = (BinaryPrimitives.ReadUInt64LittleEndian(applied.Slice(o * EntryBytes, 8)), o);
                        Array.Sort(order, 0, count);
                        for (var i = 0; i < count; i++)
                        {
                            if (stopped = stop.IsCancellationRequested) break;
                            var entry = applied.Slice(order[i].At * EntryBytes, EntryBytes);
                            var offset = HeaderBytes + (long)BinaryPrimitives.ReadUInt64LittleEndian(entry);
                            entry[8..].CopyTo(new Span<byte>(at + offset, BucketBytes));
                            if (half && i == count / 2) { view.Flush(); image.Flush(flushToDisk: true); KillAt?.Invoke("applied-half"); }
                        }
                    }
                    finally { System.Buffers.ArrayPool<(ulong Offset, int At)>.Shared.Return(order); }
                    if (!stopped) view.Flush();
                }
                finally { view.SafeMemoryMappedViewHandle.ReleasePointer(); }
                if (stopped) view.SafeMemoryMappedViewHandle.Dispose();   // closed first, so the accessor's Dispose does not flush what was patched
            }
            if (stopped) throw new OperationCanceledException("an index image's patch was stopped between two buckets; its redo stands", stop);
            image.Flush(flushToDisk: true);
        }

        // A FileStream seek flushes its write buffer even to the position it is at: one 64 B bucket a WriteFile (router 12-02: 25-62k
        // write ops/s at 150-300 B). Only a real move seeks.
        void SeekImage(long to) { if (image.Position != to) image.Position = to; }

        /// <summary>The redo against the take that stands: applied when it is whole, the take after it, and ends at or below
        /// <paramref name="logFinal"/>; inert when it is that take's own or an earlier one's (already in the image); dead otherwise (torn,
        /// of another table, past the log, or of a take this side never reached).</summary>
        Redo RedoAt(long logFinal)
        {
            if (current is not { } now || redo.Length < 16 + HeaderFields * 8 + 8) return Redo.Dead;
            var record = new byte[redo.Length];
            redo.Position = 0;
            redo.ReadExactly(record);
            var body = record.Length - 8;
            if (BinaryPrimitives.ReadUInt64LittleEndian(record) != RedoMagic) return Redo.Dead;
            if (BinaryPrimitives.ReadInt64LittleEndian(record.AsSpan(body)) != Utility.HashBytes(record.AsSpan(0, body))) return Redo.Dead;   // torn
            var header = ReadHeaderFields(record.AsSpan(8));
            if (header.Take <= now.Take) return Redo.Inert;
            var count = BinaryPrimitives.ReadInt64LittleEndian(record.AsSpan(8 + HeaderFields * 8));
            if (header.Take != now.Take + 1 || header.MainBuckets != now.MainBuckets || 16 + HeaderFields * 8 + count * EntryBytes != body || header.FinalAddress > logFinal) return Redo.Dead;
            Apply(record.AsSpan(16 + HeaderFields * 8, (int)count * EntryBytes));
            WriteSlots(image, header);
            (current, lastTake) = (header, header.Take);
            return Redo.Applied;
        }

        static IndexImageHeader? ReadHeader(FileStream image)
        {
            if (image is null || image.Length < HeaderBytes) return null;
            var slots = new byte[2 * SlotBytes];
            image.Position = 0;
            image.ReadExactly(slots);
            IndexImageHeader? best = null;
            for (var s = 0; s < 2; s++)
            {
                var slot = slots.AsSpan(s * SlotBytes, SlotBytes);
                var body = 8 + HeaderFields * 8;
                if (BinaryPrimitives.ReadUInt64LittleEndian(slot) != HeaderMagic) continue;
                if (BinaryPrimitives.ReadInt64LittleEndian(slot[body..]) != Utility.HashBytes(slot[..body])) continue;
                var h = ReadHeaderFields(slot[8..]);
                if (h.Take > 0 && (best is null || h.Take > best.Value.Take)) best = h;
            }
            return best;
        }

        /// <summary>Writes <paramref name="header"/> into the slot of its take's parity on that side and flushes; null clears both slots.</summary>
        void WriteSlots(FileStream image, IndexImageHeader? header)
        {
            var slot = new byte[SlotBytes];
            if (header is not { } h)
            {
                image.Position = 0;
                image.Write(slot);
                image.Write(slot);
                image.Flush(flushToDisk: true);
                if (ReferenceEquals(image, sides[side])) current = null;   // the side that held the current take no longer names it
                return;
            }
            BinaryPrimitives.WriteUInt64LittleEndian(slot, HeaderMagic);
            WriteHeaderFields(slot.AsSpan(8), h);
            var body = 8 + HeaderFields * 8;
            BinaryPrimitives.WriteInt64LittleEndian(slot.AsSpan(body), Utility.HashBytes(slot.AsSpan(0, body)));
            image.Position = (h.Take & 1) * SlotBytes;
            image.Write(slot);
            if (image.Length < HeaderBytes) image.SetLength(HeaderBytes);
            image.Flush(flushToDisk: true);
        }

        static void WriteHeaderFields(Span<byte> to, IndexImageHeader h)
        {
            Span<long> f = [h.Take, h.MainBuckets, (long)h.AlignedMainBytes, h.OverflowBuckets, h.StartAddress,
                            h.Census.Clean ? 1 : 0, h.Census.Tentative, h.Census.Misaligned, h.Census.MaxAddress, h.FinalAddress, 0, 0];
            MemoryMarshal.AsBytes(f).CopyTo(to);
        }

        static IndexImageHeader ReadHeaderFields(ReadOnlySpan<byte> from)
        {
            var f = MemoryMarshal.Cast<byte, long>(from[..(HeaderFields * 8)]);
            return new(f[0], f[1], (ulong)f[2], f[3], f[4], new CleanIndexCheckpointCensus(f[5] != 0, f[6], f[7], f[8]), f[9]);
        }

        internal Microsoft.Win32.SafeHandles.SafeFileHandle Handle => image.SafeFileHandle;

        /// <summary>Reads the overflow buckets <paramref name="header"/> names into <paramref name="into"/>; returns the bytes read.</summary>
        internal long ReadOverflow(MallocFixedPageSize<HashBucket> into, IndexImageHeader header)
            => into.RecoverFromFile(image.SafeFileHandle, HeaderBytes + (long)header.AlignedMainBytes, checked((int)header.OverflowBuckets));

        /// <summary>Reads the bucket at <paramref name="offset"/> of the table the image holds.</summary>
        public void ReadBucket(ulong offset, Span<long> words)
        {
            image.Position = HeaderBytes + (long)offset;
            image.ReadExactly(MemoryMarshal.AsBytes(words[..Constants.kEntriesPerBucket]));
        }

        public void Dispose()
        {
            sides[0]?.Dispose();
            sides[1]?.Dispose();
            redo?.Dispose();
            FreeEntries();
        }
    }
}
