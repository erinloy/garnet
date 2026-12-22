// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using Garnet.test;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test
{
    using Image = AnIndexImageKeptByItsDirtyChainsEqualsAWholeCopyGateTests.Image;
    using StructAllocator = SpanByteAllocator<StoreFunctions<KeyStruct.Comparer, SpanByteRecordTriggers>>;
    using StructStoreFunctions = StoreFunctions<KeyStruct.Comparer, SpanByteRecordTriggers>;

    /// <summary>
    /// AN INDEX IMAGE KILLED MID-TAKE OPENS AS A TAKE IT HELD (rg 11-20, plan:unit/a-cold-chunk-index-opens-without-reading-its-table, step 2).
    ///
    /// <para>A take writes its changed chains to a redo file, then into the image in place, then the header of its parity. Here a store
    /// takes a whole image, is written to, and takes a partial one that is killed at one step. The image is then opened as a boot would
    /// open it. A kill before the redo is flushed must leave the take before it; a kill after must leave this take. Either way the file
    /// must equal, chain for chain, a whole copy of the table at that take, and its header must name that take. A whole take killed
    /// mid-way must leave the take before it, whole, never a mixed table and never no take (rg 12-21, mesh broker 18:03Z: a whole take
    /// cleared the one body's header first, a deploy killed it, and the open replayed 75 GB from an index 2.4 h old); only the first
    /// whole take a file ever holds, killed, leaves none.</para>
    /// </summary>
    [TestFixture]
    internal class AnIndexImageKilledMidTakeOpensAsATakeItHeldGateTests : TestBase
    {
        private const int Keys = 3_000;

        sealed class Killed(string step) : Exception($"killed at {step}");

        private TsavoriteKV<StructStoreFunctions, StructAllocator> Open(IDevice device)
            => new(new KVSettings { IndexSize = 1L << 12, LogDevice = device, PageSize = 1L << 12, LogMemorySize = 1L << 16, SegmentSize = 1L << 22,
                                    CheckpointDir = MethodTestDir },
                StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance),
                (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));

        private static void Upsert(TsavoriteKV<StructStoreFunctions, StructAllocator> store, int from, int count, int value)
        {
            using var s = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Functions>(new Functions());
            for (var i = from; i < from + count; i++)
            {
                var key = new KeyStruct { kfield1 = i, kfield2 = i + 1 };
                var v = new ValueStruct { vfield1 = value, vfield2 = i };
                _ = s.BasicContext.Upsert(key, SpanByte.FromPinnedVariable(ref v), Empty.Default);
            }
        }

        /// <summary>The whole table as it stands, copied as a whole take copies it.</summary>
        private static Image WholeNow(TsavoriteKV<StructStoreFunctions, StructAllocator> store, int sector)
        {
            var whole = new Image();
            _ = store.CopyWholeTable(whole, sector);
            return whole;
        }

        /// <summary>The chains of the file image that differ from <paramref name="whole"/>.</summary>
        private static List<string> FileDifferences(IndexImageFile file, Image whole)
        {
            var differ = new List<string>();
            Span<long> words = stackalloc long[Constants.kEntriesPerBucket];
            for (long j = 0; j < whole.MainBuckets && differ.Count < 5; j++)
            {
                var offset = (ulong)j * IndexImageFile.BucketBytes;
                for (var depth = 0; ; depth++)
                {
                    var w = whole.Buckets[offset];
                    file.ReadBucket(offset, words);
                    var same = true;
                    for (var e = 0; e < Constants.kEntriesPerBucket; e++)
                        if (words[e] != w[e]) { differ.Add($"chain {j} bucket {depth} slot {e}: file {words[e]:x} whole {w[e]:x}"); same = false; break; }
                    var next = w[Constants.kOverflowBucketIndex] & (long)LogAddress.kAddressBitMask;
                    if (!same || next == 0) break;
                    offset = whole.AlignedMainBytes + (ulong)next * IndexImageFile.BucketBytes;
                }
            }
            return differ;
        }

        [SetUp]
        public void Setup() { DeleteDirectory(MethodTestDir); _ = Directory.CreateDirectory(MethodTestDir); }

        [TearDown]
        public void TearDown() => OnTearDown();

        // rg 12-21, mesh broker 19:16Z and 20:01Z: killed inside a checkpoint, the image held a take past the newest log checkpoint and
        // both opens refused it (7.6 GB of ht.dat read, 0.84 then 2.82 GB replayed). A take is pending until its checkpoint lands.
        [TestCase("none", true, 2)]
        [TestCase("none", false, 1)]            // the mesh case: taken, and the kill came before its log checkpoint was durable
        [TestCase("redo-torn", true, 1)]
        [TestCase("redo-torn", false, 1)]
        [TestCase("redo-flushed", true, 2)]     // its checkpoint landed and the kill came before the commit: the open finishes it
        [TestCase("redo-flushed", false, 1)]
        [TestCase("applied-half", true, 2)]     // killed inside the commit: the redo is applied again, whole
        [TestCase("applied", true, 2)]
        [TestCase("stopped", true, 2)]          // told to stop half way through the patch: ended there, never waited out, and the open finishes it
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public void A_partial_take_killed_at_a_step_opens_as_the_take_before_it_or_as_itself(string killAt, bool landed, int opensAs)
        {
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "image.log"));
            using var store = Open(device);
            store.TracksDirtyChains = true;
            var sector = (int)device.SectorSize;
            var path = Path.Join(MethodTestDir, "ht.img");

            Image before, after;
            long firstEnds;
            using (var file = IndexImageFile.Open(path))
            {
                Upsert(store, 0, Keys, 1);
                var first = file.Take(store, store.Log.TailAddress, sector);
                ClassicAssert.IsTrue(first.Whole, "the first take into an empty file is whole");
                ClassicAssert.IsTrue(file.Commit(), "its log checkpoint landed: the first take is current");
                firstEnds = file.Current!.Value.FinalAddress;
                before = WholeNow(store, sector);

                Upsert(store, 0, Keys / 3, 2);           // rewrites some chains
                Upsert(store, Keys, Keys / 3, 3);         // and adds keys, so some chains grow overflow buckets
                using var stop = new System.Threading.CancellationTokenSource();
                file.KillAt = step => { if (step == killAt) throw new Killed(step); if (killAt == "stopped" && step == "applied-half") stop.Cancel(); };
                try
                {
                    var second = file.Take(store, store.Log.TailAddress, sector);
                    ClassicAssert.IsFalse(second.Whole, "the second take patches the first");
                    ClassicAssert.AreEqual(1, file.Current!.Value.Take, "a take written down is pending: the image still names the take before it");
                    if (landed) ClassicAssert.IsTrue(file.Commit(stop.Token), "the take's log checkpoint landed: it is committed");
                    ClassicAssert.AreEqual("none", killAt, "the kill step was never reached");
                }
                catch (Killed) { }
                catch (OperationCanceledException) when (killAt == "stopped") { ClassicAssert.AreEqual(1, file.Current!.Value.Take, "a patch that stopped names nothing"); }
                after = WholeNow(store, sector);
            }

            // the open: the log checkpoint a recovery reads ends past the second take only where that take's checkpoint landed
            using var reopened = IndexImageFile.Open(path);
            reopened.PairWith(landed ? long.MaxValue : firstEnds);
            ClassicAssert.IsTrue(reopened.Current.HasValue, "the image names no take");
            ClassicAssert.AreEqual(opensAs, reopened.Current.Value.Take, $"killed at {killAt}, its checkpoint {(landed ? "landed" : "did not land")}: the take the image opened at. "
                + "MUTANT (a take applied and named as it is taken): 2 where the log ends at 1, and the recovery refuses the image");
            ClassicAssert.LessOrEqual(reopened.Current.Value.FinalAddress, landed ? long.MaxValue : firstEnds, "the take that stands ends at or below the log the recovery opens");
            var differ = FileDifferences(reopened, opensAs == 2 ? after : before);
            ClassicAssert.AreEqual(0, differ.Count, $"killed at {killAt}: chains that differ from the whole copy of that take: " + string.Join("; ", differ));
            if (!landed) ClassicAssert.AreEqual(0, new FileInfo(path + ".redo").Length, "a redo the open did not apply is given back: it can stand at no later open");
        }

        /// <summary>mesh broker 12-05: each partial take copied its entries into a redo record, a large-object array every checkpoint
        /// (310 MB in 20 s). The redo is written from the entries in place, and its hash is the one a reader checks over the whole record.</summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public void A_partial_take_copies_no_entry_and_its_redo_hash_is_the_whole_records()
        {
            var rng = new Random(7);
            foreach (var (a, b) in new[] { (0, 0), (112, 0), (112, 72), (112, 72 * 33), (2, 1), (112, 5) })
            {
                var (left, right) = (new byte[a], new byte[b]);
                rng.NextBytes(left); rng.NextBytes(right);
                ClassicAssert.AreEqual(Utility.HashBytes([.. left, .. right]), IndexImageFile.HashOfTwo(left, right), $"hash of {a} + {b} bytes");
            }
            Assert.Throws<ArgumentException>(() => IndexImageFile.HashOfTwo(new byte[3], new byte[2]));

            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "image.log"));
            using var store = Open(device);
            store.TracksDirtyChains = true;
            var sector = (int)device.SectorSize;
            using var file = IndexImageFile.Open(Path.Join(MethodTestDir, "ht.img"));
            Upsert(store, 0, Keys, 1);
            _ = file.Take(store, store.Log.TailAddress, sector);
            _ = file.Commit();
            Upsert(store, 0, Keys, 2);
            _ = file.Take(store, store.Log.TailAddress, sector);   // warm: the entries buffer has grown to a take of every chain
            _ = file.Commit();
            Upsert(store, 0, Keys, 3);
            var allocated = GC.GetAllocatedBytesForCurrentThread();
            var take = file.Take(store, store.Log.TailAddress, sector);
            allocated = GC.GetAllocatedBytesForCurrentThread() - allocated;
            ClassicAssert.IsFalse(take.Whole, "CONTROL: a partial take");
            var entries = take.Buckets * IndexImageFile.EntryBytes;
            ClassicAssert.Greater(take.Buckets, 32, "CONTROL: the rewrite marked the chains of every key");
            ClassicAssert.Less(allocated, entries / 2, $"a partial take allocated {allocated:N0} B; its entries alone are over {entries:N0} B");
        }

        /// <summary>A whole take after another take (as after a grow, or past its redo cap): killed before it is named, the image opens as the
        /// take before it, equal to the whole copy of the table at that take; killed after, as itself. MUTANT (one body, its header cleared
        /// first): killed before its name, the image holds no take.</summary>
        [TestCase("whole-written", true, 1)]
        [TestCase("whole-flushed", true, 1)]
        [TestCase("whole-named", true, 2)]      // killed inside the commit: both sides name a take, and the log covers the newer
        [TestCase("none", true, 2)]
        [TestCase("none", false, 1)]            // written and named on its side, and the kill came before its log checkpoint was durable
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public void A_whole_take_killed_at_a_step_opens_as_the_take_before_it_or_as_itself(string killAt, bool landed, int opensAs)
        {
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "image.log"));
            using var store = Open(device);
            store.TracksDirtyChains = true;
            var sector = (int)device.SectorSize;
            var path = Path.Join(MethodTestDir, "ht.img");
            Image before, after;
            long firstEnds;
            using (var file = IndexImageFile.Open(path))
            {
                Upsert(store, 0, Keys, 1);
                _ = file.Take(store, store.Log.TailAddress, sector);
                ClassicAssert.IsTrue(file.Commit());
                firstEnds = file.Current!.Value.FinalAddress;
                before = WholeNow(store, sector);
                Upsert(store, 0, Keys / 3, 2);
                Upsert(store, Keys, Keys / 3, 3);
                store.MarkImageWhole();                 // as after a grow: the next take is whole
                file.KillAt = step => { if (step == killAt) throw new Killed(step); };
                try
                {
                    ClassicAssert.IsTrue(file.Take(store, store.Log.TailAddress, sector).Whole, "CONTROL: the second take is whole");
                    ClassicAssert.AreEqual(1, file.Current!.Value.Take, "a whole take written down is pending: the image still names the take before it");
                    if (landed) ClassicAssert.IsTrue(file.Commit());
                    ClassicAssert.AreEqual("none", killAt, "the kill step was never reached");
                }
                catch (Killed) { }
                after = WholeNow(store, sector);
            }
            using var reopened = IndexImageFile.Open(path);
            reopened.PairWith(landed ? long.MaxValue : firstEnds);
            ClassicAssert.IsTrue(reopened.Current.HasValue, $"killed at {killAt}: the image holds no take. A whole take cut short must leave the take before it");
            ClassicAssert.AreEqual(opensAs, reopened.Current.Value.Take, $"killed at {killAt}, its checkpoint {(landed ? "landed" : "did not land")}: the take the image opened at");
            var differ = FileDifferences(reopened, opensAs == 2 ? after : before);
            ClassicAssert.AreEqual(0, differ.Count, $"killed at {killAt}: chains that differ from the whole copy of that take (a mixed table): " + string.Join("; ", differ));
        }

        /// <summary>The first whole take a file ever holds has no take before it: killed, the image holds none, never a mixed table.</summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public void A_first_whole_take_killed_before_its_flush_opens_as_no_take([Values("whole-written", "whole-flushed")] string killAt)
        {
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "image.log"));
            using var store = Open(device);
            store.TracksDirtyChains = true;
            var sector = (int)device.SectorSize;
            var path = Path.Join(MethodTestDir, "ht.img");
            using (var file = IndexImageFile.Open(path))
            {
                Upsert(store, 0, Keys, 1);
                file.KillAt = step => { if (step == killAt) throw new Killed(step); };
                Assert.Throws<Killed>(() => file.Take(store, store.Log.TailAddress, sector));
            }
            using var reopened = IndexImageFile.Open(path);
            ClassicAssert.IsFalse(reopened.Current.HasValue, $"killed at {killAt}: a first whole take cut short must leave no take, not a mixed table");
        }

        /// <summary>Whole takes alternate sides, and partial takes patch the side that holds the current take: after whole, partial, whole,
        /// partial, the image opens at the last take and equals the whole copy of the table, and the side that lost is given back.</summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public void Takes_across_both_sides_open_at_the_last_take_and_equal_a_whole_copy()
        {
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "image.log"));
            using var store = Open(device);
            store.TracksDirtyChains = true;
            var sector = (int)device.SectorSize;
            var path = Path.Join(MethodTestDir, "ht.img");
            Image last;
            using (var file = IndexImageFile.Open(path))
            {
                Upsert(store, 0, Keys, 1);
                ClassicAssert.IsTrue(file.Take(store, store.Log.TailAddress, sector).Whole, "take 1 is whole");
                ClassicAssert.IsTrue(file.Commit());
                Upsert(store, 0, Keys / 3, 2);
                ClassicAssert.IsFalse(file.Take(store, store.Log.TailAddress, sector).Whole, "take 2 patches it");
                ClassicAssert.IsTrue(file.Commit());
                Upsert(store, Keys, Keys / 3, 3);
                store.MarkImageWhole();
                ClassicAssert.IsTrue(file.Take(store, store.Log.TailAddress, sector).Whole, "take 3 is whole, on the other side");
                ClassicAssert.IsTrue(file.Commit());
                StringAssert.EndsWith(".b", file.Path, "CONTROL: the second whole take was written to the other side");
                Upsert(store, 0, Keys / 5, 4);
                ClassicAssert.IsFalse(file.Take(store, store.Log.TailAddress, sector).Whole, "take 4 patches the side take 3 wrote");
                ClassicAssert.IsTrue(file.Commit());
                ClassicAssert.AreEqual(0, file.TakesDropped, "CONTROL: every take was committed before the next");
                last = WholeNow(store, sector);
            }
            using var reopened = IndexImageFile.Open(path);
            reopened.PairWith(long.MaxValue);
            ClassicAssert.AreEqual(4, reopened.Current!.Value.Take, "the image opens at its last take");
            var differ = FileDifferences(reopened, last);
            ClassicAssert.AreEqual(0, differ.Count, "chains that differ from the whole copy at the last take: " + string.Join("; ", differ));
            ClassicAssert.AreEqual(0, new FileInfo(path).Length, "the side that lost (the first whole take's) gave its bytes back at the open");
        }

        /// <summary>rg 12-21: a take that ends past the log a recovery opens is of a history that recovery drops. It was refused and kept
        /// its name, so once the next life's log had grown past its final address (a life may name no take of its own: a stop defers a
        /// whole take) a later open took it for its own, a table whose entries name another history's addresses. The open that finds it
        /// past its log takes its name. MUTANT (refused and left named): the later open stands on take 2.</summary>
        [TestCase(false)]   // a patch, in the side that held the take before it
        [TestCase(true)]    // a whole take, on the other side
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public void A_take_past_the_log_an_open_recovers_stands_at_no_later_open(bool whole)
        {
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "image.log"));
            using var store = Open(device);
            store.TracksDirtyChains = true;
            var sector = (int)device.SectorSize;
            var path = Path.Join(MethodTestDir, "ht.img");
            long firstEnds;
            using (var file = IndexImageFile.Open(path))
            {
                Upsert(store, 0, Keys, 1);
                _ = file.Take(store, store.Log.TailAddress, sector);
                ClassicAssert.IsTrue(file.Commit());
                firstEnds = file.Current!.Value.FinalAddress;
                Upsert(store, 0, Keys / 3, 2);
                if (whole) store.MarkImageWhole();
                ClassicAssert.AreEqual(whole, file.Take(store, store.Log.TailAddress, sector).Whole);
                ClassicAssert.IsTrue(file.Commit(), "take 2's checkpoint landed: it is named");
            }
            // the next open recovers the checkpoint before it (the newest was torn, or the recovery point names the older one)
            using (var older = IndexImageFile.Open(path))
            {
                older.PairWith(firstEnds);
                ClassicAssert.AreEqual(1, older.TakesPastTheLog, "CONTROL: take 2 ends past the log this open recovers");
                ClassicAssert.IsFalse(older.Current.HasValue, "take 2 does not stand, and take 1 was patched or unnamed by it: the image holds no take");
            }
            // that life writes past take 2's final address and names no take of its own; then the open after it
            using var later = IndexImageFile.Open(path);
            later.PairWith(long.MaxValue);
            ClassicAssert.IsFalse(later.Current.HasValue, "a take of the dropped history stands at no later open. MUTANT (left named): take 2 stands here");
        }

        /// <summary>The same for a take left pending at a kill: its redo, or the other side it named, is given back by the open that
        /// recovers the log before it, so the open after a longer life stands on the take before it. MUTANT (left): take 2.</summary>
        [TestCase(false)]
        [TestCase(true)]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public void A_take_left_pending_at_a_kill_stands_at_no_later_open(bool whole)
        {
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "image.log"));
            using var store = Open(device);
            store.TracksDirtyChains = true;
            var sector = (int)device.SectorSize;
            var path = Path.Join(MethodTestDir, "ht.img");
            long firstEnds;
            Image before;
            using (var file = IndexImageFile.Open(path))
            {
                Upsert(store, 0, Keys, 1);
                _ = file.Take(store, store.Log.TailAddress, sector);
                ClassicAssert.IsTrue(file.Commit());
                firstEnds = file.Current!.Value.FinalAddress;
                before = WholeNow(store, sector);
                Upsert(store, 0, Keys / 3, 2);
                if (whole) store.MarkImageWhole();
                ClassicAssert.AreEqual(whole, file.Take(store, store.Log.TailAddress, sector).Whole, "take 2, written down and never committed: the kill");
            }
            using (var older = IndexImageFile.Open(path))
            {
                older.PairWith(firstEnds);
                ClassicAssert.AreEqual(1, older.Current!.Value.Take, "CONTROL: the open after the kill stands on take 1");
            }
            using var later = IndexImageFile.Open(path);
            later.PairWith(long.MaxValue);
            ClassicAssert.AreEqual(1, later.Current!.Value.Take, "the open after a longer life still stands on take 1. MUTANT (the pending take left): take 2");
            var differ = FileDifferences(later, before);
            ClassicAssert.AreEqual(0, differ.Count, "chains that differ from the whole copy at take 1: " + string.Join("; ", differ));
        }

        /// <summary>A take whose checkpoint never became a recovery point is dropped by the next take. A dropped patch's chains are marked
        /// again, so the next take is a patch that carries them and the writes since: it costs what changed, not the table. A dropped
        /// whole take makes the next whole. MUTANT (dropped, its chains not marked again): the image misses the dropped take's chains.</summary>
        [TestCase(false)]
        [TestCase(true)]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public void A_take_never_committed_is_dropped_and_the_next_take_carries_its_chains(bool droppedIsWhole)
        {
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "image.log"));
            using var store = Open(device);
            store.TracksDirtyChains = true;
            var sector = (int)device.SectorSize;
            var path = Path.Join(MethodTestDir, "ht.img");
            Image last;
            using (var file = IndexImageFile.Open(path))
            {
                Upsert(store, 0, Keys, 1);
                _ = file.Take(store, store.Log.TailAddress, sector);
                ClassicAssert.IsTrue(file.Commit());
                Upsert(store, 0, Keys / 3, 2);
                if (droppedIsWhole) store.MarkImageWhole();
                var dropped = file.Take(store, store.Log.TailAddress, sector);
                ClassicAssert.AreEqual(droppedIsWhole, dropped.Whole, "CONTROL: take 2, left pending");
                Upsert(store, Keys, 8, 3);   // a handful of chains written since
                var next = file.Take(store, store.Log.TailAddress, sector);
                ClassicAssert.AreEqual(1, file.TakesDropped, "take 2 was never committed: it is dropped, and counted");
                ClassicAssert.AreEqual(droppedIsWhole, next.Whole, "after a dropped patch the next take is a patch; after a dropped whole take, whole");
                if (!droppedIsWhole) ClassicAssert.GreaterOrEqual(next.Chains, dropped.Chains, $"the patch carries the dropped take's {dropped.Chains} chains again. MUTANT (not marked again): only the few written since");
                ClassicAssert.IsTrue(file.Commit());
                last = WholeNow(store, sector);
            }
            using var reopened = IndexImageFile.Open(path);
            reopened.PairWith(long.MaxValue);
            ClassicAssert.AreEqual(3, reopened.Current!.Value.Take);
            var differ = FileDifferences(reopened, last);
            ClassicAssert.AreEqual(0, differ.Count, "chains that differ from the whole copy at take 3: " + string.Join("; ", differ));
        }
    }
}
