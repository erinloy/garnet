// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.IO;
using System.Linq;
using System.Threading.Tasks;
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
    /// A STORE OPENS ITS TABLE FROM ITS INDEX IMAGE (ziltch 11-29, plan:unit/a-cold-chunk-index-opens-without-reading-its-table, step 3).
    ///
    /// <para>The mesh broker's packed chunk store read its whole 79.6 MB ht.dat at every open. With an image kept by its dirty chains, a
    /// recovery maps the image's table copy-on-write and reads only its overflow buckets, then replays the log from the take's start. Here
    /// a store takes an image, is written to past it, and takes a log checkpoint; a fresh store over the same log opens from the image and
    /// must read every key, those written after the take included. An image taken past the log checkpoint is refused by name, and the
    /// open reads the log instead: an index naming records a log checkpoint does not hold would lose their older versions.</para>
    /// </summary>
    [TestFixture]
    internal class AStoreOpensItsTableFromItsIndexImageGateTests : TestBase
    {
        private const int Keys = 20_000;   // ~20 per bucket of 1,024: most chains spill into overflow buckets

        private TsavoriteKV<StructStoreFunctions, StructAllocator> Open(IDevice device)
            => new(new() { IndexSize = 1L << 16, LogDevice = device, LogMemorySize = 1L << 20, PageSize = 1L << 16, CheckpointDir = MethodTestDir,
                           NativeHashIndex = true },
                StoreFunctions.Create(KeyStruct.Comparer.Instance, SpanByteRecordTriggers.Instance),
                (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));

        private static KeyStruct Key(int i) => new() { kfield1 = i, kfield2 = i + 1 };

        private static void Upsert(TsavoriteKV<StructStoreFunctions, StructAllocator> store, int from, int count)
        {
            using var session = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Functions>(new Functions());
            for (var i = from; i < from + count; i++)
            {
                var v = new ValueStruct { vfield1 = i, vfield2 = i + 1 };   // the test Functions read back the key as the value
                _ = session.BasicContext.Upsert(Key(i), SpanByte.FromPinnedVariable(ref v), Empty.Default);
            }
            _ = session.BasicContext.CompletePending(true);
        }

        private static bool Read(TsavoriteKV<StructStoreFunctions, StructAllocator> store, int i)
        {
            using var session = store.NewSession<KeyStruct, InputStruct, OutputStruct, Empty, Functions>(new Functions());
            var bContext = session.BasicContext;
            InputStruct input = default;
            OutputStruct output = default;
            var status = bContext.Read(Key(i), ref input, ref output, Empty.Default);
            if (status.IsPending)
            {
                _ = bContext.CompletePendingWithOutputs(out var outputs, wait: true);
                using (outputs)
                {
                    ClassicAssert.IsTrue(outputs.Next(), "a pending read completes");
                    (status, output) = (outputs.Current.Status, outputs.Current.Output);
                }
            }
            return status.Found;
        }

        /// <summary>Writes, takes an image, writes past it, and checkpoints the log; <paramref name="takeAfterCheckpoint"/> takes the image last.</summary>
        private async Task<string> WrittenAsync(bool takeAfterCheckpoint)
        {
            var path = Path.Join(MethodTestDir, "ht.img");
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "hlog.log"), deleteOnClose: false);
            using var store = Open(device);
            store.TracksDirtyChains = true;
            using var image = IndexImageFile.Open(path);
            Upsert(store, 0, Keys);
            if (!takeAfterCheckpoint)
            {
                ClassicAssert.IsTrue(image.Take(store, store.Log.TailAddress, (int)device.SectorSize).Whole, "the first take is whole");
                Upsert(store, 0, Keys / 4);               // rewrites chains the image holds
                Upsert(store, Keys, Keys / 4);            // and adds keys it never saw
            }
            ClassicAssert.Greater(store.OverflowBucketCount, 0, "anti-vacuity: the table has overflow buckets to read");
            var (ok, _) = await store.TakeHybridLogCheckpointAsync(CheckpointType.FoldOver);
            ClassicAssert.IsTrue(ok, "the log checkpoint completes");
            if (!takeAfterCheckpoint) ClassicAssert.IsTrue(image.Commit(), "the log checkpoint covers the take: it is committed");
            if (takeAfterCheckpoint)
            {
                Upsert(store, Keys, Keys / 4);
                _ = image.Take(store, store.Log.TailAddress, (int)device.SectorSize);
            }
            return path;
        }

        [TearDown]
        public void TearDown() => OnTearDown();

        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public async Task A_store_opens_from_its_image_and_reads_every_key_written_before_and_after_the_take()
        {
            var path = await WrittenAsync(takeAfterCheckpoint: false);
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "hlog.log"), deleteOnClose: false);
            using var store = Open(device);
            using var image = IndexImageFile.Open(path);
            store.IndexImage = image;
            _ = await store.RecoverAsync();
            ClassicAssert.IsTrue(store.LastRecoveryOpenedImage, $"MUTANT: the open read no image ({store.LastImageRefusal})");
            ClassicAssert.Greater(store.LastImageOverflowBytes, 0, "the image's overflow buckets were read");
            for (var i = 0; i < Keys + Keys / 4; i += 37)
                ClassicAssert.IsTrue(Read(store, i), $"key {i} after an open from the image");
            ClassicAssert.IsTrue(Read(store, Keys + Keys / 4 - 1), "the last key written after the take, read by its replay");
        }

        private static (string Name, long Length, string Hash)[] Files(string path) =>
            [.. Directory.GetFiles(Path.GetDirectoryName(path), Path.GetFileName(path) + "*").Order().Select(f => (f, new FileInfo(f).Length,
                System.Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(File.ReadAllBytes(f)))))];

        /// <summary>rg 12-23: a store opened to be read had no image, and since its writer takes no ht.dat beside one, such an open replayed the
        /// whole log. It opens from the image, and creates and changes no file.</summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public async Task A_store_opened_to_be_read_opens_from_its_image_and_writes_none_of_its_files()
        {
            var path = await WrittenAsync(takeAfterCheckpoint: false);
            File.Delete(path + ".b");   // a side that does not exist is not made
            var before = Files(path);
            using (var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "hlog.log"), deleteOnClose: false))
            using (var store = Open(device))
            using (var image = IndexImageFile.Open(path, readOnly: true))
            {
                store.IndexImage = image;
                _ = await store.RecoverAsync();
                ClassicAssert.IsTrue(store.LastRecoveryOpenedImage, $"MUTANT: the open read no image ({store.LastImageRefusal})");
                for (var i = 0; i < Keys + Keys / 4; i += 37)
                    ClassicAssert.IsTrue(Read(store, i), $"key {i} after a read-only open from the image");
                _ = Assert.Throws<System.InvalidOperationException>(() => image.Take(store, store.Log.TailAddress, (int)device.SectorSize));
            }
            ClassicAssert.AreEqual(before, Files(path), "the open changed a file of the image, or made one");
        }

        /// <summary>A take written down whose log checkpoint landed may be patched in part way: only a writer may finish it, so an open that reads
        /// refuses the image by name and replays. The writer's open after it still finishes the take.</summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public async Task A_store_opened_to_be_read_refuses_an_image_whose_covered_take_is_unfinished()
        {
            var path = Path.Join(MethodTestDir, "unfinished.img");
            using (var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "hlog.log"), deleteOnClose: false))
            using (var store = Open(device))
            {
                store.TracksDirtyChains = true;
                store.IndexImageCommitIsTheCallers = true;   // the caller dies before it commits the second take
                store.IndexImage = IndexImageFile.Open(path);
                Upsert(store, 0, Keys);
                var (ok, token) = await store.TakeHybridLogCheckpointAsync(CheckpointType.FoldOver);
                ClassicAssert.IsTrue(ok && store.CommitIndexImage(token), "the first take is committed");
                Upsert(store, Keys, Keys / 4);
                ClassicAssert.IsTrue((await store.TakeHybridLogCheckpointAsync(CheckpointType.FoldOver)).success, "the second checkpoint lands");
                ClassicAssert.IsNotNull(store.IndexImage.Pending, "CONTROL: its take waits for the commit");
            }
            var before = Files(path);
            foreach (var readOnly in new[] { true, false })
            {
                using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "hlog.log"), deleteOnClose: false);
                using var store = Open(device);
                store.IndexImage = IndexImageFile.Open(path, readOnly);
                _ = await store.RecoverAsync();
                ClassicAssert.AreEqual(!readOnly, store.LastRecoveryOpenedImage, store.LastImageRefusal);
                if (readOnly) StringAssert.Contains("not finished", store.LastImageRefusal);
                for (var i = 0; i < Keys + Keys / 4; i += 37) ClassicAssert.IsTrue(Read(store, i), $"key {i}, read-only {readOnly}");
                if (readOnly) ClassicAssert.AreEqual(before, Files(path), "the refused open changed a file of the image");
            }
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public async Task A_store_given_an_image_keeps_it_current_at_each_checkpoint_and_reopens_from_it()
        {
            var path = Path.Join(MethodTestDir, "kept.img");
            using (var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "hlog.log"), deleteOnClose: false))
            using (var store = Open(device))
            {
                store.TracksDirtyChains = true;
                store.IndexImage = IndexImageFile.Open(path);   // the store owns it from here
                Upsert(store, 0, Keys);
                ClassicAssert.IsTrue((await store.TakeHybridLogCheckpointAsync(CheckpointType.FoldOver)).success, "the first checkpoint completes");
                var first = store.IndexImage.Current;
                ClassicAssert.IsNotNull(first, "MUTANT: the checkpoint did not take the image");
                Upsert(store, 0, Keys / 4);
                Upsert(store, Keys, Keys / 4);
                ClassicAssert.IsTrue((await store.TakeFullCheckpointAsync(CheckpointType.FoldOver)).success, "the second, full checkpoint completes");
                ClassicAssert.Greater(store.IndexImage.Current.Value.Take, first.Value.Take, "the second checkpoint took the image again");
            }
            using var reopenedDevice = Devices.CreateLogDevice(Path.Join(MethodTestDir, "hlog.log"), deleteOnClose: false);
            using var reopened = Open(reopenedDevice);
            reopened.IndexImage = IndexImageFile.Open(path);
            _ = await reopened.RecoverAsync();
            ClassicAssert.IsTrue(reopened.LastRecoveryOpenedImage, $"the reopen read no image ({reopened.LastImageRefusal})");
            for (var i = 0; i < Keys + Keys / 4; i += 37) ClassicAssert.IsTrue(Read(reopened, i), $"key {i} after a reopen from the kept image");
            ClassicAssert.IsTrue(Read(reopened, Keys + Keys / 4 - 1), "the last key written before the second checkpoint");
        }

        /// <summary>rg 12-21, mesh broker 19:16Z and 20:01Z: a deploy killed the broker inside its stop's checkpoint, after the image take
        /// and before the log checkpoint landed. The take had been applied and named, so the image ended past the newest log checkpoint
        /// and both opens refused it (7.6 GB of ht.dat read, 0.84 then 2.82 GB replayed). A take is now pending until its log checkpoint
        /// lands: killed in between, the store opens from the take before it. MUTANT (a take named as it is taken): refused.</summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public async Task A_kill_between_an_image_take_and_its_log_checkpoint_opens_from_the_take_before_it()
        {
            var path = Path.Join(MethodTestDir, "killed.img");
            using (var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "hlog.log"), deleteOnClose: false))
            using (var store = Open(device))
            {
                store.TracksDirtyChains = true;
                store.IndexImage = IndexImageFile.Open(path);
                Upsert(store, 0, Keys);
                ClassicAssert.IsTrue((await store.TakeHybridLogCheckpointAsync(CheckpointType.FoldOver)).success, "the checkpoint completes");
                var held = store.IndexImage.Current!.Value.Take;
                Upsert(store, 0, Keys / 4);
                Upsert(store, Keys, Keys / 4);
                // the next checkpoint begins: its image take is written down, and the process dies before its log checkpoint lands
                var take = store.IndexImage.Take(store, store.Log.TailAddress, (int)device.SectorSize);
                ClassicAssert.IsFalse(take.Whole, "CONTROL: the second take patches the first");
                ClassicAssert.Greater(take.Buckets, 0, "CONTROL: it copied the chains written since");
                ClassicAssert.AreEqual(held, store.IndexImage.Current!.Value.Take, "the take is pending: the image still names the take its log checkpoint covers");
            }
            using var reopenedDevice = Devices.CreateLogDevice(Path.Join(MethodTestDir, "hlog.log"), deleteOnClose: false);
            using var reopened = Open(reopenedDevice);
            reopened.IndexImage = IndexImageFile.Open(path);
            _ = await reopened.RecoverAsync();
            ClassicAssert.IsTrue(reopened.LastRecoveryOpenedImage, $"killed between the take and its log checkpoint, the open refused the image ({reopened.LastImageRefusal})");
            for (var i = 0; i < Keys; i += 37) ClassicAssert.IsTrue(Read(reopened, i), $"key {i} after an open from the take before the kill");
            ClassicAssert.IsFalse(Read(reopened, Keys), "CONTROL: a key written after the last log checkpoint is not recovered");
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public async Task An_image_taken_past_the_log_checkpoint_is_refused_and_the_open_replays_the_log()
        {
            var path = await WrittenAsync(takeAfterCheckpoint: true);
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "hlog.log"), deleteOnClose: false);
            using var store = Open(device);
            using var image = IndexImageFile.Open(path);
            store.IndexImage = image;
            _ = await store.RecoverAsync();
            ClassicAssert.IsFalse(store.LastRecoveryOpenedImage, "an image past its log checkpoint was opened");
            StringAssert.Contains("past the log checkpoint's final", store.LastImageRefusal);
            for (var i = 0; i < Keys; i += 37) ClassicAssert.IsTrue(Read(store, i), $"key {i} after the log replay");
            ClassicAssert.IsFalse(Read(store, Keys), "CONTROL: a key written after the checkpoint is not recovered");
        }
    }
}
