// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.IO;
using Garnet.test;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test
{
    /// <summary>
    /// A WHOLE INDEX IMAGE TAKE WRITES OVER ITS GAPS (ziltch rg 12-22, mesh broker). A whole take leaves out the overflow buckets no chain
    /// reaches. Each one it skipped was a seek, and a seek flushes the file's buffer: 12,000 writes a second of 154 B, a checkpoint of over ten
    /// minutes with every durable write behind it, and slower the more buckets a drain had freed. A small gap is written as zeros instead.
    /// MUTANT (a seek a gap): one seek for every gap here.
    /// </summary>
    [TestFixture]
    internal class AWholeIndexImageTakeWritesOverItsGapsGateTests : TestBase
    {
        const int MainBuckets = 64, Overflow = 300_000;
        const ulong AlignedMain = MainBuckets * IndexImageFile.BucketBytes;

        [SetUp]
        public void Setup() { DeleteDirectory(MethodTestDir); _ = Directory.CreateDirectory(MethodTestDir); }

        [TearDown]
        public void TearDown() => OnTearDown();

        static bool Reached(int i) => i % 3 != 1;   // a bucket in three is one no chain reaches

        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public unsafe void A_whole_take_over_scattered_free_buckets_is_one_run_and_every_bucket_lands_at_its_offset()
        {
            var path = Path.Join(MethodTestDir, "gaps.img");
            // the side holds an older take's bytes: a gap is zeros after the take, never what was there
            File.WriteAllBytes(path, Filled(IndexImageFile.HeaderBytes + (int)AlignedMain + Overflow * IndexImageFile.BucketBytes, 0xEE));
            long seeks;
            var clock = Stopwatch.StartNew();
            using (var file = IndexImageFile.Open(path))
            {
                IIndexImageSink sink = file;
                sink.Begin(true, MainBuckets, AlignedMain);
                HashBucket bucket = default;
                for (var i = 0; i < MainBuckets; i++) { bucket.bucket_entries[0] = i + 1; sink.Bucket((ulong)i * IndexImageFile.BucketBytes, &bucket); }
                for (var i = 0; i < Overflow; i++)
                {
                    if (!Reached(i)) continue;
                    bucket.bucket_entries[0] = 1_000_000L + i;
                    sink.Bucket(AlignedMain + (ulong)i * IndexImageFile.BucketBytes, &bucket);
                }
                seeks = file.WholeTakeSeeks;
            }
            TestContext.Progress.WriteLine($"GAPS {Overflow:N0} overflow buckets, a third free: {seeks:N0} seeks, {clock.ElapsedMilliseconds:N0} ms");
            ClassicAssert.LessOrEqual(seeks, 1, "the take is one run after its first position");

            var bytes = File.ReadAllBytes(path);
            for (var i = 0; i < Overflow; i++)
            {
                var at = IndexImageFile.HeaderBytes + (int)AlignedMain + i * IndexImageFile.BucketBytes;
                if (at + 8 > bytes.Length) { ClassicAssert.IsFalse(Reached(i), $"bucket {i} is missing"); continue; }
                ClassicAssert.AreEqual(Reached(i) ? 1_000_000L + i : 0L, BitConverter.ToInt64(bytes, at), $"overflow bucket {i}");
            }
            for (var i = 0; i < MainBuckets; i++)
                ClassicAssert.AreEqual(i + 1L, BitConverter.ToInt64(bytes, IndexImageFile.HeaderBytes + i * IndexImageFile.BucketBytes), $"main bucket {i}");
        }

        /// <summary>A gap past the bound is a seek: a take never writes a long run nothing reads.</summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public unsafe void A_long_gap_is_a_seek()
        {
            using var file = IndexImageFile.Open(Path.Join(MethodTestDir, "long.img"));
            IIndexImageSink sink = file;
            sink.Begin(true, MainBuckets, AlignedMain);
            HashBucket bucket = default;
            sink.Bucket(0, &bucket);
            var before = file.WholeTakeSeeks;
            sink.Bucket((ulong)IndexImageFile.GapFillBytes * 4, &bucket);
            ClassicAssert.AreEqual(before + 1, file.WholeTakeSeeks);
        }

        static byte[] Filled(int length, byte with) { var b = new byte[length]; Array.Fill(b, with); return b; }
    }
}
