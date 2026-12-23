// Copyright (c) Microsoft Corporation. Licensed under the MIT license.

using System.Threading;

namespace Tsavorite.core
{
    /// <summary>
    /// Reads that answered NotFound only because the key's record chain went below <c>BeginAddress</c>: the key HAD a record, and it was
    /// truncated or moved out of this log. In a one-log store that is gone history; in a two-tier store (F2) it is exactly the read that
    /// must ask the cold tier, so the count is the false-absence rate a missing cold leg would cause. Engine-level static, like
    /// <see cref="UndeliveredPendingReads"/>: the host publishes it as a gauge.
    /// <para>A read whose BeginAddress moved after it found its chain is not one of these. A compaction copies a window's live records to the tail and
    /// then moves BeginAddress past them, so a chain found before the copy ends below BeginAddress while the key is live. That read is made again
    /// from the key's hash entry, which the copy has replaced (<see cref="ReadAgain"/>).</para>
    /// </summary>
    public static class ReadsBelowBegin
    {
        private static long count;

        /// <summary>Records one read whose chain ended below BeginAddress.</summary>
        public static void Record() => _ = Interlocked.Increment(ref count);

        /// <summary>How many reads in this process ended below BeginAddress.</summary>
        public static long Count => Interlocked.Read(ref count);

        private static long readAgain;

        /// <summary>Test seam, the gate's mutant: a chain BeginAddress moved under answers NotFound, as before.</summary>
        internal static bool AnswersAMovedChainForTest;

        /// <summary>Records one read made again because BeginAddress moved under its chain.</summary>
        public static void RecordReadAgain() => _ = Interlocked.Increment(ref readAgain);

        /// <summary>How many reads in this process were made again because BeginAddress moved under their chain.</summary>
        public static long ReadAgain => Interlocked.Read(ref readAgain);

        /// <summary>For tests only.</summary>
        public static void ResetForTests() { _ = Interlocked.Exchange(ref count, 0); _ = Interlocked.Exchange(ref readAgain, 0); }
    }
}
