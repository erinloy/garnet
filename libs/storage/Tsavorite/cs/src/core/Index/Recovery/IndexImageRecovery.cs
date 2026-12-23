// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Threading;

namespace Tsavorite.core
{
    public partial class TsavoriteBase
    {
        /// <summary>The index image a recovery opens its table from when the image pairs with the log checkpoint being recovered, whatever the
        /// index checkpoint; null, or an image that does not pair, recovers from the index checkpoint as before.</summary>
        public IndexImageFile IndexImage { get; set; }

        /// <summary>Whether the last recovery's table came from <see cref="IndexImage"/>, and if not, why not (null when no image was set).</summary>
        public bool LastRecoveryOpenedImage { get; internal set; }
        public string LastImageRefusal { get; internal set; }

        /// <summary>Bytes the last open from an image read up front: its overflow buckets. The main table is read a page at a time as touched.</summary>
        public long LastImageOverflowBytes { get; internal set; }

        /// <summary>The image header the recovery opens from, or null with <see cref="LastImageRefusal"/> naming why it does not.</summary>
        internal IndexImageHeader? ImageThatPairs(in IndexCheckpointInfo index, in HybridLogCheckpointInfo log)
        {
            (LastRecoveryOpenedImage, LastImageRefusal, LastImageOverflowBytes) = (false, null, 0);
            if (IndexImage is null) return null;
            IndexImage.PairWith(log.info.finalLogicalAddress);   // the newest take this log covers stands; a take or redo past it is given back
            string why = null;
            if (IndexImage.Current is not { } h)
                why = IndexImage.UnfinishedTake is { } unfinished
                    ? $"take {unfinished} is written down and not finished, and an open that only reads may not finish it"
                    : IndexImage.PastTheLog is { } past
                    ? $"the take ends at {past.FinalAddress}, past the log checkpoint's final {log.info.finalLogicalAddress}; it gave its name up, and no other take stands"
                    : "the image holds no take";
            else if (!useNativeHashIndex) why = "the hash index is not direct-VM (KVSettings.NativeHashIndex)";
            else if (h.FinalAddress <= 0) why = "the take names no final address (written before it was recorded)";
            else if (h.FinalAddress > log.info.finalLogicalAddress) why = $"the take ends at {h.FinalAddress}, past the log checkpoint's final {log.info.finalLogicalAddress}";
            // A take older than the log's begin still pairs: its entries below begin name no reachable record (a read stops at begin), every
            // live record below begin was copied above it before the shift, and replay starts at max(take start, begin) like an index checkpoint.
            else if (h.MainBuckets <= 0 || (h.MainBuckets & (h.MainBuckets - 1)) != 0) why = $"the take's table of {h.MainBuckets} buckets is not a power of two";
            else return h;
            LastImageRefusal = why;
            return null;
        }

        /// <summary>Maps the image's table copy-on-write as this version's table and reads its overflow buckets; the image is the base its
        /// dirty-chain marks are taken over, so the next take after the open copies only what the replay and later writes marked.</summary>
        internal unsafe void OpenTableFromImage(IndexImageHeader h)
        {
            var version = resizeInfo.version;
            var mainBytes = h.MainBuckets * sizeof(HashBucket);
            var block = DirectVirtualMemory.MapCopyOnWrite(IndexImage.Handle, IndexImageFile.HeaderBytes + mainBytes, IndexImageFile.HeaderBytes);
            var old = nativeIndex.Blocks[version];
            nativeIndex.Blocks[version] = block;
            state[version].tableRaw = null;
            state[version].tableAligned = (HashBucket*)block.AlignedPtr;
            state[version].size = h.MainBuckets;
            state[version].size_mask = h.MainBuckets - 1;
            state[version].size_bits = Utility.GetLogBase2((int)h.MainBuckets);
            if (!old.IsEmpty)
                RetireNativeIndexTable(old);
            LastImageOverflowBytes = IndexImage.ReadOverflow(overflowBucketsAllocator, h);
            Volatile.Write(ref dirtyChains, NewDirtyChains());
            (imageVersion, imageSize, imageTable) = (version, h.MainBuckets, (nint)state[version].tableAligned);
            LastRecoveryOpenedImage = true;
        }
    }
}
