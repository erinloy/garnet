// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

namespace Tsavorite.core
{
    /// <summary>What <see cref="BasicContext{TKey, TInput, TOutput, TContext, TFunctions, TStoreFunctions, TAllocator}.JudgeNewest"/> found for a record.</summary>
    public enum NewestVerdict : byte
    {
        /// <summary>No newer record of the key, as far as memory shows.</summary>
        Newest,
        /// <summary>A newer record of the key exists.</summary>
        Superseded,
        /// <summary>The key has no index entry: no read reaches the record.</summary>
        Untagged,
        /// <summary>The walk would have left memory; nothing was read.</summary>
        Unsure,
    }
}
