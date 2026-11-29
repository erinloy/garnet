// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading;
using System.Threading.Tasks;

namespace Tsavorite.test
{
    /// <summary>The store to itself: session operations park while <see cref="Alone"/> runs, as the cell's quiesce holds them at its door.
    /// A session operation in flight at a pack, trim or grow barrier may link a bucket past a trimmed line; the grow's split then throws
    /// and leaves its chunk claimed, so every later split spins (vision 11-23). Production runs all three quiesced.</summary>
    internal sealed class StoreToItself
    {
        private volatile bool pause;
        private int inFlight;
        public long Held;

        public bool Enter()
        {
            if (pause) { _ = Thread.Yield(); return false; }
            _ = Interlocked.Increment(ref inFlight);
            if (!pause) return true;
            _ = Interlocked.Decrement(ref inFlight);
            return false;
        }

        public void Exit() => Interlocked.Decrement(ref inFlight);

        public async Task Alone(Func<Task> step)
        {
            pause = true;
            try
            {
                var spin = new SpinWait();
                while (Volatile.Read(ref inFlight) != 0) spin.SpinOnce();
                Held++;
                await step();
            }
            finally { pause = false; }
        }
    }
}
