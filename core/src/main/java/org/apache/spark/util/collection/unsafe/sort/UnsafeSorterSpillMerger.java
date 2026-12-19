/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.util.collection.unsafe.sort;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;

/**
 * Merges the sorted runs of an external sort (the spill files plus any in-memory run) into one
 * sorted stream. Runs are ordered by the 8-byte key prefix, falling back to the
 * {@link RecordComparator} on a prefix tie.
 *
 * <p>The merge structure is chosen by the number of runs {@code k}. Up to
 * {@link #LINEAR_MERGE_MAX_RUNS} runs, a linear min-scan compares the run heads directly (k - 1
 * comparisons per record). Above that, a loser (tournament) tree replays only the path from the
 * emitted run to the root, about log2(k) comparisons per record. Both cache each run's current key
 * prefix, so a comparison reads the runs' records only on a prefix tie.
 */
public final class UnsafeSorterSpillMerger {

  /**
   * At or below this many runs use a linear min-scan; above it, a loser tree. For a handful of
   * runs, scanning the cached prefixes is cheaper than the tree's per-level bookkeeping.
   */
  static final int LINEAR_MERGE_MAX_RUNS = 8;

  // Total records across the runs, reported by getNumRecords(). A long so the sum cannot overflow.
  // The merge does not stop after this many records but when its runs are exhausted, since a run's
  // getNumRecords() also counts any records it was advanced past before it was added.
  private long numRecords = 0L;
  private final RecordComparator recordComparator;
  private final PrefixComparator prefixComparator;
  private final List<UnsafeSorterIterator> readers;
  // The readers are stateful and consumed by getSortedIterator(), so it is single-use.
  private boolean built = false;

  public UnsafeSorterSpillMerger(
      RecordComparator recordComparator,
      PrefixComparator prefixComparator,
      int numSpills) {
    this.recordComparator = recordComparator;
    this.prefixComparator = prefixComparator;
    this.readers = new ArrayList<>(Math.max(0, numSpills));
  }

  /**
   * Add an UnsafeSorterIterator to this merger.
   */
  public void addSpillIfNotEmpty(UnsafeSorterIterator spillReader) throws IOException {
    if (spillReader.hasNext()) {
      // We only keep non-empty readers, and each is positioned on its first record so the merge
      // can compare run heads. Keeping empty readers would make the returned iterator's hasNext()
      // over-report (it would stay true at least once per reader) and emit spurious records.
      spillReader.loadNext();
      readers.add(spillReader);
      numRecords += spillReader.getNumRecords();
    }
  }

  /** Orders two readers by their current record: key prefix first, then the record comparator. */
  private int compareCurrent(
      long leftPrefix, UnsafeSorterIterator left,
      long rightPrefix, UnsafeSorterIterator right) {
    int prefixComparisonResult = prefixComparator.compare(leftPrefix, rightPrefix);
    if (prefixComparisonResult == 0) {
      return compareRecords(left, right);
    }
    return prefixComparisonResult;
  }

  /** Breaks a key-prefix tie using the record comparator. */
  private int compareRecords(UnsafeSorterIterator left, UnsafeSorterIterator right) {
    return recordComparator.compare(
      left.getBaseObject(), left.getBaseOffset(), left.getRecordLength(),
      right.getBaseObject(), right.getBaseOffset(), right.getRecordLength());
  }

  /**
   * Build the merged, sorted iterator over the added runs. Single-use: the runs are stateful, so
   * this may be called at most once.
   */
  public UnsafeSorterIterator getSortedIterator() throws IOException {
    if (built) {
      throw new IllegalStateException("getSortedIterator() may only be called once");
    }
    built = true;
    UnsafeSorterIterator[] runs = readers.toArray(new UnsafeSorterIterator[0]);
    // From here on the merge holds the only references, so it can release exhausted runs.
    readers.clear();
    if (runs.length == 0) {
      return new EmptyMerger();
    } else if (runs.length <= LINEAR_MERGE_MAX_RUNS) {
      return new LinearMerger(runs);
    } else {
      return new LoserTreeMerger(runs);
    }
  }

  /** No runs: an empty stream. */
  private final class EmptyMerger extends UnsafeSorterIterator {
    @Override
    public long getNumRecords() {
      return 0L;
    }

    @Override
    public long getCurrentPageNumber() {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean hasNext() {
      return false;
    }

    @Override
    public void loadNext() {
      throw new NoSuchElementException();
    }

    @Override
    public Object getBaseObject() { throw new IllegalStateException(); }

    @Override
    public long getBaseOffset() { throw new IllegalStateException(); }

    @Override
    public int getRecordLength() { throw new IllegalStateException(); }

    @Override
    public long getKeyPrefix() { throw new IllegalStateException(); }
  }

  /**
   * Linear min-scan merge for a small number of runs. Live runs are held compacted in
   * {@code runs[0, numLive)}; the just-emitted winner is advanced (or dropped when exhausted) at
   * the start of the next {@link #loadNext()}, so the exposed record stays valid until then.
   */
  private final class LinearMerger extends UnsafeSorterIterator {
    private final UnsafeSorterIterator[] runs;
    private final long[] prefixes;
    private int numLive;
    private int winnerIdx = -1;
    private UnsafeSorterIterator current;

    LinearMerger(UnsafeSorterIterator[] runs) {
      this.runs = runs;
      prefixes = new long[runs.length];
      for (int i = 0; i < runs.length; i++) {
        prefixes[i] = runs[i].getKeyPrefix();
      }
      numLive = runs.length;
    }

    @Override
    public long getNumRecords() {
      return numRecords;
    }

    @Override
    public long getCurrentPageNumber() {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean hasNext() {
      // Every live run except the last winner holds a record not yet emitted. Before the first
      // loadNext() there is no winner, and the merger is never built over zero runs.
      return numLive > 0 && (winnerIdx == -1 || numLive > 1 || runs[winnerIdx].hasNext());
    }

    @Override
    public void loadNext() throws IOException {
      if (numLive == 0) {
        throw new NoSuchElementException();
      }
      if (winnerIdx != -1) {
        UnsafeSorterIterator winner = runs[winnerIdx];
        if (winner.hasNext()) {
          winner.loadNext();
          prefixes[winnerIdx] = winner.getKeyPrefix();
        } else {
          // Drop the exhausted run by swapping in the last live run.
          runs[winnerIdx] = runs[--numLive];
          prefixes[winnerIdx] = prefixes[numLive];
          runs[numLive] = null;
          if (numLive == 0) {
            current = null;
            throw new NoSuchElementException();
          }
        }
      }
      int minIdx = 0;
      for (int i = 1; i < numLive; i++) {
        if (compareCurrent(prefixes[i], runs[i], prefixes[minIdx], runs[minIdx]) < 0) {
          minIdx = i;
        }
      }
      winnerIdx = minIdx;
      current = runs[minIdx];
    }

    @Override
    public Object getBaseObject() { return current.getBaseObject(); }

    @Override
    public long getBaseOffset() { return current.getBaseOffset(); }

    @Override
    public int getRecordLength() { return current.getRecordLength(); }

    @Override
    public long getKeyPrefix() { return prefixes[winnerIdx]; }
  }

  /**
   * Loser (tournament) tree merge for larger run counts. {@code tree[0]} holds the overall winner
   * leaf; {@code tree[1..k-1]} hold the loser leaf at each internal node. Leaf {@code s}'s first
   * parent node is {@code (s + k) >>> 1}. Exhausted leaves (marked by {@code runs[s] == null})
   * always lose, so the next winner bubbles up on a single replace-top adjustment per record. As
   * with the linear merger, the winner is advanced lazily at the start of the next
   * {@link #loadNext()}.
   */
  private final class LoserTreeMerger extends UnsafeSorterIterator {
    private final UnsafeSorterIterator[] runs;
    private final long[] prefixes;
    private final int k;
    private final int[] tree;
    private int numLive;
    private boolean started = false;
    private UnsafeSorterIterator current;

    LoserTreeMerger(UnsafeSorterIterator[] runs) {
      this.runs = runs;
      k = runs.length;
      numLive = k;
      prefixes = new long[k];
      tree = new int[k];
      for (int i = 0; i < k; i++) {
        prefixes[i] = runs[i].getKeyPrefix();
        tree[i] = -1;
      }
      for (int leaf = k - 1; leaf >= 0; leaf--) {
        build(leaf);
      }
    }

    /** True if leaf {@code a} loses to leaf {@code b}; an exhausted leaf always loses. */
    private boolean losesWithExhausted(int a, int b) {
      UnsafeSorterIterator runA = runs[a];
      if (runA == null) {
        return true;
      }
      UnsafeSorterIterator runB = runs[b];
      if (runB == null) {
        return false;
      }
      int cmp = prefixComparator.compare(prefixes[a], prefixes[b]);
      return cmp > 0 || (cmp == 0 && compareRecords(runA, runB) > 0);
    }

    /** Play a leaf up the tree during construction (all runs are live; nodes may still be -1). */
    private void build(int leaf) {
      int s = leaf;
      long sPrefix = prefixes[s];
      int p = (s + k) >>> 1;
      while (p > 0) {
        int opponent = tree[p];
        if (opponent == -1) {
          tree[p] = s;
          return;
        }
        long oppPrefix = prefixes[opponent];
        int cmp = prefixComparator.compare(sPrefix, oppPrefix);
        if (cmp > 0 || (cmp == 0 && compareRecords(runs[s], runs[opponent]) > 0)) {
          tree[p] = s;
          s = opponent;
          sPrefix = oppPrefix;
        }
        p >>>= 1;
      }
      tree[0] = s;
    }

    /** Steady-state replay while all {@code k} runs are live (no exhaustion checks). */
    private void replayWinnerAllLive() {
      int s = tree[0];
      long sPrefix = prefixes[s];
      int p = (s + k) >>> 1;
      while (p > 0) {
        int opponent = tree[p];
        long oppPrefix = prefixes[opponent];
        int cmp = prefixComparator.compare(sPrefix, oppPrefix);
        if (cmp > 0 || (cmp == 0 && compareRecords(runs[s], runs[opponent]) > 0)) {
          tree[p] = s;
          s = opponent;
          sPrefix = oppPrefix;
        }
        p >>>= 1;
      }
      tree[0] = s;
    }

    /** Exhaustion-aware replay once at least one run has finished ({@code numLive < k}). */
    private void replayWinnerWithExhausted() {
      int s = tree[0];
      int p = (s + k) >>> 1;
      while (p > 0) {
        int opponent = tree[p];
        if (losesWithExhausted(s, opponent)) {
          tree[p] = s;
          s = opponent;
        }
        p >>>= 1;
      }
      tree[0] = s;
    }

    @Override
    public long getNumRecords() {
      return numRecords;
    }

    @Override
    public long getCurrentPageNumber() {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean hasNext() {
      // As in LinearMerger: every live run except the current winner holds a record not yet
      // emitted.
      return numLive > 0 && (!started || numLive > 1 || runs[tree[0]].hasNext());
    }

    @Override
    public void loadNext() throws IOException {
      if (numLive == 0) {
        throw new NoSuchElementException();
      }
      if (started) {
        int winner = tree[0];
        UnsafeSorterIterator winnerRun = runs[winner];
        if (winnerRun.hasNext()) {
          winnerRun.loadNext();
          prefixes[winner] = winnerRun.getKeyPrefix();
          if (numLive == k) {
            replayWinnerAllLive();
          } else if (numLive > 1) {
            replayWinnerWithExhausted();
          }
          // When numLive == 1, `winner` is the only remaining run, so `tree[0]` stays unchanged.
        } else {
          // losesWithExhausted() treats a null entry as exhausted, releasing the finished run.
          runs[winner] = null;
          if (--numLive == 0) {
            current = null;
            throw new NoSuchElementException();
          }
          replayWinnerWithExhausted();
        }
      }
      started = true;
      current = runs[tree[0]];
    }

    @Override
    public Object getBaseObject() { return current.getBaseObject(); }

    @Override
    public long getBaseOffset() { return current.getBaseOffset(); }

    @Override
    public int getRecordLength() { return current.getRecordLength(); }

    @Override
    public long getKeyPrefix() { return prefixes[tree[0]]; }
  }
}
