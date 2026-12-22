# Graph Module

## Persisted Data and Results

Every public method that runs graph computations MUST follow exactly one of two contracts,
decided by what the method holds:

- **Holds nothing.** The method persists and checkpoints nothing. It returns a lazy result, and its
  documentation tells the caller to persist the result when reusing it. Example:
  `AggregateMessages.agg`.
- **Holds something.** The method persists or checkpoints data. It MUST materialize the result,
  release everything else it created before returning, also when it fails, and return a result
  that the caller owns. Its documentation MUST say how to release that result. Example:
  `validate()`, which releases everything and returns nothing.

**NEVER RETURN A LAZY RESULT THAT DEPENDS ON DATA PERSISTED INSIDE THE METHOD.** The caller has no
handle to release that data, so every call leaks it. In long-running applications, such as
streaming jobs that call graph methods for every batch, the leaked data accumulates until the
executors run out of memory. GraphX has exactly this problem: do NOT copy its design.

When a change adds a persist or a checkpoint to a method that holds nothing, the method MUST move
to the second contract.

In tests, ALWAYS wrap calls of such methods in `assertNoPersistedDataLeak` from
`GraphFrameTestBase`.
