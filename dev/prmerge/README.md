# PR Merge Tooling

`prmerge` supports `dev/merge_spark_pr.py`. Right now it holds the merge script's unit test suite
under `tests/`.

## Testing

`dev/merge_spark_pr.py` runs its tests before a merge and stops if they fail: its doctests first,
then the unit tests in `tests/`.

To run the unit tests directly from the repository root:

```sh
python3 -m unittest discover -s dev/prmerge/tests -t dev
```

Keep short examples as doctests on the functions. Put cases that need mocks or setup in `tests/`.
