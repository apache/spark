# PR Merge Tooling

`prmerge` supports `dev/merge_spark_pr.py`. The script is being split into modules here (see
SPARK-62147), and the package also holds the unit tests under `tests/`.

## Testing

`dev/merge_spark_pr.py` runs its tests before a merge and stops if they fail: its doctests first,
then the unit tests in `tests/`, which include the doctests of the modules in this package.

To run the unit tests directly from the repository root:

```sh
python3 -m unittest discover -s dev/prmerge/tests -t dev
```

Keep short examples as doctests on the functions. Put cases that need mocks or setup in `tests/`.

## Staying up to date

The script checks before a merge that your checkout has the latest commits to
`dev/merge_spark_pr.py` and to `dev/prmerge/` on `master`.
