"""Run one stage of the tender pipeline for a single month.

Every stage reads a file holding all months and rewrites it whole. That is right
for a backfill, but once the history has settled a new month should not mean
re-tagging and re-geocoding six years of tenders. Passing `--month YYYY_MM`
narrows the work to that month and splices the result back into the all-months
file, leaving every other month's rows exactly as they were.

With no `--month`, each stage behaves exactly as before.
"""
import argparse
import os
import re

MONTH_PATTERN = re.compile(r'\d{4}_\d{2}')


def parse_month(description):
    """Read an optional --month YYYY_MM off the command line."""
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument(
        '--month',
        help='process only this month (YYYY_MM). Default: every month.')
    args = parser.parse_args()
    if args.month and not MONTH_PATTERN.fullmatch(args.month):
        parser.error('--month must look like 2026_10, got {!r}'.format(args.month))
    return args.month


def select(df, month, column='month'):
    """The rows of `df` belonging to `month`; all of them when `month` is None."""
    if month is None:
        return df
    if column not in df.columns:
        raise SystemExit(
            'cannot scope to {}: no {!r} column in this frame'.format(month, column))
    scoped = df[df[column].astype(str) == month]
    if scoped.empty:
        raise SystemExit('no rows for {} - run the previous stage first'.format(month))
    return scoped


def splice(new_rows, path, month, column='month', index=False, **read_kwargs):
    """`new_rows` plus the rows of `path` for every month other than `month`.

    Returns the combined frame, column order taken from `new_rows`. When `month`
    is None, or `path` does not exist yet, `new_rows` is the whole answer.
    """
    import pandas as pd

    if month is None or not os.path.exists(path):
        return new_rows

    previous = pd.read_csv(path, **read_kwargs)
    if index and previous.columns[0].startswith('Unnamed:'):
        previous = previous.drop(columns=previous.columns[0])
    if column not in previous.columns:
        raise SystemExit(
            'cannot splice into {}: it has no {!r} column'.format(path, column))

    kept = previous[previous[column].astype(str) != month]
    replaced = len(previous) - len(kept)
    print('{}: keeping {} rows from other months, replacing {} rows for {}'.format(
        os.path.basename(path), len(kept), replaced, month))

    combined = pd.concat([kept, new_rows], ignore_index=True)
    return combined.reindex(columns=list(new_rows.columns))
