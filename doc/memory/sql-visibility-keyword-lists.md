# SQL visibility keyword lists

Dispatch Persistence with only visibility_keyword_lists enabled.
[Focused run 52941716217](https://github.com/auenkr/temporal-rs/actions/runs/52941716217)
passed TestRustVisibilityKeywordLists at f59fab1f7 across PostgreSQL lib/pq
and pgx, MySQL and SQLite. Each writer starts seven workflows. The opposite
store replaces two populated lists with either no attribute or an empty
array. No obsolete member remains searchable. All 12 filters per driver
matched pinned Go for full execution messages and counts.

- IS NULL finds only the missing and removed lists. Empty arrays and arrays
  containing one empty string both satisfy IS NOT NULL.
- Repeated elements and multiple matching IN terms count a workflow once.
- PostgreSQL and MySQL apply JSON predicates to nullable columns. Inequality,
  NOT IN and negated membership exclude missing lists. Equality with the
  empty string finds only the list containing an empty string.
- SQLite joins list items with ♡. Both [] and [""] become empty text.
  An empty FTS search term finds neither. SQLite negates membership with
  rowid NOT IN against FTS results, so missing and removed rows qualify.
- Use explicit IS NULL OR or IS NOT NULL AND with negative membership when
  the desired missing-value behavior must agree across engines.

These are backend differences in pinned Go. No Rust SQL or schema change
was needed.
