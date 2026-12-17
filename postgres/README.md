# postgres

The folder holds one file, `10-monitor-role.sh`. It creates the login the Postgres exporter uses. Everything else about Postgres is in the Django apps, mainly [`advisories`](../src/advisories/README.md) and [`ingestion`](../src/ingestion/README.md).

### `pg_monitor`

`pg_monitor` is a built-in role. Members can read the statistics views (`pg_stat_*`) and nothing else. `osv_monitor` is a member of it, can log in, and isn't a superuser. The exporter logs in as `osv_monitor`.

### `\gexec`

`CREATE ROLE` has no `IF NOT EXISTS`, and it can't take bind parameters, so the password can't be passed in the normal way. The script builds the statement as a string instead:

```sql
SELECT format('CREATE ROLE osv_monitor LOGIN PASSWORD %L', :'pw')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'osv_monitor') \gexec
```

`format` with `%L` quotes the value safely. The `WHERE NOT EXISTS` makes the query return no row when the role is there. `\gexec` is a psql command that runs each returned string as SQL, so no row means nothing runs. `:'pw'` is a psql variable, set with `-v pw=...` and expanded as a quoted literal.


## B-trees and GIN

A B-tree has one entry per row, sorted by the column's value. A `jsonb` column is compared as a whole, so a B-tree can't answer "does this array contain `<x>`". A GIN (generalised inverted) index has one entry per element inside the value, and each entry points at every row that contains it, like the index at the back of a book.

Inserting into or updating a GIN index touches many entries, and the index is bigger. It can't sort or do ranges. 

We have three, all on expressions over the stored `raw` JSON, plus two B-trees on `osv_id`:

| Index | Type | Over | Operator class | Answers |
|---|---|---|---|---|
| `advisory_aliases_gin` | GIN | `raw->'aliases'` | `jsonb_ops` | Which records list this alias |
| `advisory_upstream_gin` | GIN | `raw->'upstream'` | `jsonb_ops` | Which records list this upstream ID |
| `advisory_affected_gin` | GIN | `raw->'affected'` | `jsonb_path_ops` | Which records name this package |
| `advisories_advisory_osv_id_key` | B-tree | `osv_id` | default | Exact lookup by ID (and uniqueness) |
| `advisories_advisory_osv_id_..._like` | B-tree | `osv_id` | `varchar_pattern_ops` | The admin's `LIKE 'GHSA-2m%'` search (case sensive) |

An operator class says which operators an index can serve. `jsonb_ops` is the default for `jsonb`, and the two `jsonb` rows above that use it didn't name one when they were created. `varchar_pattern_ops` is what lets a B-tree answer `LIKE 'prefix%'`, which the default can't do in most locales.

`jsonb_path_ops` is smaller and faster than `jsonb_ops`, but it only supports `@>` (contains), `@?` (exists) and `@@` (path match) . `jsonb_ops` also handles key-exists operators (`?`). We only use containment on `affected`, so it's the better choice there.
