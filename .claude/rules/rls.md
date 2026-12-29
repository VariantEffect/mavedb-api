---
paths:
  - "src/mavedb/db/rls.py"
  - "src/mavedb/db/rls_checks.py"
  - "src/mavedb/db/bootstrap.py"
  - "src/mavedb/db/principal.py"
  - "src/mavedb/db/policies.sql"
  - "src/mavedb/scripts/check_rls.py"
  - "src/mavedb/models/**"
  - "alembic/versions/**"
  - "src/mavedb/lib/permissions/**"
  - "tests/db/**"
---

# Row-level security and grants

Database permissions fail closed (#808). Any database object that nobody made an explicit access decision on should end up with no access, not silent access. A design that can fail open is wrong and undesirable for this project, in all cases.

- Prefer allow-lists to deny-lists. Prefer a check that raises to code that trusts existing state or quietly repairs it. The bootstrap refuses roles with privileges it didn't give them.
- The threat is our own bugs, not an attacker with SQL access. The api tells Postgres who is asking, and anything with SQL on its connection could forge that. That's accepted.

## Roles

- Four roles, named by the constants in `src/mavedb/db/rls.py`. Use the constants in Python, never a literal role name. Migrations can't import `mavedb`, so they spell the names out.
  - `mavedb_owner` owns every table, view and function, and can't log in.
  - `mavedb_migrate` is the login for migrations and deploy steps. It runs as the owner, so it skips every policy.
  - `mavedb_worker` is the worker's login. A policy on every guarded table shows it every row.
  - `mavedb_api` is the api's login. The policies apply to it.
- The api and the worker own nothing, belong to no role and can't create objects. An object's owner skips its policies and grants.
- Each process logs in as its own role, in every environment. The api on the worker's login would see every row, and nothing else would notice; startup alerts on it.
- MaveDB roles such as `admin` and `mapper` are not Postgres roles. They're data the policies read.
- Roles, extensions and cluster or database settings need the master user, so they go in the bootstrap (`src/mavedb/db/bootstrap.py`), never a migration. The bootstrap never sets a password.

## The registry

- Every table, view, materialized view and function in the schema has an entry in `rls.py`. A new one gets no grants until it has one, and `tests/db/test_bootstrap.py` fails CI while any entry is missing.
- Picking a table's entry is the decision about its row-level security. `GUARDED` means a policy (#809) decides which rows the api sees. `CARVE_OUT` means every caller sees every row, and needs a comment beside it saying why that's safe. `NONE` means the api never reads it. Ask the user if you're unsure which to choose, as this decision has important security implications.
- "The api never reads it" isn't enough for `NONE`. Deleting a record makes the ORM load its child collections, so a table reached through a relationship keeps its grant until the relationship goes.
- Grants come only from `apply_grants` reading `rls.py`, which every `alembic upgrade` runs. Never `GRANT` or `REVOKE` in a migration or by hand. The next upgrade revokes it anyway, and a squashed baseline is dumped without privileges, so it would be lost at the next squash too.

## Policies

- Policies are created and changed in migrations, as literal SQL. To change one, drop and re-create it in a new migration, then regenerate `src/mavedb/db/policies.sql` with `python -m mavedb.scripts.write_policy_snapshot`. CI fails while the snapshot is stale. Read that file, not the migrations, for a table's current rule.
- Every `GUARDED` table has exactly two policies: `<table>_rule`, for all commands and roles, and `<table>_worker`, `TO mavedb_worker USING (true) WITH CHECK (true)`. No other table has any.
- A policy reads the caller only through `mavedb_user_id()` and `mavedb_roles()`, never `current_setting` directly.
- Never `FORCE ROW LEVEL SECURITY`. The owner skips policies by design, so migrations see every row.
- A child table's rule defers to its parent with a correlated `EXISTS`. `IN (SELECT ...)` is only for the record tables' own rules and the few tables a replay test in `tests/db/test_bootstrap.py` allows, such as `variants`; elsewhere the planner scans (#832).
- A rule that's right for reads can refuse the write that creates the row. A table the api inserts into before anything points at the new row can't use a rule that reads the pointer: carry the owner's key on the row instead, as `target_sequences` carries `score_set_id`.
- Model the schema so the rule fits, rather than bending the rule around the schema. Don't add derived state for a policy to read, except a write-once fact such as `alleles.first_published_at`.

## Enabling row-level security

- A `GUARDED` table's policies do nothing until `ALTER TABLE ... ENABLE ROW LEVEL SECURITY`, in a migration. `NOT_YET_ENABLED` in `rls.py` lists the guarded tables still waiting. The migration that enables a table takes it off the list in the same change; the checks fail either way round while the two disagree.
- Until the rollout (#878) empties the list, a new `GUARDED` table joins it. After that, the migration that creates a `GUARDED` table enables it.
- A child's rule is only as strict as its parent's table. While the parent isn't enforcing, the child's `EXISTS` sees every parent row.

## Views and functions

- A view reads its tables as its owner, who skips their policies. Every view is `WITH (security_invoker = true)`, whatever its entry, and the api isn't granted a `GUARDED` view that isn't.
- A materialized view can never be `GUARDED`: its rows were read as the owner at refresh, and Postgres has no RLS on it. So a materialized view is `CARVE_OUT`, with a reason why every row is safe for everyone, or `NONE`.
- Name database functions `mavedb_*`, so it's clear in the database that a function comes from MaveDB's own code and not from Postgres or an extension.
- A `SECURITY DEFINER` function runs with the owner's privileges. List it with one executor and a reason, and pin its `search_path`. The api is never its executor.

## The checks

- `src/mavedb/db/rls_checks.py` lists the known ways around RLS. Each check returns the problems it finds as sentences naming the object, and nothing when the database is sound. They never repair anything.
- They run in three places: a test on the migrated schema; `python -m mavedb.scripts.check_rls`, a deploy step that exits non-zero; and api and worker startup, which alerts Slack and lets the process start.
- Whether policies are enforcing can only be asked as the login they apply to. `check_rls` runs as `mavedb_api` and refuses any other login.
- A new way around RLS gets a check there, added to `rls_problems`, with a test in `tests/db/test_rls_checks.py` that plants the mistake and asserts the check reports it.
- A problem names tables, functions and roles, never a row's values: startup sends them to Slack.

## Code that runs under RLS

- The caller reaches Postgres only through `bind_principal` (`src/mavedb/db/principal.py`), which authentication calls on the request's session. A route that never authenticates is anonymous at the database, and so is a `Session` a route opens for itself.
- A row the caller can't see is absent, not an error. A read returns fewer rows, so a missing record is a 404.
- The worker and operator scripts bind no principal; their login decides what they see. The worker sees everything, so a job must not copy guarded data somewhere less guarded, and a job run on someone's behalf re-checks that person.
- Never create a shared row, such as a publication, with `session.add()`: the caller may not see the existing one. Insert it if it's missing and cite it by its natural key (`ensure_publications` in `src/mavedb/lib/publications.py`).

## Tests

- To test a policy, enable RLS on the table and its parents in the test's own database, and log in as `mavedb_api` with a principal (`tests/db/test_rls_policies.py`).
- Roles belong to the whole cluster, which concurrent tests share. Never alter a real role in a test. Use a stand-in role instead (`fresh_api_role` in `tests/db/test_bootstrap.py`), or one created in a transaction that never commits.
