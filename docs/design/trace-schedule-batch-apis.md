# `deadline job trace-schedule` — batch-API design

## Summary

`deadline job trace-schedule` uses the Deadline Cloud batch-get APIs
(`BatchGetStep`, `BatchGetTask`) to hydrate step and task records for the
sessions in a job. This replaces the per-step and per-task `GetStep` /
`GetTask` loops that used to dominate the command's wall-clock time on
large jobs.

Measured on a 10,000-task job:

| | Before | After |
|-|-|-|
| Wall clock | ~1402 s (~23 min) | ~226 s (~4 min) |
| `get_task` round-trips | ~10,000 | 0 |
| `batch_get_task` round-trips | 0 | 100 |

The remaining time is dominated by the serial per-session
`list_session_actions` loop. That's not addressed here — the batch APIs
don't replace `list_*` calls (`list_session_actions` already returns full
action payloads, so `BatchGetSessionAction` would not reduce round-trips).

## Module layout

```
src/deadline/client/api/
└── _batch.py             # deadline_batch, the public batch-request context
src/deadline/client/cli/_groups/
├── _trace_schedule.py    # the trace-schedule command body
└── job_group.py          # imports and registers the command
```

`job_group.py` was ~1855 lines before this change (the largest file in
`_groups/`). Splitting `trace-schedule` out keeps that file focused on
the other subcommands.

Batching lives in `deadline.client.api` rather than in `_groups/`, because
`queue sync-output` and `job requeue-tasks` use it too, and so can callers
outside the CLI.

## API call pattern

Per invocation, `trace-schedule` issues:

1. `GetJob` — 1 call.
2. `ListSessions` — 1 + paging.
3. `ListSessionActions` — 1 + paging per session (unchanged).
4. `BatchGetStep` — `ceil(U / 100)` calls for `U` unique step IDs.
5. `BatchGetTask` — `ceil(T / 100)` calls for `T` unique `(stepId, taskId)`
   pairs.

The command extracts step and task references from the `taskRun` action
definitions returned by `ListSessionActions`, deduplicates them, and
fetches them in a single pair of batch passes before building the trace.

## `deadline_batch`

```python
from deadline.client import api

with api.deadline_batch(deadline, farm_id=farm_id, queue_id=queue_id) as batch:
    steps = {step_id: batch.get_step(job_id, step_id) for step_id in step_ids}
    tasks = {task_id: batch.get_task(job_id, step_id, task_id) for step_id, task_id in task_refs}
results, errors = api.gather_batch_results(tasks)
```

Each `get_*` or `update_*` call queues one request and returns a `BatchFuture`. Its
`result()` matches the single-item API: the item in the Get* shape, `None` for an update,
or a `ClientError` of the same modeled class and error code. The full contract is in the
`deadline_batch` docstring. In brief:

- **Chunking.** Requests are sent 100 per call (the API limit): when 100 are pending for
  one operation, when an unsent future is resolved, or when the block exits.
- **Per-item errors.** `InternalServerErrorException` and `ThrottlingException` are
  retried with backoff (`0.5 * 2^attempt` seconds), resending only the items that failed,
  up to `max_attempts` per item. Any other code, or a transient one that outlasts the
  retries, is that item's error. An item in neither the items nor the errors of a response
  gets `MISSING_FROM_RESPONSE`.
- **Whole-call errors.** A call that fails as a whole gives each of its futures a copy of
  the exception, with `call_failed` set, so callers can tell "this item failed" from "the
  call failed".
- **Validation.** Each request is validated against the API model when it's queued, so a
  bad request fails on its own instead of failing its whole chunk.

## `_trace_schedule`

The command flow:

1. **Version gate.** `trace-schedule` requires Python 3.9+. Raises
   `DeadlineOperationError` otherwise, matching the `deadline queue
   sync-output` idiom:

   ```python
   if sys.version_info < (3, 9):
       raise DeadlineOperationError("The trace-schedule command requires Python version 3.9 or later")
   ```

2. **Get the job.** Single `GetJob` call; error out if `startedAt` is
   absent (job hasn't started).
3. **Get all sessions.** Paginates `ListSessions` and sorts by
   `startedAt`.
4. **Get all session actions.** For each session, paginates
   `ListSessionActions`.
5. **Fetch steps and tasks in batch** (`_fetch_steps_and_tasks`):
   - Walk the sessions' actions once to collect the set of unique
     `stepId`s and `(stepId, taskId)` pairs referenced by `taskRun`
     action definitions.
   - Queue a `get_step` for each step ID and a `get_task` for each task
     ref on one `deadline_batch`.
   - `_results_or_warn` raises if a whole call failed. Otherwise it emits
     a brief `stderr` summary if any items failed (showing up to 5
     examples) and the trace continues
     with whatever was fetched. This matches the command's existing
     philosophy that the trace is a diagnostic and partial data is still
     valuable.
6. **Attach step/task records** (`_attach_steps_and_tasks`): walk the
   sessions again and set `session["step"]` and `action["task"]` from
   the fetched dicts. The pre-existing invariant that a session runs a
   single step (enforced with a `DeadlineOperationError`) is preserved.
7. **Build the Chrome trace** (`_build_trace_events`) and **print the
   summary** (`_print_summary`) — unchanged from the pre-batch
   implementation.
8. **Write the trace file** (`_write_trace_file`) if `--trace-file` was
   given.

The command is registered on `cli_job` in `job_group.py`:

```python
from ._trace_schedule import cli_job_trace_schedule

cli_job.add_command(cli_job_trace_schedule)
```

`cli_job_trace_schedule` is declared with `cls=ContextTrackingCommand` so
it participates in the CLI-wide user-agent tracking verified by
`test_all_cli_commands_use_context_tracking_command`.

## `MockDeadlineBackend` support

`test/unit/deadline_client/mock_deadline_backend.py` grew two batch
methods and a test-only failure-injection knob to support the CLI's new
code paths:

- `batch_get_step(identifiers=[...])` and `batch_get_task(identifiers=[...])`
  both return the real API's shape, `{items: [...], errors: [...]}`. A
  missing identifier becomes a `ResourceNotFoundException` entry in
  `errors`, not an exception.
- The 100-identifier limit is enforced explicitly (the botocore
  `ParamValidator` does not validate list `min`/`max` — only `required`
  and types). Over-limit requests raise a `ValidationException`
  `ClientError`, same as the real API.
- `inject_batch_failure(operation, identifier, code, attempts=1,
  message="injected")` queues a one-shot (or N-shot) per-item error for
  a specific identifier on the next `attempts` calls. Used by tests to
  exercise the transient/terminal error handling in `deadline_batch` without
  flaky simulation.
- `set_mock_methods` wires `batch_get_step` / `batch_get_task` onto the
  `deadline_mock` `MagicMock` alongside the existing methods.

`batch_update_task` is also on the mock backend, for `job requeue-tasks`.
The `BatchGetSession`, `BatchGetSessionAction`, `BatchGetWorker`, and
`BatchUpdateJob` APIs are not implemented on the mock backend — deferred
until a consumer needs them.

## Tests

**`test/unit/deadline_client/api/test_batch.py`** — `deadline_batch` in
isolation: chunking (100, 100, 50), when requests are sent, the Get* shape,
modeled item errors, missing items, retries of each transient code that
resend only the throttled items, backoff timing, whole-call errors,
cancellation, unchecked update failures, per-request validation, and the
public exports.

**`test/unit/deadline_client/test_mock_deadline_backend.py`** —
`TestBatchGetApis`:

- `batch_get_step` returns existing + error for missing.
- `batch_get_task` returns existing + error for missing.
- `inject_batch_failure` returns the injected code on the first call,
  then falls back to real data.
- Supplying >100 identifiers raises `ValidationException`.

**`test/unit/deadline_client/cli/test_cli_job_trace_schedule.py`** —
`TestTraceScheduleBatchBehavior`:

- The command uses `batch_get_task` and `batch_get_step` (and never
  falls back to `get_task` / `get_step`).
- 150 tasks chunk into two `batch_get_task` calls of sizes 100 and 50.
- Transient per-task error gets retried, trace completes with all data.
- Terminal per-task error produces a `could not retrieve 1 task(s)`
  warning on stderr and the trace still completes.

The pre-existing `TestTraceScheduleWithMockBackend` suite continues to
pass unchanged — the mock backend's batch methods produce the same
step/task payloads the single-item methods did.
