## 0.61.3 (2026-12-28)
## 0.61.2 (2026-12-17)

### Bug Fixes
* Fixed SSL errors in the Linux installer's bundled `deadline` CLI on Fedora 42.
* Updated the bundled Deadline Cloud service model to botocore 1.45.3. On Python 3.9, you can now use the `COMPUTE_IDLE` usage type. (#1480)

## 0.61.1 (2026-12-15)

### Features
* The storage profile selector has moved from the submitter's Shared job settings tab to the Farm settings group in the Settings dialog. It now always appears there and lists the default queue's storage profiles for your operating system, or appears empty when the queue has none. Your selection is saved when you click OK or Apply. (#1462)
* `deadline queue sync-output` now fetches job details 100 jobs per call with `BatchGetJob` instead of one `GetJob` call per job. First runs, or runs after a lost checkpoint, over thousands of jobs finish much faster and no longer look hung because of throttling. Error handling hasn't changed. (#1467)

### Bug Fixes
* Job submission no longer reports a failure when `GetJob` is throttled while waiting for a new job to finish creating. Before, a job could be created and run while the submission was reported as failed, and retrying the submission created a duplicate job. The submitter now backs off and polls again within its existing timeout. (#1466)
* Updated the bundled Deadline Cloud service model to botocore 1.45.0. On Python 3.9, where the client uses this bundled copy, you can now use the new service fields and shapes, such as multi-region configuration. (#1470)
## 0.61.0 (2026-12-03)

### Bug Fixes
* `deadline queue sync-output` now waits for a session's tasks to finish before downloading their output. Before, it could try to download output that wasn't available yet, and the missing file failed every run until the output arrived or you ran `--force-bootstrap`. (#1449)
* Job submission with job attachments, `deadline job download-output`, `deadline job download-input`, `deadline manifest upload` and `deadline manifest download` no longer fail with a `TypeError` when the service returns new fields in a queue's job attachment settings. (#1451)
## 0.60.12 (2026-11-19)

### Features
* Deadline Cloud monitor users who are members of only a queue or fleet (directly or through a group) now see those farms in `deadline farm list`, the farm dropdown in the config GUI and submitters, and farm auto-select. Previously these users saw no farms. (#1444)
* Run `deadline --guide` to print a workflow guide for AI agents and scripts. It covers how commands chain together (submit → wait → collect output, diagnosing a failed job), how to write a job bundle, and which defaults can do the wrong thing when no one is at the terminal. Each `--help` page now points to the guide. (#1424)
* When you browse local bundles in the bundle browser (Deadline Cloud monitor → File → Submit Job Bundle, or `deadline bundle gui-submit --browse`), you can now pick a different folder for that dialog only. Your configured default bundle directory doesn't change. If you type a path that doesn't exist, the picker no longer creates it and opens at the nearest existing parent folder instead. (#1407)

### Bug Fixes
* The `--parameter` option for `deadline bundle submit` and `deadline bundle gui-submit` now accepts inline JSON (including multi-line JSON) and JSON/YAML files, as documented. Previously only `Name=Value` worked. If you pass the same parameter more than once, the last value wins. Null values now give a clear error. (#1423)
* Fixed the Blender example job bundle, which failed with a bash "unexpected EOF" error before Blender started because its run script was missing a quote. (#1428)
* Updated the bundled Deadline Cloud service model to match botocore 1.44.4, so Python 3.9 users get the latest API definitions. (#1436)
## 0.60.11 (2026-10-26)

### Features
* `create_job_from_job_bundle` has a new optional `as_submitted_bundle_dir` argument. If pre-submission hooks ran, it saves a job bundle there that shows what was actually submitted, including the template, parameter values, priority and asset references after the hooks made their changes. Re-submitting this bundle does not re-run the hooks against the pre-hook state. (#1408)

### Bug Fixes
* `deadline attachment download` no longer raises a `RuntimeError` when you leave out `--profile` and `--conflict-resolution` and rely on config defaults. Also, the attachment CLI no longer ignores `--s3-root-uri` when `--profile` isn't passed. (#1292)
* On Linux, `deadline handle-web-url --install` no longer erases your `mimeapps.list` file. It now adds or updates only the Deadline URL handler entry and keeps your other default-application settings, such as browser, PDF viewer and mailto. (#1286)
## 0.60.10 (2026-10-14)

### Features
* The bundled Deadline Cloud service model now matches botocore 1.43.112. On Python 3.9 you can now use the `ListMemberships` operation and its paginator. (#1403)

### Bug Fixes
* Picking a farm in the submit dialog now also saves that farm's region. Before, only the farm ID was saved. If the farm was in a different region than your AWS profile, job submission, queue-role credentials and later `deadline` CLI commands were sent to the wrong region. (#1397)
## 0.60.9 (2026-10-07)

### Features
* Added support for the OpenJD `LIST[LIST[INT]]` job parameter type, so jobs can take a list of integer lists such as `[[1, 2], [3, 4]]`. (#1392)
* Added support for the OpenJD `LIST[PATH]` job parameter type, so jobs can take a list of file or directory paths. (#1389)
* On Python 3.9, the library now ships its own copy of the latest Deadline Cloud service model, so newer APIs such as ListVolumes work there too. botocore no longer releases updates for Python 3.9. Service models in `~/.aws/models` or `AWS_DATA_PATH` still take priority over the bundled copy. (#1390)

### Bug Fixes
* Fixed a problem under PySide2 where a background task could keep raising errors after its GUI component was closed. PySide2's "already deleted" error is now handled the same way as in PySide6 and PyQt5. (#1389)
* Fixed `sync-output` checkpoints saving the same session end time for every job. Before this fix, the next run could download sessions it had already handled again, or skip sessions it hadn't handled yet. (#1376)
## 0.60.8 (2026-10-02)

### Features
* Added support for BOOL job parameters. You can now use boolean parameter values in job bundles, with checkbox and hidden GUI controls for editing them. (#1360)
* Added support for RANGE_EXPR job parameters. You can now use range expression values like "1-100" or "1-100:10" to describe lists of integers (e.g., frame ranges) in job bundles. (#1370)
* Added support for LIST[STRING], LIST[INT], LIST[FLOAT], and LIST[BOOL] job parameter types. You can now use list-typed parameters in job bundles for things like camera names, frame lists, scale factors, or per-layer enable flags. (#1375, #1377, #1380)
* Restructured `deadline queue sync-output` progress reporting with indented plain-ASCII sections, a closing summary, one greppable result line, and a new `--verbose` flag. Color is now reserved for problems only (yellow for WARNING, red for ERROR/FAILED), and box-drawing glyphs that could cause encoding errors on some terminals have been removed. (#1357)
* `deadline bundle gui-submit` now always prepends the `deadline-cloud-v2` Conda channel, matching the behavior of all Python DCC submitters. An explicit CondaChannels value in the bundle template, `--parameter`, or pre-GUI hook still takes precedence. (#1358)
* The per-queue download status file is now written without JSON indentation, reducing its size by roughly 40% for large downloads. The file remains valid JSON and is fully compatible with existing readers. (#1361)

### Bug Fixes
* Fixed a crash where `deadline bundle gui-submit --parameter` would fail with an `AttributeError` before the dialog could appear, due to a stale signal connection for CLI-parameter validation. (#1288)
* Fixed several issues in `deadline queue sync-output` where stale per-job state caused corrupted checkpoint timestamps (leading to missed or redundant downloads) and incorrect JSON output. (#1287)
* Fixed random GUI crashes on Windows ("access violation") caused by Qt objects being destroyed on background threads. Qt objects are now properly prevented from release outside the GUI thread. (#1381)
* When the `awscrt` package is missing or fails to import, the client now correctly reports a configuration error instead of misleadingly prompting for login. (#1362)
* Improved the clarity of the job attachments confirmation popup message. (`ba3a2a5`)
## 0.60.7 (2026-09-07)

### Bug Fixes
* Fixed path containment checks failing for Windows host-level UNC paths (e.g., `\\server`). Previously, comparing UNC roots with paths under their shares could incorrectly report paths as not contained, causing unexpected errors. This is now handled correctly. (#1327)
## 0.60.6 (2026-08-31)

### Bug Fixes
* Fixed a type checking issue where `click.Path` prompt results were not properly coerced to `str`, which could cause type errors with mypy 2.3 and click 8.5. (#1348)
## 0.60.5 (2026-08-24)

### Features
* Added job bundle browser and sharing functionality. (#1181)

### Bug Fixes
* Fixed a crash in `deadline queue sync-output` when syncing against queues with 1000+ candidate jobs. The command now uses adaptive retries for metadata API calls (GetJob, ListSessions, ListSessionActions), preventing unhandled ThrottlingExceptions that could cause a permanent bootstrap crash loop. (#1336)
## 0.60.4 (2026-08-11)

### Features
* Added support for login and logout with AWS Console sign-in profiles. Profiles using `login_session` in `~/.aws/config` are now recognized by `deadline auth login` and `deadline auth logout`. Sign-in is handed off to Deadline Cloud monitor, which must be installed and must have created the profile. Automatic credential refresh requires the new `console` extra (`pip install "deadline[console]"`). (#1323)
* When using `--ignore-storage-profiles` with a custom `--checkpoint-dir`, a status file pointer is now written at the default path, making it easier to locate download progress information. If the default path already held status data from a previous run, it is replaced by the pointer and repopulates as future syncs run. (#1324)
* The download status file written by `sync-output` now tracks progress per task as well as per job, records per-job file counts and why a job was skipped (for example, it has no attachments, or no matching storage profile was found), and reports tasks that failed on the farm distinctly from tasks whose download failed. A job whose task output failed to download is reported as `failed` at the job level, so the job and task rows no longer disagree. Errors are isolated per job, so one failed download no longer blocks other jobs, and failed jobs are retried on subsequent runs up to 5 times, after which the job is skipped with a warning. (#1223, #1258, #1313)

### Bug Fixes
* Fixed an issue where `deadline:` prefixed properties (e.g., `deadline:priority`) returned by a pre-GUI hook were silently dropped when using `deadline bundle gui-submit`. These values are now correctly applied. (#1322)
* Constrained the MCP dependency to v1 to prevent compatibility issues with newer major versions. (#1315)
## 0.60.3 (2026-07-27)

### Bug Fixes
* `DeadlineLoginDialog.login()` now correctly returns `True` on successful login. Previously it always returned `False` due to comparing against the wrong dialog result code, breaking the documented `if ...login():` usage pattern. (#1289)
* Fixed a crash (`UnboundLocalError`) when saving a debug snapshot for a job bundle that has no attachments during `create_job_from_job_bundle`. (#1290)
* Fixed data loss in the config dialog: editing a known-asset path to a duplicate value no longer silently drops the original row. Also fixed a boolean setting data loss issue. (#1291)
* The `job trace-schedule` command no longer crashes with `ZeroDivisionError` when run against in-flight or partial jobs that have no completed session durations or zero session actions. (#1293)
* Fixed a security issue where the known-path containment check during job bundle submission used an unanchored prefix match. A known root like `/trusted/project` would incorrectly suppress warnings for paths in sibling directories like `/trusted/project-secret/file`. The check is now properly anchored. (#1294)
* Fixed a privacy issue where the telemetry stack-trace sanitizer could leak customer directory names if they happened to share a name with framework packages (e.g., a project directory named `deadline`). Such paths are now properly redacted. (#1295)
* The minimum `click` dependency has been raised to >= 8.3.3 on Python 3.10+ to address CVE-2026-7246. While deadline-cloud was not directly vulnerable, this resolves security scanner flags. (#1283)
## 0.60.2 (2026-07-20)

### BREAKING CHANGES
* The public API functions in `deadline.client.api` (`get_job`, `get_session`, `list_sessions`, `list_steps`, `list_tasks`, `search_jobs`) now use camelCase parameter names (matching boto3 / Deadline Cloud API style) instead of snake_case. Update any calls to these functions to use camelCase parameter names. Old snake_case names still work but emit a DeprecationWarning; they will be removed in the next breaking release. Passing both forms of a parameter raises TypeError. (#1271)

### Features
* Added a public `get_monitor_url()` helper to `deadline.client.api` that formats an AWS Deadline Cloud monitor (web console) URL from a region and optional farm/queue/job/step/task IDs. After job submission, the job URL is now surfaced to the user. (#1272)
* The `sync-output` command now writes a download status JSON file, allowing external tools to track download progress. (#1220)
* Added a unified `BaseSubmitter` abstract base class, `BaseSubmitterSettings`, `SubmissionContext`, and `get_queue_parameters()` to `deadline.client.api`. Pipeline integrators can now call a uniform set of methods on any DCC submitter without importing DCC-specific modules. (#1245)

### Bug Fixes
* Fixed the submitter status bar showing overly long text ("{profile} - You are logged out.") in the profile button when logged out, which caused clipping at default scaling or narrow window widths. The profile button now shows only the profile name. (#1270)
## 0.60.1 (2026-07-10)

### Features
* Farm, queue, and storage profile can now be selected directly in the job submission dialog's "Shared job settings" tab, eliminating the need to open the Settings dialog before submitting a job. (#1199)
* Added `settings.https_proxy` and `settings.ca_bundle` config settings, allowing you to configure HTTPS proxy and CA certificate bundle for Deadline Cloud API calls via `deadline config set` instead of process-wide environment variables. (#1217)
* Added a Qt-free `run_pre_gui_hooks` API in `deadline.client.ui.pre_gui_hooks`, enabling DCC submitters (e.g. Maya, Nuke) to run pre-GUI submission hooks without requiring Qt bindings. (#1255)

### Bug Fixes
* Fixed an issue where switching farms in the job submitter caused the queue and storage profile combo boxes to display stale raw IDs instead of clearing properly. (#1263)
* Fixed submission hooks so that both environment (DEADLINE_HOOKS_DIR) and bundle pre/post-submission hooks now run together correctly. Previously, only one set of hooks would execute when both were present. (#1261)
* Submission hooks now stream stderr output to the user in real time while running, instead of buffering all output until the hook finishes (which made slow hooks appear to hang). (#1254)
* Fixed an `UnboundLocalError` crash in `sync-output` when using `--ignore-storage-profiles` with unmapped paths by properly handling missing storage profile information. (#1260)
## 0.60.0 (2026-07-06)

### Features
* The `--output` format for CLI commands now auto-detects based on whether stdout is a TTY. Interactive terminals default to `verbose` (human-readable) output, while pipes, redirection, and CI environments default to `json`. An explicit `--output` flag always takes precedence. This removes the need to pass `--output json` in scripts and automation. (#1237)
## 0.59.2 (2026-07-03)

### Features
* Farms encrypted with a customer-managed KMS key (CMK) that reside in a different region than the monitor are now filtered out of the all-farms list, preventing interactions that would fail due to cross-region CMK limitations. (#1244)

### Bug Fixes
* Pre-submission hooks can now modify job parameters. Previously, parameters were frozen before hooks ran, so changes made by hooks (e.g., rewriting parameter_values.yaml or emitting a "parameters" payload on stdout) were silently ignored. Parameters are now re-resolved after hooks run. (#1242)
* Pre-GUI environment hooks are now properly loaded during submission. (#1242)
* Fixed cross-region API calls failing with SigV4 credential-scope mismatches when a non-standard endpoint override was configured in the AWS profile. The endpoint URL is now correctly regionalized for the target region. (#1233)
## 0.59.1 (2026-06-24)

### DEPRECATIONS
* `check_deadline_api_available()` is now deprecated in favor of `check_authentication_status()`. Both were making identical API calls, resulting in redundant ListFarms requests on each refresh. The old function still works but delegates to `check_authentication_status()` internally. (#1201)

### Bug Fixes
* Fixed a security issue where preGUI bundle hooks in the GUI submitter could run when only `allow_environment_hooks` was enabled, bypassing the `allow_bundle_hooks=false` setting. PreGUI hooks are now correctly gated exclusively on the `allow_bundle_hooks` setting. (#1221)
## 0.59.0 (2026-06-17)

### BREAKING CHANGES
* Farms are now supported across all Deadline Cloud regions. A farm is identified by (region, farm_id) rather than a farm_id in a single globally-fixed region. List operations (like `list_farms`) now fan out calls to every region and aggregate results, each annotated with its region. The farm list CLI output now includes a `region` field before `farmId`. (#1202)

### Features
* Added `use_deadline_cloud_v2_channel` keyword argument to `SubmitJobToDeadlineDialog` and `SharedJobSettingsWidget`. When enabled, the `deadline-cloud-v2` Conda channel is prepended ahead of the default `deadline-cloud` channel in the queue environment's `CondaChannels` parameter, keeping `deadline-cloud` as a fallback. (#1211)
## 0.58.0 (2026-06-10)

### BREAKING CHANGES
* Dropped support for Python 3.8. The minimum supported Python version is now 3.9. Users running Python 3.8 must upgrade their Python installation. (#1200)

### Features
* When running `deadline bundle gui-submit`, the Host Requirements tab now correctly populates from the job template's `hostRequirements` instead of always defaulting to "Run on all available worker hosts". (#1198)
* When no default farm or queue is configured, the CLI and GUI submit dialog now automatically select the farm/queue if only one is available to the user, removing the need to manually configure defaults in single-farm/queue setups. (#1015)

### Bug Fixes
* Fixed an issue where some internal boto clients were missing the default client config, causing user-agent attribution (app/deadline-client version, submitter, and CLI command name) to be absent from certain API calls (attachment downloads/uploads and log queries). (#1197)
## 0.57.4 (2026-06-08)

### Features
* When no default farm or queue is configured, the CLI and GUI submit dialog now automatically select the farm/queue if only one is available to the user. If multiple exist, the existing behavior is preserved. (#1015)
* The Monitor's session_id is now read from ~/.deadline/config and included in telemetry events for cross-component correlation with Monitor and CTDX sessions. (#1184)
## 0.57.3 (2026-06-01)

### Features
* Added a preGUI submission hook phase, allowing custom logic to run before the submission GUI is displayed. (#1178)

### Bug Fixes
* Fixed an issue in the submission UI where timeout validation errors would flash while still editing days/hours/minutes fields. Errors now only appear after focus leaves the entire timeout row, and clear immediately when the value becomes valid. (#1180)
## 0.57.2 (2026-05-25)

### Features
* Telemetry error events now include sanitized stack traces to help improve diagnostics. Stack traces are sanitized using an allowlist-based approach and do not include exception messages. (#1080)
## 0.57.1 (2026-05-18)

### Bug Fixes
* Environment hooks now correctly receive the job bundle directory instead of the hooks directory. Previously, `HookManager.execute_pre_submission_hooks()` was overwriting `metadata.job_bundle_dir` with the hooks directory path for environment hooks (DEADLINE_HOOKS_DIR). (#1162)
* Pre-submission hooks can now modify the `template` and `priority` fields. Previously, only `attachments.assetReferences` changes from hook output were applied. (#1162)
## 0.57.0 (2026-05-08)

### BREAKING CHANGES
* The `deadline job download-output` command now supports storage profile path mapping, which may change download destination paths when a storage profile is configured. Users relying on the previous raw path behavior should review their download scripts. (#1029)

### Features
* Added `deadline job download-input` CLI command that downloads job input files (job attachments) with optional glob-style `--include` filtering, `--match-paths-by` (JOB/LOCAL) storage profile path mapping, JSON output, and conflict resolution options. (#1154)
* Added `--include` / `-i` repeatable option to `deadline job download-output`, allowing you to download specific files using glob patterns or relative paths instead of all job outputs. Multiple patterns are OR'd. Without `--include`, all outputs download as before. (#1108)
* Added storage profile path mapping support to `deadline job download-output`, enabling automatic path translation between job and local filesystem paths. (#1029)
* Added two new workstation configuration settings: `settings.max_retries_per_task` (default: 5) and `settings.max_failed_tasks_count` (default: 20). These defaults are used when submitting jobs via CLI, API, or GUI when no explicit value is provided and the job bundle doesn't specify them. (#1150)
* Removed the hard dependency on AWS STS. Authentication status checks now use `deadline:ListFarms` instead of `sts:GetCallerIdentity`, avoiding slow timeouts and hard failures on networks that block STS. (#1147)

### Bug Fixes
* Fixed `deadline auth login` failing for Deadline Cloud Monitor (IdC) profiles after the STS-to-ListFarms switch. The `principalId` is now correctly passed in the ListFarms authentication probe. (#1151)
* Fixed dependency job attachment syncing using COPY mode (which created files with `(1)` suffixes) instead of OVERWRITE mode. Synced attachments now correctly overwrite existing files. (#1106)
## 0.56.0 (2026-04-20)

### Features
* The `deadline job trace-schedule` command now uses batch get APIs for tasks and steps, significantly improving performance for jobs with many tasks. (#1117)
* Job bundles now support pre-submission and post-submission hooks via `hooks.yaml`/`hooks.json` files or the `DEADLINE_HOOKS_DIR` environment variable. Pre-submission hooks can modify the submission before upload, and post-submission hooks run after job creation for notifications or integrations. Hooks are disabled by default and require user confirmation before execution. (#986)
* The `deadline bundle gui-submit` command now accepts a `--name` option to set the job name. (#1053)

### Bug Fixes
* Fixed an issue on Windows where logging in with Deadline Cloud Monitor could corrupt the `~/.deadline/config` file due to backslash path separator handling differences between .ini libraries. Path separators are now normalized to forward slashes. (#1098)
* Improved the error message when a job output download fails because the target directory cannot be created (e.g., due to cross-OS path incompatibilities). The error now clearly explains the failure and suggests re-running the download to choose a valid local path. (#1034)
## 0.55.1 (2026-04-07)


### Features
* Add newer submitter available dialog. (#1070) ([`a93b553`](https://github.com/aws-deadline/deadline-cloud/commit/a93b553c662e1e703da0503545b4f5f9538551cf))


## 0.55.0 (2026-03-26)

### BREAKING CHANGES
* Decoupled Job Attachments from the Client package — `deadline.job_attachments` no longer imports from `deadline.client` ([migration guide](https://github.com/aws-deadline/deadline-cloud/blob/mainline/docs/design/client-job-attachments-decoupling.md#migration-guide)) (#1076)

### Features
* `deadline handle-web-url --install` and `--uninstall` now print a confirmation message on success (#1056) ([`6d0c5d9`](https://github.com/aws-deadline/deadline-cloud/commit/6d0c5d9dc167e8fd65721feb5cd6d318c7f38b44))

### Bug Fixes
* Telemetry client not correctly labeling the source package when multiple packages use telemetry (#1055) ([`cb47435`](https://github.com/aws-deadline/deadline-cloud/commit/cb47435fefb6232137c66933539a2da259e297d3))
* `maxResults` parameter in MCP server not working correctly and causing type errors (#1049) ([`a1df215`](https://github.com/aws-deadline/deadline-cloud/commit/a1df215a5669fd735a2d6f8f3a30911860afc219))


## 0.54.3 (2026-03-19)


### Features
* Add worker log retrieval to MCP server for job troubleshooting (#999) ([`0378f77`](https://github.com/aws-deadline/deadline-cloud/commit/0378f7792372eecec17e9c72d7bb81f1da977bc3))
* Show estimated time remaining for in-progress jobs (#992) ([`509af3c`](https://github.com/aws-deadline/deadline-cloud/commit/509af3c63a3620ad625e681210d945b9ea0683f6))
* Bundle Qt dependencies in installer (#1021) ([`7ec10cc`](https://github.com/aws-deadline/deadline-cloud/commit/7ec10cc4b5a9bec9e861f0fb904bfc8ef9da331b))

### Bug Fixes
* Update attributions for OS-specific dependencies (#1057) ([`2616a75`](https://github.com/aws-deadline/deadline-cloud/commit/2616a75e63eb8191c3903895507f83247dbb3fed))
* Show friendly OS name instead of sys.platform in error messages (#1004) (#1045) ([`e0346ce`](https://github.com/aws-deadline/deadline-cloud/commit/e0346ce1aba96dee825d2c650f064d8740fa99aa))
* Missing newline in terminal output when submitting a job with no attachments (#1008) (#1043) ([`5bce616`](https://github.com/aws-deadline/deadline-cloud/commit/5bce616d4b9c07508b5a0b7de8eb54607ed0ffcf))
* Show checkboxes in multiselect combo boxes on macOS (#1052) ([`c4eb36b`](https://github.com/aws-deadline/deadline-cloud/commit/c4eb36b93c850330c0928afa00efb84cd3b1864f))
* Accept hidden parameters with empty string defaults (#1032) ([`347adcc`](https://github.com/aws-deadline/deadline-cloud/commit/347adcce70e873792b62e554d70ab311f2d3ba09))
* Fix load job bundle button not working (#1041) ([`eee187e`](https://github.com/aws-deadline/deadline-cloud/commit/eee187e7f763a1f52d7d09ee8980801e8c1841c6))


## 0.54.2 (2026-03-04)


### Features
* Improve CLI help text for completeness and readability, including scannable workflows, documentation links, and terminal formatting fixes (#1018) ([`dbc514f`](https://github.com/aws-deadline/deadline-cloud/commit/dbc514f))


## 0.54.1 (2026-02-27)

### DEPRECATIONS

* `AssetSync.sync_inputs` and `AssetSync.attachment_sync_inputs` in Job Attachments are deprecated and will be removed in a future version. Use other public APIs under job attachments instead. (#991) ([`5bba469`](https://github.com/aws-deadline/deadline-cloud/commit/5bba469e07e64ed228a218e0b37743e4455bde53))

### Features

* Find jobs by search term with `deadline job get "search term"` instead of requiring an exact job ID (#982) ([`e01b353`](https://github.com/aws-deadline/deadline-cloud/commit/e01b353849610b9ce5b177d0a5e2e8ed38d81b31))
* CLI now suggests available resources when a resource ID is not found or access is denied (#985) ([`478bf6e`](https://github.com/aws-deadline/deadline-cloud/commit/478bf6e072ba6f28d612689b679fe982735c1860))
* Add `--force-s3-check` option to `deadline bundle submit` to verify job attachments exist in S3 before skipping upload, useful when S3 bucket contents may be out of sync with local caches (#957) ([`c53f3be`](https://github.com/aws-deadline/deadline-cloud/commit/c53f3be09e146fd7aa9f016ca5f455d692043d50))
* Add help button with documentation link to the job bundle GUI submitter (#961) ([`a3704fd`](https://github.com/aws-deadline/deadline-cloud/commit/a3704fd25834168197ca131e75ba826e6499c3f0))
* Support byte ranges in hash cache for file chunking (#953) ([`35a1802`](https://github.com/aws-deadline/deadline-cloud/commit/35a18026fffa0c1496975b5420a20cec3edca9da))

### Bug Fixes

* Settings dropdown shows configured resource ID instead of '\<none selected\>' when user lacks list permission (#993) ([`d4946d5`](https://github.com/aws-deadline/deadline-cloud/commit/d4946d578568ea26f3ba25285bba9677d844d64c))
* Job output download failing when filtering active jobs by task run status (#994) ([`34d98eb`](https://github.com/aws-deadline/deadline-cloud/commit/34d98eb2b62e22be210f461277a5a51871bb40d3))
* Downloaded files with duplicate names failing on Windows when the path exceeds the maximum length (#964) ([`e2ed151`](https://github.com/aws-deadline/deadline-cloud/commit/e2ed15104d7cb57a8244d34bbcb75cb2e0916e42))
* "Load a different job bundle" button truncated and poorly positioned in the GUI submitter (#980) ([`9f77ba2`](https://github.com/aws-deadline/deadline-cloud/commit/9f77ba29de66e68249b1ea704372e9c25ec0f587)) (#945) ([`3f65662`](https://github.com/aws-deadline/deadline-cloud/commit/3f65662b070535c72557cfcb22bf0afe749152e5))
* About dialog displays human-readable key names instead of raw YAML keys (#950) ([`d07d075`](https://github.com/aws-deadline/deadline-cloud/commit/d07d075f08df54fdf6b05f0b545a30f2efb03a25))
* STS and S3 endpoint URL overrides are now respected (#1005) ([`c7df111`](https://github.com/aws-deadline/deadline-cloud/commit/c7df1112dab7969eda65c29c71baac3d93ab4c23))

### Experimental

These changes are experimental and are subject to change.

* MCP Server:
  * Retrieve session logs by job ID without needing to know the session ID (#996) ([`df91974`](https://github.com/aws-deadline/deadline-cloud/commit/df91974759034f8c9cbad00f30a374ad37885af1))
  * Add steering prompt and debug hooks for improved diagnostics (#995) ([`33b261d`](https://github.com/aws-deadline/deadline-cloud/commit/33b261d252879a77460448e4a40632e1cbdb9d51))


## 0.54.0 (2025-12-11)

### DEPRECATIONS
* The CLI `bundle gui-submit --submitter-name` option has been deprecated. `--submitter-info` should now be used to provide the name.

### BREAKING CHANGES

* add translations for multiple languages (#916) ([`a2e8b82`](https://github.com/aws-deadline/deadline-cloud/commit/a2e8b8229921e166cfb215c273a96fbb7fe500c0))
  * Submitter will now appear in another language if the system language is not English. 
* small files in syncInputJobAttachment causes sync cancel (#908) ([`8f5f29b`](https://github.com/aws-deadline/deadline-cloud/commit/8f5f29bfc71eac1ccd595a2e26714c067957c587))
  * The parameter `processedFiles` is added to `ProgressReportMetadata`.
* `deadline.ui.show_job_bundle_submitter`: Input parameter renamed from `submitter_name` to `submitter_info` and now expects a `deadline.dataclasses.SubmitterInfo` object as input. (#940) ([`74a3b01`](https://github.com/aws-deadline/deadline-cloud/commit/74a3b01feeae875ec4b5ff056430a1311fb2ce45))
* `deadline.ui.SubmitJobToDeadlineDialog`: The `SubmitJobToDeadlineDialog.submitter_name` property has been removed and the name can now be accessed via `SubmitJobToDeadlineDialog.submitter_info.submitter_name` (#940) ([`74a3b01`](https://github.com/aws-deadline/deadline-cloud/commit/74a3b01feeae875ec4b5ff056430a1311fb2ce45))

### Features
* report paths of downloaded files in json summary (#919) ([`e288776`](https://github.com/aws-deadline/deadline-cloud/commit/e288776ce1c378361852f6ab29f32f650d901f60))
* add foundations for future non-english UI translations (#901) ([`70dd775`](https://github.com/aws-deadline/deadline-cloud/commit/70dd775b258eb237c9c4c82197fddd006a7887c7))
* add an 'About' dialog to show version information (#940) ([`74a3b01`](https://github.com/aws-deadline/deadline-cloud/commit/74a3b01feeae875ec4b5ff056430a1311fb2ce45))

### Bug Fixes
* process hangs on exit with high volume of telemetry (#936) ([`938d9f2`](https://github.com/aws-deadline/deadline-cloud/commit/938d9f28767e120d059d85f126316714c0764711))
* Job progress dialog moves behind submitter dialog. (#920) ([`94e6815`](https://github.com/aws-deadline/deadline-cloud/commit/94e6815fe0af3bb74b3a1fc79997441e1eab1918))
* host requirement amounts with value of 0 not accepted (#917) ([`44fbe1f`](https://github.com/aws-deadline/deadline-cloud/commit/44fbe1fb7b3aa4101f43d96acff8af211d7da787))
* HashDB does not retry when failing to open. ([`b332672`](https://github.com/aws-deadline/deadline-cloud/commit/b33267263af232d14b0f59422e26a2953f35bbde))

### Performance Improvements
* **installer**: reduce installation size by not duplicating files (#934) ([`3d41212`](https://github.com/aws-deadline/deadline-cloud/commit/3d412126afd5ed189d8eede20dafd37651228afa))

### Experimental
These changes are experimental and are subject to change.

* add get_session_logs to mcp server (#909) ([`c9f83a4`](https://github.com/aws-deadline/deadline-cloud/commit/c9f83a4a4d6675c39048c609d2101903f6f7d290))

## 0.53.3 (2025-11-04)

## DEPRECATIONS
* `--timezone` is being deprecated in favor of `--timestamp-format` for the `job logs` command. `--timezone` will be removed in a future release. See (#898) for more details.

### Features
* **cli**: Add --timestamp-format relative option to 'job logs' command (#898) ([`36ba412`](https://github.com/aws-deadline/deadline-cloud/commit/36ba4125d359c9de59885a453c17c5ab4b46822e))
* **cli**: Add --session-action-id option to 'deadline job logs' (#894) ([`c37635e`](https://github.com/aws-deadline/deadline-cloud/commit/c37635eb5b4412c035792075699ad37f41827f7f))
* Chunked session action outputs can now be downloaded  (#858) ([`8d8daba`](https://github.com/aws-deadline/deadline-cloud/commit/8d8dabac426bea4c32a7bc888d02fb593340f753))

### Bug Fixes
* HashDB does not retry when failing to open. (#884) ([`08c1e89`](https://github.com/aws-deadline/deadline-cloud/commit/08c1e89cecc02c42df50316d1ec260369fabff70))
* Job submission error when submitting same jobs with the same title over 100 times in a single day. (#888) ([`2c5b952`](https://github.com/aws-deadline/deadline-cloud/commit/2c5b9521d61b7fc21cc20c68ca9510ecb820ba52))

### Performance Improvements
* Improve concurrency during bundle submission by threading local s3 cache db connections and enabling WAL mode by default. (#896) ([`ba15300`](https://github.com/aws-deadline/deadline-cloud/commit/ba15300073f37c94b8f902f3c7fcdd470ca245b7))

## 0.53.2 (2025-10-17)

### Bug Fixes
* revert: HashCache DB changes causing job submission failures (#892) ([`f716769`](https://github.com/aws-deadline/deadline-cloud/commit/f71676940366dca635607048ddb70267381076))


## 0.53.1 (2025-10-10)

### Features
* Add '-p' param support to 'deadline bundle gui-submit' ([`53c507e`](https://github.com/aws-deadline/deadline-cloud/commit/53c507ed817ab9ffde501121515a83677d61db22))
* Add debug snapshot option to 'deadline bundle submit' ([`c4c96b9`](https://github.com/aws-deadline/deadline-cloud/commit/c4c96b9235fceb96224715a7fc81afa66e2484b5))

### Bug Fixes
* Parallel submissions on a new install no longer causes a crash (#862) ([`b35aeb1`](https://github.com/aws-deadline/deadline-cloud/commit/b35aeb1eb3ae6955cd4f70f3c2c57f2b0d5bd900))
* Job submission asset warning dialog now is scrollable and won't prevent submissions when exceeding the base dialog size (#855) ([`6042295`](https://github.com/aws-deadline/deadline-cloud/commit/6042295f758fe03be0b6c69bd242bdc35990de33))
* Group all invalid hidden parameters together when displaying them to the user in the GUI (#856) ([`4fa22df`](https://github.com/aws-deadline/deadline-cloud/commit/4fa22df43abc57d053a3f68fef97c8facae12cdc))
* Add validation for hidden parameters during job bundle loading in GUI ([`dd01866`](https://github.com/aws-deadline/deadline-cloud/commit/dd0186605715d39c68fd2e42cbf3b5f8c79dd92c))
* Re-queued jobs downloading the same output more than once with cli (#845) ([`a70f0b7`](https://github.com/aws-deadline/deadline-cloud/commit/a70f0b7adeba4434247f2de29cc2dc3453322f27))

### Performance Improvements
* Speed up job bundle submissions by reducing redundant stat calls (#860) ([`6e6e3ff`](https://github.com/aws-deadline/deadline-cloud/commit/6e6e3ff6094de4d74e45d67a52b50c09fa655ef4))
* Adding thread local s3 cache db connections to fix performance bottleneck during bundle submission (#848) ([`4914e61`](https://github.com/aws-deadline/deadline-cloud/commit/4914e61f7ede87189bc0debdff36418b6b2796ee))
* Improved job submission performance by multithreading syscalls to stat() and using manifest file sizes rather than repeating file size check loop a second time (#847) ([`737f781`](https://github.com/aws-deadline/deadline-cloud/commit/737f781712e187ddc2df9d549635333c186b539c))
* Changing wait_for_create_job_to_complete to use a short initial time with an exponential backoff building to a max of 5 seconds in order to speed up job submission times. (#852) ([`bdefa51`](https://github.com/aws-deadline/deadline-cloud/commit/bdefa511d9abe7e741dce10ff56a26b30566cfaa))

### Experimental

These changes are experimental and are subject to change.

* Add Deadline Client Tools MCP server (#784) ([`af4064b`](https://github.com/aws-deadline/deadline-cloud/commit/af4064b1c0bb7455affa9987e6d031ac1e1f5afe))
* Fixed a bug in manifest snapshot feature that would crash if ran on an empty directory (#879) ([`c14322b`](https://github.com/aws-deadline/deadline-cloud/commit/c14322bb6b46b32e3a2ec5ea876200181d8010cb))


## 0.53.0 (2025-09-15)

### BREAKING CHANGES

* Removed `create_job_response` attribute of `ui.dialogs.SubmitJobToDeadlineDialog` (#791) ([`6587e4e`](https://github.com/aws-deadline/deadline-cloud/commit/6587e4e60b04d150c6f47eb526c883336a20ae22))
  *  Since `0.51.1`, this was deprecated and its value was always set to `None`
* Removed `deadline.api.attachment_upload` and `deadline.api.attachment_download` from the public API (#819) ([`832ac45`](https://github.com/aws-deadline/deadline-cloud/commit/832ac45355ab2c76d0bc8364323e2d834a84ed20))
  *   These APIs are still under active development and will undergo iterations before being made public/stable

### Features
* Add detailed tooltips to grayed-out submit button (#833) ([`e5aeb45`](https://github.com/aws-deadline/deadline-cloud/commit/e5aeb457a305136f81bf7e6fdaa973ac48832d10))
* Add `deadline job requeue-tasks` command ([`c593aee`](https://github.com/aws-deadline/deadline-cloud/commit/c593aeefed11dc4f64919f7f84c58795c4ce8840))
* Add `fileCount` property to the `summary` JSON message output by `deadline job download-output --output json` (#816) ([`b9ed949`](https://github.com/aws-deadline/deadline-cloud/commit/b9ed9498830b8d186c9485d6e7da36b29221093a))
* Add `deadlinew` command and `--redirect-output` option to `deadline` ([`86fa0a6`](https://github.com/aws-deadline/deadline-cloud/commit/86fa0a6d699dec42539363e7d0bc08ae0801d6f5))
* Add `--profile` option to `deadline queue sync-output` ([`b5478d6`](https://github.com/aws-deadline/deadline-cloud/commit/b5478d6a863d8a3dfd5a3e4f2a5df90e1adff4d0))

### Bug Fixes

* authentication status text not visible in light mode (#839) ([`d5f3a77`](https://github.com/aws-deadline/deadline-cloud/commit/d5f3a77be0757b5e14397a9a71192a17f9ec03c2))

## 0.52.1 (2025-08-26)

### Features
* Support automatic download of job attachments output (#804) ([`767bdb1`](https://github.com/aws-deadline/deadline-cloud/commit/767bdb150358650c064bc1c175145ab320ee1d81))

### Bug Fixes
* Fix config file corruption when file is locked by another process (#803) ([`76bdbb8`](https://github.com/aws-deadline/deadline-cloud/commit/76bdbb89c2cb680804d59d163a6268244f440a80))
* CHECK_BOX parameter isn't enabled on load when value is ON, YES, or 1 (#799) ([`a8bb931`](https://github.com/aws-deadline/deadline-cloud/commit/a8bb9310695619f4fd8cda7a7c84ba63067bc06a))

## 0.52.0 (2025-08-21)

### BREAKING CHANGES

* refactor the authorization UI dialog (#751) ([`5882533`](https://github.com/aws-deadline/deadline-cloud/commit/5882533ca8a3e65a0cc36083998521b1631f92a1))
  * The DeadlineAuthenticationStatusWidget class has been rewritten and the AuthenticationStatusGroup widget class has been removed. Details that were present in the AuthenticationStatusGroup are now available in the DeadlineAuthenticationStatuswidget. The login/logout buttons are now defined in the DeadlineAuthenticationStatusWidget and have been removed from the SubmitJobToDeadlineDialog and the DeadlineConfigDialog.

### Features
* Added optional target_task_run_status parameter to create_job_from_job_bundle and deadline bundle submit (#753) ([`344b6f6`](https://github.com/aws-deadline/deadline-cloud/commit/344b6f67a6c1122833f227555b6f8b20a3f126f0))

### Bug Fixes
* Long path handling for CREATE_COPY file conflict resolution during job download (#782) ([`bbf5af1`](https://github.com/aws-deadline/deadline-cloud/commit/bbf5af1073fea4a639cc78d03b830f5eeff87f50))
* Submission window doesn't close after a successful submission (#775) ([`3c40b37`](https://github.com/aws-deadline/deadline-cloud/commit/3c40b370d3ef1ef5aaca0100295ff366fe014f4c))
* QSpinBox values not updating without focus loss (#770) ([`fb6741d`](https://github.com/aws-deadline/deadline-cloud/commit/fb6741d8a54b5d7d317d4520107772c7ca6f643f))
* Change the return type for OnCreateJobBundleCallback to accept None. (#760) ([`822052f`](https://github.com/aws-deadline/deadline-cloud/commit/822052fc7ddabcf9ebe0aaefc58e345e181eeb0d))
* Switching job causes submission error in GUI submitter (#757) ([`a3a1eba`](https://github.com/aws-deadline/deadline-cloud/commit/a3a1eba49a75aeaad810e229acc27f29cf1369a0))

### Experimental
These changes are experimental and are subject to change.

* Incremental/Automatic Downloads
  * Add storage profile support for incremental download (#773) ([`d7fd976`](https://github.com/aws-deadline/deadline-cloud/commit/d7fd976ab71695cc7bb9b5bae30a2e12aacfad2e))
  * Add internal functions to support path mapping (#764) ([`5a28a64`](https://github.com/aws-deadline/deadline-cloud/commit/5a28a648604970280f505583567e1ad82a5ed86e))

## 0.51.1 (2025-08-07)



### Bug Fixes
* Submission window doesn't close after a successful submission (#775) ([`1fb33c7`](https://github.com/aws-deadline/deadline-cloud/commit/1fb33c7295ca9b6ee3f65277c457982994c3c13b))

## DEPRECATIONS

* The parameter `create_job_response` is being removed from `ui.dialogs.SubmitJobToDeadlineDialog` in `0.53.0`. It has been replaced with `job_id` which is set when a job submission has succeeded.

## 0.51.0 (2025-07-28)


### BREAKING CHANGES
* The behavior for the `auto_accept` configuration option has changed to automatically accept the default option that would be presented interactively. One exception is in a GUI context, when automatically accepting would cancel the operation.
* The parameter `decide_cancel_submission_callback` is removed from api.`create_job_from_job_bundle`, and a new parameter `interactive_confirmation_callback` replaces it. The previous callback included business logic that is now in the create job function, and the callback's purpose is now solely to present an interactive confirmation prompt.
* The parameter `create_job_response` is no longer set after a job submission in `ui.dialogs.SubmitJobToDeadlineDialog`.
* The function `start_submission` has been removed from `ui.dialogs.SubmitJobProgressDialog`. It has been replaced with `start_job_submission` which now starts job submission in a background thread. If you relied on the return value of `start_submission`, you must now connect to the `submission_thread_succeeded` parameter which is a `qtpy.QtCore.Signal`.

### Features
* Add account IDs to telemetry events (#742) ([`43f7c0e`](https://github.com/aws-deadline/deadline-cloud/commit/43f7c0e4bb9c8988624067ad237a0f8ecb652aea))
* Improved job identification in command output with clearer job names/IDs and more readable timestamps (#725) ([`a7883e0`](https://github.com/aws-deadline/deadline-cloud/commit/a7883e082edcd2b9cefd4059a1a679e8926fdab5))
* Added ability to detect when virtual file system (VFS) fails to launch properly (#731) ([`e517659`](https://github.com/aws-deadline/deadline-cloud/commit/e5176598cc859584217eaea00d5e6a14a40070d5))
* Persistent job submission settings that remember your previously used values for priority and retry settings (#711) ([`358e6c7`](https://github.com/aws-deadline/deadline-cloud/commit/358e6c7d4fa2cf194d77c400803415eeb4dd5ffa))
* New commands to monitor job completion and access job logs directly from CLI and API (#697) ([`8ea699f`](https://github.com/aws-deadline/deadline-cloud/commit/8ea699f1a28d7b3ebe4ad31573e72b5380af21fe))
* Performance improvements through better client caching for network operations (#708) ([`5665fa8`](https://github.com/aws-deadline/deadline-cloud/commit/5665fa8813ef8bb5c01a57c9604bbaed7015d859))

### Bug Fixes
* Uncaught telemetry exception when collecting account ID (#754) ([`212b659`](https://github.com/aws-deadline/deadline-cloud/commit/212b659859f91ee14ebb551b3b1cce42ff8d64d8))
* Circular dependencies when importing deadline.job_attachements.api (#741) ([`f64ff50`](https://github.com/aws-deadline/deadline-cloud/commit/f64ff50cef6ad485519de5610a079b4acfa03c76))
* UI Elements in Deadline Config Dialog stretch and squish in unpredictable ways (#746) ([`768b2e8`](https://github.com/aws-deadline/deadline-cloud/commit/768b2e8bafff429776fba9b36ab053007dc0ece8))
* installer_version.txt remains after uninstallation (#736) ([`3f880b8`](https://github.com/aws-deadline/deadline-cloud/commit/3f880b8114bd65ffa5d6663ca7e0c99a5399ef79))
* Profile settings GUI widget widths are truncated (#724) ([`5fdb0f1`](https://github.com/aws-deadline/deadline-cloud/commit/5fdb0f1ca347ba082bb48556aa57e9128d930e11))
* Long paths on Windows cause relative_to function to operate unexpectedly (#715) ([`2e70d5d`](https://github.com/aws-deadline/deadline-cloud/commit/2e70d5d9b894630d8711369ca1509bf2f0a082fb))
* Job submission doesn't properly warn users when submitting files from directories not explicitly specified (#673) ([`a8bf21b`](https://github.com/aws-deadline/deadline-cloud/commit/a8bf21bc1af85b6f67694defdb93fee49f3516a6))
* Windows paths larger than MAX_PATH cause errors when uploading jobs with assets (#705) ([`b841f61`](https://github.com/aws-deadline/deadline-cloud/commit/b841f617047cc6a6354a6f694b7bac2423e2dcee))
* Deadline executables remain in PATH after uninstallation (#686) ([`fcf4a75`](https://github.com/aws-deadline/deadline-cloud/commit/fcf4a75c01d733c37ee509a156589ff8911dc4cf))

### Experimental

These changes are experimental and are subject to change.

* Incremental/Automatic Downloads:
  * Ability to automatically download output files from completed jobs (#730) ([`9b3d17a`](https://github.com/aws-deadline/deadline-cloud/commit/9b3d17a38a8cb9568d2838ab566844b91d3a6ca8))
  * Support for consolidated download of session outputs and their attachments (#706) ([`67a43e3`](https://github.com/aws-deadline/deadline-cloud/commit/67a43e323f26eb2cf2ffbe495e71b8e269ad1c44))
  * Identification of changed sessions for efficient incremental downloads (#726) ([`5fdc5bf`](https://github.com/aws-deadline/deadline-cloud/commit/5fdc5bf7ce03599286d48cbbfdf6f4701724dec7))
  * Ability to detect new jobs that need downloads vs already processed jobs (#721) ([`9a9d59e`](https://github.com/aws-deadline/deadline-cloud/commit/9a9d59edc6474410452bbb3ed9b1f860c25d96a6))
  * Search capability for finding jobs based on specified criteria (#719) ([`93c71a6`](https://github.com/aws-deadline/deadline-cloud/commit/93c71a6ed266197317cdc18f9c3d0f550963e4e0))
  * Documentation of conditions and guarantees in download state tracking (#718) ([`8c922de`](https://github.com/aws-deadline/deadline-cloud/commit/8c922debfc3b30317cf86ae310c53ef594cedb2c))
  * Save and restore download progress between application runs (#691) ([`7acfcba`](https://github.com/aws-deadline/deadline-cloud/commit/7acfcba3271e633c81c0887d1a049ebd933a97d0))
  * Prevention of race conditions in simultaneous download operations (#682) ([`da853ac`](https://github.com/aws-deadline/deadline-cloud/commit/da853ac0b5e1d15e7e2c60d908e71f81d0b39521))
  * Fix for reliability issues when multiple downloads run concurrently (#682) ([`da853ac`](https://github.com/aws-deadline/deadline-cloud/commit/da853ac0b5e1d15e7e2c60d908e71f81d0b39521))

## 0.50.1 (2025-06-04)


### Bug Fixes
* sdist failed to install (#695) ([`39d5a02`](https://github.com/aws-deadline/deadline-cloud/commit/39d5a025a49ba1869772d1e469c4c7e1f1c229c7))

## 0.50.0 (2025-06-04)

### BREAKING CHANGES

* Add root information to manifest snapshot response (#685) ([`cc1ef80`](https://github.com/aws-deadline/deadline-cloud/commit/cc1ef809613ecd6091f7b27b8e14d81c33b7d25e))
  * The ManifestSnapshot class now **requires** both a root and manifest to be provided instead of only an optional manifest

### Features
* Add function to construct s3 paths for job attachments output manifests (#687) ([`6cc672d`](https://github.com/aws-deadline/deadline-cloud/commit/6cc672d1990376bcbd2c73d72d717546ee58a9e1))
* return output manifest paths and hashes (#671) ([`ba10d51`](https://github.com/aws-deadline/deadline-cloud/commit/ba10d5116637b18e35786085ebc778e59af77781))
* **cli**: Add queue role credential export functionality (#654) ([`a41aeda`](https://github.com/aws-deadline/deadline-cloud/commit/a41aeda374534e5d0cdcaf88e5c1f35833d0c500))
* Add functionality to summarize lists of paths ([`0ddf2bc`](https://github.com/aws-deadline/deadline-cloud/commit/0ddf2bc03e06a06e288a7d6a7b8ee88df07c8083))


### Bug Fixes
* trace-schedule fails on in-progress jobs (#690) ([`b2add3d`](https://github.com/aws-deadline/deadline-cloud/commit/b2add3d2c82e82aeb790500b90ec9ec200debd62))
* Guarantee string input to line edit GUI fields (#678) ([`88e8b9c`](https://github.com/aws-deadline/deadline-cloud/commit/88e8b9c0fb2d4e0e93b8ea1578119eddeafddd51))
* exit with zero exit code when missing a required sub-command or --help (#679) ([`f24f22d`](https://github.com/aws-deadline/deadline-cloud/commit/f24f22df9f8546e858f8a58cfa3b3356782213ff))
* Queue drop down widget does not expand to full width of the row layout (#675) ([`40d5c68`](https://github.com/aws-deadline/deadline-cloud/commit/40d5c687200711fe4cf90e6d7971b5dec8da18c7))
* manifest snapshot test failed to create files in nested directory (#672) ([`466bed7`](https://github.com/aws-deadline/deadline-cloud/commit/466bed78cafac59ced57fb775b787b95a6410bd4))
* manifest snapshot include and exclude paths handled incorrectly in glob (#670) ([`f87d0a2`](https://github.com/aws-deadline/deadline-cloud/commit/f87d0a26d592e10510c0cf850d99bf700113d9f1))

### Experimental
* Job output download
  * skeleton and locking for incremental output downloads for all jobs running on a queue (#665) ([`2d8a3b0`](https://github.com/aws-deadline/deadline-cloud/commit/2d8a3b01fd53d9996914cfa5f0a37b5a2c05abf6))

## 0.49.8 (2025-04-14)


### Features
* Reduce and parallelize calls to S3 when fetching output asset manifests (#647) ([`bfa9475`](https://github.com/aws-deadline/deadline-cloud/commit/bfa947590c251afc25d18b0b0076504da0b9bf6a))

### Bug Fixes
* Remove OpenJD reference from timeout warning message. (#637) ([`448feaa`](https://github.com/aws-deadline/deadline-cloud/commit/448feaa1a00c6ffc139dbe35acb1555ef71fd407))
* Allow pagination over step dependencies in manifest download cli (#638) ([`afcec1b`](https://github.com/aws-deadline/deadline-cloud/commit/afcec1bb18ae262449015e7ab8e05273b1df9517))
* Priority box now has correct range. (#589) ([`c21fd6e`](https://github.com/aws-deadline/deadline-cloud/commit/c21fd6ee93d2ef9ebda192a0e33c6fb8b06d70fa))
* Support file conflict resolution in Attachment download CLIs (#622) ([`d4eafa7`](https://github.com/aws-deadline/deadline-cloud/commit/d4eafa716f76f69faf6ba303db2e82fc187b8207))

## 0.49.7 (2025-03-12)


### Features
* Add configurable job timeouts widget. (#611) ([`978c631`](https://github.com/aws-deadline/deadline-cloud/commit/978c631bffa4fa7717d99f1e000f38d051de25a7))
* Allow windows long paths during manifest snapshot, manifest upload, and download. (#547) ([`b54e362`](https://github.com/aws-deadline/deadline-cloud/commit/b54e362afbc37968557977c76820b073b753cf22))
* Add helper function to add default timeouts in job templates. (#600) ([`8ee8bd1`](https://github.com/aws-deadline/deadline-cloud/commit/8ee8bd1c23b464395441a955ad6db664f6b32cba))
* **cli**: Add --output option to `config show` to support json (#586) ([`7c63ca1`](https://github.com/aws-deadline/deadline-cloud/commit/7c63ca1953b4b2acc2d42973d562697613ab7a17))

### Bug Fixes
* Assets deleted in s3 don't get reuploaded causing missing asset failures. (#371) ([`69d6c04`](https://github.com/aws-deadline/deadline-cloud/commit/69d6c04adced90a1fd892ccbdbc0ac3948511621))
* Inconsistent file path hashes on different operating systems. (#618) ([`a096ff9`](https://github.com/aws-deadline/deadline-cloud/commit/a096ff966bbe1be322795442932d2090132a22e5))
* Copy number not incremented when multiple files of the same name are downloaded. (#615) ([`ba2f2fe`](https://github.com/aws-deadline/deadline-cloud/commit/ba2f2fe116f9a0e789ef0e25fce629b1a020d5d9))
* Manifest download cli does not download output manifests for selected job or step. (#603) ([`b2285fb`](https://github.com/aws-deadline/deadline-cloud/commit/b2285fb2c77445096c898ec827d45f341a1474a6))
* ~ symbol does not expand to users home directory when downloading output. (#557) ([`d5e50ad`](https://github.com/aws-deadline/deadline-cloud/commit/d5e50ad7bca0e58f4af3a75acac49c2d2302ec41))

## 0.49.6 (2025-02-06)


### Features
* add latency telemetry (#577) ([`82aa2f9`](https://github.com/aws-deadline/deadline-cloud/commit/82aa2f9842e311d1c786272cc39f83cddb6d9d18))

### Bug Fixes
* fix host requirements combo box checkability on Linux and macOS (#590) ([`c4e6cdc`](https://github.com/aws-deadline/deadline-cloud/commit/c4e6cdc9c346289578d16048fcaff9d156ee4154))
* increase submit job to deadline dialog height sizehint (#582) ([`a99033a`](https://github.com/aws-deadline/deadline-cloud/commit/a99033a9067563c7e8bafa8823af4f6cb73d9dff))

## 0.49.5 (2025-01-29)


### Features
* Add maxWorkerCount support for jobs (#573) ([`e101473`](https://github.com/aws-deadline/deadline-cloud/commit/e101473c656491a860e41efe957c3c13879517ac))
* Allow submitters to prepopulate HostRequirementsWidget (#538) ([`486df0a`](https://github.com/aws-deadline/deadline-cloud/commit/486df0ad02cce1c0affd14e4ed8b90e5efc4d103))

### Bug Fixes
* Allow Identifier's in custom host requirements. (#565) ([`519888b`](https://github.com/aws-deadline/deadline-cloud/commit/519888bff50e0b1bd518b598f63b72e0f90a8044))
* limit the length of name and description fields to match OpenJD spec (#564) ([`0c72b7e`](https://github.com/aws-deadline/deadline-cloud/commit/0c72b7e9fc35be894aad7f71ae75c2e65fd7c215))

### Experimental

These changes are experimental and are subject to change.

* remove optionally using file system system location name in the manifest file name hash (#552) ([`ed5c0cb`](https://github.com/aws-deadline/deadline-cloud/commit/ed5c0cbeada46cbb0d273bda62c1f0e550ded2d8))
* add manifests merge functionality and pass in suffix for local manifests write (#563) ([`5e167b5`](https://github.com/aws-deadline/deadline-cloud/commit/5e167b558cada2f4ee0268031b80d3ad20b79b42))
* manifest destination directory not being used when path uses backslashes (#559) ([`30b8099`](https://github.com/aws-deadline/deadline-cloud/commit/30b80990e95074a4e4e1845e6ec34e29100a79f9))

## 0.49.4 (2025-01-09)


### Features
* Adds a DoubleSpinBox for custom host requirements. (#523) ([`1046924`](https://github.com/aws-deadline/deadline-cloud/commit/1046924c63a5eb042caaf40dffc7e5a826f17138))
* add Python 3.13 support (#544) ([`503e7f8`](https://github.com/aws-deadline/deadline-cloud/commit/503e7f8162d2687055be2cba09170cfdc7309a88))

### Bug Fixes
* Sets the min for custom host requirement spinbox to 0. (#546) ([`9c35516`](https://github.com/aws-deadline/deadline-cloud/commit/9c35516d0964baff0a33522ee72509290f6b064c))
* improve response time on windows when using deadline config GUI (#540) ([`6873156`](https://github.com/aws-deadline/deadline-cloud/commit/68731569f2fd253ee685ee9a3fbcbda5b8012387))
* use default deadline configured profile when --profile is not specified for attachment cli (#527) ([`5efbe5c`](https://github.com/aws-deadline/deadline-cloud/commit/5efbe5c326f5cb37c91e76f72f5ed92e3a24df2d))

## 0.49.3 (2024-11-29)


### Features
* allow attachments commands to read openjd path mapping, allow upload with given manifest name and attach metadata (#515) ([`1a0f711`](https://github.com/aws-deadline/deadline-cloud/commit/1a0f711a036001814f5b3b8b5f6a7d5671a03b67))
* add CLI config clear command (#513) ([`43cd362`](https://github.com/aws-deadline/deadline-cloud/commit/43cd3623f3bb6cd2c0295205fc61f5677975dd51))

### Bug Fixes
* use description from GUI submitter (#517) ([`f585ca5`](https://github.com/aws-deadline/deadline-cloud/commit/f585ca577afd1ee5e0e140590a43fbbc20262bf7))

## 0.49.2 (2024-11-21)

### Bug Fixes
* Updated PySide-essentials range. (#511) ([`4f6134e`](https://github.com/aws-deadline/deadline-cloud/commit/4f6134ed50ea7f127316dea754974c2426f34929))


## 0.49.1 (2024-11-19)

### Bug Fixes
* revert: "chore(deps): update pyside6-essentials requirement (#470)" ([`61e5fa1`](https://github.com/aws-deadline/deadline-cloud/commit/61e5fa1bc1101944cc3224179af641961afdc090))
* revert: "chore(deps): update pyinstaller requirement from ==5.13.* to ==6.11.* (#487)" ([`01b3464`](https://github.com/aws-deadline/deadline-cloud/commit/01b346454e527725130f6e0db3da4264b48e1960))


## 0.49.0 (2024-11-18)


### BREAKING CHANGES
* Refactor manifest aggregation, add helper to persist manifests and check disk capacity. Removes `aggregate_asset_root_manifests` public interface. (#483) ([`f57f637`](https://github.com/aws-deadline/deadline-cloud/commit/f57f637d78c2b5643a39b1c3b6190cbae745c079))

### Features
* **JA**: Add manifest upload and download to complete the JA standalone API+CLI featureset. ([`b5b203b`](https://github.com/aws-deadline/deadline-cloud/commit/b5b203bf5b370cb5e51b3e60f6b052e87e11d6d7))
* refactor manifest aggregation, add helper to persist manifests and check disk capacity (#483) ([`f57f637`](https://github.com/aws-deadline/deadline-cloud/commit/f57f637d78c2b5643a39b1c3b6190cbae745c079))
* **JA**: Add force-rehash option to snapshot command. Move Integ Tsts for Diff and Snapshot to Integ ([`276edae`](https://github.com/aws-deadline/deadline-cloud/commit/276edaea9cc11f8a0800a9f336f9e0d2057ff53b))
* **JA**: Implementation for Job Attachments diff command (#465) ([`97e8bc4`](https://github.com/aws-deadline/deadline-cloud/commit/97e8bc45a21b3e88bc37ecefb42b92055ecd7ecf))

### Bug Fixes
* state upperbound (3.12) for python version support (#501) ([`f35765f`](https://github.com/aws-deadline/deadline-cloud/commit/f35765ff294e4af8d9e12c6b19897bb079d3355b))
* De-duplicate error messages on expired credentials ([`cfc7759`](https://github.com/aws-deadline/deadline-cloud/commit/cfc77592edc472442950d0539ee1093cee534a59))
* Refresh queue parameter defaults when loading a new job bundle ([`5abcef1`](https://github.com/aws-deadline/deadline-cloud/commit/5abcef1b2b88bcf189786ed7fa6ca826ee536ed6))
* The hash_cache fails with filenames including surrogates (#492) ([`39c285d`](https://github.com/aws-deadline/deadline-cloud/commit/39c285d2e8bc3638a9f88f14ccd8c234b49cb2c7))
* Job parameter values dropped when merging with queue parameter ([`73e1b24`](https://github.com/aws-deadline/deadline-cloud/commit/73e1b2494883885dda0752a7b514235edabdb2a4))
* pass in cache directory for attachment upload (#476) ([`1f776f6`](https://github.com/aws-deadline/deadline-cloud/commit/1f776f6fbe6643094ee565f75a4bd1eb06d3c89c))

## 0.48.9 (2024-10-10)


### Features
* Add a simple backoff and retry utility helper (#452) ([`88a4ef6`](https://github.com/aws-deadline/deadline-cloud/commit/88a4ef6908c7bfba1b5226ea5fc3464d6e0a5438))
* adds --storage-profile-id option to the bundle submit command (#442) ([`8c105ed`](https://github.com/aws-deadline/deadline-cloud/commit/8c105ed2129e64ca71617e6eaf0984a87f1dfd3b))
* support --submitter-name option for bundle GUI submitter command (#416) ([`569af3b`](https://github.com/aws-deadline/deadline-cloud/commit/569af3b8be23cc09386631f472fd8bfffa4c6315))
* update DEVELOPMENT.md on how to run integ tests. (#419) ([`3fe65e6`](https://github.com/aws-deadline/deadline-cloud/commit/3fe65e66675b94d53a64ee2b905e065f22b4f102))

### Bug Fixes
* ctypes (libffi) is no longer required on linux (#455) ([`6446b66`](https://github.com/aws-deadline/deadline-cloud/commit/6446b66d2038bc62f8b7bc393e2629ed2a488f2d))
* running parallel bundle submits no longer clobbers config file (#444) ([`609e027`](https://github.com/aws-deadline/deadline-cloud/commit/609e0277675e2bb3d3fd57e94345bcd0a4be754d))
* improve help text (#436) ([`343bf7b`](https://github.com/aws-deadline/deadline-cloud/commit/343bf7b18e1d32cb50445f0a9f28d8ad4825dbae))
* credential caching improvements (#431) ([`2a0c487`](https://github.com/aws-deadline/deadline-cloud/commit/2a0c4878d4e85042103ee15070fa5d384891f8a7))
* use devnull for stderr pipe to dcm process handle (#421) ([`c333452`](https://github.com/aws-deadline/deadline-cloud/commit/c3334521322c59c8875ff3f313441ace0558b97d))

## 0.48.8 (2024-07-24)


### Features
* support skipping prompts for installing GUI dependencies (#395) ([`74293ac`](https://github.com/aws-deadline/deadline-cloud/commit/74293acadd15d5e9437f94d8a8e8b8d908a84d2c))
* record Success-Fail telemetry event on job attachments upload. (#393) ([`9bc590b`](https://github.com/aws-deadline/deadline-cloud/commit/9bc590b1fc17bf3c6e33d6b46e4231d5e252526b))

### Bug Fixes
* Fixed the job submission example (#415) ([`17eadb7`](https://github.com/aws-deadline/deadline-cloud/commit/17eadb75844794e9d8a1cab8f40db8bb6231ad52))
* Add better log when JA hit Windows path length limit (#403) ([`0344537`](https://github.com/aws-deadline/deadline-cloud/commit/0344537a2d6ccdea3a17596f28e263edaff39879))

## 0.48.7 (2024-07-03)


### Features
* support JSON output from bundle gui-submit (#380) ([`eb9acb0`](https://github.com/aws-deadline/deadline-cloud/commit/eb9acb0147494ae910ec92cef91ace589f7e8b74))

## 0.48.6 (2024-06-26)


### Bug Fixes
* revert: "feat: support JSON output in bundle GUI submitter (#357)" ([`8d6dc62`](https://github.com/aws-deadline/deadline-cloud/pull/374/commits/8d6dc62ae35679461831b2e64d3e21cb43b9f116))

## 0.48.5 (2024-06-24)


### Features
* support JSON output in bundle GUI submitter (#357) ([`aad9a49`](https://github.com/aws-deadline/deadline-cloud/commit/aad9a49c9085e67031abc3ce342ca8068a6508d1))

### Bug Fixes
* bundle gui-submit fails loading bundles with saved queue parameter values (#360) ([`a2c1f2d`](https://github.com/aws-deadline/deadline-cloud/commit/a2c1f2ddb697f3e6ac8f17d443ad5618674216a6))
* use sids when granting permissions with icacls (#359) ([`133b059`](https://github.com/aws-deadline/deadline-cloud/commit/133b05938288afbdc11b3dbfe11c8c98349f81b3))
* bundles are stored in job_history in their original format (#344) ([`b5de504`](https://github.com/aws-deadline/deadline-cloud/commit/b5de504918cc6420d80d5206f9332cb8880471a5))

## 0.48.4 (2024-06-03)



### Bug Fixes
* **cli**: correct download-output command displaying resolved UNC path (#337) ([`6bcd9a2`](https://github.com/aws-deadline/deadline-cloud/commit/6bcd9a2285999d4b2fe0ba72d28f04fa0c6e6db4))

## 0.48.3 (2024-05-27)



### Bug Fixes
* reverts using AWS CRT for faster transfers (#333) ([`2798190`](https://github.com/aws-deadline/deadline-cloud/commit/2798190c594610131855ea7d1bbb1c2adf7d8fb0))

## 0.48.2 (2024-05-22)


### Features
* use AWS CRT for faster transfers (#319) ([`52da0ea`](https://github.com/aws-deadline/deadline-cloud/commit/52da0ea8816df2f39ec24fd35646b27f978a0891))

### Bug Fixes
* bundle submit parameter processing splits name/value at right-most = (#331) ([`09bead0`](https://github.com/aws-deadline/deadline-cloud/commit/09bead08be81f016e84408aead589fd31d2a6f01))
* Prevent submission dialog sometimes closing on exceptions (#329) ([`3e369f9`](https://github.com/aws-deadline/deadline-cloud/commit/3e369f9a9f288f159f84eda1afc31a01f3305779))
* Install boto3 CRT extra feature always (#328) ([`dffc71e`](https://github.com/aws-deadline/deadline-cloud/commit/dffc71e0c113437cfe3da5c934360db3573ad77c))

## 0.48.1 (2024-05-06)



### Bug Fixes
* remove deprecated .aws/sso/cache watcher (#322) ([`72d6c26`](https://github.com/aws-deadline/deadline-cloud/commit/72d6c26b768c09c1caa4301bebc4db61bdbb7861))
* fix Deadline Cloud Monitor to be lower cased monitor ([`a3f924e`](https://github.com/aws-deadline/deadline-cloud/commit/a3f924e1514c0a51e68b498e8a48900a7b1e1c9b))
* Fix typos in error messages ([`1ab3ccc`](https://github.com/aws-deadline/deadline-cloud/commit/1ab3ccc32c6fd53bc558d0fea54dd241735a6e88))

## 0.48.0 (2024-04-25)

### BREAKING CHANGES
* Improve handling of misconfigured input job attachments (that are not within any locations for the submission machines’s configured storage profile), handle empty/non-existent paths and add them to asset references, add `require_paths_exist` option (#309) ([`f8d5826`](https://github.com/aws-deadline/deadline-cloud/commit/f8d5826316cbaae1a41d11c2decad38a4ab5ca5d))
* **job_attachments**: use correct profile for GetStorageProfileForQueue API (#296) ([`a8de5f6`](https://github.com/aws-deadline/deadline-cloud/commit/a8de5f679a7b7da53ce83ab1ba25cacded06773f))



## 0.47.3 (2024-04-16)



### Bug Fixes
* Use correct paths on windows for local manifest file (#301) ([`c691be1`](https://github.com/aws-deadline/deadline-cloud/commit/c691be1c043380c37cefb56411654b0bf63db0df))
* **job_attachments**: fix integration test exception (#298) ([`3c700b0`](https://github.com/aws-deadline/deadline-cloud/commit/3c700b00f1c20097fd178bbffac9b635c7bec3bc))
* **job_attachments**: fix output syncing when using identically named local File System Locations across different OS (#295) ([`7fcf845`](https://github.com/aws-deadline/deadline-cloud/commit/7fcf845d84f0e6d5776bca5b0c810b55fd14f325))
* Write job attachment manifests locally when submitting ([`70958f5`](https://github.com/aws-deadline/deadline-cloud/commit/70958f5e583e9c5ba0cfda3fe7a53c8dca13b7a6))
* Throw error in sync-inputs if total input size is too large (#290) ([`4d40b8c`](https://github.com/aws-deadline/deadline-cloud/commit/4d40b8c75ac6a38a40a4028793739331206e9d2a))

## 0.47.2 (2024-04-07)



### Bug Fixes
* **job_attachments**: handle case-insensitive path extraction on Windows (#287) ([`7c3cc3d`](https://github.com/aws-deadline/deadline-cloud/commit/7c3cc3dfa4a861c22fc3e212a5a55132e5386820))
* **job_attachments**: pass original exception to AssetSyncError (#285) ([`c1707b3`](https://github.com/aws-deadline/deadline-cloud/commit/c1707b311e5e3cdfd28bca349920e9d62c7dabef))
* set QT_API to pyside6 or pyside2 for deadline-cli (#284) ([`e6ca757`](https://github.com/aws-deadline/deadline-cloud/commit/e6ca757fe027a76f73b93583e5a8ab2ac6af6c9e))

## 0.47.1 (2024-04-02)



### Bug Fixes
* catch on correct exception type if downloading with no outputs (#278) ([`dafa5a8`](https://github.com/aws-deadline/deadline-cloud/commit/dafa5a85fa37bd2fe71c5cfa66cffa19ad76994f))

## 0.47.0 (2024-04-01)

### BREAKING CHANGES
* public release (#265) ([`e8680c6`](https://github.com/aws-deadline/deadline-cloud/commit/e8680c63a35a4c1eb3736f3ec537c16ec53c9b74))
* python 3.8 or higher is required


### Bug Fixes
* only hookup stdin on windows for dcm login (#271) ([`cb91b2c`](https://github.com/aws-deadline/deadline-cloud/commit/cb91b2c5831301ee4f3f6022004fbc98bc992ab0))
* Move telemetry urllib3 context to initialize function (#263) ([`aebd13b`](https://github.com/aws-deadline/deadline-cloud/commit/aebd13b11ad444e9edd2dcb35cc829464a722c6e))
* only load queue environments when connected to a queue (#264) ([`ea1e617`](https://github.com/aws-deadline/deadline-cloud/commit/ea1e61776fa8483fa35873ffc276914c15514c3a))
* bringing vfs_cache env var into vfs launch environment (#262) ([`1a6b8c8`](https://github.com/aws-deadline/deadline-cloud/commit/1a6b8c8a9070d4389e65e4d5b2694f32401050ef))

## 0.46.0 (2024-03-28)

### BREAKING CHANGES
* move VFS Logs to under sessionfolder/.vfs_logs (#259) ([`28e16bb`](https://github.com/casillas2/deadline-cloud/commit/28e16bbce5a70ec651eeab89d8ae0f31a58541fd))



## 0.45.3 (2024-03-28)



### Bug Fixes
* add missing import to pyinstaller spec (#256) ([`a81694f`](https://github.com/casillas2/deadline-cloud/commit/a81694f5fd1b87e408df14534b74ee9680e6f8ed))
* include python3.dll in windows pyinstaller builds (#255) ([`a63f3ae`](https://github.com/casillas2/deadline-cloud/commit/a63f3ae85368ea73aac040a9c7bb21870026372c))
* Update config command help text (#254) ([`98b14c7`](https://github.com/casillas2/deadline-cloud/commit/98b14c710c4373f1c46c2a652bb5a21a7c7c77be))
* Use botocore ssl context for telemetry requests (#253) ([`6a6b114`](https://github.com/casillas2/deadline-cloud/commit/6a6b114f67faf992e544d8cc8957a8ec85f94327))
* Fix storage profiles list broken osFamily matching (#252) ([`c8151db`](https://github.com/casillas2/deadline-cloud/commit/c8151db55eec6c0e7878e9a816fa163edac7f7df))

## 0.45.2 (2024-03-26)



### Bug Fixes
* **job-attachments**: remove dependency on pywin32 for submission code (#250) ([`30b44df`](https://github.com/casillas2/deadline-cloud/commit/30b44dfec56f89bce486b1a3e5dc461ed42a0232))

## 0.45.1 (2024-03-26)



### Bug Fixes
* Removing overridden AWS_CONFIG_FILE path and base environment variables from deadline_vfs POpen launch env and using -E option to persist environment through sudo (#247) ([`4a7be81`](https://github.com/casillas2/deadline-cloud/commit/4a7be8131e7af99cfe2e0b8e6459591079f27154))

## 0.45.0 (2024-03-25)

### BREAKING CHANGES
* revert &#34;feat!: prep for rootPathFormat becoming ALL UPPERS (#222)&#34; (#243) ([`9de687e`](https://github.com/casillas2/deadline-cloud/commit/9de687e5256634165c2e73e42da03acd3974c539))

### Features
* **job_attachment**: reject files on non-Windows systems that do not support O_NOFOLLOW (#242) ([`9e23b81`](https://github.com/casillas2/deadline-cloud/commit/9e23b81535e769946610c82b19d12e5922abcaf0))


## 0.44.2 (2024-03-25)


### Features
* prevent uploading files outside session directory via symlinks (#225) ([`3c3a4fa`](https://github.com/casillas2/deadline-cloud/commit/3c3a4facd4118082afdf028076c3966eea7463b8))

### Bug Fixes
* VFS Disk Cache Group Permissions, Merged Manifests Folder, is_mount checks (#235) ([`30dac3d`](https://github.com/casillas2/deadline-cloud/commit/30dac3d8c09c67fd2ca69e30841e634e4fb2b3b2))

## 0.44.1 (2024-03-24)



### Bug Fixes
* Use boto SSL for telemetry requests, add opt out settings in UI (#230) ([`b678086`](https://github.com/casillas2/deadline-cloud/commit/b678086a6b90da4904ed5b1f84e3a410369641d1))
* swap exec to exec_ (#234) ([`b3853c2`](https://github.com/casillas2/deadline-cloud/commit/b3853c22808de730f99c7ef322b713cc05d7b878))

## 0.44.0 (2024-03-23)


### Features
* make os_user optional in cleanup_session (#232) ([`241d12b`](https://github.com/casillas2/deadline-cloud/commit/241d12bc484299614c1d1ebec6c4366e125d0c78))


## 0.43.0 (2024-03-23)

### BREAKING CHANGES
* Switch to running deadline_vfs as os_user (#223) ([`cf9c2d2`](https://github.com/casillas2/deadline-cloud/commit/cf9c2d29c4e5e90055f0bfcca13e6928613c1c35))
* use qtpy and add support for pyside6 (#202) ([`deb2cca`](https://github.com/casillas2/deadline-cloud/commit/deb2ccabe00f7c97d65216ee91a18b9535b1d5f6))

### Features
* enable cache for VFS (#209) ([`91dfa83`](https://github.com/casillas2/deadline-cloud/commit/91dfa83594cde8121ec7dd1621dc4cace86bfb2e))

### Bug Fixes
* Mock STS calls for some JA upload tests (#229) ([`119aabd`](https://github.com/casillas2/deadline-cloud/commit/119aabdc115d35371e80a733bc4ed49acb19753a))
* record attachments mtimes after mounting vfs ([`f0dcfa3`](https://github.com/casillas2/deadline-cloud/commit/f0dcfa314da8962e7bc089961265de0c63277ad6))

## 0.42.0 (2024-03-21)

### BREAKING CHANGES
* prep for rootPathFormat becoming ALL UPPERS (#222) ([`d49c885`](https://github.com/casillas2/deadline-cloud/commit/d49c885efe3b97b79d1eca3dfaaac472bf85aaf2))


### Bug Fixes
* Make StorageProfileOperatingSystemFamily enum case-insensitive ([`0da921c`](https://github.com/casillas2/deadline-cloud/commit/0da921c5f46b3c63aff3a8fdcd892701447900b6))

## 0.41.0 (2024-03-19)

### BREAKING CHANGES
* **job_attachments**: remove local storage of manifest files (#207) ([`8c5ea38`](https://github.com/casillas2/deadline-cloud/commit/8c5ea38946fa89d7248fd406ab1ba5fa6298775d))
* Remove the special-case deadline endpoint logic ([`e936938`](https://github.com/casillas2/deadline-cloud/commit/e936938cf21fb3c989701a4569388df818d71422))
* **job_attachment**: remove `os_group` field from Windows filesystem permission settings (#215) ([`739cb20`](https://github.com/casillas2/deadline-cloud/commit/739cb208978a5573772779932bb309cee57f0687))

### Features
* **job_attachments**: enhance handling S3 timeout errors and BotoCoreError (#206) ([`24fe21c`](https://github.com/casillas2/deadline-cloud/commit/24fe21c4bd0d579d6b5a56c0922ea00d8e4425d4))
* Add telemetry opt-out env var (#212) ([`4f270ba`](https://github.com/casillas2/deadline-cloud/commit/4f270bad4e1179dbea43c309d4c16b276551ef36))
* Add UI for custom host worker capability requirements (#186) ([`c5bbcd3`](https://github.com/casillas2/deadline-cloud/commit/c5bbcd3252d8c1e40e26c14db0392897d7333417))
* Adds common data to telemetry events (#205) ([`7c2522c`](https://github.com/casillas2/deadline-cloud/commit/7c2522ca480f5b6220479f30a790ab8a468851f4))

### Bug Fixes
* **job_attachments**: Use files&#39; last modification time to identify output files to be synced (#211) ([`1688c5b`](https://github.com/casillas2/deadline-cloud/commit/1688c5bdf6a3f8b36408635acc2db7475cb401e9))
* clear storage profiles in gui submitter (#204) ([`7223195`](https://github.com/casillas2/deadline-cloud/commit/7223195bf763dafd0613d9626e4903fb5729766d))

## 0.40.0 (2024-03-11)

### BREAKING CHANGES
* **job_attachment**: use username instead of group for Windows file permissions setting (#196) ([`4c092bb`](https://github.com/casillas2/deadline-cloud/commit/4c092bbe926dbc599f655806bb9f6f5c0aa7ea50))
* rename creds -&gt; auth, credentials -&gt; authentication (#199) ([`66126a1`](https://github.com/casillas2/deadline-cloud/commit/66126a1864dfed81e7c8b3187c1fe51090d23731))

### Features
* keep standalone gui open after submission (#198) ([`3b8d907`](https://github.com/casillas2/deadline-cloud/commit/3b8d907b63085f02a85a87c9df0df18d9f7aca3f))

### Bug Fixes
* **job_attachments**: improvements to nonvalid error messages (#200) ([`148587a`](https://github.com/casillas2/deadline-cloud/commit/148587aa9be55248d5d56e55e4eb44ada912cbc8))
* **ui**: resource listing ignores case (#194) ([`223026a`](https://github.com/casillas2/deadline-cloud/commit/223026aeae096d9fcb55aaa39470c93df9b51b71))

## 0.39.0 (2024-03-06)

### BREAKING CHANGES
* Add hashAlg file extension to files uploaded to CAS (#167) ([`398da18`](https://github.com/casillas2/deadline-cloud/commit/398da18169962967ecf2a257d352ef49a940d5fc))
* **job_attachments**: rename OperatingSystemFamily to StorageProfileOperatingSystemFamily (#192) ([`7743ad8`](https://github.com/casillas2/deadline-cloud/commit/7743ad85586194ac72672c1cd8178fe6705bc402))

### Features
* **cli**: pre-prompt display of download summary (#183) ([`21b7e8b`](https://github.com/casillas2/deadline-cloud/commit/21b7e8ba71ca4ffbce4651cdd713c0a6ba5452e6))

### Bug Fixes
* **job_attachments**: use TransferManager for upload and download (#191) ([`41b5964`](https://github.com/casillas2/deadline-cloud/commit/41b59642a6da2e1dc73a69089b15df80a4ed855f))

## 0.38.0 (2024-02-16)

### BREAKING CHANGES
* **JobAttachments**: Add &#39;last seen on S3&#39; cache (#172) ([`99ebaea`](https://github.com/casillas2/deadline-cloud/commit/99ebaea3c2564d6b047c9f7a15caf095f8e80cf7))
* Validate paths for Job Bundles (#171) ([`278e4f6`](https://github.com/casillas2/deadline-cloud/commit/278e4f679b7e5a063206e44a0ecb41bd41b9f17c))

### Features
* Support Deadline Cloud Monitor migration away from Studios (#179) ([`800b44d`](https://github.com/casillas2/deadline-cloud/commit/800b44d45a3bd80fa27e35268f55b280e6610351))
* **cli**: add log message for no output in download-output command (#99) ([`4269e11`](https://github.com/casillas2/deadline-cloud/commit/4269e115718650f41c31cc90d711f5596bbde8e5))

### Bug Fixes
* **JobAttachments**: Ignore empty lists for job attachments (#181) ([`7c63a75`](https://github.com/casillas2/deadline-cloud/commit/7c63a7553a96b3211d721a3a3a212020b7949d0e))
* Removing references to Fus3 (#178) ([`e46cab7`](https://github.com/casillas2/deadline-cloud/commit/e46cab78a476a97a68cb8b790c6c7a0d8ce8a753))
* Removing VFS termination from sync_outputs (#175) ([`ef782bf`](https://github.com/casillas2/deadline-cloud/commit/ef782bffad18786d58363ed4bc339d4b4a237479))
* Allow empty job parameters from the CLI ([`602322b`](https://github.com/casillas2/deadline-cloud/commit/602322b5cf72cf2456a29bfe4f9c92ee9f12bbae))

