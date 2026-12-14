# abapGit Agent API (ORTEC) - REST services for staging and committing

Status: v3 (review rounds 1 and 2 of 2026-12-10 incorporated, see section 16) - 2026-12-10
Package: `$ABAPGIT_ORTEC_MCP` (folder `src/ortec/mcp/`), branch `ortec/feature/1.134.x/agent-api`
Companion document: MCP server design in the `abapgit-mcp` repository (`docs/design.md`)

## 1. Why

ORTEC developers commit OS4 changes with abapGit in three steps:
1. Narrow the object list (Stage > All changes / My changes / By Transport).
2. Select files, or single lines and hunks (Stage or Patch page).
3. Commit with a message.

AI agents change ABAP code through ADT tooling (abap-fs, ARC-1, VSP) and can record their changes in a transport task. To commit
them they have to remote-control the abapGit HTML UI in a WebGUI session, which is slow, brittle and not reviewable.
SAP's abapGit ADT services (used by ARC-1 `SAPGit`) cannot stage single objects, filter by transport, or commit hunks.

This API exposes the building blocks of the abapGit UI as JSON over HTTP (ICF). An agent can then work as with git:
`status -> diff -> add / add -p -> diff --cached -> commit`.

## 2. Scope

In scope (v1):

| Capability | abapGit UI equivalent |
|---|---|
| List repositories, read repository details | Repository list |
| List remote branches, switch branch, create branch | Branch menu |
| List the caller's open transport requests and tasks | "By Transport" popup |
| Status for a scope: all, mine, transport(s), objects, files | Stage > All changes / My changes / By Transport |
| Diff with stable hunk ids (system vs. branch head) | Diff page |
| Stage whole files or objects | Stage page "add" / "remove" |
| Stage selected hunks or lines | Patch page |
| Show and unstage the index (`diff --cached`) | (no UI equivalent; the UI stage is in memory) |
| Propose a commit message from transport task texts | ORTEC commit page defaults |
| Commit and push the staged content with a message | Commit page |

Out of scope (v1): pull/deserialize into the system, creating or deleting repositories, merge, tags, settings, code inspector
runs, background jobs. Pull changes the system and needs transport handling. It can be added later behind its own permission.

## 3. Constraints

- No change to community abapGit code and no change to existing ORTEC code. The API is an add-on that calls existing public
  methods only. Where a needed method is private, the logic is reimplemented in the new package.
- Compatible with 756 (ES4) and 2023+ (ES6).
- Must perform on OS4 (45,000+ objects):
  - Every operation can be narrowed to a scope.
  - The ORTEC filtered remote walk (`ZCL_ABAPGIT_ORTEC_GIT_FACADE`) is used through the standard stage logic.
  - Local serialization is restricted to the scope.
- Stateless HTTP (no ICF session state). Every call is independent. Calls marked idempotent are safe to retry.
- ABAP Unit tests for all logic that does not need a git remote. Live tests against the "abapGit Testing" repository.

## 4. Architecture

```mermaid
flowchart LR
  A[Agent / MCP server] -- HTTPS JSON<br/>SAP logon + X-Git-* headers --> H[ZCL_ABAPGIT_ORTEC_MCP_HTTP<br/>IF_HTTP_EXTENSION]
  H --> R[ZCL_ABAPGIT_ORTEC_MCP_ROUTER<br/>route, parse, serialize, error mapping]
  R --> S[ZIF/ZCL_ABAPGIT_ORTEC_MCP_SERVICE<br/>use cases]
  S --> SC[ZCL_ABAPGIT_ORTEC_MCP_SCOPE<br/>scope -> object filter]
  S --> D[ZCL_ABAPGIT_ORTEC_MCP_DIFF<br/>hunks, unified text, patch apply]
  S --> I[ZCL_ABAPGIT_ORTEC_MCP_INDEX<br/>persistent stage, table ZAOG_MCP_INDEX]
  S --> AG[(abapGit public API<br/>repo_srv, repo_online, stage_logic,<br/>diff_factory, services_git=>commit,<br/>login_manager, cts_integration)]
```

| Object | Responsibility | Unit-testable without ICF / git |
|---|---|---|
| `ZCL_ABAPGIT_ORTEC_MCP_HTTP` | `IF_HTTP_EXTENSION~HANDLE_REQUEST`: read method, path, query, body, headers; authorization; set git credentials; write status, JSON body, no-cache headers. Thin. | no (live test) |
| `ZCL_ABAPGIT_ORTEC_MCP_ROUTER` | Match `method + path` to an operation, parse JSON into typed requests, call the service, serialize the result, map exceptions to HTTP errors. | yes (service test double) |
| `ZIF_ABAPGIT_ORTEC_MCP_SERVICE`, `ZCL_ABAPGIT_ORTEC_MCP_SERVICE` | One method per use case; orchestrates abapGit calls. Pure decision logic (commit validation, stage classification, branch rules) in static helper methods, so it can be tested. | partly |
| `ZCL_ABAPGIT_ORTEC_MCP_SCOPE` | Builds a `ZIF_ABAPGIT_OBJECT_FILTER` and the expected object set from a scope (transport expansion, "mine", object and file lists). Never returns an empty filter. | yes (OSQL test double on E070/E071) |
| `ZCL_ABAPGIT_ORTEC_MCP_DIFF` | From two blobs: diff rows (abapGit diff factory), git-ordered lines, hunks with ids, unified text, selection (hunk ids / lines) -> patched blob, self-check. | yes (pure) |
| `ZCL_ABAPGIT_ORTEC_MCP_INDEX` | CRUD on the persistent index; builds a `ZCL_ABAPGIT_STAGE` with status (object) per file. | yes (OSQL test double on ZAOG_MCP_INDEX) |
| `ZIF_ABAPGIT_ORTEC_MCP` | Shared types and constants (API version, error codes, states). | - |
| `ZCX_ABAPGIT_ORTEC_MCP` | Exception with HTTP status, error code, message, details. | - |
| `ZAOG_MCP_INDEX` | Persistent index (staged content per user and repository). | - |
| SICF node `/sap/bc/zabapgit_api` | Handler `ZCL_ABAPGIT_ORTEC_MCP_HTTP`, standard logon (basic, certificate, SSO). | - |

The HTTP adapter is the only part that needs a real ICF request. Everything else is called with ABAP structures and JSON strings,
so the unit tests stay fast and independent of `IF_HTTP_SERVER`.

## 5. Security

### 5.1 SAP logon and authorization

1. ICF: the node requires logon and has no stored service user.
   - Every call runs as the calling developer (`sy-uname`), so "mine" and transport ownership are correct.
   - The SICF node can carry an `S_ICF` authorization value as an extra gate.
2. API gate in the handler, for every request:
   - `AUTHORITY-CHECK OBJECT 'S_TCODE' ID 'TCD' FIELD 'ZABAPGIT'`: only users who may start abapGit.
   - `zcl_abapgit_auth=>is_allowed( zif_abapgit_auth=>c_authorization-startup )`: the central abapGit auth exit hook. ES4 has no
     exit class, so it returns true.
   - Failure -> 403 `forbidden`.
3. Parity with the UI: abapGit has no per-repository authorization, and the API adds none.
   - The MCP server enforces read-only modes and repository allow-lists on the client side. Anyone with SAP credentials and an
     HTTP client can bypass them.
   - Server-side controls can be added later without an API change (section 15).

### 5.2 CSRF / browser misuse

The API is called by tools, not browsers. The rule below blocks cross-site browser requests that ride on an existing SAP SSO cookie.

- Every state-changing request (`POST`) must have:
  - `Content-Type: application/json`. A cross-origin browser request with this content type needs a CORS preflight, which the
    handler never answers.
  - The header `X-Requested-With: abapgit-agent-api`.
- Missing -> 400 `csrf_check_failed`.
- GET requests change nothing.

### 5.3 Git credentials

- Passed per request in the headers `X-Git-Username` and `X-Git-Password` (Azure DevOps or GitHub personal access token).
  Both must be non-empty: `set_basic` ignores an empty user name.
- Endpoints that access the remote check the headers first. Missing -> 401 `git_auth_required` before any abapGit call.
- The handler calls `zcl_abapgit_login_manager=>set_basic( iv_uri = <repo url> ... )` before any remote access.
  - The login manager caches by host.
  - All standard and ORTEC fetch/push paths (`zcl_abapgit_ortec_fastpath`, `zcl_abapgit_ortec_cold_init`, porcelain) create their
    clients through `zcl_abapgit_http=>create_by_url`, which sends the cached Basic header.
  - The cache is static data of the stateless ICF session and is gone after the request.
  - Credentials are never written to the database, logs or responses.
- Rejected credentials: abapGit's headless path never shows a popup (`gui_is_available = false`). Its messages about the
  remote's answer are mapped by `zcl_abapgit_ortec_mcp_rules=>git_remote_error` (API 1.2; before, all were 401 `git_auth_failed`):
  - "Unauthorized access. Check your credentials" and "Unauthorized access to resource (HTTP 401)" -> 401 `git_auth_failed`
  - "Access to resource forbidden (HTTP 403)" -> 403 `git_forbidden`: the credentials are known but may not do this, e.g. a
    push with a read-only token or a branch policy. Reading may still work.
  - "Resource access temporarily redirected (HTTP 302)" -> 422 `git_redirected`: e.g. a sign-in page or a moved repository
- Operations notes:
  - HTTPS only. The MCP server refuses `http://` unless explicitly allowed.
  - The ICF recorder and ICM header logging (when switched on) could capture `X-Git-Password`. Do not enable them for this node.

### 5.4 No UI calls

All abapGit methods the API uses were checked for popups and none calls `zcl_abapgit_ui_factory=>get_popups( )`:
`stage_logic->get`, `get_files_remote/local(_filtered)`, the diff factory, `services_git=>commit`,
`repo_online->select_branch/select_commit/create_branch`, `git_porcelain=>create_branch`,
`cts_integration=>propose_default_texts/supplement_task_info`, and the login manager.

UI-only entry points are avoided:
- router actions
- `go_stage_transport` (transport popup)
- `zcl_abapgit_services_git=>switch_branch` (picklist)
- the commit page

### 5.5 Dumps

Some abapGit code uses `ASSERT`, which cannot be caught:
- porcelain `rm` of a file that is not in the tree
- the diff engine's unknown kernel result

The API prevents the first one: every `R` index entry is validated against the remote tree before the push (section 10.1).
The second one has never been observed and is accepted.

## 6. Branch semantics (ORTEC user-specific branches)

`ZIF_ABAPGIT_REPO_ONLINE~SELECT_BRANCH` writes the branch to one of two places:
- the user's own setting, when "Use User-specific Branch" is active for the user (`ZCL_ABAPGIT_USER_BRANCH`)
- the repository record (all users), otherwise

The API reports which mode applies (`branch_scope: user | repository`).

Rules (owner decision 2026-12-10: repository-wide changes need an explicit flag):
- Branch names are normalized like the commit page: `zcl_abapgit_git_branch_utils=>normalize_branch_name` +
  `complete_heads_branch_name`. Both `feature/x` and `refs/heads/feature/x` are accepted.
- A switch that changes the repository-wide branch is refused with 409 `shared_branch_switch` unless the request sets
  `"shared": true`.
- `selected_commit` is repository-wide even in user-branch mode. If set, a checkout needs `shared: true` and clears it with
  `select_commit( '' )` before `select_branch`. (In repository mode `select_branch` clears it anyway; the explicit call matters in
  user-branch mode.)
- A `switched_origin` repository is refused with 409 `switched_origin` (use the UI).
- `create_branch` creates the remote branch with `zcl_abapgit_git_porcelain=>create_branch` (public static). The start commit
  is `from_sha1` or, if absent, `get_current_remote( )`. The exists-check against the branch list is done by the API, because
  `raise_error_if_branch_exists` is private (exists -> 409 `branch_exists`). With `switch: true` (default) it then switches, and
  the same `shared` rule applies.
- After a switch the API runs `COMMIT WORK` (persistence writes).

## 7. Scopes (narrowing the object list)

Every status, diff and stage request carries a scope. The scope becomes an object filter, which the standard stage logic uses for
the ORTEC filtered remote walk and for filtered local serialization.

Hard rule: an empty object filter makes abapGit serialize the whole repository (`zcl_abapgit_repo_filter` ignores an empty
filter). `ZCL_ABAPGIT_ORTEC_MCP_SCOPE` therefore never returns an empty filter. An empty scope yields an empty result without
calling abapGit.

| `scope.type` | Parameters | Object filter |
|---|---|---|
| `transport` | `transports: [trkorr]` | See "Transport scope" below. |
| `mine` | `user` (default caller) | See "Mine scope" below. |
| `objects` | `objects: [{type, name}]` | Exact TADIR entries (same as the single-object filter of the diff page). |
| `files` | `files: [{path, filename}]` | See "Files scope" below. |
| `all` | `allow_full_scan: true` required | No filter: full status as in Stage > All changes. Expensive on OS4 (full serialization). Refused without the flag (400 `full_scan_not_allowed`). |

Transport scope:
- Numbers are upper-cased and validated (`^[A-Z0-9]{3}K[A-Z0-9]{6}$`; after `K999999` SAP continues alphanumerically), and the
  range is built strictly with `I`/`EQ`, so no patterns reach `E071`. Invalid -> 400 `invalid_transport`.
- A request includes the request itself and all its tasks. A task includes only the task.
- The filter is built with `ZCL_ABAPGIT_OBJECT_FILTER_TRAN->set_filter_values( iv_package = repo package, it_r_trkorr )`, the same
  class as Stage > By Transport, including the LIMU -> R3TR mapping.
- The scope's object set (used by the post-filter) is taken from that filter's `zif_abapgit_object_filter~get_filter( )`, not
  re-implemented. The root `R3TR DEVC` that the filter always adds is removed from the set unless the API's own `E071` check finds it
  in one of the transports.
- Unknown number -> 404 `transport_not_found`.

Mine scope:
- Includes the user's tasks (any status) whose request is modifiable (status D or L).
- Includes the request-level entries of the user's own modifiable requests.
- Colleagues' tasks are not included.
- Then works as `transport`.
- Difference to the UI's "My changes": the UI serializes all changes and filters by last changer, which is a full repository scan
  on OS4. The API uses the user's open transports instead, which is fast. Objects the user changed outside these transports are not
  found; use `all` for that.

Files scope:
- Files are mapped to objects (`zcl_abapgit_filename_logic=>file_to_object`). The filter works as `objects`, and results are then
  restricted to the given files.
- Root files without an object (`.abapgit.xml`) are handled without a local scan: local comes from `get_dot_abapgit( )->to_file( )`
  (path, filename, data, sha1), remote from the unfiltered `get_files_remote( )`. On OS4 this is a full remote file list from the
  ORTEC cache (section 12), so root files are only resolved when requested explicitly.

Post-filter (all scopes except `all`):
- The filtered serialization always adds `.abapgit.xml` (and APACK/data files), and the ORTEC index never returns such files, so
  they would appear as phantom "added" files.
- The filter also always contains `R3TR DEVC <root package>`.
- Result rows are therefore kept only if their object is in the scope's object set:
  - files without an object only for the `files` scope when requested explicitly
  - the root `package.devc.xml` only if the transport contains `R3TR DEVC <root>`

## 8. Data model: persistent index `ZAOG_MCP_INDEX`

The abapGit UI keeps the stage in memory of the GUI session. A stateless API needs a server-side index. This also matches git:
staging takes a snapshot of the content, and the commit writes exactly that snapshot.

| Field | Type | Key | Meaning |
|---|---|---|---|
| `CLIENT` | `MANDT` | X | |
| `UNAME` | `XUBNAME` | X | owner of the index (caller) |
| `REPO_KEY` | `CHAR 12` | X | abapGit repository key |
| `FILE_ID` | `CHAR 40` | X | SHA1 of `path && filename` (keys cannot be strings; paths can be long) |
| `PATH` | `SSTRING 1333` | | e.g. `/src/ortec/` |
| `FILENAME` | `SSTRING 1333` | | e.g. `zcl_x.clas.abap` |
| `OBJ_TYPE`, `OBJ_NAME` | `CHAR 4`, `CHAR 40` | | object of the file (empty for root files) |
| `METHOD` | `CHAR 1` | | `A` add (content), `R` remove |
| `PATCHED` | `CHAR 1` | | X = partial content from a hunk/line selection |
| `SELECTION` | `STRING` | | JSON of the hunk/line selection (for display and re-staging) |
| `LSTATE`, `RSTATE` | `CHAR 1` | | abapGit states at staging time |
| `BRANCH` | `SSTRING 1333` | | branch the entry was staged on (`refs/heads/...`) |
| `BASE_SHA1` | `CHAR 40` | | remote blob SHA1 at staging time (empty: file did not exist remotely) |
| `LOCAL_SHA1` | `CHAR 40` | | local (system) blob SHA1 at staging time (empty for `R`) |
| `DATA_SHA1` | `CHAR 40` | | git blob SHA1 of the staged content (empty for `R`) |
| `DATA` | `RAWSTRING` | | staged content (empty for `R`) |
| `STAGED_AT` | `TIMESTAMPL` | | |

Table settings:
- Delivery class A, data class APPL1, no buffering, client dependent, as the existing `ZAOG_*` tables.
- One index per user and repository. Git has one index per worktree; two agents of the same user share it, like two shells.
  Cross-process races are caught by the commit checks below.

Rules:
- Staging a file replaces its previous index entry (add, remove or patch), so staging is idempotent.
- Unstage deletes entries (single files, objects, or all).
- Stale entry: `BRANCH` differs from the currently selected branch. Commit refuses stale entries (409 `index_stale`).
- Remote conflict, checked by commit for every entry against the current remote tree:
  - `A` with `BASE_SHA1` set: remote SHA1 must equal `BASE_SHA1`.
  - `A` with empty `BASE_SHA1` (new file): the file must not exist remotely.
  - `R`: the file must exist remotely with SHA1 `BASE_SHA1`. This also prevents the porcelain `ASSERT` (5.5).
  - Exception: remote SHA1 = `DATA_SHA1` (or `R` and the file is gone) means the entry is already committed, for example after a
    timeout following a successful push. The entry is dropped silently and reported as `already_committed`.
  - Any other mismatch -> 409 `remote_changed` with the file list. Committing would silently overwrite someone else's change;
    the agent re-runs status/diff and stages again.
- `LOCAL_SHA1` lets status report `outdated` when the system object changed after staging (git `MM`). This is not an error.
- Housekeeping: on every successful commit, entries of the calling user older than 30 days are deleted. Volume is tiny (staged
  files only).

## 9. Diff and patch model

Diff direction is always old = branch head (remote), new = system (local): the change that a commit of the system state would
make, like `git diff HEAD` seen from the system.
- The abapGit patch page uses the same direction. The diff page swaps it for remote-only changes.
- Files changed only in the repository (`rstate` set, `lstate` empty) are included and flagged `remote_ahead: true`. Committing
  them would revert the remote change.

Computation: `zcl_abapgit_diff_factory=>get( )->create( iv_new = local iv_old = remote )`, without ignore options (same engine as
the diff and patch pages). It returns rows of `zif_abapgit_definitions=>ty_diffs_tt`:
- `result` is insert, delete, update or unchanged.
- `old_num`/`new_num` are right-aligned `c LENGTH 6`, converted to integers.
- An "unchanged" row whose old and new text differ (possible in the engine's fallback path `compute_diff_extra`) is treated as an
  update, so no change stays invisible.
- The engine appends a form feed to the last line of the side that lacks a final newline. It is stripped from all line texts, as
  in `ZCL_ABAPGIT_GIT_ADD_PATCH`.

Lines: consecutive changed rows form a block. As in git, a block lists all removed lines (delete rows and the old side of update
rows) and then all added lines (insert rows and the new side of update rows).

Hunks:
- A hunk is a maximal group of changed lines where the gap of unchanged lines between two changes is at most `2 * context`
  (default context 3, as git).
- Hunk ids are 1..n per file, in file order.
- Header: `@@ -old_start,old_count +new_start,new_count @@ [hunk n]`, with git numbering (an empty side starts at the line before).
- The diff is deterministic, so the same two blobs always give the same hunks. The response carries `local_sha1` and `remote_sha1`
  as the fingerprint of the two blobs.

Unified text per file:

```
--- a/src/zcl_x.clas.abap
+++ b/src/zcl_x.clas.abap
@@ -10,7 +10,8 @@ [hunk 1]
 unchanged line
-removed line
+added line
```

Selection (stage-patch): `hunks: [ids]` and/or `lines: ["-12", "+15", "+20-24"]`.
- A hunk selects all of its removed and added lines.
- Line selector grammar: `^[+-][0-9]{1,9}(-[0-9]{1,9})?$` (blanks are ignored).
  - `-N` selects the removed line with old line number N (the line is removed).
  - `+N` selects the added line with new line number N (the line is added).
  - `+N-M` / `-N-M` select a range N..M (M >= N). The range keeps the sign of its first part: `+20-24` means added lines 20 to 24,
    not "+20 and -24". Every line of the range must be an added (or removed) line of the diff.
- Selecting a context line, or an unknown hunk or line -> 400 `invalid_selection`.
- Patched blob: walk the lines in order. A context line is kept. A removed line is kept unless selected. An added line is included
  only if selected. These are exactly `git apply` semantics on the displayed hunk.
- This is a superset of the abapGit Patch page, which treats an update row as one unit. The API can stage "remove the old line but
  do not add the new one".

Safety and special cases:
- Self-check (`patchable`): the old side (context + removed lines) must reproduce the remote blob and the new side (context +
  added lines) the local blob, line by line with consecutive numbers. If not, partial selections are refused with
  422 `not_patchable` and only the whole file can be staged.
- All changes selected: the local blob is staged unchanged and byte-exact (`PATCHED` = space).
- Nothing selected -> 422 `empty_selection`.
- New file (no remote): the base is empty.
- Deleted file (no local): selecting everything stages `R`, a partial selection stages `A` with the remaining content.
- Final newline (git rule): the last line written to the patched blob decides. If it is the last line of its side (an added line
  that is the last local line, or a kept removed line that is the last remote line), that side's final-newline state applies. A
  context line that is the last line of both sides keeps the remote state: a newline-only change is not selectable. Any other last
  line is followed by LF. So an unselected change of the final newline is never staged. (The patch page always appends LF.)
- Newline-only change: the engine marks the missing final newline with a form feed, which is stripped. If that leaves no visible
  change, the file has no hunks while the SHA1s differ. Status reports it (`newline_only: true`), diff shows a note instead of hunks,
  and only whole-file staging (`stage`) is possible.
- Binary or non-UTF-8 files: `zcl_abapgit_utils=>is_binary` checks the first 1000 bytes, of the remote blob if it exists, otherwise
  of the local blob (same order as the diff page). A conversion error while diffing is caught per file. Both give
  `binary: true, patchable: false`; only the whole file can be staged.
- Fingerprints: stage-patch requires `local_sha1` and `remote_sha1` from the diff the agent looked at. Mismatch -> 409 `diff_outdated`.
- Context: hunk ids depend on the context size (a smaller context splits hunks). Each patch therefore carries the `context` of the
  diff its hunk ids come from (default 3); the diff response echoes the context it used. Line selectors do not depend on it.
- Repeated stage-patch on a file replaces its entry. The diff response returns the stored selection as `staged_selection` when the
  fingerprints still match, so the agent can extend a selection instead of starting over.

## 10. Endpoints

Base path: `/sap/bc/zabapgit_api/v1`.
- JSON keys are snake_case.
- All responses: `Content-Type: application/json; charset=utf-8`, `Cache-Control: no-store`.
- The query parameters `sap-client` and `sap-language` are handled by ICF. The MCP server sends `sap-language=EN`.

| # | Method + path | Body / query | Result | Git remote access |
|---|---|---|---|---|
| 1 | `GET /info` | - | api_version, abapgit_version (display incl. ORTEC), system id, client, user, user_branch_active | no |
| 2 | `GET /repos` | `?package=`, `?name=` (substring) | `[{key, name, package, url, offline, branch, branch_scope, index_count}]` | no |
| 3 | `GET /repos/{key}` | `?remote=true` adds the head commit | repo detail | optional |
| 4 | `GET /repos/{key}/branches` | - | `[{name, display_name, sha1, is_head, is_current}]` | yes |
| 5 | `POST /repos/{key}/checkout` | `{branch, shared}` | new branch, branch_scope, stale index count | yes (validates that the branch exists) |
| 6 | `POST /repos/{key}/branches` | `{name, from_sha1?, switch (default true), shared}` | creates the remote branch from head (or sha1); optional switch | yes (push) |
| 7 | `GET /transports` | `?user=` (default caller), `?include_released_tasks=true` | open requests with tasks, texts, owner, status, object counts | no |
| 8 | `POST /repos/{key}/status` | `{scope, offset, limit (default 500), with_changed_by}` | branch, head, summary counts, `files[]`, `index[]` | yes |
| 9 | `POST /repos/{key}/diff` | `{scope, context, max_bytes (default 64 KiB)}` | `files[]` with hunks + unified text, `truncated` | yes |
| 10 | `POST /repos/{key}/stage` | `{scope, force}` | staged entries, skipped files with reason | yes |
| 11 | `POST /repos/{key}/stage-patch` | `{patches: [{path, filename, local_sha1, remote_sha1, context (default 3), hunks, lines}]}` | staged entries | yes |
| 12 | `POST /repos/{key}/unstage` | `{files}` or `{objects}` or `{all: true}` | removed count | no |
| 13 | `GET /repos/{key}/index` | `?diff=true&context=3` | index entries; with diff: staged content vs. the `BASE_SHA1` content as unified text | only with `diff` |
| 14 | `GET /repos/{key}/commit-proposal` | - | proposed message/body/committer from transport tasks of the staged objects | no |
| 15 | `POST /repos/{key}/commit` | `{message, body, author_name, author_email, committer_name, committer_email, append_transport_refs (default true), dry_run}` | commit sha1, branch, committed files, warnings | yes (push) |
| 16 | `POST /repos/{key}/delete-branch` | `{name, expected_sha1?, force}` | branch, sha1, cleared_user_branches | yes (push) |
| 17 | `POST /repos/{key}/rename-branch` | `{name, new_name, expected_sha1?}` | old_branch, branch, sha1, shared_switched, moved_user_branches | yes (push) |
| 18 | `GET /repos/{key}/tags` | - | `tags[{name, display_name, sha1 (commit), tag_sha1 (annotated tag object), annotated}]` | yes |
| 19 | `POST /repos/{key}/tags` | `{name, from_sha1?, message?, body?, tagger_name?, tagger_email?}` | tag, sha1, annotated (with `message`; otherwise lightweight) | yes (push) |
| 20 | `POST /repos/{key}/delete-tag` | `{name, expected_sha1?}` | tag, sha1 | yes (push) |

Endpoints 16 to 20 exist from API version 1.1.0.
- **Delete branch:** never deletes the remote HEAD (`default_branch`) or the branch the repository uses in this
  system (`branch_in_use`). A branch that is the user-specific branch of SAP users is refused with `branch_in_use`
  unless `force` is true; `force` moves these users back to the repository branch.
- **Rename branch:** creates the new branch at the same commit, moves the repository branch and all user-specific
  branches of the old branch, commits, and then deletes the old branch. It is not atomic: if the final delete fails,
  the answer is 422 and the old branch remains.
- **Staged entries:** entries of a deleted or renamed branch stay in `ZAOG_MCP_INDEX` and show up as stale.
- **`expected_sha1`:** a compare-and-swap guard. It is checked against the current remote ref (`branch_moved` /
  `tag_moved`), and the push itself also uses the old value.

`status` file entry:

```json
{ "path": "/src/", "filename": "zcl_x.clas.abap", "obj_type": "CLAS", "obj_name": "ZCL_X", "package": "ZPKG",
  "lstate": "M", "rstate": "", "change": "modified",
  "changed_by": "MICHAELK", "transport": "ES4K900123",
  "local_sha1": "...", "remote_sha1": "...",
  "index": { "staged": true, "method": "A", "patched": true, "outdated": false } }
```

`change` is derived from the states:
- `added`, `modified`, `deleted`: local change
- `remote_ahead`: only the repository changed
- `diverged`: both changed

`changed_by` and `transport` are only filled when `with_changed_by` is true. They come from the bulk methods
`zcl_abapgit_cts_integration=>changed_by_bulk` and `zcl_abapgit_stage_changed_by=>find_transports`.

### 10.1 Use-case flows (abapGit calls)

Repository resolution (every repository endpoint):
- `zcl_abapgit_repo_srv=>get_instance( )->get( key )`.
- Endpoints 3-15 need an online repository (offline -> 422 `offline_repo`).
- Endpoints 8-15 need a branch: a selected commit or tag -> 409 `not_on_branch` (same rule as the stage page).

Status (8):
1. Scope -> filter (empty -> empty result).
2. The call sequence of `zcl_abapgit_stage_logic->get` (`ZCL_ABAPGIT_ORTEC_MCP_SERVICE->compute_changes`): remote files first (ORTEC
   facade `resolve_filtered_remote`, fallback `get_files_remote( filter )`; this loads the DATA configuration before the local
   side), then `get_files_local_filtered( filter )`, then `zcl_abapgit_repo_status=>calculate( filter, local, remote )`. The
   stage logic itself cannot be called: its `remove_identical` drops the remote blob of every modified file, and diff and stage
   need it. The API applies the same rules itself: identical files and ignored files are removed, and the remote
   `/.abapgit.xml` is never offered for removal. The result is the list of the stage page.
3. Post-filter (section 7).
4. Read the index entries, then page the result.

Diff (9):
1. Status computation as above.
2. Per file, `ZCL_ABAPGIT_ORTEC_MCP_DIFF` on the local and remote blobs.
3. Unified text is added until `max_bytes` is reached (counted in characters of the unified text). The response then has
   `truncated: true`, and the remaining files are listed with hunks but without text.

Stage (10): status computation, then per file in scope:
- Local file present -> `A` with the local blob.
- `lstate = D` and `rstate` unchanged -> `R` (same rule as the stage page).
- `remote_ahead` and `diverged` files are skipped with that reason unless `force`.
- Files without difference are skipped (`unchanged`).
- Index entries store `BASE_SHA1` (remote blob), `LOCAL_SHA1` (local blob) and the current branch.

Stage-patch (11):
1. One combined `files` scope for all files of the request (one status computation per request, not per file).
2. Per file: fingerprint check, diff with the patch's `context`, selection, patched blob. All files are validated before the
   first index write, so a request either stages every patch or none.
3. Index entry, with `PATCHED` = X unless the whole diff was selected.

Transactions: every writing use case ends with `COMMIT WORK`. On any error the HTTP handler runs `ROLLBACK WORK` before it
renders the error, because the end of an ICF request commits the database implicitly.

Commit (15):
1. Load the index. Empty -> 409 `nothing_staged`. Branch check -> 409 `index_stale`.
2. `get_files_remote( )` of the repository. It is served by the ORTEC cache, and the subsequent push reuses the repository's cached
   remote files within the request, so this check adds no extra fetch.
3. Check every entry against the remote (section 8 rules): drop already-committed entries, 409 `remote_changed` for conflicts.
   If no entry is left after the drops, nothing is pushed (porcelain would create an empty commit with the parent's tree): the
   index entries are deleted and the API returns success with `already_committed` and the current head.
4. Build a `ZCL_ABAPGIT_STAGE` with `add( path, filename, data, is_status )` / `rm( path, filename, is_status )`.
   `is_status` carries `obj_type`/`obj_name` from the index; `supplement_task_info` reads the transport locks from it
   (`propose_default_texts` derives the object from the file name itself).
5. Commit fields:
   - Values from the request.
   - Committer defaults as on the commit page: the repository git user, then the default git user (`zcl_abapgit_persist_factory=>get_user( )`),
     then `zcl_abapgit_env_factory=>get_user_record( )->get_name/get_email( sy-uname )`.
   - Empty message -> 400 `message_required`.
   - `append_transport_refs` calls `zcl_abapgit_cts_integration=>supplement_task_info`, which appends ` (TR // tasks )` as the UI does.
6. `dry_run` returns what would be committed (files, final message) without pushing.
7. `zcl_abapgit_services_git=>commit( ii_repo_online, is_commit, io_stage )`: the same call as the commit page. It includes the
   `validate_before_push` / `validate_after_push` exits, the block-commit-on-code-inspector rule, storing the committer per
   repository and the push (`zcl_abapgit_repo_push` runs its own `COMMIT WORK`). The index cleanup in step 9 has its own.
8. Post-push failures: if `commit` raises but `get_current_remote( )` differs from the parent before the call, the push itself
   succeeded (the repository sets the new head before `checksums( )->update` and `validate_after_push`). The API then still cleans
   the index and returns success with a warning naming the failed step; if the checksum update failed, local/remote states can be
   wrong until the next successful commit.
   A push whose HTTP response is lost looks like a failure (the head is unchanged in memory). The index stays, and a retried
   commit drops the entries as `already_committed` (step 3), so no data is lost or committed twice.
9. Delete the committed index entries and run `COMMIT WORK`. Return the new head (`get_current_remote( )`) and the branch.

Commit proposal (14): build a stage from the index (with status) and call `propose_default_texts` with an empty commit structure and
a scratch `zcl_abapgit_string_map`. Return the comment, body and committer. If the proposal has no committer, use the user record
fallback from step 5.

Branches (4): `zcl_abapgit_git_factory=>get_git_transport( )->branches( url )->get_branches_only( )`.
Checkout (5): see section 6. The branch must exist in that list. Index entries of the old branch become stale (reported).
Create (6): see section 6.

Transports (7):
- `E070`: requests of the user with status D/L, and their tasks.
- `E07T`: texts.
- `E071`: `COUNT(*)` per number.

### 10.2 JSON contract (requests and responses)

This is the binding contract for the ABAP implementation and the MCP client. Conventions:
- Keys are snake_case. Booleans are JSON `true`/`false`. Never `null`.
- Responses: every key of a response structure is always present (ajson with `iv_ignore_empty = abap_false`). A value that does
  not apply is an empty string, `0`, `false`, an empty array or an empty object. Clients must not use key presence as a signal.
- Requests: omitted keys take their defaults (`context` 3, `limit` 500, `max_bytes` 65536, `switch` and `append_transport_refs`
  true); the router detects omission with `exists( )`, so an explicit `false` or `0` is respected.
- SHA1 values are 40 lowercase hex characters; empty string = no blob (file does not exist on that side).
- Timestamps are ISO 8601 UTC (`2026-12-10T17:00:00Z`).
- Paths: `path` starts and ends with `/` (`/src/ortec/`), `filename` has no slash.
- Unknown request keys are ignored (additive evolution).

Scope (request field `scope`, endpoints 8-10):

```json
{ "type": "transport", "transports": ["ES4K900123"] }
{ "type": "mine", "user": "MICHAELK" }
{ "type": "objects", "objects": [ { "type": "CLAS", "name": "ZCL_X" } ] }
{ "type": "files", "files": [ { "path": "/src/", "filename": "zcl_x.clas.abap" } ] }
{ "type": "all", "allow_full_scan": true }
```

Shared objects:

```json
// repo (endpoints 2, 3)
{ "key": "000000000042", "name": "abapGit Testing", "package": "ZOR_ABAPGIT_TEST", "url": "https://dev.azure.com/...",
  "offline": false, "branch": "refs/heads/main", "branch_scope": "user", "selected_commit": "", "switched_origin": false,
  "index_count": 2 }

// index entry (endpoints 8, 13)
{ "path": "/src/", "filename": "zcl_x.clas.abap", "obj_type": "CLAS", "obj_name": "ZCL_X", "method": "A", "patched": true,
  "selection": { "hunks": [1], "lines": ["+15"] }, "lstate": "M", "rstate": "", "branch": "refs/heads/main",
  "base_sha1": "...", "local_sha1": "...", "data_sha1": "...", "staged_at": "2026-12-10T17:00:00Z", "stale": false }
```

Endpoint responses (request bodies as in the table above):

| # | Response |
|---|---|
| 1 | `{ api_version: "1.0.0", abapgit_version, system_id, client, user, language, user_branch_active }` |
| 2 | `{ repos: [repo] }` |
| 3 | `repo`; `head_sha1` is filled only with `?remote=true` (empty otherwise) |
| 4 | `{ current: "refs/heads/main", branches: [ { name, display_name, sha1, is_head, is_current } ] }` |
| 5 | `{ branch, branch_scope, stale_index_count }` |
| 6 | `{ branch, sha1, switched, branch_scope }` |
| 7 | `{ user, requests: [ { trkorr, text, owner, status, type, object_count, tasks: [ { trkorr, text, owner, status, type, object_count } ] } ] }` |
| 8 | `{ branch, head, summary: { total, added, modified, deleted, remote_ahead, diverged, staged }, offset, limit, files: [file], index: [index entry] }` |
| 9 | `{ branch, head, context, truncated, files: [diff file] }` (`context` = the context size used, 0 to 1000) |
| 10 | `{ staged: [ { path, filename, method, data_sha1 } ], skipped: [ { path, filename, reason } ] }` (reason: `remote_ahead`, `diverged`, `unchanged`) |
| 11 | `{ staged: [ { path, filename, method, patched, added, removed, data_sha1 } ] }` |
| 12 | `{ removed: 3 }` |
| 13 | `{ branch, entries: [index entry] }`; each entry has `unified`, `added`, `removed`, filled only with `diff=true` |
| 14 | `{ message, body, committer_name, committer_email }` |
| 15 | `{ dry_run, commit, branch, message, body, files: [ { path, filename, method, data_sha1 } ], already_committed: [ { path, filename } ], warnings: [string] }` (`commit` = new head SHA1, empty for a dry run; `data_sha1` lets the MCP server compare a confirm with its preview without reading the index) |

`file` (status, endpoint 8) is the entry shown in section 10 plus `newline_only` (the blobs differ only in the final newline; a
cheap string compare). `index` inside a file is `{ staged, method, patched, outdated }`; for a file that is not staged it is
`{ staged: false, method: "", patched: false, outdated: false }`.

`diff file` (endpoint 9):

```json
{ "path": "/src/", "filename": "zcl_x.clas.abap", "obj_type": "CLAS", "obj_name": "ZCL_X", "lstate": "M", "rstate": "",
  "change": "modified", "local_sha1": "...", "remote_sha1": "...", "binary": false, "patchable": true, "newline_only": false,
  "added": 2, "removed": 1,
  "hunks": [ { "id": 1, "header": "@@ -10,7 +10,8 @@ [hunk 1]", "old_start": 10, "old_count": 7, "new_start": 10,
               "new_count": 8, "added": 1, "removed": 0 } ],
  "unified": "--- a/src/zcl_x.clas.abap\n+++ b/src/zcl_x.clas.abap\n@@ -10,7 +10,8 @@ [hunk 1]\n ...\n",
  "omitted": false, "staged_selection": { "hunks": [1], "lines": [] } }
```

- `unified` is empty and `omitted: true` for files beyond `max_bytes` and for binary files.
- `staged_selection` is `{ hunks: [], lines: [] }` unless the file has a patched index entry whose fingerprints still match.

## 11. Errors

```json
{ "error": { "status": 409, "code": "remote_changed", "message": "2 staged files changed in the repository since staging",
             "details": [ { "path": "/src/", "filename": "zcl_x.clas.abap", "reason": "remote sha1 differs" } ] } }
```

| HTTP | code | Cause |
|---|---|---|
| 400 | `bad_request`, `invalid_json`, `csrf_check_failed`, `message_required`, `full_scan_not_allowed`, `invalid_selection`, `invalid_transport` | client errors |
| 401 | `git_auth_required`, `git_auth_failed` | git credentials missing or rejected |
| 403 | `forbidden` | no `S_TCODE ZABAPGIT`, or the abapGit auth exit refused |
| 403 | `git_forbidden` | the git remote refused the operation (HTTP 403), e.g. a push with a read-only token (API 1.2) |
| 404 | `not_found`, `repo_not_found`, `branch_not_found`, `tag_not_found`, `transport_not_found`, `file_not_found` | |
| 405 | `method_not_allowed` | |
| 409 | `shared_branch_switch`, `switched_origin`, `not_on_branch`, `index_stale`, `remote_changed`, `diff_outdated`, `nothing_staged`, `branch_exists`, `branch_moved`, `default_branch`, `branch_in_use`, `tag_exists`, `tag_moved` | state conflicts; the message says what to do |
| 422 | `abapgit_error`, `offline_repo`, `empty_selection`, `not_patchable` | abapGit rejected the operation (message passed through) |
| 422 | `git_redirected` | the git remote redirected (HTTP 302), e.g. to a sign-in page or a moved repository (API 1.2) |
| 500 | `internal_error` | unexpected exception (class name + text, no stack) |

## 12. Performance

- No full repository scan unless `scope.type = all` with `allow_full_scan`, and never through an empty filter.
- Transport and object scopes serialize only the scoped objects. The remote side comes from the ORTEC filtered walk (object store
  cache) through the unchanged standard stage logic.
- Root files in a `files` scope need the unfiltered remote file list (full ORTEC remote load on OS4); they are only resolved when
  requested explicitly.
- Fixed cost per scoped call, accepted for v1 (the same cost as one stage page load):
  - the package TADIR list (`zcl_abapgit_tadir`)
  - two ls-refs round trips
  - a TLOCK read in `find_transports` (only with `with_changed_by`)
- The commit uses the repository's full remote file list once. It is served by the ORTEC cache and the push needs it anyway.
  After the push, abapGit serializes the committed objects once more to update checksums.
- Stage-patch computes one status for all files of the request. The commit computes lock info once.
- Transport expansion: one `E070` select for tasks, one `E071` select inside `ZCL_ABAPGIT_OBJECT_FILTER_TRAN`.
- Index: key access only. Blobs are read only for commit and `index?diff=true`.
- Responses are bounded (`limit`, `max_bytes`). Unified text is built as a string table plus `concat_lines_of`, so there is no
  quadratic string concatenation.
- Stateless: every request pays repository instantiation and the fetch negotiation, the same as one UI refresh. A stateful session
  cache is a possible later optimization, not v1.
- ICF requests are limited by the ICM processing timeout (`PROCTIMEOUT`) and `rdisp/max_wprun_time`. Transport-scoped calls are far
  below both. The MCP server tells the agent to narrow the scope on a timeout.

## 13. Testing

ABAP Unit (risk level harmless, duration short):
- Router:
  - routing table (all 15 routes, 404, 405) and path parameter extraction
  - JSON parse errors, CSRF rule, exception-to-HTTP mapping, snake_case serialization
  - the service is replaced by a test double implementing `ZIF_ABAPGIT_ORTEC_MCP_SERVICE`
- Diff:
  - hunk grouping (context merge/split, file start/end) and unified headers and counts
  - line and hunk selection, including partial update blocks and ranges
  - all-selected = local blob, empty selection
  - new file, deleted file, final newline handling
  - "unchanged" rows with differing text, the self-check refusing an inconsistent diff
  - invalid ids and lines
- Scope:
  - request with tasks, task alone, unknown or invalid transport numbers
  - "mine" expansion (OSQL test environment on `E070`)
  - empty scope -> empty result, no filter
  - object and file lists, post-filter of root files and the root DEVC
- Index: insert/replace/delete/list and stage building with status (OSQL test environment on `ZAOG_MCP_INDEX`).
- Service helpers:
  - commit validation: nothing staged, stale, remote changed, new-file conflict, `R` missing remotely, already committed
  - stage classification: add, remove, skip `remote_ahead`/`diverged`/unchanged, force
  - branch rules: user vs. repository scope, `shared`, selected commit, name normalization
  - git credential header check and error text mapping

Live tests (ES4, "abapGit Testing" repo / package `ZOR_ABAPGIT_TEST`):
- every endpoint through HTTPS with curl or the MCP server
- one real commit of a whole file and one of a single hunk, on a test branch
- check that `.abapgit.xml` does not appear in scoped results
- ATC on the package; syntax and activation on ES6 (2023)

## 14. Deployment and versioning

- Objects live in `$ABAPGIT_ORTEC_MCP` and are serialized by abapGit like all ORTEC code (`src/ortec/mcp/`). This includes the SICF
  node (abapGit object type SICF) once it exists.
- API version `1` is in the path. `GET /info` returns `api_version` (`1.0.0`).
  - Additive changes raise the minor version. Breaking changes get a new path version.
  - The MCP server checks the major version at its first call.
- `ZCL_ABAPGIT_ORTEC_VERSION=>C_ORTEC_VERSION` gets a minor bump when this is merged into `ortec/release/1.134.x`.

## 15. Open points / later

- Pull (deserialize) for agents, with transport selection and activation log.
- Optional stateful session cache for repeated diffs on huge scopes.
- Server-side read-only role and repository allow-list (custom authorization object), if the MCP-side controls are not enough.
- Audit trail (SLG1) for API commits.

## 16. Review log

Review 1 (2026-12-10, independent reviewer, read-only, verified against the `ortec/release/1.134.x` sources). Findings and
resolution:

| # | Finding | Resolution |
|---|---|---|
| 1 | An empty object filter makes abapGit serialize the whole repository | Section 7 hard rule: the scope class never returns an empty filter |
| 2 | `.abapgit.xml` and other files without an object appear as phantom changes in scoped results; the root DEVC is always in the transport filter | Section 7 post-filter; root files handled explicitly in the `files` scope |
| 3 | Transport refs and committer fallback need `is_status`; `propose_default_texts` returns early without locks | Section 10.1 commit steps 4-5 |
| 4 | Porcelain `ASSERT` on `rm` of a missing file; post-push failures leave the index | Sections 5.5 and 8 (`R` validation, already committed), 10.1 step 8 |
| 5 | Credential error texts differ; empty user name ignored | Section 5.3 |
| 6 | Fixed costs per scoped call; stage-patch per file | Section 12; stage-patch uses one combined scope |
| 7 | Form feed, right-aligned numbers, "unchanged" rows with differing text, binary heuristic, final newline, update block order | Section 9 |
| 8 | Branch rules: selected commit, switched origin, create without switch, name normalization, `COMMIT WORK` | Section 6 |
| 9 | Remove only for `lstate = D` and `rstate` unchanged | Section 10.1 stage |
| 10 | Transport range injection; colleagues' tasks in "mine" | Section 7 |
| 11 | `rdisp/max_wprun_time`, ICF recorder, suffix format | Sections 5.3, 10.1, 12 |

Review 2 (2026-12-10, same reviewer, verification of v2 and of the draft class `ZCL_ABAPGIT_ORTEC_MCP_DIFF`). No blocker; all
eleven resolutions hold. New findings and resolution:

| # | Finding | Resolution |
|---|---|---|
| N1 | Empty stage after dropping already-committed entries would push an empty commit | Section 10.1 commit step 3 |
| N2 | Lost receive-pack response; checksum update failure | Section 10.1 commit step 8 |
| N3 | Transport regex too strict (alphanumeric numbers after K999999) | Section 7 |
| N4 | Only `supplement_task_info` depends on `is_status` | Section 10.1 commit step 4 |
| 2+ | Take the scope object set from `get_filter( )`; root files need the full remote list | Sections 7, 12 |
| 8+ | `select_commit` before `select_branch`; `create_branch` start sha; own exists-check | Section 6 |
| D1 | Final-newline rule could stage an unselected newline change | Section 9 (git rule by last written line); unit tests |
| D2 | Undeclared `zcx_abapgit_exception` in `to_text` / `create_from_rows` | Fixed in the class |
| D3 | Binary check order differs from the diff page | Section 9; fixed in the class |
| D4 | Newline-only change has no hunks | Section 9 (`newline_only`, whole-file staging) |

Found by the ES4 unit tests of the diff class (not by review): `sy-tabix` overwritten by a nested loop over the same table in hunk
building, and the context marker (a blank `c` field) lost in string templates. Both fixed; 23 tests pass.

Verified correct by the reviewer:
- `services_git=>commit` is public, static and UI-free.
- `stage->add/rm` take `is_status` as optional.
- The push reuses the cached remote within one request.
- The check-then-push race is safe: receive-pack sends the old SHA1, and a moved branch fails.
- Checksum update after a patched commit is identical to the patch page.
- The patch semantics are a sound superset of `ZCL_ABAPGIT_GIT_ADD_PATCH`.
- All ORTEC fetch paths use `create_by_url`, so the login manager is enough.
- No popup or dump on wrong credentials.
- The LIMU mapping of the transport filter.
- User-branch logic and the branch list call.
- `propose_default_texts` is usable headless.
- Nothing in the design is a 756 problem.
