# ORTEC abapGit: performance backlog

Candidate optimizations for the ORTEC fork (OS4 repo, 45,000+ objects). Context: `AGENTS.md` (architecture, systems,
workflow) and `ORTEC_VERSIONING.md` (branches, version bump). Agents pick up **one item at a time**, prove it, then
update the item here (status, numbers, decision).

All estimates below come from a static code analysis. **None of them is measured.** Line numbers are hints taken from
branch `ortec/release/1.134.x` and drift over time.

## Rules (binding, set by the user)

1. **No item is implemented in the productive path before its advantage is PROVEN by measurement.**
2. **Preferred proof: a completely separate Z test program** (e.g. `ZAOG_PERF_<TOPIC>`, package `$ABAPGIT_ORTEC` or a
   `$` tmp test package) that measures old vs. new on realistic data: the OS4 repo in ES4 with the ORTEC cache enabled.
   The program calls or copies the old code and the new idea side by side and compares both the run times and the results.
3. **If such a program is impossible**, implement the idea in a separate, switchable code path: a feature toggle that
   is **default OFF**, e.g. a repo-scoped flag in `ZCL_ABAPGIT_PERSISTENCE_ORTEC`, or a constant / CLASS-DATA switch
   following the `ZCL_ABAPGIT_ORTEC_GIT_SWITCH=>IS_BULK_EXISTS_ACTIVE` / `SET_BULK_EXISTS_ACTIVE` pattern. It must be
   possible to measure it and to switch it off.
4. **Every optimization lives in a switchable code path.** Remove the existing working code only after the new path is
   proven faster **and** free of functional regressions: same serialized output, same status/stage results, unit tests
   green, compared on the OS4 repo.
5. **Measurement protocol:** `GET RUN TIME FIELD` deltas and/or an SAT trace (SAT/ST12, plus ST05 for SQL counts). At least
   **3 cold and 3 warm runs** per variant. Record the raw numbers, mean and the system/date in the item (table below).
   Cold = new user session (new GUI window or `SUBMIT` in a fresh session; static caches empty). Warm = repeat in the same session.
6. **Minimal hooks in community code** (AGENTS.md architecture rule): new logic goes into `ZCL_ABAPGIT_ORTEC_*` in
   `$ABAPGIT_ORTEC*`; community files only get a one-line `IF <ortec switch> ... ENDIF` hook. Call out every community-code edit.

### Result table template (copy into the item)

| Variant | Cold 1 | Cold 2 | Cold 3 | Warm 1 | Warm 2 | Warm 3 | Mean cold / warm | Result identical? |
|---|---|---|---|---|---|---|---|---|
| old | | | | | | | | reference |
| new | | | | | | | | yes / no (how checked) |

System / date / repo / commit:

### Status values
`idea – unproven` -> `measuring` -> `proven – toggle OFF` -> `proven – toggle ON (productive)` -> `old path removed`;
or `rejected (no gain)` with the numbers that show it.

## Suggested order

1. PERF-01, PERF-02, PERF-03, PERF-04, PERF-07 (small, local, cheap to measure)
2. PERF-05, PERF-06, PERF-09
3. PERF-A (biggest lever, highest risk)

Not ranked yet: PERF-08, PERF-10, PERF-B, PERF-C (pick after the above, or earlier if a SAT trace shows them hot).

---

## PERF-01 Push re-walks the parent tree with one SELECT per tree

- **Location:** `src/ortec/git/zcl_abapgit_ortec_porcelain.clas.abap`, `PUSH` (~l.1075) -> `FULL_TREE` (~l.365) ->
  recursive `WALK_TREE` (~l.1571). Each tree not in `IT_OLD_OBJECTS` is read with `ZCL_ABAPGIT_ORTEC_OBJ_STORE=>GET_OBJECT`
  (~l.440 of obj_store), i.e. one `GET_OBJECTS` call with one SHA1 per tree (served from `MT_CACHE` if already loaded).
- **Current behaviour:** after a WARM_UNCHANGED / cold-branch pull, `it_old_objects` holds only the commit, so every
  folder of the parent tree costs one DB round trip on a cold cache (OS4: thousands of trees).
- **Idea:** (a) build `lt_expanded` from the cached pull manifest `GT_PULL_CACHE` (same commit = same tree, see
  `GET_CACHED_PULL` ~l.401), or (b) prewarm the trees level by level with one bulk SELECT per tree depth, reusing the
  pattern of `ZCL_ABAPGIT_ORTEC_WALK_PREP=>WARM_TREES` (~l.465).
- **Expected gain (unverified):** 1-4 s per push.
- **Risk:** (a) `ty_files_tt` has no `chmod`: executable/symlink/submodule entries would be lost -> fall back to the walk
  unless the manifest provably carries chmod. Do **not** use `it_old_files` (from `GET_FILES_REMOTE`): it has locally
  excluded files removed, so a tree built from it would delete them in the push. Cached result must match `iv_parent` exactly.
  (b) low risk; result must equal the recursive walk.
- **Regression checks:** `lt_expanded` (sorted by path/name) identical old vs. new; root tree SHA1 of a dry-run
  `BUILD_TREES` identical; porcelain unit tests green; a real push on `ZOR_ABAPGIT_TEST` produces the same commit tree as before.
- **How to measure:** `ZAOG_PERF_PUSH_TREE`: for the OS4 repo key and its current commit, time
  `ZCL_ABAPGIT_ORTEC_PORCELAIN=>FULL_TREE( iv_parent = <commit> iv_repo_key = ... )` (public) vs. a local copy of the
  level-wise bulk walk; ST05 for SELECT counts. Toggle if productive: CLASS-DATA switch in `ZCL_ABAPGIT_ORTEC_GIT_SWITCH`.
- **Status:** idea – unproven

## PERF-02 Repo checksums object recreated (and blob re-parsed) on every call

- **Location:** `src/repo/zcl_abapgit_repo.clas.abap`, `ZIF_ABAPGIT_REPO~CHECKSUMS` (~l.500) does `CREATE OBJECT` each
  time. Consumer: `src/repo/zcl_abapgit_repo_status.clas.abap`, `CALCULATE` (~l.83, `get_checksums_per_file`).
  Cache inside `src/repo/zcl_abapgit_repo_checksums.clas.abap` `GET` (~l.210, `MT_CHECKSUMS_CACHED`) is per instance only.
- **Current behaviour:** each status calculation reads the checksum blob from persistence and deserializes it
  (`LCL_CHECKSUM_SERIALIZER=>DESERIALIZE`) for 45k+ files, because the per-instance cache is thrown away.
- **Idea:** one checksums instance per repo object (lazy member), invalidated on `UPDATE`/`REBUILD` (already clear their
  cache) and on repo refresh. Hook: one line in `CHECKSUMS` delegating to an ORTEC holder, or a member in the repo object.
- **Expected gain (unverified):** a few hundred ms per status calculation (blob read + parse of a large string).
- **Risk:** stale checksums if the blob is changed by another path (DB utility page, another session/user pushing,
  `FORCE_WRITE`). Keep the lifetime short (repo object) and invalidate on refresh. Community-code edit in `zcl_abapgit_repo`.
- **Regression checks:** status results (`ty_results_tt`) identical before/after for OS4; push followed by status shows
  correct state; checksum unit tests green.
- **How to measure:** `ZAOG_PERF_CHECKSUMS`: time N x `li_repo->checksums( )->get_checksums_per_file( )` (new instance each
  time) vs. N calls on one kept instance; SAT on a repo view refresh to count how often `CHECKSUMS` is called per request.
- **Status:** idea – unproven

## PERF-03 Duplicate info/refs round trips per refresh (branch list)

- **Location:** `src/git/zcl_abapgit_git_transport.clas.abap`, `BRANCHES` (~l.131) / `BRANCH_LIST` (~l.139) = one HTTP GET
  `info/refs` per call. Callers on refresh/pull paths: `zcl_abapgit_repo_online` `FETCH_REMOTE` (~l.109),
  `CHECK_FOR_VALID_BRANCH` (~l.215), `GET_CURRENT_REMOTE` (~l.278); `zcl_abapgit_ortec_porcelain` `PULL_BY_BRANCH` (~l.753,
  comment admits the redundant GET); `zcl_abapgit_ortec_fastpath` (~l.771); `zcl_abapgit_ortec_filter_walk` (~l.133);
  `zcl_abapgit_ortec_branch_list` (~l.375). Exact count per refresh (3-5 claimed) is unverified.
- **Current behaviour:** several identical `info/refs` requests within one user action, each with full HTTP latency.
- **Idea:** short-TTL branch-list cache per URL (e.g. valid for the current request / a few seconds), ideally injected
  via a caching decorator of `ZIF_ABAPGIT_GIT_TRANSPORT` (factory/injector) so community code needs no edit.
  Invalidate on push, create/delete branch, tag operations.
- **Expected gain (unverified):** 0.3-1 s per refresh per avoided round trip (network dependent).
- **Risk:** stale branch tip -> pull of an outdated commit or push rejected as non-fast-forward. TTL must not span user actions.
- **Regression checks:** after a push from another client, the next refresh sees the new tip; branch switch, create
  branch, tag list unchanged; HTTP trace shows fewer GETs.
- **How to measure:** SAT/ICM trace of one OS4 repo refresh counting `info/refs` GETs; `ZAOG_PERF_BRANCHES`: time
  N x `BRANCHES( url )` vs. cached. Toggle: CLASS-DATA switch in `ZCL_ABAPGIT_ORTEC_GIT_SWITCH`, default OFF.
- **Status:** idea – unproven

## PERF-04 Stage page EXPORTs the stage files to memory on every render

- **Location:** not in `zcl_abapgit_gui_page_stage` itself: the stage page render (`ZIF_ABAPGIT_GUI_RENDERABLE~RENDER`
  ~l.1039) calls `ZCL_ABAPGIT_ORTEC_GIT_STAGE=>RENDER_VIRTUAL_LIST` (~l.587), which calls `CACHE_STAGE_FILES` (~l.617/1145)
  = `EXPORT stage_files = is_files TO MEMORY ID 'ORTEC_STAGE_FILES'` on every unfiltered render, including every paging click.
- **Current behaviour:** full copy/serialization of `ms_files` per render, although it only changes after `INIT_FILES`.
  Capped by `C_STAGE_CACHE_MAX_FILES` = 5000, so it only applies to stage sets up to 5000 files.
- **Idea:** export only when the content changed (dirty flag set by `INIT_FILES`, or compare line counts + a cheap hash),
  or keep the data in CLASS-DATA instead of ABAP memory.
- **Expected gain (unverified):** tens to a few hundred ms per paging click on large stage sets; nothing for > 5000 files.
- **Risk:** stale cache used by `stage_virtual_filter` (~l.828) after refresh/branch switch if invalidation is missed.
- **Regression checks:** filter after refresh, after branch switch and after commit shows the current files; git_stage unit tests green.
- **How to measure:** `ZAOG_PERF_STAGE_EXPORT`: build a `ty_stage_files` with 5000 realistic entries (from OS4 stage logic)
  and time 10 x EXPORT vs. 10 x dirty check; SAT on stage paging to see the share of `CACHE_STAGE_FILES`.
- **Status:** idea – unproven

## PERF-05 Repo view resolves exists and changed-by per object

- **Location:** `src/repo/zcl_abapgit_repo_content_list.clas.abap`, `BUILD_REPO_ITEMS` (~l.159-169):
  per changed item `ZCL_ABAPGIT_OBJECTS=>EXISTS( )` + `ZCL_ABAPGIT_OBJECTS=>CHANGED_BY( )`.
- **Current behaviour:** two per-object lookups (often several SELECTs each) for every changed item; the ORTEC bulk
  helpers are not used here.
- **Idea:** collect changed items first, then one `ZCL_ABAPGIT_ORTEC_BULK_EXISTS=>FILTER_EXISTING` and one
  `ZCL_ABAPGIT_CTS_INTEGRATION=>CHANGED_BY_BULK` (see PERF-06), then fill `changed_by` from a hashed table. One hook line in content_list.
- **Expected gain (unverified):** proportional to the number of changed items; seconds when hundreds of objects differ.
- **Risk:** bulk exists/changed-by semantics differ from the per-object methods for some types (generated objects,
  inactive versions, empty user) -> different user shown. Community-code hook.
- **Regression checks:** for OS4 with many changes, `rt_repo_items` (incl. `changed_by`) identical old vs. new.
- **How to measure:** `ZAOG_PERF_REPO_VIEW`: take OS4 status results, run the per-object loop vs. the bulk variant, compare
  names and time; ST05 SELECT counts.
- **Status:** idea – unproven

## PERF-06 changed_by_bulk falls back to per-file lookups

- **Location:** `src/ortec/zcl_abapgit_cts_integration.clas.abap`, `CHANGED_BY_BULK` (~l.354; fallback ~l.525-534).
  Second fallback: `src/ortec/git/zcl_abapgit_ortec_git_stage.clas.abap`, `FIND_CHANGED_BY` (~l.200; on any exception it
  runs the fully per-file loop ~l.221-265, incl. `READ_USER` per remote item).
- **Current behaviour:** bulk SELECTs cover only PROG, CLAS, INTF, TABL, VIEW, DTEL, DOMA, MSAG. Every file of any other
  type (FUGR, DEVC, SSFO, FDT0, TRAN, WAPA, ...) and every file whose bulk user is empty calls
  `ZCL_ABAPGIT_OBJECTS=>CHANGED_BY` **per file**, so an object with several files is resolved several times.
- **Idea:** (1) dedupe the fallback per item (hashed table obj_type/obj_name -> user); (2) add bulk SELECTs for the most
  frequent remaining types in OS4 (determine by counting first).
- **Expected gain (unverified):** depends on the type mix; likely large for FUGR-heavy changes.
- **Risk:** per-type user source must match what `CHANGED_BY` returns (e.g. FUGR = newest include user). Wrong user only
  affects display and the stage filter, not git content.
- **Regression checks:** `CHANGED_BY_BULK` result identical to per-file results for all OS4 local files; cts_integration unit tests green.
- **How to measure:** `ZAOG_PERF_CHANGED_BY`: run `CHANGED_BY_BULK` on OS4 local files, count fallback calls per type,
  then time old vs. deduped/extended version and diff the result tables.
- **Status:** idea – unproven

## PERF-07 find_folders uses linear READ TABLE on a standard table

- **Location:** `src/ortec/git/zcl_abapgit_ortec_porcelain.clas.abap`, `FIND_FOLDERS` (~l.326; READs ~l.337 and ~l.351 on
  `ty_folders_tt` = STANDARD WITH DEFAULT KEY). Upstream original: `src/git/zcl_abapgit_git_porcelain.clas.abap`
  `FIND_FOLDERS` (~l.401). Related: `BUILD_TREES` (~l.272) loops all folders per folder (`WHERE count = ... + 1`).
- **Current behaviour:** O(files x folders) lookups during every push tree build (OS4: 45k+ files, thousands of folders).
- **Idea:** helper hashed set of paths (keep the standard output table and its order), and optionally a secondary sorted
  key on `count` for `BUILD_TREES`. Change only the ORTEC copy, not the upstream class.
- **Expected gain (unverified):** sub-second to a few seconds per push.
- **Risk:** low; output order must stay identical (`BUILD_TREES` sorts by `count`, not stable).
- **Regression checks:** `rt_folders` identical (same order); root tree SHA1 from `BUILD_TREES` identical; porcelain unit tests green.
- **How to measure:** `ZAOG_PERF_FIND_FOLDERS`: build `ty_expanded_tt` from the OS4 remote files, run local copies of the old
  and new `FIND_FOLDERS`/`BUILD_TREES` (methods are private), compare outputs and root tree SHA1.
- **Status:** idea – unproven

## PERF-08 Unfiltered stage reads and filters the remote file list twice

- **Location:** `src/repo/stage/zcl_abapgit_stage_logic.clas.abap`, `ZIF_ABAPGIT_STAGE_LOGIC~GET` (~l.119-124): calls
  `GET_FILES_REMOTE( )`, then `ZCL_ABAPGIT_REPO_STATUS=>CALCULATE` without `it_remote`, which calls
  `GET_FILES_REMOTE( iv_ignore_files = abap_true )` again (`zcl_abapgit_repo_status` ~l.64). The filtered branch already
  passes `it_remote` (~l.142).
- **Current behaviour:** the remote set (in memory, `mt_remote`) is copied and filtered (`REMOVE_IGNORED_FILES`,
  `REMOVE_LOCALLY_EXCLUDED_FILES`, `zcl_abapgit_repo` ~l.727) twice for 45k+ files. No second network fetch.
- **Idea:** compute the ignore-filtered remote set once and pass it as `it_remote`.
- **Expected gain (unverified):** small (in-memory copy/filter); measure before doing anything.
- **Risk:** the two calls differ (`iv_ignore_files`); `rs_files-remote` must keep the unfiltered semantics that
  `REMOVE_IGNORED` expects. Community-code edit.
- **Regression checks:** `rs_files` (local/remote/status) identical old vs. new for OS4, including ignored files.
- **How to measure:** SAT on opening the stage page without filter; share of `GET_FILES_REMOTE` time decides whether to continue.
- **Status:** idea – unproven

## PERF-09 Filtered TADIR read reads the whole package tree

- **Location:** `src/objects/core/zcl_abapgit_tadir.clas.abap`, `ZIF_ABAPGIT_TADIR~READ` (~l.466): `BUILD` ->
  `SELECT_OBJECTS` (~l.273, TADIR for all subpackages) plus path determination for everything, then `it_filter` is applied
  afterwards (~l.499-514).
- **Current behaviour:** a filtered stage/status (few objects) still reads and processes the full OS4 TADIR.
- **Idea:** when `it_filter` is small, select TADIR only for the filter keys (FOR ALL ENTRIES on object/obj_name),
  keep only entries in the repo package tree, and determine paths only for their packages. ORTEC copy + hook.
- **Expected gain (unverified):** large for filtered operations (seconds), none for unfiltered.
- **Risk:** must keep exit `CHANGE_TADIR`, namespace/local-package handling (`ADD_LOCAL_PACKAGES`, `ADD_NAMESPACES`), delflag
  and srcsystem rules, and the subpackage check. Community-code hook.
- **Regression checks:** `READ` with filter returns identical `ty_tadir_tt` (incl. `path`) old vs. new for several filters
  (single object, object in deep subpackage, DEVC, namespaced object).
- **How to measure:** `ZAOG_PERF_TADIR_FILTER`: `zcl_abapgit_factory=>get_tadir( )->read( iv_package = <OS4 root> it_filter = ... )`
  vs. the targeted variant, filters of 1/50/500 objects.
- **Status:** idea – unproven

## PERF-10 Status calculation: SELECT plus exists check per remote-only file

- **Location:** `src/repo/status/zcl_abapgit_status_calc.clas.abap`, `PROCESS_ITEMS` (~l.313) -> `GET_OBJECT_PACKAGE` (~l.295)
  -> `ZCL_ABAPGIT_TADIR->GET_OBJECT_PACKAGE` (`zcl_abapgit_tadir` ~l.384: `READ_SINGLE` = SELECT SINGLE TADIR +
  `ZCL_ABAPGIT_OBJECTS=>EXISTS`).
- **Current behaviour:** for every remote-only object definition file one TADIR SELECT and one exists check.
  Cheap when few files are remote-only, expensive after a big remote change or for a new branch.
- **Idea:** collect all remote-only items first, one TADIR SELECT FOR ALL ENTRIES and one
  `ZCL_ABAPGIT_ORTEC_BULK_EXISTS=>FILTER_EXISTING`, then look up per item. ORTEC helper + hook.
- **Expected gain (unverified):** proportional to remote-only count; negligible in the normal case.
- **Risk:** same semantics needed: delflag -> no package, `$` local DEVC special case, bulk exists coverage per type.
- **Regression checks:** `ct_items` / status results identical for a branch with many remote-only objects.
- **How to measure:** `ZAOG_PERF_STATUS_REMOTE`: list of remote-only items (e.g. from a test branch of `ZOR_ABAPGIT_TEST`
  or synthetic OS4 names), per-item `GET_OBJECT_PACKAGE` vs. bulk variant.
- **Status:** idea – unproven

---

## Larger redesigns

### PERF-A Incremental serialization cache (biggest lever, high risk)

- **Location:** local serialization: `zcl_abapgit_repo` `GET_FILES_LOCAL*`, `src/objects/core/zcl_abapgit_serialize*`,
  ORTEC orchestrator `src/ortec/serial/core/zcl_abapgit_ortec_ser_orch.clas.abap` (+ SSFO/FDT0 caches in the same package).
- **Current behaviour:** every status/stage/repo-view refresh serializes all 45k+ objects (batched/parallel, but full).
- **Idea:** persist serialized files per object with a change marker (last-changed timestamp/user, version counter,
  or source hash); reserialize only objects whose marker changed; generalize the existing SSFO/FDT0 caches.
- **Expected gain (unverified):** largest of all items (refresh from minutes to seconds).
- **Risk:** high. Missed invalidation = wrong diff/commit content. Not every object type has a reliable change marker
  (DDIC activation, texts/translations, dependent includes, customizing). Needs per-type opt-in.
- **Regression checks:** full OS4 serialization with cache vs. without: byte-identical files (path/filename/SHA1) for all objects;
  after editing objects of each opted-in type the cache path detects the change.
- **How to measure:** design note first (per-type change markers); then a prototype program `ZAOG_PERF_INCR_SER` for 2-3 types;
  productive only via repo-scoped flag in `ZCL_ABAPGIT_PERSISTENCE_ORTEC`, default OFF.
- **Status:** idea – unproven

### PERF-B Share filtered results between status and stage

- **Location:** `zcl_abapgit_stage_logic` `GET` (~l.115), `zcl_abapgit_repo_content_list` `BUILD_REPO_ITEMS` (~l.125),
  `zcl_abapgit_repo_status` `CALCULATE`; both pages compute local files + status separately.
- **Idea:** keep the last status result (local files, remote set, status) per repo/commit/filter for the request chain
  repo view -> stage; invalidate on refresh, pull, push, object change.
- **Expected gain (unverified):** one full status calculation saved when going from repo view to stage.
- **Risk:** stale results if objects change between the two pages; invalidation is the whole difficulty.
- **Regression checks:** stage content identical to a fresh calculation in all navigation paths.
- **How to measure:** SAT of repo view -> stage navigation on OS4; toggle in `ZCL_ABAPGIT_ORTEC_GIT_SWITCH`, default OFF.
- **Status:** idea – unproven

### PERF-C Avoid re-serialization for the checksum update after push

- **Location:** `src/repo/zcl_abapgit_repo_online.clas.abap` `PUSH` (~l.415) -> `zcl_abapgit_repo_checksums`
  `UPDATE` (~l.267) -> `GET_LATEST_LOCAL_FILES` (~l.148) -> `GET_FILES_LOCAL_FILTERED` (serializes the pushed objects again).
- **Idea:** take the checksums from the staged file data (`io_stage`, already serialized for the push) instead of
  serializing again.
- **Expected gain (unverified):** proportional to the number of pushed objects; seconds for large commits.
- **Risk:** staged data can differ from a fresh serialization (only some files of an object staged, objects edited
  meanwhile); checksums must stay per object incl. unstaged files.
- **Regression checks:** checksum table after push identical to `REBUILD` result for the pushed objects; status after push clean.
- **How to measure:** SAT of a push of 100+ objects on `ZOR_ABAPGIT_TEST` (never on OS4 for write tests); share of `UPDATE`.
- **Status:** idea – unproven
