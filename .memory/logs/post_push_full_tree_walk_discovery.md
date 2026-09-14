# POST_PUSH_FULL_TREE_WALK_DISCOVERY

## Scope and baseline

- Task: `POST_PUSH_PERFORMANCE_BUG`
- Baseline: `b4f41e38372a0fe9f67483f71e968b1885b594c1`
- Source scope inspected: ORTEC porcelain, standard Git porcelain, direct push callers/usages, and `ty_push_result-new_files` consumers under `src/**`.
- `.memory/state.md` is terminal (`RECORD_STATUS=FINALIZED`, no active topic); it supplies no competing implementation direction.

## AC-01: current call chain and full-walk trigger

1. `zcl_abapgit_repo_online=>zif_abapgit_repo_online~push` gets the parent, stage, and old objects, then calls `zcl_abapgit_git_porcelain=>push`.
2. `zcl_abapgit_git_porcelain=>push` checks `zcl_abapgit_ortec_git_switch=>is_active_for_repo( iv_url )`. When enabled, it delegates the complete push to `zcl_abapgit_ortec_porcelain=>push` and returns.
3. ORTEC push calls `full_tree( it_objects = it_old_objects iv_parent = iv_parent ... )`. `full_tree` obtains the parent commit from the supplied objects or `ZAOG_OBJ_STORE`, decodes its root tree, and recursively calls `walk_tree`. `walk_tree` recursively enumerates every tree entry into `lt_expanded`; this is required by the current tree rebuild because staged changes are merged into a complete path/tree representation.
4. ORTEC applies the stage, builds all resulting trees, and sends the pack.
5. After the receive-pack call, ORTEC appends old objects to `rs_result-new_objects` and calls its recursive `walk` on the new root tree, with `CHANGING ct_files = rs_result-new_files`.
6. That `walk` resolves each tree and blob from the in-memory object set or `ZAOG_OBJ_STORE`; each file append emits `Git: walking files ({ lines( ct_files ) } files)`. Therefore a subset stage still reports the full repository because the result is intentionally reconstructed as the complete post-push remote file snapshot.

## AC-02: standard porcelain comparison

Standard `zcl_abapgit_git_porcelain=>push` has the same orchestration shape: `full_tree` of the parent, stage merge, `build_trees`, `receive_pack_push`, then recursive `walk` of the new root into `rs_result-new_files`. The ORTEC implementation is behaviorally equivalent at this boundary, with its tree/blob lookup extended to `ZAOG_OBJ_STORE` for sparse old-object inputs. The standard path therefore establishes that `new_files` means the complete remote file tree after push, not only staged files.

## AC-03: every `ty_push_result-new_files` consumer

- Definition: `zcl_abapgit_git_porcelain=>ty_push_result-new_files`, typed as `ty_files_tt`.
- ORTEC producer: `zcl_abapgit_ortec_porcelain=>push` fills it via the post-receive recursive `walk`.
- Standard producer: `zcl_abapgit_git_porcelain=>push` fills it via the same post-receive recursive `walk`.
- Productive consumer: `zcl_abapgit_repo_online=>zif_abapgit_repo_online~push` passes `ls_push-new_files` to `set_files_remote`.
- `set_files_remote` replaces `mt_remote` wholesale and clears the remote-refresh request. It therefore requires a complete, correct post-push snapshot, including unchanged files, staged additions/changes, and removal of deleted files.
- No other productive `new_files` consumer exists under `src/**`. `updated_files` is consumed separately by `checksums( )->update`; it is not a substitute for the remote snapshot.
- The consolidate flow calls the porcelain push directly and ignores the returned result, so it does not require `new_files` for its current behavior.

## AC-04: narrowest behavior-preserving alternative

Candidate: keep the pre-push `full_tree` needed to rebuild the Git tree, but replace only the post-receive full-tree `walk` with a snapshot delta operation. Start from the repository's current complete remote-file baseline, apply each staged add/modify using the staged file data/sha1, and remove each staged deletion; pass that complete resulting table as `rs_result-new_files`. This preserves `set_files_remote` semantics while avoiding post-push traversal of every tree/blob and avoiding per-file DB/HTTP calls.

The candidate is narrower than changing `new_files` to staged files, which would violate standard semantics and corrupt the remote baseline used by later operations. It also does not remove the pre-push parent traversal, which is currently required by `lt_expanded` and `build_trees`; that traversal is a separate cost from the reported post-push `Git: walking files` phase.

Required tests:

- feature-off push remains on standard porcelain and produces identical complete `new_files` behavior;
- ORTEC push with a large unchanged tree plus one add, modify, and delete yields exactly the same complete snapshot as the current walker;
- empty-file add is retained, path collisions update rather than duplicate, and deletion removes the old entry;
- repeated push uses the refreshed snapshot as its next baseline;
- sparse ORTEC old-object input still reconstructs and pushes correctly;
- assert no post-push tree/blob walk or per-file DB/HTTP operation is invoked by the snapshot path.

Risks: the baseline must be the current complete remote snapshot, stage ordering must be handled deterministically, duplicate path keys must match standard table behavior, and all supported stage methods must be covered. If a complete baseline is not available at the porcelain boundary, the candidate cannot preserve `new_files` semantics without retaining a full walk; the interface would then need a deliberately broader change.

## AC-05: number of walks

Yes, two repository-scale traversals occur on the current ORTEC push path:

1. Pre-push `full_tree -> walk_tree`: recursively enumerates the parent tree to build `lt_expanded`.
2. Post-push `walk`: recursively enumerates the new tree to populate `rs_result-new_files` and emits `Git: walking files` per file.

These are distinct traversals. The observed message identifies the second traversal; changing only its result construction removes that post-push full walk but does not remove the pre-push tree reconstruction.

## Invariant matrix

| Invariant | Finding |
|---|---|
| INV-01 | Candidate changes only the ORTEC-enabled post-push result path; standard feature-off routing remains unchanged. |
| INV-02 | Preserve complete post-push `new_files`, not staged-only files. |
| INV-03 | Candidate uses in-memory baseline plus stage deltas; no per-file DB/HTTP. |
| INV-04 | Candidate removes post-push full tree/blob traversal; pre-push reconstruction remains unless separately redesigned. |

## Validation matrix

| Check | Status |
|---|---|
| Exact ORTEC and standard call-chain/source inspection | PASS |
| All `new_files` references under `src/**` enumerated | PASS |
| Productive consumer requirement (`set_files_remote`) inspected | PASS |
| Multiple-walk determination | PASS: two |
| Runtime/unit validation | NOT RUN: discovery is read-only and no productive edit was made |

## Conclusion

The full-repository message is caused by the post-push recursive `walk` required to materialize the complete `new_files` snapshot, not by the subset stage itself. The narrowest behavior-preserving fix is to retain parent `full_tree` reconstruction for tree generation and replace only the post-push result walk with complete-snapshot delta application from the existing remote baseline.