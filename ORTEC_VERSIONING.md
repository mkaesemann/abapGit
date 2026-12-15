# ORTEC abapGit: branches, tags and version numbers

This repository is the ORTEC fork of abapGit (https://github.com/abapGit/abapGit). Standard abapGit code stays as it is,
ORTEC code lives in package `$ABAPGIT_ORTEC` (`src/ortec`) and is reached from standard code through minimal hooks.
This file defines how ORTEC releases are related to upstream releases.

## Version number

```
<upstream version>+ortec.<ORTEC version>        e.g. 1.133.0+ortec.2.0.0
```

- `<upstream version>` is `ZIF_ABAPGIT_VERSION=>C_ABAP_VERSION`, the last upstream release this ORTEC line is based on.
  It stays untouched: abapGit parses it (news, version compatibility checks).
- `<ORTEC version>` is `ZCL_ABAPGIT_ORTEC_VERSION=>C_ORTEC_VERSION`, semantic versioning of the ORTEC extensions
  (major: architecture change, minor: new feature, patch: fix). It restarts at 1.0.0 for every new upstream base.
- `+ortec.x.y.z` is SemVer build metadata, so the version still sorts as the upstream version.
- Shown in the footer of the abapGit start page (`ZCL_ABAPGIT_ORTEC_VERSION=>GET_DISPLAY_VERSION`, hooked in `ZCL_ABAPGIT_GUI_PAGE`).

## Branches

| Branch | Purpose |
|---|---|
| `ortec/release/<upstream>.x` | Maintained ORTEC line on an upstream base, e.g. `ortec/release/1.133.x`. This is what systems pull. |
| `ortec/feature/<upstream>.x/<topic>` | Work in progress for that line, merged back into the release branch. |
| `ortec/fix/<upstream>.x/<topic>` | Bug fixes for that line. |
| `ortec/abapgit_*`, `ortec/master_*` | Legacy ORTEC branches. Kept for history, no new work. |

Moving to a new upstream base (e.g. 1.134): create `ortec/release/1.134.x` from the previous ORTEC release branch, merge the
upstream commit into it (keeps the ORTEC history; hook conflicts are resolved once in the merge commit), reset
`C_ORTEC_VERSION` to `1.0.0`, tag the upstream commit as `ortec-base/<upstream>` and the verified merge as the first release.

## Tags

| Tag | Meaning |
|---|---|
| `v<upstream>+ortec.<x.y.z>` | ORTEC release, e.g. `v1.133.0+ortec.2.0.0`. Created on the release branch together with the `C_ORTEC_VERSION` bump. |
| `ortec-base/<upstream>` | The exact upstream commit an ORTEC line was branched from, e.g. `ortec-base/1.133.0`. |

## ORTEC lines

| Upstream base | Upstream commit | ORTEC releases |
|---|---|---|
| 1.133.x | `dd6d775e` (= `v1.133.0` + 57 commits, contained in `v1.134.0`) | 1.0.0 `75fa8d9c` (`ortec/abapgit_1_133`), 1.1.0 `b4f41e38` (`ortec/abapgit_1_133-optimized`), 2.0.0 (`ortec/release/1.133.x`, rework with persistent git object store and adaptive serialization) |
| 1.134.x | `7224e7c4` (= `v1.134.0` + 220 commits, upstream `main`) | 1.0.0 (`ortec/release/1.134.x`, merge of 1.133.x ORTEC 2.0.0 with upstream), 1.0.1 (bug fixes from the post-merge review, removal of unused ORTEC classes, stable SOTR/SOTS order), 1.0.2 (restored the branch switch modal state in the router: fixes "Unknown action: git_branch_switch"; DB utility no longer dumps on an empty form), 1.0.3 (settings pages no longer ask to save on Back without a change; stage page: "Patch Selected (M)" label, "Changed by (me)" in the command palette, no stale caches for My Changes and after Refresh), 1.0.4 (commit messages name the tasks and transports of the current user: repair tasks are found, tasks and requests that are open or were released within 7 days are used as fallback, and objects without a reference get "No Task/Transport Reference" instead of an empty "( // )"), 1.1.0 (abapGit Agent API: REST services in package `$ABAPGIT_ORTEC_MCP` (`src/ortec/mcp`) for AI agents, with a persistent stage, hunk and line selection and commit, exposed through the SICF node `/sap/bc/zabapgit_api/v1`; used by the abapgit-mcp server), 1.2.0 (stage page: "Files per page" choice stored per user with 200 as default, "Transport" filter for files with or without a transport, filtering on the loaded file set with a search index instead of a reload per keystroke), 1.2.1 (staging thousands of files no longer runs into TIME_OUT: the stage page resolves the selected files with hashed indexes in `ZCL_ABAPGIT_ORTEC_STAGE_SELECT` instead of scanning the complete status per file), 1.3.0 (Agent API 1.1.0: endpoints to delete and rename branches and to list, create and delete tags, with checks against deleting the default or active branch and an optional expected SHA-1; personal branches of SAP users are moved along on rename and forced delete), 1.3.1 (Agent API 1.2.0: a git remote that answers 403 or 302 is reported as `git_forbidden` or `git_redirected` instead of as rejected credentials) |
