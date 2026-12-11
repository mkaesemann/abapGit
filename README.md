# abapGit - ORTEC fork

abapGit is a Git client for ABAP, written in ABAP. It serializes ABAP development objects into a readable file format and
pushes and pulls them to and from any Git server.

This repository is the ORTEC fork of [abapGit](https://github.com/abapGit/abapGit). It contains the complete community
abapGit plus the ORTEC extensions, which make abapGit usable for very large repositories (the ORTEC for SAP S/4HANA
add-on has more than 45,000 objects). The community code stays as it is; the extensions live in separate packages and are
reached through small hooks (see [Architecture](#architecture-minimal-hooks)).

- User manual of the ORTEC extensions: [docs/ortec/manual.md](docs/ortec/manual.md)
- Branches, tags and version numbers: [ORTEC_VERSIONING.md](ORTEC_VERSIONING.md)
- Agent API (REST services for AI agents): [docs/ortec/agent-api/01-abapgit-rest-api-design.md](docs/ortec/agent-api/01-abapgit-rest-api-design.md)
- MCP server for the Agent API: repository [abapgit-mcp](https://dev.azure.com/ORTEC-SAP/abapGit/_git/abapgit-mcp)
- Measured and planned performance work: [ORTEC_PERFORMANCE_BACKLOG.md](ORTEC_PERFORMANCE_BACKLOG.md)

## Contents

- [About abapGit](#about-abapgit)
- [ORTEC extensions](#ortec-extensions)
- [Requirements and compatibility](#requirements-and-compatibility)
- [Installing and updating the ORTEC version](#installing-and-updating-the-ortec-version)
- [Architecture: minimal hooks](#architecture-minimal-hooks)
- [Documentation](#documentation)
- [Contributing, security and license](#contributing-security-and-license)
- [Credits and references](#credits-and-references)

## About abapGit

abapGit works with Git servers over HTTPS, for example GitHub, GitLab, Bitbucket and Azure DevOps. It supports online
repositories (connected to a remote Git server) and offline repositories (ZIP files), and it serializes a wide range of
ABAP object types (classes, interfaces, programs, function groups, DDIC objects, CDS views, and many more; the complete
list is on the abapGit Debug Info page).

abapGit is available in two editions:

| Edition | Content | Started with |
|---|---|---|
| Standalone version | One large report with all the code, for users | `SE38`, e.g. report `ZABAPGIT_STANDALONE` |
| Developer version | All abapGit objects in package `$ABAPGIT`, for contributors; supports parallel processing | Transaction `ZABAPGIT` |

The ORTEC extensions exist only in the developer version, because they consist of separate objects and database tables.

Design goals of the community project: easy installation, easy upgrade, small system footprint, code readable in the Git
repository.

## ORTEC extensions

Standard abapGit reads the complete remote repository and serializes every object of the package for most operations.
With 45,000+ objects this takes too long and can exceed memory, database statement and dialog time limits. The ORTEC
extensions keep the standard behavior as the fallback and add faster paths around it. Most of them are switched on per
repository; with the switches off, abapGit behaves like the community version.

### Git transfer and the persistent Git object cache

- **Persistent Git object cache** (repository setting "Use Persistent Git Object Cache", default off): commits, trees and
  blobs are stored in database tables (`ZAOG_*`). Later fetches only transfer what is missing (Git have/want negotiation),
  and stage, diff and patch do not need to download and unpack the whole repository again.
- **Cold branches**: a branch that is not cached yet is fetched as a commit/tree graph without file contents (Git partial
  clone, `filter blob:none`); then only the blobs of the branch tip are fetched in bounded batches.
- **Streaming pack decoder** with delta resolution, a byte-budgeted delta-base cache, kernel-based decompression and a
  slower pure-ABAP fallback; corrupt or truncated packs raise an error instead of a dump.
- **Filtered object index**: "Stage > My Changes", "Stage > By Transport" and filtered diffs resolve only the files they
  need from the cache instead of walking the complete tree.
- **Push** builds the new tree from the cached parent tree, and the next status check does not walk all files again.
- **Self-healing**: if a tree or blob is missing during a pull, the cached history is invalidated and the pull is
  retried once.
- **Administration**: "Clear ORTEC Cache" in the repository settings and report `ZABAPGIT_ORTEC_CACHE_ADMIN` (overview
  of cache sizes per repository, manual clearing).

### Serialization

- **Adaptive batch serialization** (repository setting "Use Adaptive Batch Serialization", default off): objects are
  serialized in bounded batches by parallel RFC workers (function group `ZABAPGIT_ORTEC_SERIAL`). A cost model plans the
  batches; failed batches are split and retried, then fall back to the standard path.
- **Prefetch providers** (during batch runs): metadata and texts of DOMA, DTEL, CLAS/INTF (including long texts), MSAG,
  TABL, PROG and FUGR objects are read in bulk for a whole batch instead of object by object; large BSP applications
  (WAPA) get a bounded raw prefetch.
- **Serialization result caches** for BRF+ applications (FDT0) and Smart Forms (SSFO), used during batch runs: an
  unchanged object is not serialized again. The cache key is a hash over the object's source data, so a change
  invalidates the entry.
- **Bulk existence checks** for TABL, DTEL, CLAS and INTF (always active), and a cap of 50 parallel processes
  (community abapGit: 32).
- **Serialization statistics** (repository setting "Collect Serialization Statistics"): after a batch run, a report of
  the slowest objects and the time per object type.
- Faster SHA1 calculation and zlib decoding, timeout avoidance for long serialization runs.

### Stage, patch, diff and commit

- **Stage page**: paged file list with filter by object, user or transport, a "Transport" column, a "Changed by (me)"
  filter (also in the command palette), and "Patch Selected (n)" for the files marked to add.
- **Patch page**: file and block navigation sidebar with "Prev"/"Next" change buttons (Ctrl+Up/Ctrl+Down).
- **Commit messages**: the commit page proposes the comment and body from the texts and documentation of your transport
  tasks, and the committer from your user master record. On commit, the transport requests and tasks of the staged objects
  are appended to the comment, e.g. `Fix rounding (<request> // <task> )`; objects without a reference get
  `(No Task/Transport Reference)`.
- **Stage by Transport**: the selection popup preselects your open tasks.

### Branches

- **Branch picker**: a searchable branch list grouped by Git flow prefixes (default/stable, development, features,
  bug fixes, hot fixes, releases) with commit and date, used for switching branches, creating repositories and changing the
  remote.
- **User-specific branches** (personal setting "Use User-specific Branch"): every developer can work against their own
  branch of a shared repository. The objects in the system are still shared by all users.

### Agent API and MCP server

- **Agent API**: REST services in package `$ABAPGIT_ORTEC_MCP`, exposed through the SICF node `/sap/bc/zabapgit_api/v1`.
  AI agents (or scripts) can list repositories, read status and diffs, stage whole files or single hunks and lines, and
  commit, with the same logic as the abapGit UI. Design: [docs/ortec/agent-api](docs/ortec/agent-api/01-abapgit-rest-api-design.md).
- **MCP server** `@ortec/abapgit-mcp` (repository [abapgit-mcp](https://dev.azure.com/ORTEC-SAP/abapGit/_git/abapgit-mcp),
  published to the npm feed `abapgit.sap.npm` of the Azure DevOps project abapGit) connects MCP clients such as Claude Code
  or GitHub Copilot to the Agent API.

### Version display

The footer of every abapGit page shows the upstream version plus the ORTEC version, e.g. `1.134.0+ortec.1.1.0`
(see [ORTEC_VERSIONING.md](ORTEC_VERSIONING.md)).

The user manual explains every feature, how to switch it on and off, and its limits:
[docs/ortec/manual.md](docs/ortec/manual.md).

## Requirements and compatibility

| | Community abapGit | ORTEC fork |
|---|---|---|
| SAP_BASIS release | 7.02 or higher | **7.56 or higher** |
| Tested on | many releases (see docs.abapgit.org) | SAP S/4HANA 2021 (SAP_BASIS 7.56) and SAP S/4HANA 2023 |
| Edition | standalone and developer version | developer version only |

The ORTEC code is written in current ABAP and ABAP SQL syntax and is not downported. It also enhances the SAP class
`CL_ABAP_UNGZIP_BINARY_STREAM` (enhancement `ZEI_ABAPGIT_UNGZIP_STREAM`) and uses ABAP SQL test doubles in its unit tests.
The repository's `abaplint.json` still declares the upstream syntax level v702; it applies to the community code only.

Further prerequisites:

- Log on in English: the repository's main language is English, and abapGit refuses to pull in another logon language.
- Parallel processing (and with it adaptive batch serialization) needs free dialog work processes and RFC authorization
  for the abapGit function groups `ZABAPGIT_PARALLEL` and `ZABAPGIT_ORTEC_SERIAL`.
- SSL setup for the Git server (STRUST), as for community abapGit.

## Installing and updating the ORTEC version

Releases are maintained on the branch `ortec/release/<upstream version>.x`, currently `ortec/release/1.134.x`, and tagged
`v<upstream>+ortec.<x.y.z>`. The full scheme is in [ORTEC_VERSIONING.md](ORTEC_VERSIONING.md).

**First installation**

1. Install the community standalone version (see the
   [installation guide](https://docs.abapgit.org/user-guide/getting-started/install.html)).
2. In the standalone version, create an online repository for this fork
   (`https://dev.azure.com/ORTEC-SAP/abapGit/_git/abapGit`) with package `$ABAPGIT` and branch
   `ortec/release/1.134.x`, and pull it.
3. Start transaction `ZABAPGIT` and check the footer: it shows `1.134.0+ortec.<x.y.z>`.

**Updating**

An update is a pull of the release branch into `$ABAPGIT`. abapGit then updates itself, which needs care:

- Use a separate standalone abapGit report for the update (for example a copy of the community standalone version in
  `$TMP`), not the developer version that is being replaced.
- Switch on "Disable Parallel Processing" in the personal settings for the update. A pull deletes objects that were
  removed from the branch before it asks about overwriting changed objects; if the pull then stops, the developer version
  can be left broken. With the standalone report and sequential processing you can repeat the pull until it completes.
- A pull overwrites local changes. Commit fixes that were made directly in the system before you pull.
- Switch parallel processing on again afterwards.

## Architecture: minimal hooks

The ORTEC code lives in its own packages:

| Package | Folder | Content |
|---|---|---|
| `$ABAPGIT_ORTEC` | `src/ortec/` | Version, ORTEC persistence, user branches, CTS integration |
| `$ABAPGIT_ORTEC_GIT` | `src/ortec/git/` | Object cache and index, pack decoding, fetch, porcelain, stage/patch UI, branch picker, cache admin |
| `$ABAPGIT_ORTEC_SERIAL` | `src/ortec/serial/` | Prefetch, bulk existence checks, WAPA |
| `$ABAPGIT_ORTEC_SERIAL_CORE` | `src/ortec/serial/core/` | Batch planner, cost model, orchestrator, FDT0/SSFO caches |
| `$ABAPGIT_ORTEC_SERIAL_RFC` | `src/ortec/serial/rfc/` | RFC worker for batch serialization |
| `$ABAPGIT_ORTEC_MCP` | `src/ortec/mcp/` | Agent API |

New ORTEC objects are named `ZCL_ABAPGIT_ORTEC_*` and `ZAOG_*`. Community code outside `src/ortec` only gets small hooks
that call into the ORTEC classes, typically guarded by a switch:

```abap
IF zcl_abapgit_ortec_git_switch=>is_active_for_repo( iv_url ) = abap_true.
  rs_result = zcl_abapgit_ortec_porcelain=>pull_by_branch( ... ).
  RETURN.
ENDIF.
```

Where standard behavior has to change, the standard code is copied into an ORTEC class and changed there. This keeps
the differences to upstream small, so new upstream releases can be merged with few conflicts. To find all hooks, search
for `ortec` outside `src/ortec`.

## Documentation

ORTEC:

- [User manual of the ORTEC extensions](docs/ortec/manual.md)
- [Versioning, branches and tags](ORTEC_VERSIONING.md)
- [Agent API design](docs/ortec/agent-api/01-abapgit-rest-api-design.md)
- [MCP server](https://dev.azure.com/ORTEC-SAP/abapGit/_git/abapgit-mcp)
- [Performance backlog](ORTEC_PERFORMANCE_BACKLOG.md)

Community abapGit ([docs.abapgit.org](https://docs.abapgit.org)):

- [Installation](https://docs.abapgit.org/user-guide/getting-started/install.html)
- [Upgrading](https://docs.abapgit.org/user-guide/getting-started/upgrade.html)
- [SSL setup](https://docs.abapgit.org/user-guide/setup/ssl-setup.html)
- [Projects using abapGit](https://docs.abapgit.org/other-where-used.html) and [dotabap.org](https://dotabap.org)

## Contributing, security and license

- Changes to the community code belong upstream: [abapGit/abapGit](https://github.com/abapGit/abapGit), contribution
  guidelines in [CONTRIBUTING.md](CONTRIBUTING.md), issues at <https://github.com/abapGit/abapGit/issues>.
- Changes to the ORTEC extensions: follow [ORTEC_VERSIONING.md](ORTEC_VERSIONING.md) (work branches
  `ortec/feature|fix/<upstream>.x/<topic>`, version bump in `ZCL_ABAPGIT_ORTEC_VERSION=>C_ORTEC_VERSION`) and keep hooks
  in community code minimal.
- Security issues in community abapGit: see [SECURITY.md](SECURITY.md).
- License: MIT, see [LICENSE](LICENSE).
- Code of conduct: [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).

## Credits and references

- Icons used in abapGit are created from the [Font Awesome](https://fontawesome.com/) free icon set
  ([CC-BY-4.0](LICENSES/CC-BY-4.0.txt)).
- [AJSON](https://github.com/sbcgua/ajson) and [String-Map](https://github.com/sbcgua/abap-string-map) are developed by
  Alexander Tsybulsky ([MIT](LICENSES/MIT.txt)).
- [AFF](https://github.com/SAP/abap-file-formats) formats are by SAP ([MIT](LICENSES/MIT.txt)).
