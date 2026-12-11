# ORTEC abapGit extensions: user manual

This manual is for ABAP developers and administrators who use the ORTEC fork of abapGit with large repositories. It
describes what each ORTEC extension does, when to use it, how to switch it on and off, and what to watch out for.
Everything else in abapGit works as described in the community documentation at <https://docs.abapgit.org>.

The manual describes release line `ortec/release/1.134.x`, ORTEC version 1.1.0 (`1.134.0+ortec.1.1.0`). For the
overview, requirements and installation see the [README](../../README.md); for branches, tags and version numbers see
[ORTEC_VERSIONING.md](../../ORTEC_VERSIONING.md).

## Contents

1. [Quick reference](#1-quick-reference)
2. [Checking the installed version](#2-checking-the-installed-version)
3. [Persistent Git object cache](#3-persistent-git-object-cache)
4. [Adaptive batch serialization](#4-adaptive-batch-serialization)
5. [Stage page](#5-stage-page)
6. [Patch page](#6-patch-page)
7. [Commit messages with transport and task references](#7-commit-messages-with-transport-and-task-references)
8. [Branch picker](#8-branch-picker)
9. [User-specific branches](#9-user-specific-branches)
10. [Cache administration](#10-cache-administration)
11. [Agent API and MCP server](#11-agent-api-and-mcp-server)
12. [Updating abapGit itself](#12-updating-abapgit-itself)
13. [Troubleshooting and watch-outs](#13-troubleshooting-and-watch-outs)

## 1. Quick reference

| Feature | Default | Where to switch | Applies to |
|---|---|---|---|
| Persistent Git object cache | off | Repo Settings > Repository > ORTEC > "Use Persistent Git Object Cache" | the repository (remote URL), all users |
| Adaptive batch serialization, incl. prefetch and the BRF+/Smart Form result caches | off | Repo Settings > Repository > ORTEC > "Use Adaptive Batch Serialization" | the repository (remote URL), all users |
| Serialization statistics | off | Repo Settings > Repository > ORTEC > "Collect Serialization Statistics" | the repository, only for you |
| User-specific branch | off | Settings > Personal > Startup > "Use User-specific Branch" | you, all repositories |
| Stage page list (paging, filters, Transport column) | always on | page size: "Files per page" on the stage page (default 200) | everybody |
| Patch page navigation sidebar | always on | - | everybody |
| Commit message proposals and transport/task references | always on | - | everybody |
| Branch picker | always on | - | everybody |
| Bulk existence checks (TABL, DTEL, CLAS, INTF) | always on | - | everybody |
| Clear the Git object cache of a repository | - | Repo Settings > Repository > "Clear ORTEC Cache", or report `ZABAPGIT_ORTEC_CACHE_ADMIN` | the repository, all users |
| Clear the BRF+/Smart Form result caches | - | report `ZABAPGIT_ORTEC_CACHE_ADMIN` | the whole client |
| Agent API | active when the SICF node is active | transaction `SICF`, node `/sap/bc/zabapgit_api` | everybody with access to `ZABAPGIT` |

All ORTEC settings are stored in the abapGit table `ZABAPGIT` (type `ORTEC`), the caches in the `ZAOG_*` tables. Both are
client-specific and are not transported: set them up in every system and client where you need them.

## 2. Checking the installed version

The footer of every abapGit page shows the installed version as `<upstream version>+ortec.<ORTEC version>`. The
upstream part is the community release the fork is based on; the ORTEC part is the version of the extensions.

![Repository list with the ORTEC version 1.134.0+ortec.1.1.0 in the footer](images/repo-list.png)

*Repository list. The footer shows `1.134.0+ortec.1.1.0`. (Remote URLs are blurred in all screenshots.)*

Note: the Debug Info page (Utilities > Debug Info) shows only the upstream version (`1.134.0`). Use the footer to see the
ORTEC version.

## 3. Persistent Git object cache

**What it is.** Standard abapGit downloads and unpacks the complete branch for most operations. With the cache switched
on, abapGit stores the Git objects (commits, trees, blobs) of the repository in database tables and keeps an index of
the files of each commit. Later operations transfer only the missing objects and read files from the cache.

**When to use it.** For repositories with many thousands of files, where a refresh, the stage page or a diff takes long
or fails because of memory or time limits. For small repositories it brings little.

**What it changes:**

- Refresh, pull, stage, diff and patch fetch only objects that are not cached yet (Git have/want negotiation).
- A branch that is not cached yet ("cold") is first fetched as a commit/tree graph without file contents (partial clone,
  `filter blob:none`); then the file contents of the branch tip are fetched in bounded batches.
- "Stage > My Changes", "Stage > By Transport" and filtered diffs resolve only the files they need from the cache.
- Push builds the new tree from the cached parent tree.
- If a tree or blob is missing during a pull, the cached history of the repository is invalidated and the pull is
  retried once.

**How to switch it on or off.** Open the repository, then Repo Settings > Repository. At the end of the page, in section
"ORTEC", tick or untick "Use Persistent Git Object Cache" and choose "Save Settings".

![Repository settings with the ORTEC section](images/repo-settings-ortec.png)

*Repo Settings > Repository: the ORTEC section with the three repository switches and the "Clear ORTEC Cache" button.*

**Scope.** The setting belongs to the remote URL of the repository and applies to all users in the client. The cached
data is also stored per remote URL (the repository key is derived from the URL).

**Watch-outs:**

- The first operation after switching the cache on fills it and takes longer than a normal refresh.
- The cache needs database space. Report `ZABAPGIT_ORTEC_CACHE_ADMIN` shows the size per repository
  (see [Cache administration](#10-cache-administration)).
- If you suspect wrong results (a file shown as changed that is not, or an error about a missing tree or blob that does
  not go away), clear the cache of the repository and refresh. Switching the cache off returns to the standard code path,
  which is useful to compare results.

## 4. Adaptive batch serialization

**What it is.** To compare the system with Git, abapGit serializes every object of the package. Standard abapGit does
this object by object, in parallel if possible. With adaptive batch serialization the objects are grouped into bounded
batches; each batch is serialized by an RFC worker (function module `Z_ABAPGIT_ORTEC_SER_BATCH`). A cost model plans the
batches from the measured run times. During a batch run:

- metadata and texts of DOMA, DTEL, CLAS/INTF (including long texts), MSAG, TABL, PROG and FUGR objects are read in bulk
  for the whole batch (prefetch);
- large BSP applications (WAPA) get a bounded raw prefetch and are serialized as a batch of their own;
- unchanged BRF+ applications (FDT0) and Smart Forms (SSFO) are taken from a result cache. The cache key is a hash over
  the object's source data, so any change of the object produces a new entry.

A batch that fails is split and retried; objects that cannot be batched use the standard path. If the run does not
complete, the whole result is discarded and an error is shown; there is no partial result.

**When to use it.** For repositories with many objects where the status calculation (repository view, stage page) is
slow. It needs parallel processing: when parallel processing is not possible or is disabled in the personal settings,
the standard path is used.

**How to switch it on or off.** Repo Settings > Repository > ORTEC > "Use Adaptive Batch Serialization", then "Save
Settings". The setting applies to all users of the repository.

**Serialization statistics.** "Collect Serialization Statistics" (same section) shows, after each batch run, a report
with the number of objects, total, average and maximum run time, the 20 slowest objects and the totals per object type.
This setting is stored for you only. Use it to find objects that slow down the run.

**Always active, independent of the switches:**

- Bulk existence checks for TABL, DTEL, CLAS and INTF objects.
- Up to 50 parallel processes (community abapGit: 32).
- Timeout avoidance: long serialization runs reset the dialog time-out regularly.

**Watch-outs:**

- Batch serialization uses dialog work processes through RFC. Users need RFC authorization for function groups
  `ZABAPGIT_PARALLEL` and `ZABAPGIT_ORTEC_SERIAL`, and the system needs free dialog work processes.
- The Smart Form cache keeps at most 5,000 entries or 5 GB and removes the least recently used entries beyond that.
  The BRF+ cache does not store single results above 50 MB. Both caches are client-wide, not per repository.
- To compare with the standard result, switch the setting off and refresh.

## 5. Stage page

The ORTEC stage page replaces the file list of the standard stage page. It is always active.

![Stage page with one file marked to add](images/stage.png)

*Stage page of the abapGit repository. One file is marked "add": the toolbar shows "Patch Selected (1)" and the list
shows "Commit Selected (1)". The "Changed by" column has the "me" filter.*

**List and paging.** The list shows "Showing x-y of n files" and the buttons First, Prev, Next and Last. Click the page
number to jump to a page or to search a file by name.

"Files per page" sets the page size: 100, 200, 500, 1000, "All", "List Size" (the personal setting
Settings > Personal > User Interface > "List Size"; 0 there means all files) or "Custom..." for any other number.
Without a choice the page shows 200 files. The choice is stored per user and applies to all repositories. "All" can
take long for repositories with many thousands of changed files.

**Filters.**

- "Filter Objects" filters the list by object name, user or transport.
- "Transport" shows "All files", only the files "With transport" (locked in a transport request) or only the files
  "Without transport".
- "Changed by (me)": the "me" link filters the list to the files you changed; click it again to remove the filter. It is
  also available in the command palette.
- Stage > My Changes and Stage > By Transport open the stage page already narrowed to your changes or to selected
  transports. In the "By Transport" popup, your open tasks are preselected.

**Columns.** "Changed by" shows the last user who changed the object; click it to display the user. "Transport" shows
the transport request of the object; click it to display the request.

**Commands.** Mark files with add, ignore, remove or reset as in standard abapGit. As soon as files are marked:

- "Commit Selected (n)" opens the commit page for the marked files;
- "Patch Selected (n)" in the toolbar opens the patch page for the files marked "add" (without a selection the button
  is "Patch All").

**Watch-outs.** The page keeps the file list, users and transports of one load in memory. After changes in another
session, use "Refresh" on the stage page.

## 6. Patch page

The patch page lets you commit single changed lines or blocks of a file. The ORTEC version adds a navigation sidebar.

![Patch page with the navigation sidebar](images/patch.png)

*Patch page: the sidebar lists the files and their changed blocks with the number of added and removed lines.*

- "Files (n)" lists all files of the patch; the filter field narrows the list.
- Each file can be expanded to its changed blocks ("CLASS ... => METHOD ..."). Click a file or block to jump to it.
- "Prev" and "Next" jump to the previous or next change (Ctrl+Up, Ctrl+Down).
- The sidebar can be resized by dragging its edge.

## 7. Commit messages with transport and task references

When you open the commit page, abapGit proposes the commit fields from the transport tasks of the staged objects:

- **Comment**: the short text of your newest open task that contains a staged object (if there is none, of your newest
  released task; if there is none either, of the task of another user that locks a staged object). If the comment field already has a text, it
  is kept behind the proposal: `<task text> - <your text>`.
- **Body**: the documentation of the tasks.
- **Committer name and e-mail**: from your user master record, if they are empty.

When you commit, abapGit appends the transport requests and tasks of the staged objects to the comment:

| Staged objects | Suffix |
|---|---|
| with requests and tasks | ` (<request 1>, <request 2> // <task 1>, <task 2> )` |
| with requests only | ` (<request 1>, <request 2>)` |
| without any reference (e.g. local objects) | ` (No Task/Transport Reference)` |

The reference of an object is found in this order: the request or task that locks the object; an open task or request of
yours that contains it; a task or request of yours that contains it and was released within the last 7 days.

**Watch-outs.** Commits that contain only files without an object (e.g. `.abapgit.xml`) get no suffix. Edit the comment
before you commit if you want a different text; the suffix is still appended.

## 8. Branch picker

Branch > Switch, the branch selection when you create an online repository, and the branch field of the remote settings
open the ORTEC branch picker.

![Branch picker](images/branch-picker.png)

*Branch picker: the current branch with its commit and date, branches grouped by prefix, filter and sort order.*

- Type in "Filter branches..." to search; choose the sort order (last changed, name).
- Branches are grouped: Current, Default / Stable (e.g. main, master, develop), Development (`development/*`), Features,
  Bug Fixes, Hot Fixes, Releases, Other.
- "+ Create New Branch" creates a branch; "Back" closes the picker without a change.
- Selecting a branch switches the repository to it immediately (or to your user-specific branch, see the next chapter).

## 9. User-specific branches

**What it is.** Normally a repository has one branch for all users. With "Use User-specific Branch" every user can work
against their own branch of the same repository: switching the branch changes only your own branch, other users keep
theirs or the repository's branch.

![Personal settings with "Use User-specific Branch"](images/personal-settings.png)

*Settings > Personal > Startup: "Use User-specific Branch".*

**How to switch it on or off.** Settings > Personal > Startup > "Use User-specific Branch", then "Save Settings".

**What it changes.**

- The repository list, the repository view and all Git operations use your branch. If you have not selected a branch
  yet, the repository's branch is used.
- Branch > Switch stores your branch only; the repository's branch stays unchanged.

**Watch-outs:**

- The objects in the SAP system are shared. A pull overwrites the objects for all users, whatever branch they work on.
  The pull dialog shows the warning "Overwriting objects will affect ALL USERS in the system and is not branch specific!".
- To change the branch of the repository itself (for all users without a branch of their own): untick the setting,
  switch the branch, and tick the setting again.

## 10. Cache administration

### Clear ORTEC Cache (repository settings)

Repo Settings > Repository > "Clear ORTEC Cache" deletes all cached Git data of this repository (all users). There is no
confirmation popup. The cache is filled again with the next operation, which then takes as long as the first one after
switching the cache on.

### Report ZABAPGIT_ORTEC_CACHE_ADMIN

Start the report in `SE38` or `SA38`. It needs the authorization for debugging with change (object `S_DEVELOP`, object
type `DEBUG`, activity 02).

![Selection screen of ZABAPGIT_ORTEC_CACHE_ADMIN](images/cache-admin.png)

*Selection screen of the cache admin report.*

- **Repository Keys**: the cache keys of the repositories. The value help (F4) lists the cached repositories with branch
  and remote URL; you can select several.
- **Execute without any checkbox**: shows an overview per repository and branch: current and fetched commit, time of the
  last fetch, number and size of cached objects, index entries, packs, commits and open fetch sessions. Nothing is changed.
- **Clear Git Repository Cache**: deletes all cached Git data of the entered repository keys, after a confirmation.
- **Clear BRF+ Ser. Cache**: deletes all entries of the BRF+ and of the Smart Form result cache of the client, after a
  confirmation.
- **Clear SmartForm Ser. Cache**: removes the least recently used Smart Form cache entries above 5,000 entries or 5 GB,
  without a confirmation.

## 11. Agent API and MCP server

The Agent API lets AI agents and scripts work with abapGit the way a developer does on the stage page: list
repositories, read status and diffs, stage whole files or single hunks and lines, and commit. It consists of REST
services in package `$ABAPGIT_ORTEC_MCP`, exposed through the SICF node `/sap/bc/zabapgit_api/v1`. Every call runs as the
calling SAP user; the user needs the authorization to start transaction `ZABAPGIT`.

The MCP server `@ortec/abapgit-mcp` connects MCP clients such as Claude Code or GitHub Copilot to the Agent API. It is
published to the npm feed `abapgit.sap.npm` of the Azure DevOps project abapGit.

- API design, endpoints and security: [agent-api/01-abapgit-rest-api-design.md](agent-api/01-abapgit-rest-api-design.md)
- MCP server setup and usage: repository [abapgit-mcp](https://dev.azure.com/ORTEC-SAP/abapGit/_git/abapgit-mcp)

**Watch-outs.** Check in `SICF` that the node `/sap/bc/zabapgit_api` is active. abapGit has no authorization per
repository, and the API adds none: read-only modes and repository allow-lists are enforced by the MCP server.

## 12. Updating abapGit itself

The ORTEC version is installed and updated as the developer version in package `$ABAPGIT`, by pulling the release branch
(currently `ortec/release/1.134.x`). abapGit then updates itself, which needs care:

1. Make sure no fixes were made directly in the system that are not committed: the pull overwrites them.
2. Use a separate standalone abapGit report for the update (for example a copy of the community standalone version in
   `$TMP`), not transaction `ZABAPGIT`.
3. In the personal settings, tick "Disable Parallel Processing" (section System Resources).
4. Pull the release branch into `$ABAPGIT`. Log on in English.
5. Untick "Disable Parallel Processing" again and check the footer for the new version.

Why: a pull first deletes the objects that were removed from the branch and only then asks about overwriting changed
objects. If the pull stops at that point, the developer version can be left incomplete and no longer start. The
standalone report is not affected and can repeat the pull; sequential processing makes the run deterministic.

## 13. Troubleshooting and watch-outs

**General**

- *abapGit refuses to pull because of the language.* Log on in English; the repository's main language is English.
- *Settings are missing in another system or client.* ORTEC settings and caches are client-specific and not transported.
  The `$ABAPGIT*` packages are local packages.
- *Pulling with "Use User-specific Branch".* A pull changes the objects for all users, not only on your branch.

**Git object cache**

- *The first refresh after switching the cache on is slow.* Expected: the cache is being filled.
- *An error about a missing tree or blob, or a file shown as changed that is not.* abapGit retries a pull once
  automatically. If the problem stays, use "Clear ORTEC Cache" and refresh. To compare with the standard behavior, switch
  the cache off.
- *The database grows.* Check the sizes with `ZABAPGIT_ORTEC_CACHE_ADMIN` and clear the caches of repositories you no
  longer use.

**Serialization**

- *The batch run fails with an error.* The run is discarded completely. Check that parallel processing is not disabled
  in the personal settings, that free dialog work processes are available and that you have RFC authorization for
  `ZABAPGIT_PARALLEL` and `ZABAPGIT_ORTEC_SERIAL`. Switch "Use Adaptive Batch Serialization" off to continue with the
  standard path.
- *A BRF+ application or Smart Form shows an unexpected difference.* Clear the result caches with
  `ZABAPGIT_ORTEC_CACHE_ADMIN` ("Clear BRF+ Ser. Cache" clears both) and refresh.
- *Which objects are slow?* Switch on "Collect Serialization Statistics" for the repository.

**Stage and commit**

- *The stage page shows old data.* Use "Refresh" on the stage page; it reloads files, users and transports.
- *The commit comment ends with "(No Task/Transport Reference)".* None of the staged objects is in a request or task of
  yours (for example objects in local `$` packages). Expected.

**Updating abapGit**

- *After an update, transaction `ZABAPGIT` dumps or objects are missing.* Pull the release branch again with a standalone
  abapGit report and parallel processing disabled (see [Updating abapGit itself](#12-updating-abapgit-itself)).

**Release differences**

- The fork runs on SAP_BASIS 7.56 (SAP S/4HANA 2021) and on SAP S/4HANA 2023. If you change ORTEC code, develop on
  7.56 and activate the change there: some statements that are valid on newer releases (e.g. range conditions on sorted
  secondary keys, `CORRESPONDING ... MAPPING ... DEFAULT`) only fail at activation on 7.56, not in the syntax check.
