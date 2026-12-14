"! Types and constants of the ORTEC abapGit Agent API (REST, /sap/bc/zabapgit_api/v1).
"! Component names are the JSON keys (snake_case), see docs/ortec/agent-api, section 10.2.
INTERFACE zif_abapgit_ortec_mcp
  PUBLIC.

  CONSTANTS c_api_version TYPE string VALUE `1.2.0`.

  CONSTANTS:
    BEGIN OF c_scope,
      transport TYPE string VALUE `transport`,
      mine      TYPE string VALUE `mine`,
      objects   TYPE string VALUE `objects`,
      files     TYPE string VALUE `files`,
      all       TYPE string VALUE `all`,
    END OF c_scope.

  CONSTANTS:
    BEGIN OF c_change,
      added        TYPE string VALUE `added`,
      modified     TYPE string VALUE `modified`,
      deleted      TYPE string VALUE `deleted`,
      remote_ahead TYPE string VALUE `remote_ahead`,
      diverged     TYPE string VALUE `diverged`,
    END OF c_change.

  CONSTANTS:
    BEGIN OF c_skip,
      remote_ahead TYPE string VALUE `remote_ahead`,
      diverged     TYPE string VALUE `diverged`,
      unchanged    TYPE string VALUE `unchanged`,
    END OF c_skip.

  CONSTANTS:
    BEGIN OF c_branch_scope,
      user       TYPE string VALUE `user`,
      repository TYPE string VALUE `repository`,
    END OF c_branch_scope.

  CONSTANTS:
    BEGIN OF c_method,
      add TYPE c LENGTH 1 VALUE 'A',
      rm  TYPE c LENGTH 1 VALUE 'R',
    END OF c_method.

  CONSTANTS:
    BEGIN OF c_default,
      context   TYPE i VALUE 3,
      limit     TYPE i VALUE 500,
      max_bytes TYPE i VALUE 65536,
    END OF c_default.

  " ---------------------------------------------------------------- shared

  TYPES:
    BEGIN OF ty_object,
      type TYPE string,
      name TYPE string,
    END OF ty_object,
    ty_objects TYPE STANDARD TABLE OF ty_object WITH DEFAULT KEY.

  TYPES:
    BEGIN OF ty_file_ref,
      path     TYPE string,
      filename TYPE string,
    END OF ty_file_ref,
    ty_file_refs TYPE STANDARD TABLE OF ty_file_ref WITH DEFAULT KEY.

  TYPES:
    BEGIN OF ty_scope,
      type            TYPE string,
      transports      TYPE string_table,
      user            TYPE string,
      objects         TYPE ty_objects,
      files           TYPE ty_file_refs,
      allow_full_scan TYPE abap_bool,
    END OF ty_scope.

  TYPES ty_selection TYPE zcl_abapgit_ortec_mcp_diff=>ty_selection.

  TYPES:
    BEGIN OF ty_error_detail,
      path     TYPE string,
      filename TYPE string,
      reason   TYPE string,
    END OF ty_error_detail,
    ty_error_details TYPE STANDARD TABLE OF ty_error_detail WITH DEFAULT KEY.

  TYPES:
    BEGIN OF ty_error_body,
      status  TYPE i,
      code    TYPE string,
      message TYPE string,
      details TYPE ty_error_details,
    END OF ty_error_body,
    BEGIN OF ty_error,
      error TYPE ty_error_body,
    END OF ty_error.

  " ---------------------------------------------------------------- requests

  TYPES:
    BEGIN OF ty_status_request,
      scope           TYPE ty_scope,
      offset          TYPE i,
      limit           TYPE i,
      with_changed_by TYPE abap_bool,
    END OF ty_status_request.

  TYPES:
    BEGIN OF ty_diff_request,
      scope     TYPE ty_scope,
      context   TYPE i,
      max_bytes TYPE i,
    END OF ty_diff_request.

  TYPES:
    BEGIN OF ty_stage_request,
      scope TYPE ty_scope,
      force TYPE abap_bool,
    END OF ty_stage_request.

  " context: the context size of the diff the hunk ids come from (default 3)
  TYPES:
    BEGIN OF ty_patch,
      path        TYPE string,
      filename    TYPE string,
      local_sha1  TYPE string,
      remote_sha1 TYPE string,
      context     TYPE i,
      hunks       TYPE zcl_abapgit_ortec_mcp_diff=>ty_hunk_ids,
      lines       TYPE string_table,
    END OF ty_patch,
    ty_patches TYPE STANDARD TABLE OF ty_patch WITH DEFAULT KEY,
    BEGIN OF ty_patch_request,
      patches TYPE ty_patches,
    END OF ty_patch_request.

  TYPES:
    BEGIN OF ty_unstage_request,
      files   TYPE ty_file_refs,
      objects TYPE ty_objects,
      all     TYPE abap_bool,
    END OF ty_unstage_request.

  TYPES:
    BEGIN OF ty_checkout_request,
      branch TYPE string,
      shared TYPE abap_bool,
    END OF ty_checkout_request.

  TYPES:
    BEGIN OF ty_branch_request,
      name      TYPE string,
      from_sha1 TYPE string,
      switch    TYPE abap_bool,
      shared    TYPE abap_bool,
    END OF ty_branch_request.

  " expected_sha1: commit the branch must still point to; force: also delete a user-specific branch of SAP users
  TYPES:
    BEGIN OF ty_delete_branch_request,
      name          TYPE string,
      expected_sha1 TYPE string,
      force         TYPE abap_bool,
    END OF ty_delete_branch_request.

  TYPES:
    BEGIN OF ty_rename_branch_request,
      name          TYPE string,
      new_name      TYPE string,
      expected_sha1 TYPE string,
    END OF ty_rename_branch_request.

  " message given: annotated tag, else lightweight tag
  TYPES:
    BEGIN OF ty_tag_request,
      name         TYPE string,
      from_sha1    TYPE string,
      message      TYPE string,
      body         TYPE string,
      tagger_name  TYPE string,
      tagger_email TYPE string,
    END OF ty_tag_request.

  " expected_sha1: commit the tag must still point to
  TYPES:
    BEGIN OF ty_delete_tag_request,
      name          TYPE string,
      expected_sha1 TYPE string,
    END OF ty_delete_tag_request.

  TYPES:
    BEGIN OF ty_commit_request,
      message               TYPE string,
      body                  TYPE string,
      author_name           TYPE string,
      author_email          TYPE string,
      committer_name        TYPE string,
      committer_email       TYPE string,
      append_transport_refs TYPE abap_bool,
      dry_run               TYPE abap_bool,
    END OF ty_commit_request.

  " ---------------------------------------------------------------- responses

  TYPES:
    BEGIN OF ty_info,
      api_version        TYPE string,
      abapgit_version    TYPE string,
      system_id          TYPE string,
      client             TYPE string,
      user               TYPE string,
      language           TYPE string,
      user_branch_active TYPE abap_bool,
    END OF ty_info.

  TYPES:
    BEGIN OF ty_repo,
      key             TYPE string,
      name            TYPE string,
      package         TYPE string,
      url             TYPE string,
      offline         TYPE abap_bool,
      branch          TYPE string,
      branch_scope    TYPE string,
      selected_commit TYPE string,
      switched_origin TYPE abap_bool,
      index_count     TYPE i,
      head_sha1       TYPE string,
    END OF ty_repo,
    ty_repos TYPE STANDARD TABLE OF ty_repo WITH DEFAULT KEY,
    BEGIN OF ty_repos_response,
      repos TYPE ty_repos,
    END OF ty_repos_response.

  TYPES:
    BEGIN OF ty_branch,
      name         TYPE string,
      display_name TYPE string,
      sha1         TYPE string,
      is_head      TYPE abap_bool,
      is_current   TYPE abap_bool,
    END OF ty_branch,
    ty_branches TYPE STANDARD TABLE OF ty_branch WITH DEFAULT KEY,
    BEGIN OF ty_branches_response,
      current  TYPE string,
      branches TYPE ty_branches,
    END OF ty_branches_response.

  TYPES:
    BEGIN OF ty_checkout_response,
      branch            TYPE string,
      branch_scope      TYPE string,
      stale_index_count TYPE i,
    END OF ty_checkout_response.

  TYPES:
    BEGIN OF ty_branch_response,
      branch       TYPE string,
      sha1         TYPE string,
      switched     TYPE abap_bool,
      branch_scope TYPE string,
    END OF ty_branch_response.

  TYPES:
    BEGIN OF ty_delete_branch_response,
      branch                TYPE string,
      sha1                  TYPE string,
      cleared_user_branches TYPE i,
    END OF ty_delete_branch_response.

  TYPES:
    BEGIN OF ty_rename_branch_response,
      old_branch          TYPE string,
      branch              TYPE string,
      sha1                TYPE string,
      shared_switched     TYPE abap_bool,
      moved_user_branches TYPE i,
    END OF ty_rename_branch_response.

  " sha1: the commit; tag_sha1: the tag object of an annotated tag
  TYPES:
    BEGIN OF ty_tag,
      name         TYPE string,
      display_name TYPE string,
      sha1         TYPE string,
      tag_sha1     TYPE string,
      annotated    TYPE abap_bool,
    END OF ty_tag,
    ty_tags TYPE STANDARD TABLE OF ty_tag WITH DEFAULT KEY,
    BEGIN OF ty_tags_response,
      tags TYPE ty_tags,
    END OF ty_tags_response.

  TYPES:
    BEGIN OF ty_tag_response,
      tag       TYPE string,
      sha1      TYPE string,
      annotated TYPE abap_bool,
    END OF ty_tag_response.

  TYPES:
    BEGIN OF ty_delete_tag_response,
      tag  TYPE string,
      sha1 TYPE string,
    END OF ty_delete_tag_response.

  TYPES:
    BEGIN OF ty_task,
      trkorr       TYPE string,
      text         TYPE string,
      owner        TYPE string,
      status       TYPE string,
      type         TYPE string,
      object_count TYPE i,
    END OF ty_task,
    ty_tasks TYPE STANDARD TABLE OF ty_task WITH DEFAULT KEY,
    BEGIN OF ty_transport,
      trkorr       TYPE string,
      text         TYPE string,
      owner        TYPE string,
      status       TYPE string,
      type         TYPE string,
      object_count TYPE i,
      tasks        TYPE ty_tasks,
    END OF ty_transport,
    ty_transports TYPE STANDARD TABLE OF ty_transport WITH DEFAULT KEY,
    BEGIN OF ty_transports_response,
      user     TYPE string,
      requests TYPE ty_transports,
    END OF ty_transports_response.

  TYPES:
    BEGIN OF ty_file_index,
      staged   TYPE abap_bool,
      method   TYPE string,
      patched  TYPE abap_bool,
      outdated TYPE abap_bool,
    END OF ty_file_index.

  TYPES:
    BEGIN OF ty_status_file,
      path         TYPE string,
      filename     TYPE string,
      obj_type     TYPE string,
      obj_name     TYPE string,
      package      TYPE string,
      lstate       TYPE string,
      rstate       TYPE string,
      change       TYPE string,
      newline_only TYPE abap_bool,
      changed_by   TYPE string,
      transport    TYPE string,
      local_sha1   TYPE string,
      remote_sha1  TYPE string,
      index        TYPE ty_file_index,
    END OF ty_status_file,
    ty_status_files TYPE STANDARD TABLE OF ty_status_file WITH DEFAULT KEY.

  TYPES:
    BEGIN OF ty_summary,
      total        TYPE i,
      added        TYPE i,
      modified     TYPE i,
      deleted      TYPE i,
      remote_ahead TYPE i,
      diverged     TYPE i,
      staged       TYPE i,
    END OF ty_summary.

  TYPES:
    BEGIN OF ty_index_entry,
      path       TYPE string,
      filename   TYPE string,
      obj_type   TYPE string,
      obj_name   TYPE string,
      method     TYPE string,
      patched    TYPE abap_bool,
      selection  TYPE ty_selection,
      lstate     TYPE string,
      rstate     TYPE string,
      branch     TYPE string,
      base_sha1  TYPE string,
      local_sha1 TYPE string,
      data_sha1  TYPE string,
      staged_at  TYPE string,
      stale      TYPE abap_bool,
      unified    TYPE string,
      added      TYPE i,
      removed    TYPE i,
    END OF ty_index_entry,
    ty_index_entries TYPE STANDARD TABLE OF ty_index_entry WITH DEFAULT KEY.

  TYPES:
    BEGIN OF ty_status_response,
      branch  TYPE string,
      head    TYPE string,
      summary TYPE ty_summary,
      offset  TYPE i,
      limit   TYPE i,
      files   TYPE ty_status_files,
      index   TYPE ty_index_entries,
    END OF ty_status_response.

  TYPES:
    BEGIN OF ty_diff_hunk,
      id        TYPE i,
      header    TYPE string,
      old_start TYPE i,
      old_count TYPE i,
      new_start TYPE i,
      new_count TYPE i,
      added     TYPE i,
      removed   TYPE i,
    END OF ty_diff_hunk,
    ty_diff_hunks TYPE STANDARD TABLE OF ty_diff_hunk WITH DEFAULT KEY.

  TYPES:
    BEGIN OF ty_diff_file,
      path             TYPE string,
      filename         TYPE string,
      obj_type         TYPE string,
      obj_name         TYPE string,
      lstate           TYPE string,
      rstate           TYPE string,
      change           TYPE string,
      local_sha1       TYPE string,
      remote_sha1      TYPE string,
      binary           TYPE abap_bool,
      patchable        TYPE abap_bool,
      newline_only     TYPE abap_bool,
      added            TYPE i,
      removed          TYPE i,
      hunks            TYPE ty_diff_hunks,
      unified          TYPE string,
      omitted          TYPE abap_bool,
      staged_selection TYPE ty_selection,
    END OF ty_diff_file,
    ty_diff_files TYPE STANDARD TABLE OF ty_diff_file WITH DEFAULT KEY,
    BEGIN OF ty_diff_response,
      branch    TYPE string,
      head      TYPE string,
      context   TYPE i,
      truncated TYPE abap_bool,
      files     TYPE ty_diff_files,
    END OF ty_diff_response.

  TYPES:
    BEGIN OF ty_staged,
      path      TYPE string,
      filename  TYPE string,
      method    TYPE string,
      patched   TYPE abap_bool,
      added     TYPE i,
      removed   TYPE i,
      data_sha1 TYPE string,
    END OF ty_staged,
    ty_staged_tt TYPE STANDARD TABLE OF ty_staged WITH DEFAULT KEY,
    BEGIN OF ty_skipped,
      path     TYPE string,
      filename TYPE string,
      reason   TYPE string,
    END OF ty_skipped,
    ty_skipped_tt TYPE STANDARD TABLE OF ty_skipped WITH DEFAULT KEY,
    BEGIN OF ty_stage_response,
      staged  TYPE ty_staged_tt,
      skipped TYPE ty_skipped_tt,
    END OF ty_stage_response.

  TYPES:
    BEGIN OF ty_unstage_response,
      removed TYPE i,
    END OF ty_unstage_response.

  TYPES:
    BEGIN OF ty_index_response,
      branch  TYPE string,
      entries TYPE ty_index_entries,
    END OF ty_index_response.

  TYPES:
    BEGIN OF ty_proposal,
      message         TYPE string,
      body            TYPE string,
      committer_name  TYPE string,
      committer_email TYPE string,
    END OF ty_proposal.

  TYPES:
    BEGIN OF ty_committed_file,
      path      TYPE string,
      filename  TYPE string,
      method    TYPE string,
      data_sha1 TYPE string,
    END OF ty_committed_file,
    ty_committed_files TYPE STANDARD TABLE OF ty_committed_file WITH DEFAULT KEY,
    BEGIN OF ty_commit_response,
      dry_run           TYPE abap_bool,
      commit            TYPE string,
      branch            TYPE string,
      message           TYPE string,
      body              TYPE string,
      files             TYPE ty_committed_files,
      already_committed TYPE ty_file_refs,
      warnings          TYPE string_table,
    END OF ty_commit_response.

ENDINTERFACE.
