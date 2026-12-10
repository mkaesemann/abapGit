"! Pure decision rules of the abapGit Agent API (docs/ortec/agent-api, sections 6, 8, 10). No database access and no
"! abapGit state, so every rule is unit-tested in isolation.
CLASS zcl_abapgit_ortec_mcp_rules DEFINITION
  PUBLIC
  FINAL
  CREATE PUBLIC.

  PUBLIC SECTION.

    TYPES:
      BEGIN OF ty_stage_decision,
        "! A (add content) or R (remove); initial = skipped
        method TYPE zif_abapgit_definitions=>ty_method,
        "! remote_ahead, diverged or unchanged
        skip   TYPE string,
      END OF ty_stage_decision.

    CONSTANTS:
      BEGIN OF c_remote_check,
        ok                TYPE string VALUE `ok`,
        already_committed TYPE string VALUE `already_committed`,
        conflict          TYPE string VALUE `conflict`,
      END OF c_remote_check.

    TYPES:
      BEGIN OF ty_remote_check,
        result TYPE string,
        reason TYPE string,
      END OF ty_remote_check.

    CONSTANTS c_max_limit TYPE i VALUE 5000.

    "! Change kind of a status row: added, modified, deleted (local), remote_ahead, diverged; empty if unchanged
    CLASS-METHODS change_of
      IMPORTING
        !iv_lstate       TYPE zif_abapgit_git_definitions=>ty_item_state
        !iv_rstate       TYPE zif_abapgit_git_definitions=>ty_item_state
      RETURNING
        VALUE(rv_change) TYPE string.
    "! Whole-file staging of a status row (section 10.1, Stage)
    CLASS-METHODS stage_decision
      IMPORTING
        !iv_lstate         TYPE zif_abapgit_git_definitions=>ty_item_state
        !iv_rstate         TYPE zif_abapgit_git_definitions=>ty_item_state
        !iv_local_exists   TYPE abap_bool
        !iv_local_sha1     TYPE zif_abapgit_git_definitions=>ty_sha1
        !iv_remote_exists  TYPE abap_bool
        !iv_remote_sha1    TYPE zif_abapgit_git_definitions=>ty_sha1
        !iv_force          TYPE abap_bool
      RETURNING
        VALUE(rs_decision) TYPE ty_stage_decision.
    "! Commit check of an index entry against the current remote tree (section 8)
    CLASS-METHODS check_against_remote
      IMPORTING
        !iv_method        TYPE zif_abapgit_definitions=>ty_method
        !iv_base_sha1     TYPE zif_abapgit_git_definitions=>ty_sha1
        !iv_data_sha1     TYPE zif_abapgit_git_definitions=>ty_sha1
        !iv_remote_exists TYPE abap_bool
        !iv_remote_sha1   TYPE zif_abapgit_git_definitions=>ty_sha1
      RETURNING
        VALUE(rs_check)   TYPE ty_remote_check.
    "! abapGit message of rejected git credentials (headless path, section 5.3)
    CLASS-METHODS is_git_auth_error
      IMPORTING
        !iv_text       TYPE string
      RETURNING
        VALUE(rv_auth) TYPE abap_bool.
    "! The blobs differ only in the final newline (LF or CRLF)
    CLASS-METHODS is_newline_only
      IMPORTING
        !iv_local      TYPE xstring
        !iv_remote     TYPE xstring
      RETURNING
        VALUE(rv_only) TYPE abap_bool.
    "! Full branch name (refs/heads/...) as on the commit page; 400 bad_request for an empty or invalid name
    CLASS-METHODS normalize_branch
      IMPORTING
        !iv_name         TYPE string
      RETURNING
        VALUE(rv_branch) TYPE string
      RAISING
        zcx_abapgit_ortec_mcp.
    "! user or repository (section 6)
    CLASS-METHODS branch_scope
      IMPORTING
        !iv_user_branch_active TYPE abap_bool
      RETURNING
        VALUE(rv_scope)        TYPE string.
    "! 409 shared_branch_switch unless the switch stays user-specific or shared is set (section 6)
    CLASS-METHODS check_branch_switch
      IMPORTING
        !iv_user_branch_active TYPE abap_bool
        !iv_selected_commit    TYPE csequence
        !iv_shared             TYPE abap_bool
      RAISING
        zcx_abapgit_ortec_mcp.
    "! Subject line and body: CRLF becomes LF, a multi-line message moves its further lines into the body;
    "! 400 message_required for an empty subject
    CLASS-METHODS normalize_message
      IMPORTING
        !iv_message TYPE string
        !iv_body    TYPE string
      EXPORTING
        !ev_message TYPE string
        !ev_body    TYPE string
      RAISING
        zcx_abapgit_ortec_mcp.
    "! offset at least 0; limit 1 to c_max_limit, 0 = default
    CLASS-METHODS normalize_paging
      CHANGING
        !cv_offset TYPE i
        !cv_limit  TYPE i.
    "! 40 lowercase hex characters
    CLASS-METHODS is_sha1
      IMPORTING
        !iv_value     TYPE csequence
      RETURNING
        VALUE(rv_yes) TYPE abap_bool.

  PROTECTED SECTION.
  PRIVATE SECTION.

    CLASS-METHODS differs_by_newline
      IMPORTING
        !iv_long      TYPE xstring
        !iv_short     TYPE xstring
      RETURNING
        VALUE(rv_yes) TYPE abap_bool.
    CLASS-METHODS trim
      IMPORTING
        !iv_text       TYPE string
      RETURNING
        VALUE(rv_text) TYPE string.
ENDCLASS.



CLASS zcl_abapgit_ortec_mcp_rules IMPLEMENTATION.


  METHOD branch_scope.
    IF iv_user_branch_active = abap_true.
      rv_scope = zif_abapgit_ortec_mcp=>c_branch_scope-user.
    ELSE.
      rv_scope = zif_abapgit_ortec_mcp=>c_branch_scope-repository.
    ENDIF.
  ENDMETHOD.


  METHOD change_of.

    IF iv_lstate IS INITIAL AND iv_rstate IS INITIAL.
      RETURN.
    ELSEIF iv_lstate IS INITIAL.
      rv_change = zif_abapgit_ortec_mcp=>c_change-remote_ahead.
    ELSEIF iv_rstate IS NOT INITIAL.
      rv_change = zif_abapgit_ortec_mcp=>c_change-diverged.
    ELSE.
      CASE iv_lstate.
        WHEN zif_abapgit_definitions=>c_state-added.
          rv_change = zif_abapgit_ortec_mcp=>c_change-added.
        WHEN zif_abapgit_definitions=>c_state-deleted.
          rv_change = zif_abapgit_ortec_mcp=>c_change-deleted.
        WHEN OTHERS.
          rv_change = zif_abapgit_ortec_mcp=>c_change-modified.
      ENDCASE.
    ENDIF.

  ENDMETHOD.


  METHOD check_against_remote.

    CASE iv_method.
      WHEN zif_abapgit_definitions=>c_method-add.
        IF iv_remote_exists = abap_true AND iv_remote_sha1 = iv_data_sha1.
          rs_check-result = c_remote_check-already_committed.
        ELSEIF iv_base_sha1 IS INITIAL AND iv_remote_exists = abap_false.
          rs_check-result = c_remote_check-ok.
        ELSEIF iv_base_sha1 IS NOT INITIAL AND iv_remote_exists = abap_true AND iv_remote_sha1 = iv_base_sha1.
          rs_check-result = c_remote_check-ok.
        ELSEIF iv_base_sha1 IS INITIAL.
          rs_check-result = c_remote_check-conflict.
          rs_check-reason = `file was added in the repository after staging`.
        ELSEIF iv_remote_exists = abap_false.
          rs_check-result = c_remote_check-conflict.
          rs_check-reason = `file was deleted in the repository after staging`.
        ELSE.
          rs_check-result = c_remote_check-conflict.
          rs_check-reason = `file was changed in the repository after staging`.
        ENDIF.

      WHEN zif_abapgit_definitions=>c_method-rm.
        IF iv_remote_exists = abap_false.
          rs_check-result = c_remote_check-already_committed.
        ELSEIF iv_remote_sha1 = iv_base_sha1.
          rs_check-result = c_remote_check-ok.
        ELSE.
          rs_check-result = c_remote_check-conflict.
          rs_check-reason = `file was changed in the repository after staging`.
        ENDIF.

      WHEN OTHERS.
        rs_check-result = c_remote_check-conflict.
        rs_check-reason = |invalid index method "{ iv_method }"|.
    ENDCASE.

  ENDMETHOD.


  METHOD check_branch_switch.

    IF iv_shared = abap_true.
      RETURN.
    ENDIF.

    IF iv_selected_commit IS NOT INITIAL.
      zcx_abapgit_ortec_mcp=>raise(
        iv_status = 409
        iv_code   = `shared_branch_switch`
        iv_text   = |The repository is on commit { iv_selected_commit } for all users. | &&
                    |Set shared to true to clear it and switch the branch.| ).
    ENDIF.

    IF iv_user_branch_active = abap_false.
      zcx_abapgit_ortec_mcp=>raise(
        iv_status = 409
        iv_code   = `shared_branch_switch`
        iv_text   = `This switch changes the branch for all users of the repository (no user-specific branch). ` &&
                    `Set shared to true to confirm.` ).
    ENDIF.

  ENDMETHOD.


  METHOD differs_by_newline.

    DATA lv_short TYPE i.
    DATA lv_diff TYPE i.
    DATA lv_tail TYPE xstring.

    lv_short = xstrlen( iv_short ).
    lv_diff  = xstrlen( iv_long ) - lv_short.
    IF lv_diff < 1 OR lv_diff > 2.
      RETURN.
    ENDIF.

    lv_tail = iv_long+lv_short(lv_diff).
    IF ( lv_diff = 1 AND lv_tail <> '0A' ) OR ( lv_diff = 2 AND lv_tail <> '0D0A' ).
      RETURN.
    ENDIF.

    IF lv_short = 0.
      rv_yes = abap_true.
    ELSE.
      rv_yes = xsdbool( iv_long(lv_short) = iv_short ).
    ENDIF.

  ENDMETHOD.


  METHOD is_git_auth_error.
    rv_auth = xsdbool( iv_text CS 'Unauthorized access'
                    OR iv_text CS '(HTTP 401)'
                    OR iv_text CS '(HTTP 403)'
                    OR iv_text CS '(HTTP 302)' ).
  ENDMETHOD.


  METHOD is_newline_only.
    IF iv_local = iv_remote.
      RETURN.
    ENDIF.
    rv_only = xsdbool( differs_by_newline( iv_long  = iv_local
                                           iv_short = iv_remote ) = abap_true
                    OR differs_by_newline( iv_long  = iv_remote
                                           iv_short = iv_local ) = abap_true ).
  ENDMETHOD.


  METHOD is_sha1.
    rv_yes = xsdbool( matches( val  = iv_value
                               pcre = `^[0-9a-f]{40}$` ) ).
  ENDMETHOD.


  METHOD normalize_branch.
    DATA lv_name TYPE string.

    lv_name = trim( iv_name ).
    lv_name = zcl_abapgit_git_branch_utils=>normalize_branch_name( lv_name ).
    rv_branch = zcl_abapgit_git_branch_utils=>complete_heads_branch_name( lv_name ).

    " git check-ref-format, reduced to what an agent can get wrong
    IF lv_name IS INITIAL
        OR rv_branch = zif_abapgit_git_definitions=>c_git_branch-heads_prefix
        OR rv_branch CS '..'
        OR rv_branch CS '//'
        OR rv_branch CS '@{'
        OR find( val  = rv_branch
                 pcre = `[\x00-\x20\x7f~^:?*\[\\]|/$|\.$|\.lock$|/\.` ) >= 0.
      zcx_abapgit_ortec_mcp=>raise( iv_status = 400
                                    iv_code   = `bad_request`
                                    iv_text   = |Invalid branch name "{ iv_name }"| ).
    ENDIF.
  ENDMETHOD.


  METHOD normalize_message.

    DATA lv_message TYPE string.
    DATA lv_rest TYPE string.
    DATA lv_body TYPE string.

    lv_message = replace( val  = iv_message
                          sub  = cl_abap_char_utilities=>cr_lf
                          with = cl_abap_char_utilities=>newline
                          occ  = 0 ).
    lv_body = replace( val  = iv_body
                       sub  = cl_abap_char_utilities=>cr_lf
                       with = cl_abap_char_utilities=>newline
                       occ  = 0 ).
    lv_message = trim( lv_message ).
    lv_body    = trim( lv_body ).

    IF lv_message CA cl_abap_char_utilities=>newline.
      SPLIT lv_message AT cl_abap_char_utilities=>newline INTO lv_message lv_rest.
      lv_message = trim( lv_message ).
      lv_rest    = trim( lv_rest ).
      IF lv_body IS INITIAL.
        lv_body = lv_rest.
      ELSEIF lv_rest IS NOT INITIAL.
        lv_body = lv_rest && cl_abap_char_utilities=>newline && cl_abap_char_utilities=>newline && lv_body.
      ENDIF.
    ENDIF.

    IF lv_message IS INITIAL.
      zcx_abapgit_ortec_mcp=>raise( iv_status = 400
                                    iv_code   = `message_required`
                                    iv_text   = `A commit message is required` ).
    ENDIF.

    ev_message = lv_message.
    ev_body    = lv_body.

  ENDMETHOD.


  METHOD normalize_paging.
    IF cv_offset < 0.
      cv_offset = 0.
    ENDIF.
    IF cv_limit <= 0.
      cv_limit = zif_abapgit_ortec_mcp=>c_default-limit.
    ELSEIF cv_limit > c_max_limit.
      cv_limit = c_max_limit.
    ENDIF.
  ENDMETHOD.


  METHOD stage_decision.

    DATA lv_change TYPE string.

    IF iv_local_exists = abap_false AND iv_remote_exists = abap_false.
      rs_decision-skip = zif_abapgit_ortec_mcp=>c_skip-unchanged.
      RETURN.
    ENDIF.
    IF iv_local_exists = abap_true AND iv_remote_exists = abap_true AND iv_local_sha1 = iv_remote_sha1.
      rs_decision-skip = zif_abapgit_ortec_mcp=>c_skip-unchanged.
      RETURN.
    ENDIF.

    lv_change = change_of( iv_lstate = iv_lstate
                           iv_rstate = iv_rstate ).
    IF iv_force = abap_false.
      CASE lv_change.
        WHEN zif_abapgit_ortec_mcp=>c_change-remote_ahead.
          rs_decision-skip = zif_abapgit_ortec_mcp=>c_skip-remote_ahead.
          RETURN.
        WHEN zif_abapgit_ortec_mcp=>c_change-diverged.
          rs_decision-skip = zif_abapgit_ortec_mcp=>c_skip-diverged.
          RETURN.
      ENDCASE.
    ENDIF.

    " force: make the repository equal to the system
    IF iv_local_exists = abap_true.
      rs_decision-method = zif_abapgit_definitions=>c_method-add.
    ELSE.
      rs_decision-method = zif_abapgit_definitions=>c_method-rm.
    ENDIF.

  ENDMETHOD.


  METHOD trim.
    rv_text = replace( val   = iv_text
                       pcre  = `^\s+|\s+$`
                       with  = ``
                       occ   = 0 ).
  ENDMETHOD.
ENDCLASS.
