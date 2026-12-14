"! Use cases of the abapGit Agent API (docs/ortec/agent-api, section 10.1), built only on public abapGit and ORTEC
"! methods. One instance serves one HTTP request; the git credentials of the request are set before every remote
"! access. Methods that change data run COMMIT WORK themselves; the HTTP handler rolls back on errors.
CLASS zcl_abapgit_ortec_mcp_service DEFINITION
  PUBLIC
  FINAL
  CREATE PUBLIC.

  PUBLIC SECTION.

    INTERFACES zif_abapgit_ortec_mcp_service.

    "! @parameter iv_git_user | value of the header X-Git-Username
    "! @parameter iv_git_password | value of the header X-Git-Password (personal access token)
    METHODS constructor
      IMPORTING
        !iv_git_user     TYPE string OPTIONAL
        !iv_git_password TYPE string OPTIONAL.

  PROTECTED SECTION.
  PRIVATE SECTION.

    TYPES:
      BEGIN OF ty_change,
        path          TYPE string,
        filename      TYPE string,
        obj_type      TYPE tadir-object,
        obj_name      TYPE tadir-obj_name,
        package       TYPE devclass,
        lstate        TYPE zif_abapgit_git_definitions=>ty_item_state,
        rstate        TYPE zif_abapgit_git_definitions=>ty_item_state,
        change        TYPE string,
        item          TYPE zif_abapgit_definitions=>ty_item,
        local_exists  TYPE abap_bool,
        local_sha1    TYPE zif_abapgit_git_definitions=>ty_sha1,
        local_data    TYPE xstring,
        remote_exists TYPE abap_bool,
        remote_sha1   TYPE zif_abapgit_git_definitions=>ty_sha1,
        remote_data   TYPE xstring,
      END OF ty_change,
      ty_changes TYPE STANDARD TABLE OF ty_change WITH DEFAULT KEY.

    TYPES:
      BEGIN OF ty_remote_ref,
        path     TYPE string,
        filename TYPE string,
        tabix    TYPE i,
        seen     TYPE abap_bool,
      END OF ty_remote_ref,
      ty_remote_refs TYPE HASHED TABLE OF ty_remote_ref WITH UNIQUE KEY path filename.

    TYPES ty_status_by_file TYPE HASHED TABLE OF zif_abapgit_definitions=>ty_result
      WITH UNIQUE KEY path filename.
    TYPES ty_entries_by_file TYPE HASHED TABLE OF zcl_abapgit_ortec_mcp_index=>ty_entry
      WITH UNIQUE KEY path filename.
    TYPES ty_files_by_name TYPE HASHED TABLE OF zif_abapgit_git_definitions=>ty_file
      WITH UNIQUE KEY path filename.

    CONSTANTS c_max_context TYPE i VALUE 1000.

    DATA mv_git_user TYPE string.
    DATA mv_git_password TYPE string.

    "! Changed files of a scope, like the stage page (section 10.1): local files that differ from the remote file and
    "! remote-only files, without ignored files, post-filtered by the scope, sorted by path and filename
    CLASS-METHODS merge_changes
      IMPORTING
        !it_local         TYPE zif_abapgit_definitions=>ty_files_item_tt
        !it_remote        TYPE zif_abapgit_git_definitions=>ty_files_tt
        !it_status        TYPE zif_abapgit_definitions=>ty_results_tt
        !io_scope         TYPE REF TO zcl_abapgit_ortec_mcp_scope
        !io_dot           TYPE REF TO zcl_abapgit_dot_abapgit
        !iv_package       TYPE devclass
      RETURNING
        VALUE(rt_changes) TYPE ty_changes.
    CLASS-METHODS is_skipped
      IMPORTING
        !io_dot        TYPE REF TO zcl_abapgit_dot_abapgit
        !iv_full       TYPE abap_bool
        !it_root_files TYPE zcl_abapgit_ortec_mcp_scope=>ty_file_keys
        !iv_path       TYPE string
        !iv_filename   TYPE string
      RETURNING
        VALUE(rv_skip) TYPE abap_bool.
    CLASS-METHODS to_status_file
      IMPORTING
        !is_change     TYPE ty_change
        !it_entries    TYPE ty_entries_by_file
      RETURNING
        VALUE(rs_file) TYPE zif_abapgit_ortec_mcp=>ty_status_file.
    CLASS-METHODS by_file
      IMPORTING
        !it_entries       TYPE zcl_abapgit_ortec_mcp_index=>ty_entries
      RETURNING
        VALUE(rt_entries) TYPE ty_entries_by_file.
    CLASS-METHODS to_file_refs
      IMPORTING
        !it_entries     TYPE zcl_abapgit_ortec_mcp_index=>ty_entries
      RETURNING
        VALUE(rt_files) TYPE zif_abapgit_ortec_mcp=>ty_file_refs.
    CLASS-METHODS clamp_context
      IMPORTING
        !iv_context       TYPE i
      RETURNING
        VALUE(rv_context) TYPE i.
    "! Diff of one changed file for endpoint 9; binary and unreadable files are flagged, not raised
    CLASS-METHODS to_diff_file
      IMPORTING
        !is_change     TYPE ty_change
        !iv_context    TYPE i
        !it_entries    TYPE ty_entries_by_file
      EXPORTING
        !es_file       TYPE zif_abapgit_ortec_mcp=>ty_diff_file
        !eo_diff       TYPE REF TO zcl_abapgit_ortec_mcp_diff.

    METHODS read_repo
      IMPORTING
        !iv_key        TYPE string
      RETURNING
        VALUE(ri_repo) TYPE REF TO zif_abapgit_repo
      RAISING
        zcx_abapgit_ortec_mcp.
    METHODS get_online_repo
      IMPORTING
        !iv_key        TYPE string
      RETURNING
        VALUE(ri_repo) TYPE REF TO zif_abapgit_repo_online
      RAISING
        zcx_abapgit_ortec_mcp.
    METHODS check_on_branch
      IMPORTING
        !ii_repo TYPE REF TO zif_abapgit_repo_online
      RAISING
        zcx_abapgit_ortec_mcp
        zcx_abapgit_exception.
    METHODS check_switched_origin
      IMPORTING
        !ii_repo TYPE REF TO zif_abapgit_repo_online
      RAISING
        zcx_abapgit_ortec_mcp.
    METHODS set_git_credentials
      IMPORTING
        !ii_repo TYPE REF TO zif_abapgit_repo_online
      RAISING
        zcx_abapgit_ortec_mcp
        zcx_abapgit_exception.
    METHODS get_branches
      IMPORTING
        !ii_repo           TYPE REF TO zif_abapgit_repo_online
      RETURNING
        VALUE(rt_branches) TYPE zif_abapgit_git_definitions=>ty_git_branch_list_tt
      RAISING
        zcx_abapgit_exception.
    METHODS get_tags
      IMPORTING
        !ii_repo       TYPE REF TO zif_abapgit_repo_online
      RETURNING
        VALUE(rt_tags) TYPE zif_abapgit_ortec_mcp=>ty_tags
      RAISING
        zcx_abapgit_exception.
    "! Existing remote branch; 404 branch_not_found
    METHODS find_branch
      IMPORTING
        !ii_repo         TYPE REF TO zif_abapgit_repo_online
        !iv_branch       TYPE string
      RETURNING
        VALUE(rs_branch) TYPE zif_abapgit_git_definitions=>ty_git_branch
      RAISING
        zcx_abapgit_ortec_mcp
        zcx_abapgit_exception.
    METHODS create_scope
      IMPORTING
        !ii_repo        TYPE REF TO zif_abapgit_repo_online
        !is_scope       TYPE zif_abapgit_ortec_mcp=>ty_scope
      RETURNING
        VALUE(ro_scope) TYPE REF TO zcl_abapgit_ortec_mcp_scope
      RAISING
        zcx_abapgit_ortec_mcp
        zcx_abapgit_exception.
    "! Remote files of a scope that is not "all": the ORTEC filtered walk for the objects, the full remote list only
    "! for requested root files
    METHODS read_remote
      IMPORTING
        !ii_repo        TYPE REF TO zif_abapgit_repo_online
        !io_scope       TYPE REF TO zcl_abapgit_ortec_mcp_scope
      RETURNING
        VALUE(rt_files) TYPE zif_abapgit_git_definitions=>ty_files_tt
      RAISING
        zcx_abapgit_exception.
    METHODS compute_changes
      IMPORTING
        !ii_repo          TYPE REF TO zif_abapgit_repo_online
        !io_scope         TYPE REF TO zcl_abapgit_ortec_mcp_scope
      RETURNING
        VALUE(rt_changes) TYPE ty_changes
      RAISING
        zcx_abapgit_exception.
    METHODS to_repo
      IMPORTING
        !ii_repo       TYPE REF TO zif_abapgit_repo
        !it_counts     TYPE zcl_abapgit_ortec_mcp_index=>ty_repo_counts
      RETURNING
        VALUE(rs_repo) TYPE zif_abapgit_ortec_mcp=>ty_repo
      RAISING
        zcx_abapgit_exception.
    "! changed_by and transport of the files of one status page (as the stage page)
    METHODS add_changed_by
      IMPORTING
        !ii_repo    TYPE REF TO zif_abapgit_repo_online
        !it_changes TYPE ty_changes
      CHANGING
        !ct_files   TYPE zif_abapgit_ortec_mcp=>ty_status_files.
    "! Committer as on the commit page: repository git user, default git user, user record, then the exit
    METHODS get_committer
      IMPORTING
        !ii_repo  TYPE REF TO zif_abapgit_repo_online
      EXPORTING
        !ev_name  TYPE string
        !ev_email TYPE string
      RAISING
        zcx_abapgit_exception.
ENDCLASS.



CLASS zcl_abapgit_ortec_mcp_service IMPLEMENTATION.


  METHOD add_changed_by.

    DATA ls_files      TYPE zif_abapgit_definitions=>ty_stage_files.
    DATA ls_local      LIKE LINE OF ls_files-local.
    DATA ls_remote     LIKE LINE OF ls_files-remote.
    DATA lt_transports TYPE zif_abapgit_cts_api=>ty_transport_list.
    DATA lt_changed_by TYPE zcl_abapgit_stage_changed_by=>ty_changed_by_tt.
    DATA ls_transport  LIKE LINE OF lt_transports.
    DATA lo_dot        TYPE REF TO zcl_abapgit_dot_abapgit.
    DATA lv_row        TYPE i.

    FIELD-SYMBOLS <ls_change> LIKE LINE OF it_changes.
    FIELD-SYMBOLS <ls_file>   LIKE LINE OF ct_files.

    LOOP AT it_changes ASSIGNING <ls_change>.
      IF <ls_change>-local_exists = abap_true.
        ls_local-file-path     = <ls_change>-path.
        ls_local-file-filename = <ls_change>-filename.
        ls_local-file-sha1     = <ls_change>-local_sha1.
        ls_local-item          = <ls_change>-item.
        APPEND ls_local TO ls_files-local.
      ELSE.
        ls_remote-path     = <ls_change>-path.
        ls_remote-filename = <ls_change>-filename.
        ls_remote-sha1     = <ls_change>-remote_sha1.
        APPEND ls_remote TO ls_files-remote.
      ENDIF.
    ENDLOOP.

    lo_dot = ii_repo->zif_abapgit_repo~get_dot_abapgit( ).
    lt_transports = zcl_abapgit_stage_changed_by=>find_transports( it_files = ls_files
                                                                   io_dot   = lo_dot ).
    lt_changed_by = zcl_abapgit_stage_changed_by=>find_changed_by( it_files      = ls_files
                                                                   io_dot        = lo_dot
                                                                   it_transports = lt_transports ).

    " ct_files holds the rows of it_changes in the same order
    LOOP AT it_changes ASSIGNING <ls_change>.
      lv_row = lv_row + 1.
      READ TABLE ct_files ASSIGNING <ls_file> INDEX lv_row.
      IF sy-subrc <> 0.
        EXIT.
      ENDIF.
      <ls_file>-changed_by = zcl_abapgit_stage_changed_by=>get_name( it_changed_by = lt_changed_by
                                                                     is_item       = <ls_change>-item
                                                                     iv_path       = <ls_change>-path
                                                                     iv_filename   = <ls_change>-filename ).
      READ TABLE lt_transports INTO ls_transport
        WITH KEY obj_type = <ls_change>-obj_type
                 obj_name = <ls_change>-obj_name.
      IF sy-subrc = 0.
        <ls_file>-transport = ls_transport-trkorr.
      ENDIF.
    ENDLOOP.

  ENDMETHOD.


  METHOD by_file.
    INSERT LINES OF it_entries INTO TABLE rt_entries.
  ENDMETHOD.


  METHOD check_on_branch.
    IF ii_repo->get_selected_commit( ) IS NOT INITIAL
        OR zcl_abapgit_git_branch_utils=>get_type( ii_repo->get_selected_branch( ) )
           <> zif_abapgit_git_definitions=>c_git_branch_type-branch.
      zcx_abapgit_ortec_mcp=>raise(
        iv_status = 409
        iv_code   = `not_on_branch`
        iv_text   = `The repository is on a commit or tag, not on a branch. Check out a branch first.` ).
    ENDIF.
  ENDMETHOD.


  METHOD check_switched_origin.
    IF ii_repo->get_switched_origin( ) IS NOT INITIAL.
      zcx_abapgit_ortec_mcp=>raise(
        iv_status = 409
        iv_code   = `switched_origin`
        iv_text   = `The repository uses a switched origin (pull request). Switch back in the abapGit UI first.` ).
    ENDIF.
  ENDMETHOD.


  METHOD clamp_context.
    rv_context = iv_context.
    IF rv_context < 0.
      rv_context = 0.
    ELSEIF rv_context > c_max_context.
      rv_context = c_max_context.
    ENDIF.
  ENDMETHOD.


  METHOD compute_changes.

    DATA lt_local  TYPE zif_abapgit_definitions=>ty_files_item_tt.
    DATA lt_remote TYPE zif_abapgit_git_definitions=>ty_files_tt.
    DATA lt_status TYPE zif_abapgit_definitions=>ty_results_tt.
    DATA li_filter TYPE REF TO zif_abapgit_object_filter.
    DATA lo_dot    TYPE REF TO zcl_abapgit_dot_abapgit.
    DATA ls_local  LIKE LINE OF lt_local.

    IF io_scope->is_empty( ) = abap_true.
      RETURN.
    ENDIF.

    lo_dot = ii_repo->zif_abapgit_repo~get_dot_abapgit( ).

    " Remote before local: reading the remote files loads the DATA configuration first (as the stage logic)
    IF io_scope->is_full( ) = abap_true.
      lt_remote = ii_repo->zif_abapgit_repo~get_files_remote( ).
      lt_local  = ii_repo->zif_abapgit_repo~get_files_local( ).
      lt_status = zcl_abapgit_repo_status=>calculate( ii_repo  = ii_repo
                                                      it_local = lt_local ).
    ELSE.
      lt_remote = read_remote( ii_repo  = ii_repo
                               io_scope = io_scope ).
      li_filter = io_scope->get_filter( ).
      IF li_filter IS BOUND.
        lt_local  = ii_repo->zif_abapgit_repo~get_files_local_filtered( li_filter ).
        lt_status = zcl_abapgit_repo_status=>calculate( ii_repo       = ii_repo
                                                        ii_obj_filter = li_filter
                                                        it_local      = lt_local
                                                        it_remote     = lt_remote ).
      ENDIF.
      IF io_scope->get_root_files( ) IS NOT INITIAL.
        " Only /.abapgit.xml (create_scope): its local content needs no serialization
        DELETE lt_local WHERE file-path = zif_abapgit_definitions=>c_root_dir
                          AND file-filename = zif_abapgit_definitions=>c_dot_abapgit.
        ls_local-file = lo_dot->to_file( ).
        APPEND ls_local TO lt_local.
      ENDIF.
    ENDIF.

    rt_changes = merge_changes( it_local   = lt_local
                                it_remote  = lt_remote
                                it_status  = lt_status
                                io_scope   = io_scope
                                io_dot     = lo_dot
                                iv_package = ii_repo->zif_abapgit_repo~get_package( ) ).

  ENDMETHOD.


  METHOD constructor.
    mv_git_user     = iv_git_user.
    mv_git_password = iv_git_password.
  ENDMETHOD.


  METHOD create_scope.

    DATA lt_root_files TYPE zcl_abapgit_ortec_mcp_scope=>ty_file_keys.
    DATA ls_root_file  LIKE LINE OF lt_root_files.

    ro_scope = zcl_abapgit_ortec_mcp_scope=>create( is_scope   = is_scope
                                                    iv_package = ii_repo->zif_abapgit_repo~get_package( )
                                                    io_dot     = ii_repo->zif_abapgit_repo~get_dot_abapgit( ) ).

    lt_root_files = ro_scope->get_root_files( ).
    LOOP AT lt_root_files INTO ls_root_file.
      IF ls_root_file-path <> zif_abapgit_definitions=>c_root_dir
          OR ls_root_file-filename <> zif_abapgit_definitions=>c_dot_abapgit.
        zcx_abapgit_ortec_mcp=>raise(
          iv_status  = 400
          iv_code    = `bad_request`
          iv_text    = |{ ls_root_file-path }{ ls_root_file-filename } belongs to no object. | &&
                       |Only /.abapgit.xml can be addressed without an object.|
          it_details = VALUE #( ( path     = ls_root_file-path
                                  filename = ls_root_file-filename
                                  reason   = `no object` ) ) ).
      ENDIF.
    ENDLOOP.

  ENDMETHOD.


  METHOD get_branches.

    rt_branches = zcl_abapgit_git_factory=>get_git_transport( )->branches( ii_repo->get_url( ) )->get_branches_only( ).
    DELETE rt_branches WHERE name = zif_abapgit_git_definitions=>c_head_name.

  ENDMETHOD.


  METHOD get_tags.
    rt_tags = zcl_abapgit_ortec_mcp_rules=>to_tags(
      zcl_abapgit_git_factory=>get_git_transport( )->branches( ii_repo->get_url( ) )->get_tags_only( ) ).
  ENDMETHOD.


  METHOD find_branch.

    DATA lt_branches TYPE zif_abapgit_git_definitions=>ty_git_branch_list_tt.

    lt_branches = get_branches( ii_repo ).
    READ TABLE lt_branches INTO rs_branch WITH KEY name_key COMPONENTS name = iv_branch.
    IF sy-subrc <> 0.
      zcx_abapgit_ortec_mcp=>raise( iv_status = 404
                                    iv_code   = `branch_not_found`
                                    iv_text   = |Branch { iv_branch } does not exist in the repository| ).
    ENDIF.

  ENDMETHOD.


  METHOD get_committer.

    DATA li_user TYPE REF TO zif_abapgit_persist_user.
    DATA lv_url  TYPE string.

    lv_url  = ii_repo->get_url( ).
    li_user = zcl_abapgit_persist_factory=>get_user( ).

    ev_name = li_user->get_repo_git_user_name( lv_url ).
    IF ev_name IS INITIAL.
      ev_name = li_user->get_default_git_user_name( ).
    ENDIF.
    IF ev_name IS INITIAL.
      ev_name = zcl_abapgit_env_factory=>get_user_record( )->get_name( sy-uname ).
    ENDIF.

    ev_email = li_user->get_repo_git_user_email( lv_url ).
    IF ev_email IS INITIAL.
      ev_email = li_user->get_default_git_user_email( ).
    ENDIF.
    IF ev_email IS INITIAL.
      ev_email = zcl_abapgit_env_factory=>get_user_record( )->get_email( sy-uname ).
    ENDIF.

    zcl_abapgit_exit=>get_instance( )->change_committer_info( EXPORTING iv_repo_url = lv_url
                                                              CHANGING  cv_name     = ev_name
                                                                        cv_email    = ev_email ).

  ENDMETHOD.


  METHOD get_online_repo.

    DATA li_repo TYPE REF TO zif_abapgit_repo.

    li_repo = read_repo( iv_key ).
    IF li_repo->is_offline( ) = abap_true.
      zcx_abapgit_ortec_mcp=>raise( iv_status = 422
                                    iv_code   = `offline_repo`
                                    iv_text   = |Repository { iv_key } is an offline repository| ).
    ENDIF.
    ri_repo ?= li_repo.

  ENDMETHOD.


  METHOD is_skipped.

    IF io_dot->is_ignored( iv_path     = iv_path
                           iv_filename = iv_filename ) = abap_true.
      rv_skip = abap_true.
    ELSEIF iv_full = abap_false
        AND iv_path = zif_abapgit_definitions=>c_root_dir
        AND iv_filename = zif_abapgit_definitions=>c_dot_abapgit.
      " Filtered serialization always adds .abapgit.xml: only shown when requested (section 7, post-filter)
      rv_skip = xsdbool( NOT line_exists( it_root_files[ path     = iv_path
                                                         filename = iv_filename ] ) ).
    ENDIF.

  ENDMETHOD.


  METHOD merge_changes.

    DATA lt_remote_refs TYPE ty_remote_refs.
    DATA lt_status      TYPE ty_status_by_file.
    DATA lt_root_files  TYPE zcl_abapgit_ortec_mcp_scope=>ty_file_keys.
    DATA lt_changes     TYPE ty_changes.
    DATA ls_ref         TYPE ty_remote_ref.
    DATA ls_change      TYPE ty_change.
    DATA ls_item        TYPE zif_abapgit_definitions=>ty_item.
    DATA lv_full        TYPE abap_bool.

    FIELD-SYMBOLS <ls_local>  LIKE LINE OF it_local.
    FIELD-SYMBOLS <ls_remote> LIKE LINE OF it_remote.
    FIELD-SYMBOLS <ls_ref>    TYPE ty_remote_ref.
    FIELD-SYMBOLS <ls_status> LIKE LINE OF it_status.

    lv_full       = io_scope->is_full( ).
    lt_root_files = io_scope->get_root_files( ).

    LOOP AT it_remote ASSIGNING <ls_remote>.
      ls_ref-tabix    = sy-tabix.
      ls_ref-path     = <ls_remote>-path.
      ls_ref-filename = <ls_remote>-filename.
      INSERT ls_ref INTO TABLE lt_remote_refs.
    ENDLOOP.

    LOOP AT it_status ASSIGNING <ls_status> WHERE filename IS NOT INITIAL.
      INSERT <ls_status> INTO TABLE lt_status.
    ENDLOOP.

    " System files, unless identical to the remote file (remove_identical of the stage logic)
    LOOP AT it_local ASSIGNING <ls_local>.
      CLEAR ls_change.
      READ TABLE lt_remote_refs ASSIGNING <ls_ref>
        WITH TABLE KEY path     = <ls_local>-file-path
                       filename = <ls_local>-file-filename.
      IF sy-subrc = 0.
        <ls_ref>-seen = abap_true.
        READ TABLE it_remote ASSIGNING <ls_remote> INDEX <ls_ref>-tabix.
        IF <ls_remote>-sha1 = <ls_local>-file-sha1.
          CONTINUE.
        ENDIF.
        ls_change-remote_exists = abap_true.
        ls_change-remote_sha1   = <ls_remote>-sha1.
        ls_change-remote_data   = <ls_remote>-data.
      ENDIF.
      IF is_skipped( io_dot        = io_dot
                     iv_full       = lv_full
                     it_root_files = lt_root_files
                     iv_path       = <ls_local>-file-path
                     iv_filename   = <ls_local>-file-filename ) = abap_true.
        CONTINUE.
      ENDIF.
      ls_change-path         = <ls_local>-file-path.
      ls_change-filename     = <ls_local>-file-filename.
      ls_change-item         = <ls_local>-item.
      ls_change-local_exists = abap_true.
      ls_change-local_sha1   = <ls_local>-file-sha1.
      ls_change-local_data   = <ls_local>-file-data.
      APPEND ls_change TO lt_changes.
    ENDLOOP.

    " Repository-only files: deleted in the system or added in the repository
    LOOP AT lt_remote_refs ASSIGNING <ls_ref> WHERE seen = abap_false.
      IF <ls_ref>-path = zif_abapgit_definitions=>c_root_dir
          AND <ls_ref>-filename = zif_abapgit_definitions=>c_dot_abapgit.
        " The repository's .abapgit.xml cannot be removed (stage logic)
        CONTINUE.
      ENDIF.
      IF is_skipped( io_dot        = io_dot
                     iv_full       = lv_full
                     it_root_files = lt_root_files
                     iv_path       = <ls_ref>-path
                     iv_filename   = <ls_ref>-filename ) = abap_true.
        CONTINUE.
      ENDIF.
      READ TABLE it_remote ASSIGNING <ls_remote> INDEX <ls_ref>-tabix.
      CLEAR ls_change.
      ls_change-path          = <ls_remote>-path.
      ls_change-filename      = <ls_remote>-filename.
      ls_change-remote_exists = abap_true.
      ls_change-remote_sha1   = <ls_remote>-sha1.
      ls_change-remote_data   = <ls_remote>-data.
      APPEND ls_change TO lt_changes.
    ENDLOOP.

    LOOP AT lt_changes INTO ls_change.
      READ TABLE lt_status ASSIGNING <ls_status>
        WITH TABLE KEY path     = ls_change-path
                       filename = ls_change-filename.
      IF sy-subrc = 0.
        ls_change-obj_type = <ls_status>-obj_type.
        ls_change-obj_name = <ls_status>-obj_name.
        ls_change-package  = <ls_status>-package.
        ls_change-lstate   = <ls_status>-lstate.
        ls_change-rstate   = <ls_status>-rstate.
      ELSEIF ls_change-item IS NOT INITIAL.
        ls_change-obj_type = ls_change-item-obj_type.
        ls_change-obj_name = ls_change-item-obj_name.
        ls_change-package  = ls_change-item-devclass.
      ELSE.
        TRY.
            zcl_abapgit_filename_logic=>file_to_object( EXPORTING iv_filename = ls_change-filename
                                                                  iv_path     = ls_change-path
                                                                  iv_devclass = iv_package
                                                                  io_dot      = io_dot
                                                        IMPORTING es_item     = ls_item ).
            ls_change-obj_type = ls_item-obj_type.
            ls_change-obj_name = ls_item-obj_name.
            ls_change-package  = ls_item-devclass.
          CATCH zcx_abapgit_exception.
            CLEAR: ls_change-obj_type, ls_change-obj_name, ls_change-package.
        ENDTRY.
      ENDIF.
      IF ls_change-obj_name IS INITIAL.
        " Root file such as .abapgit.xml
        CLEAR ls_change-obj_type.
      ENDIF.
      IF ls_change-item IS INITIAL.
        ls_change-item-obj_type = ls_change-obj_type.
        ls_change-item-obj_name = ls_change-obj_name.
        ls_change-item-devclass = ls_change-package.
      ENDIF.

      IF io_scope->contains( iv_obj_type = ls_change-obj_type
                             iv_obj_name = ls_change-obj_name
                             iv_path     = ls_change-path
                             iv_filename = ls_change-filename ) = abap_false.
        CONTINUE.
      ENDIF.

      ls_change-change = zcl_abapgit_ortec_mcp_rules=>change_of( iv_lstate = ls_change-lstate
                                                                 iv_rstate = ls_change-rstate ).
      IF ls_change-change IS INITIAL.
        " No status row (root file) or no state: derive the change from the blobs
        IF ls_change-remote_exists = abap_false.
          ls_change-change = zif_abapgit_ortec_mcp=>c_change-added.
        ELSEIF ls_change-local_exists = abap_false.
          ls_change-change = zif_abapgit_ortec_mcp=>c_change-deleted.
        ELSE.
          ls_change-change = zif_abapgit_ortec_mcp=>c_change-modified.
        ENDIF.
      ENDIF.
      APPEND ls_change TO rt_changes.
    ENDLOOP.

    SORT rt_changes BY path filename.

  ENDMETHOD.


  METHOD read_remote.

    DATA li_filter     TYPE REF TO zif_abapgit_object_filter.
    DATA lt_root_files TYPE zcl_abapgit_ortec_mcp_scope=>ty_file_keys.
    DATA ls_root_file  LIKE LINE OF lt_root_files.
    DATA lt_all        TYPE zif_abapgit_git_definitions=>ty_files_tt.
    DATA ls_file       LIKE LINE OF lt_all.

    li_filter = io_scope->get_filter( ).
    IF li_filter IS BOUND.
      TRY.
          rt_files = zcl_abapgit_ortec_git_facade=>resolve_filtered_remote( ii_repo_online = ii_repo
                                                                            ii_obj_filter  = li_filter ).
        CATCH cx_root.
          " Same fallback as the stage logic: ignored files (e.g. outside the starting folder) are removed before the
          " object filter maps the file names to objects
          rt_files = ii_repo->zif_abapgit_repo~get_files_remote( ii_obj_filter   = li_filter
                                                                 iv_ignore_files = abap_true ).
      ENDTRY.
    ENDIF.

    lt_root_files = io_scope->get_root_files( ).
    IF lt_root_files IS INITIAL.
      RETURN.
    ENDIF.

    " Root files have no object, so no filter can select them: read the full remote list (requested files only)
    lt_all = ii_repo->zif_abapgit_repo~get_files_remote( ).
    LOOP AT lt_root_files INTO ls_root_file.
      DELETE rt_files WHERE path = ls_root_file-path AND filename = ls_root_file-filename.
      READ TABLE lt_all INTO ls_file WITH TABLE KEY file_path COMPONENTS path     = ls_root_file-path
                                                                           filename = ls_root_file-filename.
      IF sy-subrc = 0.
        APPEND ls_file TO rt_files.
      ENDIF.
    ENDLOOP.

  ENDMETHOD.


  METHOD read_repo.

    DATA lv_key TYPE zif_abapgit_persistence=>ty_value.
    DATA lx_error TYPE REF TO zcx_abapgit_exception.

    IF iv_key IS INITIAL OR strlen( iv_key ) > 12 OR find( val = iv_key pcre = `[^0-9]` ) >= 0.
      zcx_abapgit_ortec_mcp=>raise( iv_status = 404
                                    iv_code   = `repo_not_found`
                                    iv_text   = |Repository key { iv_key } is invalid (up to 12 digits)| ).
    ENDIF.
    lv_key = |{ iv_key ALPHA = IN WIDTH = 12 }|.

    TRY.
        ri_repo = zcl_abapgit_repo_srv=>get_instance( )->get( lv_key ).
      CATCH zcx_abapgit_exception INTO lx_error.
        zcx_abapgit_ortec_mcp=>raise( iv_status   = 404
                                      iv_code     = `repo_not_found`
                                      iv_text     = |Repository { lv_key } not found|
                                      ix_previous = lx_error ).
    ENDTRY.

  ENDMETHOD.


  METHOD set_git_credentials.

    IF mv_git_user IS INITIAL OR mv_git_password IS INITIAL.
      zcx_abapgit_ortec_mcp=>raise(
        iv_status = 401
        iv_code   = `git_auth_required`
        iv_text   = `This call accesses the git remote: send the headers X-Git-Username and X-Git-Password.` ).
    ENDIF.

    zcl_abapgit_login_manager=>set_basic( iv_uri      = ii_repo->get_url( )
                                          iv_username = mv_git_user
                                          iv_password = mv_git_password ).

  ENDMETHOD.


  METHOD to_diff_file.

    DATA lt_hunks TYPE zcl_abapgit_ortec_mcp_diff=>ty_hunks.
    DATA ls_hunk  LIKE LINE OF lt_hunks.
    DATA ls_api   LIKE LINE OF es_file-hunks.

    FIELD-SYMBOLS <ls_entry> LIKE LINE OF it_entries.

    CLEAR: es_file, eo_diff.

    es_file-path        = is_change-path.
    es_file-filename    = is_change-filename.
    es_file-obj_type    = is_change-obj_type.
    es_file-obj_name    = is_change-obj_name.
    es_file-lstate      = is_change-lstate.
    es_file-rstate      = is_change-rstate.
    es_file-change      = is_change-change.
    es_file-local_sha1  = is_change-local_sha1.
    es_file-remote_sha1 = is_change-remote_sha1.
    IF is_change-local_exists = abap_true AND is_change-remote_exists = abap_true.
      es_file-newline_only = zcl_abapgit_ortec_mcp_rules=>is_newline_only( iv_local  = is_change-local_data
                                                                          iv_remote = is_change-remote_data ).
    ENDIF.

    es_file-binary = zcl_abapgit_ortec_mcp_diff=>is_binary( iv_old = is_change-remote_data
                                                            iv_new = is_change-local_data ).
    IF es_file-binary = abap_false.
      TRY.
          eo_diff = zcl_abapgit_ortec_mcp_diff=>create( iv_old     = is_change-remote_data
                                                        iv_new     = is_change-local_data
                                                        iv_context = iv_context ).
        CATCH zcx_abapgit_exception cx_sy_conversion_error.
          es_file-binary = abap_true.
      ENDTRY.
    ENDIF.
    IF es_file-binary = abap_true.
      es_file-omitted = abap_true.
      RETURN.
    ENDIF.

    es_file-patchable = eo_diff->is_patchable( ).
    eo_diff->get_stats( IMPORTING ev_added   = es_file-added
                                  ev_removed = es_file-removed ).
    lt_hunks = eo_diff->get_hunks( ).
    LOOP AT lt_hunks INTO ls_hunk.
      ls_api = CORRESPONDING #( ls_hunk ).
      APPEND ls_api TO es_file-hunks.
    ENDLOOP.

    READ TABLE it_entries ASSIGNING <ls_entry>
      WITH TABLE KEY path     = is_change-path
                     filename = is_change-filename.
    IF sy-subrc = 0
        AND <ls_entry>-patched = abap_true
        AND <ls_entry>-local_sha1 = is_change-local_sha1
        AND <ls_entry>-base_sha1 = is_change-remote_sha1.
      es_file-staged_selection = <ls_entry>-selection.
    ENDIF.

  ENDMETHOD.


  METHOD to_file_refs.

    DATA ls_file LIKE LINE OF rt_files.

    FIELD-SYMBOLS <ls_entry> LIKE LINE OF it_entries.

    LOOP AT it_entries ASSIGNING <ls_entry>.
      ls_file-path     = <ls_entry>-path.
      ls_file-filename = <ls_entry>-filename.
      APPEND ls_file TO rt_files.
    ENDLOOP.

  ENDMETHOD.


  METHOD to_repo.

    DATA li_online TYPE REF TO zif_abapgit_repo_online.

    FIELD-SYMBOLS <ls_count> LIKE LINE OF it_counts.

    rs_repo-key     = ii_repo->get_key( ).
    rs_repo-name    = ii_repo->get_name( ).
    rs_repo-package = ii_repo->get_package( ).
    rs_repo-offline = ii_repo->is_offline( ).

    READ TABLE it_counts ASSIGNING <ls_count> WITH TABLE KEY repo_key = ii_repo->get_key( ).
    IF sy-subrc = 0.
      rs_repo-index_count = <ls_count>-entries.
    ENDIF.

    IF rs_repo-offline = abap_true.
      RETURN.
    ENDIF.

    li_online ?= ii_repo.
    rs_repo-url             = li_online->get_url( ).
    rs_repo-branch          = li_online->get_selected_branch( ).
    rs_repo-branch_scope    = zcl_abapgit_ortec_mcp_rules=>branch_scope(
                                zcl_abapgit_user_branch=>is_user_branch_active( ) ).
    rs_repo-selected_commit = li_online->get_selected_commit( ).
    rs_repo-switched_origin = xsdbool( li_online->get_switched_origin( ) IS NOT INITIAL ).

  ENDMETHOD.


  METHOD to_status_file.

    FIELD-SYMBOLS <ls_entry> LIKE LINE OF it_entries.

    rs_file-path        = is_change-path.
    rs_file-filename    = is_change-filename.
    rs_file-obj_type    = is_change-obj_type.
    rs_file-obj_name    = is_change-obj_name.
    rs_file-package     = is_change-package.
    rs_file-lstate      = is_change-lstate.
    rs_file-rstate      = is_change-rstate.
    rs_file-change      = is_change-change.
    rs_file-local_sha1  = is_change-local_sha1.
    rs_file-remote_sha1 = is_change-remote_sha1.
    IF is_change-local_exists = abap_true AND is_change-remote_exists = abap_true.
      rs_file-newline_only = zcl_abapgit_ortec_mcp_rules=>is_newline_only( iv_local  = is_change-local_data
                                                                          iv_remote = is_change-remote_data ).
    ENDIF.

    READ TABLE it_entries ASSIGNING <ls_entry>
      WITH TABLE KEY path     = is_change-path
                     filename = is_change-filename.
    IF sy-subrc = 0.
      rs_file-index-staged   = abap_true.
      rs_file-index-method   = <ls_entry>-method.
      rs_file-index-patched  = <ls_entry>-patched.
      " The system object changed after staging (git MM)
      rs_file-index-outdated = xsdbool( <ls_entry>-local_sha1 <> is_change-local_sha1 ).
    ENDIF.

  ENDMETHOD.


  METHOD zif_abapgit_ortec_mcp_service~checkout.

    DATA li_repo        TYPE REF TO zif_abapgit_repo_online.
    DATA lt_branches    TYPE zif_abapgit_git_definitions=>ty_git_branch_list_tt.
    DATA lo_index       TYPE REF TO zcl_abapgit_ortec_mcp_index.
    DATA lv_branch      TYPE string.
    DATA lv_commit      TYPE string.
    DATA lv_user_branch TYPE abap_bool.

    li_repo = get_online_repo( iv_key ).
    check_switched_origin( li_repo ).
    lv_branch = zcl_abapgit_ortec_mcp_rules=>normalize_branch( is_request-branch ).

    set_git_credentials( li_repo ).
    lt_branches = get_branches( li_repo ).
    IF NOT line_exists( lt_branches[ KEY name_key COMPONENTS name = lv_branch ] ).
      zcx_abapgit_ortec_mcp=>raise( iv_status = 404
                                    iv_code   = `branch_not_found`
                                    iv_text   = |Branch { lv_branch } does not exist in the repository| ).
    ENDIF.

    lv_user_branch = zcl_abapgit_user_branch=>is_user_branch_active( ).
    lv_commit      = li_repo->get_selected_commit( ).

    IF lv_branch <> li_repo->get_selected_branch( ) OR lv_commit IS NOT INITIAL.
      zcl_abapgit_ortec_mcp_rules=>check_branch_switch( iv_user_branch_active = lv_user_branch
                                                        iv_selected_commit    = lv_commit
                                                        iv_shared             = is_request-shared ).
      IF lv_commit IS NOT INITIAL.
        " Repository-wide, also in user-branch mode (section 6)
        li_repo->select_commit( '' ).
      ENDIF.
      li_repo->select_branch( lv_branch ).
      COMMIT WORK.
    ENDIF.

    rs_result-branch            = li_repo->get_selected_branch( ).
    rs_result-branch_scope      = zcl_abapgit_ortec_mcp_rules=>branch_scope( lv_user_branch ).
    lo_index = NEW #( li_repo->zif_abapgit_repo~get_key( ) ).
    rs_result-stale_index_count = lo_index->count_stale( rs_result-branch ).

  ENDMETHOD.


  METHOD zif_abapgit_ortec_mcp_service~commit.

    DATA li_repo        TYPE REF TO zif_abapgit_repo_online.
    DATA lo_index       TYPE REF TO zcl_abapgit_ortec_mcp_index.
    DATA lt_entries     TYPE zcl_abapgit_ortec_mcp_index=>ty_entries.
    DATA lt_commit      TYPE zcl_abapgit_ortec_mcp_index=>ty_entries.
    DATA lt_done        TYPE zcl_abapgit_ortec_mcp_index=>ty_entries.
    DATA lt_details     TYPE zcx_abapgit_ortec_mcp=>ty_details.
    DATA lt_remote      TYPE ty_files_by_name.
    DATA ls_check       TYPE zcl_abapgit_ortec_mcp_rules=>ty_remote_check.
    DATA ls_commit      TYPE zif_abapgit_services_git=>ty_commit_fields.
    DATA ls_file        LIKE LINE OF rs_result-files.
    DATA lo_stage       TYPE REF TO zcl_abapgit_stage.
    DATA lv_branch      TYPE string.
    DATA lv_message     TYPE string.
    DATA lv_body        TYPE string.
    DATA lv_parent      TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_head        TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_exists      TYPE abap_bool.
    DATA lv_name        TYPE string.
    DATA lv_email       TYPE string.
    DATA lt_all         TYPE zif_abapgit_git_definitions=>ty_files_tt.
    DATA lx_error       TYPE REF TO zcx_abapgit_exception.

    FIELD-SYMBOLS <ls_entry>  LIKE LINE OF lt_entries.
    FIELD-SYMBOLS <ls_remote> LIKE LINE OF lt_remote.

    li_repo = get_online_repo( iv_key ).
    check_on_branch( li_repo ).
    lv_branch = li_repo->get_selected_branch( ).

    " 1. Index
    lo_index = NEW #( li_repo->zif_abapgit_repo~get_key( ) ).
    lt_entries = lo_index->list( ).
    IF lt_entries IS INITIAL.
      zcx_abapgit_ortec_mcp=>raise( iv_status = 409
                                    iv_code   = `nothing_staged`
                                    iv_text   = `Nothing staged` ).
    ENDIF.
    LOOP AT lt_entries ASSIGNING <ls_entry> WHERE branch <> lv_branch.
      APPEND VALUE #( path     = <ls_entry>-path
                      filename = <ls_entry>-filename
                      reason   = |staged on { <ls_entry>-branch }| ) TO lt_details.
    ENDLOOP.
    IF lt_details IS NOT INITIAL.
      zcx_abapgit_ortec_mcp=>raise(
        iv_status  = 409
        iv_code    = `index_stale`
        iv_text    = |{ lines( lt_details ) } staged files belong to another branch than { lv_branch }. | &&
                     |Unstage them or check out their branch.|
        it_details = lt_details ).
    ENDIF.

    " 5. Message (checked before any remote access)
    zcl_abapgit_ortec_mcp_rules=>normalize_message( EXPORTING iv_message = is_request-message
                                                              iv_body    = is_request-body
                                                    IMPORTING ev_message = lv_message
                                                              ev_body    = lv_body ).

    " 2./3. Check every entry against the current remote tree
    set_git_credentials( li_repo ).
    lt_all = li_repo->zif_abapgit_repo~get_files_remote( ).
    INSERT LINES OF lt_all INTO TABLE lt_remote.
    FREE lt_all.
    LOOP AT lt_entries ASSIGNING <ls_entry>.
      READ TABLE lt_remote ASSIGNING <ls_remote>
        WITH TABLE KEY path     = <ls_entry>-path
                       filename = <ls_entry>-filename.
      lv_exists = xsdbool( sy-subrc = 0 ).
      IF lv_exists = abap_true.
        ls_check = zcl_abapgit_ortec_mcp_rules=>check_against_remote( iv_method        = <ls_entry>-method
                                                                      iv_base_sha1     = <ls_entry>-base_sha1
                                                                      iv_data_sha1     = <ls_entry>-data_sha1
                                                                      iv_remote_exists = abap_true
                                                                      iv_remote_sha1   = <ls_remote>-sha1 ).
      ELSE.
        ls_check = zcl_abapgit_ortec_mcp_rules=>check_against_remote( iv_method        = <ls_entry>-method
                                                                      iv_base_sha1     = <ls_entry>-base_sha1
                                                                      iv_data_sha1     = <ls_entry>-data_sha1
                                                                      iv_remote_exists = abap_false
                                                                      iv_remote_sha1   = '' ).
      ENDIF.
      CASE ls_check-result.
        WHEN zcl_abapgit_ortec_mcp_rules=>c_remote_check-ok.
          APPEND <ls_entry> TO lt_commit.
        WHEN zcl_abapgit_ortec_mcp_rules=>c_remote_check-already_committed.
          APPEND <ls_entry> TO lt_done.
        WHEN OTHERS.
          APPEND VALUE #( path     = <ls_entry>-path
                          filename = <ls_entry>-filename
                          reason   = ls_check-reason ) TO lt_details.
      ENDCASE.
    ENDLOOP.
    IF lt_details IS NOT INITIAL.
      zcx_abapgit_ortec_mcp=>raise(
        iv_status  = 409
        iv_code    = `remote_changed`
        iv_text    = |{ lines( lt_details ) } staged files changed in the repository since staging. | &&
                     |Run status and diff again and stage them again.|
        it_details = lt_details ).
    ENDIF.

    rs_result-dry_run           = is_request-dry_run.
    rs_result-branch            = lv_branch.
    rs_result-already_committed = to_file_refs( lt_done ).

    IF lt_commit IS INITIAL.
      " Everything is already in the repository: no push, porcelain would create an empty commit
      rs_result-message = lv_message.
      rs_result-body    = lv_body.
      rs_result-commit  = li_repo->get_current_remote( ).
      IF is_request-dry_run = abap_false.
        lo_index->delete_files( rs_result-already_committed ).
        COMMIT WORK.
      ENDIF.
      RETURN.
    ENDIF.

    " 4. Stage
    lo_stage = zcl_abapgit_ortec_mcp_index=>to_stage( lt_commit ).

    " 5. Commit fields
    ls_commit-repo_key        = li_repo->zif_abapgit_repo~get_key( ).
    ls_commit-comment         = lv_message.
    ls_commit-body            = lv_body.
    ls_commit-author_name     = is_request-author_name.
    ls_commit-author_email    = is_request-author_email.
    ls_commit-committer_name  = is_request-committer_name.
    ls_commit-committer_email = is_request-committer_email.
    IF ls_commit-committer_name IS INITIAL OR ls_commit-committer_email IS INITIAL.
      get_committer( EXPORTING ii_repo  = li_repo
                     IMPORTING ev_name  = lv_name
                               ev_email = lv_email ).
      IF ls_commit-committer_name IS INITIAL.
        ls_commit-committer_name = lv_name.
      ENDIF.
      IF ls_commit-committer_email IS INITIAL.
        ls_commit-committer_email = lv_email.
      ENDIF.
    ENDIF.

    IF is_request-append_transport_refs = abap_true.
      zcl_abapgit_cts_integration=>supplement_task_info( EXPORTING it_staged = lo_stage->get_all( )
                                                         CHANGING  cs_commit = ls_commit ).
    ENDIF.

    rs_result-message = ls_commit-comment.
    rs_result-body    = ls_commit-body.
    LOOP AT lt_commit ASSIGNING <ls_entry>.
      ls_file-path      = <ls_entry>-path.
      ls_file-filename  = <ls_entry>-filename.
      ls_file-method    = <ls_entry>-method.
      ls_file-data_sha1 = <ls_entry>-data_sha1.
      APPEND ls_file TO rs_result-files.
    ENDLOOP.

    " 6. Dry run
    IF is_request-dry_run = abap_true.
      RETURN.
    ENDIF.

    " 7./8. Push like the commit page; a failure after a successful push still cleans the index
    lv_parent = li_repo->get_current_remote( ).
    TRY.
        zcl_abapgit_services_git=>commit( ii_repo_online = li_repo
                                          is_commit      = ls_commit
                                          io_stage       = lo_stage ).
      CATCH zcx_abapgit_exception INTO lx_error.
        TRY.
            lv_head = li_repo->get_current_remote( ).
          CATCH zcx_abapgit_exception.
            CLEAR lv_head.
        ENDTRY.
        IF lv_head IS INITIAL OR lv_head = lv_parent.
          RAISE EXCEPTION lx_error.
        ENDIF.
        APPEND |Pushed as { lv_head }, but a later step failed: { lx_error->get_text( ) }. | &&
               |Local and remote states can be wrong until the next successful commit.| TO rs_result-warnings.
    ENDTRY.
    rs_result-commit = li_repo->get_current_remote( ).

    " 9. Clean the index
    lo_index->delete_files( to_file_refs( lt_commit ) ).
    lo_index->delete_files( rs_result-already_committed ).
    zcl_abapgit_ortec_mcp_index=>housekeeping( ).
    COMMIT WORK.

  ENDMETHOD.


  METHOD zif_abapgit_ortec_mcp_service~commit_proposal.

    DATA li_repo    TYPE REF TO zif_abapgit_repo_online.
    DATA lt_entries TYPE zcl_abapgit_ortec_mcp_index=>ty_entries.
    DATA lo_stage   TYPE REF TO zcl_abapgit_stage.
    DATA ls_commit  TYPE zif_abapgit_services_git=>ty_commit_fields.
    DATA lv_name    TYPE string.
    DATA lv_email   TYPE string.

    li_repo = get_online_repo( iv_key ).
    lt_entries = NEW zcl_abapgit_ortec_mcp_index( li_repo->zif_abapgit_repo~get_key( ) )->list( ).
    IF lt_entries IS INITIAL.
      zcx_abapgit_ortec_mcp=>raise( iv_status = 409
                                    iv_code   = `nothing_staged`
                                    iv_text   = `Nothing staged` ).
    ENDIF.

    lo_stage = zcl_abapgit_ortec_mcp_index=>to_stage( lt_entries ).
    zcl_abapgit_cts_integration=>propose_default_texts( EXPORTING it_staged = lo_stage->get_all( )
                                                                  io_form   = NEW zcl_abapgit_string_map( )
                                                                  io_repo   = li_repo
                                                        CHANGING  cs_commit = ls_commit ).

    rs_result-message         = ls_commit-comment.
    rs_result-body            = replace( val  = ls_commit-body
                                         sub  = cl_abap_char_utilities=>cr_lf
                                         with = cl_abap_char_utilities=>newline
                                         occ  = 0 ).
    rs_result-committer_name  = ls_commit-committer_name.
    rs_result-committer_email = ls_commit-committer_email.

    IF rs_result-committer_name IS INITIAL OR rs_result-committer_email IS INITIAL.
      get_committer( EXPORTING ii_repo  = li_repo
                     IMPORTING ev_name  = lv_name
                               ev_email = lv_email ).
      IF rs_result-committer_name IS INITIAL.
        rs_result-committer_name = lv_name.
      ENDIF.
      IF rs_result-committer_email IS INITIAL.
        rs_result-committer_email = lv_email.
      ENDIF.
    ENDIF.

  ENDMETHOD.


  METHOD zif_abapgit_ortec_mcp_service~create_branch.

    DATA li_repo        TYPE REF TO zif_abapgit_repo_online.
    DATA lt_branches    TYPE zif_abapgit_git_definitions=>ty_git_branch_list_tt.
    DATA lv_branch      TYPE string.
    DATA lv_from        TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_user_branch TYPE abap_bool.

    li_repo = get_online_repo( iv_key ).
    check_switched_origin( li_repo ).
    lv_branch = zcl_abapgit_ortec_mcp_rules=>normalize_branch( is_request-name ).

    IF is_request-from_sha1 IS NOT INITIAL
        AND zcl_abapgit_ortec_mcp_rules=>is_sha1( is_request-from_sha1 ) = abap_false.
      zcx_abapgit_ortec_mcp=>raise( iv_status = 400
                                    iv_code   = `bad_request`
                                    iv_text   = `from_sha1 must be 40 lowercase hexadecimal characters` ).
    ENDIF.

    lv_user_branch = zcl_abapgit_user_branch=>is_user_branch_active( ).
    IF is_request-switch = abap_true.
      " Checked before the branch is created, so a refused switch leaves no branch behind
      zcl_abapgit_ortec_mcp_rules=>check_branch_switch( iv_user_branch_active = lv_user_branch
                                                        iv_selected_commit    = li_repo->get_selected_commit( )
                                                        iv_shared             = is_request-shared ).
    ENDIF.

    set_git_credentials( li_repo ).
    lt_branches = get_branches( li_repo ).
    IF line_exists( lt_branches[ KEY name_key COMPONENTS name = lv_branch ] ).
      zcx_abapgit_ortec_mcp=>raise( iv_status = 409
                                    iv_code   = `branch_exists`
                                    iv_text   = |Branch { lv_branch } already exists| ).
    ENDIF.

    lv_from = is_request-from_sha1.
    IF lv_from IS INITIAL.
      lv_from = li_repo->get_current_remote( ).
    ENDIF.

    zcl_abapgit_git_porcelain=>create_branch( iv_url  = li_repo->get_url( )
                                              iv_name = lv_branch
                                              iv_from = lv_from ).

    rs_result-branch       = lv_branch.
    rs_result-sha1         = lv_from.
    rs_result-branch_scope = zcl_abapgit_ortec_mcp_rules=>branch_scope( lv_user_branch ).

    IF is_request-switch = abap_true.
      IF li_repo->get_selected_commit( ) IS NOT INITIAL.
        li_repo->select_commit( '' ).
      ENDIF.
      li_repo->select_branch( lv_branch ).
      COMMIT WORK.
      rs_result-switched = abap_true.
    ENDIF.

  ENDMETHOD.


  METHOD zif_abapgit_ortec_mcp_service~create_tag.

    DATA li_repo  TYPE REF TO zif_abapgit_repo_online.
    DATA lt_tags  TYPE zif_abapgit_ortec_mcp=>ty_tags.
    DATA ls_tag   TYPE zif_abapgit_git_definitions=>ty_git_tag.
    DATA lv_name  TYPE string.
    DATA lv_email TYPE string.

    li_repo = get_online_repo( iv_key ).
    check_switched_origin( li_repo ).
    ls_tag-name = zcl_abapgit_ortec_mcp_rules=>normalize_tag( is_request-name ).

    IF is_request-from_sha1 IS NOT INITIAL
        AND zcl_abapgit_ortec_mcp_rules=>is_sha1( is_request-from_sha1 ) = abap_false.
      zcx_abapgit_ortec_mcp=>raise( iv_status = 400
                                    iv_code   = `bad_request`
                                    iv_text   = `from_sha1 must be 40 lowercase hexadecimal characters` ).
    ENDIF.

    IF is_request-message IS INITIAL.
      ls_tag-type = zif_abapgit_git_definitions=>c_git_branch_type-lightweight_tag.
    ELSE.
      ls_tag-type = zif_abapgit_git_definitions=>c_git_branch_type-annotated_tag.
      zcl_abapgit_ortec_mcp_rules=>normalize_message( EXPORTING iv_message = is_request-message
                                                                iv_body    = is_request-body
                                                      IMPORTING ev_message = ls_tag-message
                                                                ev_body    = ls_tag-body ).
      ls_tag-tagger_name  = is_request-tagger_name.
      ls_tag-tagger_email = is_request-tagger_email.
      IF ls_tag-tagger_name IS INITIAL OR ls_tag-tagger_email IS INITIAL.
        " Tagger as the committer on the commit page
        get_committer( EXPORTING ii_repo  = li_repo
                       IMPORTING ev_name  = lv_name
                                 ev_email = lv_email ).
        IF ls_tag-tagger_name IS INITIAL.
          ls_tag-tagger_name = lv_name.
        ENDIF.
        IF ls_tag-tagger_email IS INITIAL.
          ls_tag-tagger_email = lv_email.
        ENDIF.
      ENDIF.
      IF ls_tag-tagger_name IS INITIAL OR ls_tag-tagger_email IS INITIAL.
        zcx_abapgit_ortec_mcp=>raise( iv_status = 400
                                      iv_code   = `bad_request`
                                      iv_text   = `An annotated tag needs tagger_name and tagger_email` ).
      ENDIF.
    ENDIF.

    set_git_credentials( li_repo ).
    lt_tags = get_tags( li_repo ).
    IF line_exists( lt_tags[ name = ls_tag-name ] ).
      zcx_abapgit_ortec_mcp=>raise( iv_status = 409
                                    iv_code   = `tag_exists`
                                    iv_text   = |Tag { ls_tag-name } already exists| ).
    ENDIF.

    ls_tag-sha1 = is_request-from_sha1.
    IF ls_tag-sha1 IS INITIAL.
      ls_tag-sha1 = li_repo->get_current_remote( ).
    ENDIF.

    zcl_abapgit_git_porcelain=>create_tag( iv_url = li_repo->get_url( )
                                           is_tag = ls_tag ).

    rs_result-tag       = ls_tag-name.
    rs_result-sha1      = ls_tag-sha1.
    rs_result-annotated = xsdbool( ls_tag-type = zif_abapgit_git_definitions=>c_git_branch_type-annotated_tag ).

  ENDMETHOD.


  METHOD zif_abapgit_ortec_mcp_service~delete_branch.

    DATA li_repo   TYPE REF TO zif_abapgit_repo_online.
    DATA ls_branch TYPE zif_abapgit_git_definitions=>ty_git_branch.
    DATA lt_users  TYPE string_table.
    DATA lv_branch TYPE string.

    li_repo = get_online_repo( iv_key ).
    check_switched_origin( li_repo ).
    lv_branch = zcl_abapgit_ortec_mcp_rules=>normalize_branch( is_request-name ).

    set_git_credentials( li_repo ).
    ls_branch = find_branch( ii_repo   = li_repo
                             iv_branch = lv_branch ).

    lt_users = zcl_abapgit_persistence_ortec=>get_user_branch_users( iv_url    = li_repo->get_url( )
                                                                   iv_branch = lv_branch ).
    zcl_abapgit_ortec_mcp_rules=>check_branch_removal(
      is_branch        = ls_branch
      iv_expected_sha1 = is_request-expected_sha1
      iv_repo_branch   = li_repo->zif_abapgit_repo~ms_data-branch_name
      it_users         = lt_users
      iv_force         = is_request-force ).

    zcl_abapgit_git_porcelain=>delete_branch( iv_url    = li_repo->get_url( )
                                              is_branch = ls_branch ).

    " Users of the deleted branch work on the repository branch again
    rs_result-cleared_user_branches = zcl_abapgit_persistence_ortec=>move_user_branches(
                                        iv_url        = li_repo->get_url( )
                                        iv_branch     = lv_branch
                                        iv_new_branch = `` ).
    COMMIT WORK.

    rs_result-branch = lv_branch.
    rs_result-sha1   = ls_branch-sha1.

  ENDMETHOD.


  METHOD zif_abapgit_ortec_mcp_service~delete_tag.

    DATA li_repo TYPE REF TO zif_abapgit_repo_online.
    DATA lt_tags TYPE zif_abapgit_ortec_mcp=>ty_tags.
    DATA ls_api  LIKE LINE OF lt_tags.
    DATA ls_tag  TYPE zif_abapgit_git_definitions=>ty_git_tag.
    DATA lv_name TYPE string.

    li_repo = get_online_repo( iv_key ).
    check_switched_origin( li_repo ).
    lv_name = zcl_abapgit_ortec_mcp_rules=>normalize_tag( is_request-name ).

    set_git_credentials( li_repo ).
    lt_tags = get_tags( li_repo ).
    READ TABLE lt_tags INTO ls_api WITH KEY name = lv_name.
    IF sy-subrc <> 0.
      zcx_abapgit_ortec_mcp=>raise( iv_status = 404
                                    iv_code   = `tag_not_found`
                                    iv_text   = |Tag { lv_name } does not exist in the repository| ).
    ENDIF.
    zcl_abapgit_ortec_mcp_rules=>check_expected_sha1( iv_expected = is_request-expected_sha1
                                                      iv_actual   = ls_api-sha1
                                                      iv_ref      = lv_name
                                                      iv_code     = `tag_moved` ).

    " The ref holds the tag object of an annotated tag, else the commit
    ls_tag-name = lv_name.
    IF ls_api-annotated = abap_true.
      ls_tag-sha1 = ls_api-tag_sha1.
    ELSE.
      ls_tag-sha1 = ls_api-sha1.
    ENDIF.
    zcl_abapgit_git_porcelain=>delete_tag( iv_url = li_repo->get_url( )
                                           is_tag = ls_tag ).

    rs_result-tag  = lv_name.
    rs_result-sha1 = ls_api-sha1.

  ENDMETHOD.


  METHOD zif_abapgit_ortec_mcp_service~list_tags.

    DATA li_repo TYPE REF TO zif_abapgit_repo_online.

    li_repo = get_online_repo( iv_key ).
    set_git_credentials( li_repo ).
    rs_result-tags = get_tags( li_repo ).

  ENDMETHOD.


  METHOD zif_abapgit_ortec_mcp_service~rename_branch.

    DATA li_repo     TYPE REF TO zif_abapgit_repo_online.
    DATA ls_branch   TYPE zif_abapgit_git_definitions=>ty_git_branch.
    DATA lt_branches TYPE zif_abapgit_git_definitions=>ty_git_branch_list_tt.
    DATA lt_none     TYPE string_table.
    DATA ls_meta     TYPE zif_abapgit_persistence=>ty_repo_xml.
    DATA ls_mask     TYPE zif_abapgit_persistence=>ty_repo_meta_mask.
    DATA lv_branch   TYPE string.
    DATA lv_new      TYPE string.
    DATA lx_error    TYPE REF TO zcx_abapgit_exception.

    li_repo = get_online_repo( iv_key ).
    check_switched_origin( li_repo ).
    lv_branch = zcl_abapgit_ortec_mcp_rules=>normalize_branch( is_request-name ).
    lv_new    = zcl_abapgit_ortec_mcp_rules=>normalize_branch( is_request-new_name ).
    IF lv_new = lv_branch.
      zcx_abapgit_ortec_mcp=>raise( iv_status = 400
                                    iv_code   = `bad_request`
                                    iv_text   = `new_name must differ from name` ).
    ENDIF.

    set_git_credentials( li_repo ).
    ls_branch = find_branch( ii_repo   = li_repo
                             iv_branch = lv_branch ).
    lt_branches = get_branches( li_repo ).
    IF line_exists( lt_branches[ KEY name_key COMPONENTS name = lv_new ] ).
      zcx_abapgit_ortec_mcp=>raise( iv_status = 409
                                    iv_code   = `branch_exists`
                                    iv_text   = |Branch { lv_new } already exists| ).
    ENDIF.
    " The repository branch and user-specific branches move along, so they do not block a rename
    zcl_abapgit_ortec_mcp_rules=>check_branch_removal( is_branch        = ls_branch
                                                       iv_expected_sha1 = is_request-expected_sha1
                                                       iv_repo_branch   = ``
                                                       it_users         = lt_none
                                                       iv_force         = abap_false ).

    zcl_abapgit_git_porcelain=>create_branch( iv_url  = li_repo->get_url( )
                                              iv_name = lv_new
                                              iv_from = ls_branch-sha1 ).

    IF li_repo->zif_abapgit_repo~ms_data-branch_name = lv_branch.
      ls_meta-branch_name = lv_new.
      ls_mask-branch_name = abap_true.
      zcl_abapgit_persist_factory=>get_repo( )->update_metadata( iv_key         = li_repo->zif_abapgit_repo~get_key( )
                                                                 is_meta        = ls_meta
                                                                 is_change_mask = ls_mask ).
      rs_result-shared_switched = abap_true.
    ENDIF.
    rs_result-moved_user_branches = zcl_abapgit_persistence_ortec=>move_user_branches(
                                      iv_url        = li_repo->get_url( )
                                      iv_branch     = lv_branch
                                      iv_new_branch = lv_new ).
    COMMIT WORK.

    rs_result-old_branch = lv_branch.
    rs_result-branch     = lv_new.
    rs_result-sha1       = ls_branch-sha1.

    TRY.
        zcl_abapgit_git_porcelain=>delete_branch( iv_url    = li_repo->get_url( )
                                                  is_branch = ls_branch ).
      CATCH zcx_abapgit_exception INTO lx_error.
        zcx_abapgit_ortec_mcp=>raise(
          iv_status   = 422
          iv_code     = `abapgit_error`
          iv_text     = |{ lv_new } was created and the repository now uses it, but deleting { lv_branch } failed: | &&
                        |{ lx_error->get_text( ) } Delete it with delete-branch.|
          ix_previous = lx_error ).
    ENDTRY.

  ENDMETHOD.


  METHOD zif_abapgit_ortec_mcp_service~diff.

    DATA li_repo    TYPE REF TO zif_abapgit_repo_online.
    DATA lo_scope   TYPE REF TO zcl_abapgit_ortec_mcp_scope.
    DATA lt_changes TYPE ty_changes.
    DATA lt_entries TYPE ty_entries_by_file.
    DATA lo_index   TYPE REF TO zcl_abapgit_ortec_mcp_index.
    DATA ls_file    LIKE LINE OF rs_result-files.
    DATA lo_diff    TYPE REF TO zcl_abapgit_ortec_mcp_diff.
    DATA lv_text    TYPE string.
    DATA lv_size    TYPE i.
    DATA lv_max     TYPE i.

    FIELD-SYMBOLS <ls_change> LIKE LINE OF lt_changes.

    li_repo = get_online_repo( iv_key ).
    check_on_branch( li_repo ).
    lo_scope = create_scope( ii_repo  = li_repo
                             is_scope = is_request-scope ).
    set_git_credentials( li_repo ).

    lt_changes = compute_changes( ii_repo  = li_repo
                                  io_scope = lo_scope ).

    rs_result-branch  = li_repo->get_selected_branch( ).
    rs_result-head    = li_repo->get_current_remote( ).
    rs_result-context = clamp_context( is_request-context ).

    lv_max = is_request-max_bytes.
    IF lv_max <= 0.
      lv_max = zif_abapgit_ortec_mcp=>c_default-max_bytes.
    ENDIF.

    lo_index = NEW #( li_repo->zif_abapgit_repo~get_key( ) ).
    lt_entries = by_file( lo_index->list( ) ).

    LOOP AT lt_changes ASSIGNING <ls_change>.
      to_diff_file( EXPORTING is_change  = <ls_change>
                              iv_context = rs_result-context
                              it_entries = lt_entries
                    IMPORTING es_file    = ls_file
                              eo_diff    = lo_diff ).
      IF lo_diff IS BOUND AND ls_file-omitted = abap_false.
        IF rs_result-truncated = abap_false.
          lv_text = lo_diff->render_unified( <ls_change>-path && <ls_change>-filename ).
          IF lv_size + strlen( lv_text ) > lv_max.
            rs_result-truncated = abap_true.
          ELSE.
            ls_file-unified = lv_text.
            lv_size = lv_size + strlen( lv_text ).
          ENDIF.
        ENDIF.
        ls_file-omitted = rs_result-truncated.
      ENDIF.
      APPEND ls_file TO rs_result-files.
    ENDLOOP.

  ENDMETHOD.


  METHOD zif_abapgit_ortec_mcp_service~get_index.

    DATA li_repo    TYPE REF TO zif_abapgit_repo_online.
    DATA lt_entries TYPE zcl_abapgit_ortec_mcp_index=>ty_entries.
    DATA lt_remote  TYPE ty_files_by_name.
    DATA lt_files   TYPE zif_abapgit_git_definitions=>ty_files_tt.
    DATA ls_scope   TYPE zif_abapgit_ortec_mcp=>ty_scope.
    DATA lo_scope   TYPE REF TO zcl_abapgit_ortec_mcp_scope.
    DATA ls_api     LIKE LINE OF rs_result-entries.
    DATA lo_diff    TYPE REF TO zcl_abapgit_ortec_mcp_diff.
    DATA lv_base    TYPE xstring.
    DATA lv_data    TYPE xstring.
    DATA lv_context TYPE i.

    FIELD-SYMBOLS <ls_entry>  LIKE LINE OF lt_entries.
    FIELD-SYMBOLS <ls_remote> LIKE LINE OF lt_remote.

    li_repo = get_online_repo( iv_key ).
    rs_result-branch = li_repo->get_selected_branch( ).
    lt_entries = NEW zcl_abapgit_ortec_mcp_index( li_repo->zif_abapgit_repo~get_key( ) )->list( ).

    IF iv_diff = abap_true AND lt_entries IS NOT INITIAL.
      lv_context = clamp_context( iv_context ).
      set_git_credentials( li_repo ).
      ls_scope-type  = zif_abapgit_ortec_mcp=>c_scope-files.
      ls_scope-files = to_file_refs( lt_entries ).
      lo_scope = create_scope( ii_repo  = li_repo
                               is_scope = ls_scope ).
      lt_files = read_remote( ii_repo  = li_repo
                              io_scope = lo_scope ).
      INSERT LINES OF lt_files INTO TABLE lt_remote.
    ENDIF.

    LOOP AT lt_entries ASSIGNING <ls_entry>.
      ls_api = zcl_abapgit_ortec_mcp_index=>to_api( is_entry  = <ls_entry>
                                                    iv_branch = rs_result-branch ).
      IF iv_diff = abap_true.
        CLEAR: lv_base, lo_diff.
        lv_data = <ls_entry>-data.
        IF <ls_entry>-base_sha1 IS NOT INITIAL.
          READ TABLE lt_remote ASSIGNING <ls_remote>
            WITH TABLE KEY path     = <ls_entry>-path
                           filename = <ls_entry>-filename.
          IF sy-subrc <> 0 OR <ls_remote>-sha1 <> <ls_entry>-base_sha1.
            ls_api-unified = |(no diff: the file changed in the repository after staging, the base content is | &&
                             |not in the branch head; stage it again)|.
            APPEND ls_api TO rs_result-entries.
            CONTINUE.
          ENDIF.
          lv_base = <ls_remote>-data.
        ENDIF.
        IF zcl_abapgit_ortec_mcp_diff=>is_binary( iv_old = lv_base
                                                  iv_new = lv_data ) = abap_true.
          ls_api-unified = `(binary file)`.
        ELSE.
          TRY.
              lo_diff = zcl_abapgit_ortec_mcp_diff=>create( iv_old     = lv_base
                                                            iv_new     = lv_data
                                                            iv_context = lv_context ).
              ls_api-unified = lo_diff->render_unified( <ls_entry>-path && <ls_entry>-filename ).
              lo_diff->get_stats( IMPORTING ev_added   = ls_api-added
                                            ev_removed = ls_api-removed ).
            CATCH zcx_abapgit_exception cx_sy_conversion_error.
              ls_api-unified = `(binary file)`.
          ENDTRY.
        ENDIF.
      ENDIF.
      APPEND ls_api TO rs_result-entries.
    ENDLOOP.

  ENDMETHOD.


  METHOD zif_abapgit_ortec_mcp_service~get_info.

    DATA lv_language TYPE laiso.

    CALL FUNCTION 'CONVERSION_EXIT_ISOLA_OUTPUT'
      EXPORTING
        input  = sy-langu
      IMPORTING
        output = lv_language.

    rs_info-api_version        = zif_abapgit_ortec_mcp=>c_api_version.
    rs_info-abapgit_version    = zcl_abapgit_ortec_version=>get_display_version( ).
    rs_info-system_id          = sy-sysid.
    rs_info-client             = sy-mandt.
    rs_info-user               = sy-uname.
    rs_info-language           = lv_language.
    rs_info-user_branch_active = zcl_abapgit_user_branch=>is_user_branch_active( ).

  ENDMETHOD.


  METHOD zif_abapgit_ortec_mcp_service~get_repo.

    DATA li_repo TYPE REF TO zif_abapgit_repo_online.

    li_repo = get_online_repo( iv_key ).
    rs_repo = to_repo( ii_repo   = li_repo
                       it_counts = zcl_abapgit_ortec_mcp_index=>count_by_repo( ) ).
    IF iv_remote = abap_true.
      set_git_credentials( li_repo ).
      rs_repo-head_sha1 = li_repo->get_current_remote( ).
    ENDIF.

  ENDMETHOD.


  METHOD zif_abapgit_ortec_mcp_service~list_branches.

    DATA li_repo     TYPE REF TO zif_abapgit_repo_online.
    DATA lt_branches TYPE zif_abapgit_git_definitions=>ty_git_branch_list_tt.
    DATA ls_branch   LIKE LINE OF lt_branches.
    DATA ls_api      LIKE LINE OF rs_result-branches.

    li_repo = get_online_repo( iv_key ).
    set_git_credentials( li_repo ).
    rs_result-current = li_repo->get_selected_branch( ).
    lt_branches = get_branches( li_repo ).

    LOOP AT lt_branches INTO ls_branch.
      ls_api-name         = ls_branch-name.
      ls_api-display_name = ls_branch-display_name.
      ls_api-sha1         = ls_branch-sha1.
      ls_api-is_head      = ls_branch-is_head.
      ls_api-is_current   = xsdbool( ls_branch-name = rs_result-current ).
      APPEND ls_api TO rs_result-branches.
    ENDLOOP.
    SORT rs_result-branches BY name.

  ENDMETHOD.


  METHOD zif_abapgit_ortec_mcp_service~list_repos.

    DATA lt_repos   TYPE zif_abapgit_repo_srv=>ty_repo_list.
    DATA li_repo    TYPE REF TO zif_abapgit_repo.
    DATA lt_counts  TYPE zcl_abapgit_ortec_mcp_index=>ty_repo_counts.
    DATA lv_package TYPE string.
    DATA lv_name    TYPE string.

    lv_package = to_upper( condense( iv_package ) ).
    lv_name    = to_upper( condense( iv_name ) ).

    lt_repos  = zcl_abapgit_repo_srv=>get_instance( )->list( ).
    lt_counts = zcl_abapgit_ortec_mcp_index=>count_by_repo( ).

    LOOP AT lt_repos INTO li_repo.
      IF lv_package IS NOT INITIAL AND li_repo->get_package( ) <> lv_package.
        CONTINUE.
      ENDIF.
      IF lv_name IS NOT INITIAL AND find( val = to_upper( li_repo->get_name( ) ) sub = lv_name ) < 0.
        CONTINUE.
      ENDIF.
      APPEND to_repo( ii_repo   = li_repo
                      it_counts = lt_counts ) TO rs_result-repos.
    ENDLOOP.
    SORT rs_result-repos BY name key.

  ENDMETHOD.


  METHOD zif_abapgit_ortec_mcp_service~list_transports.

    TYPES:
      BEGIN OF ty_e070,
        trkorr     TYPE e070-trkorr,
        trfunction TYPE e070-trfunction,
        trstatus   TYPE e070-trstatus,
        as4user    TYPE e070-as4user,
        strkorr    TYPE e070-strkorr,
      END OF ty_e070,
      ty_e070_tt TYPE STANDARD TABLE OF ty_e070 WITH DEFAULT KEY.
    TYPES:
      BEGIN OF ty_text,
        trkorr  TYPE e07t-trkorr,
        langu   TYPE e07t-langu,
        as4text TYPE e07t-as4text,
      END OF ty_text.
    TYPES:
      BEGIN OF ty_count,
        trkorr       TYPE e071-trkorr,
        object_count TYPE i,
      END OF ty_count.

    DATA lv_user      TYPE syuname.
    DATA lt_requests  TYPE ty_e070_tt.
    DATA lt_tasks     TYPE ty_e070_tt.
    DATA lt_range     TYPE RANGE OF trkorr.
    DATA lt_texts     TYPE SORTED TABLE OF ty_text WITH NON-UNIQUE KEY trkorr.
    DATA lt_counts    TYPE HASHED TABLE OF ty_count WITH UNIQUE KEY trkorr.
    DATA ls_text      TYPE ty_text.
    DATA ls_count     TYPE ty_count.
    DATA ls_request   TYPE ty_e070.
    DATA ls_task      TYPE ty_e070.
    DATA ls_transport LIKE LINE OF rs_result-requests.
    DATA ls_api_task  LIKE LINE OF ls_transport-tasks.

    lv_user = to_upper( condense( iv_user ) ).
    IF lv_user IS INITIAL.
      lv_user = sy-uname.
    ENDIF.
    rs_result-user = lv_user.

    " Modifiable requests of the user or with a task of the user
    SELECT trkorr, trfunction, trstatus, as4user, strkorr
      FROM e070
      WHERE strkorr = @space
        AND trstatus IN ( 'D', 'L' )
        AND ( as4user = @lv_user
              OR trkorr IN ( SELECT strkorr FROM e070 WHERE as4user = @lv_user AND strkorr <> @space ) )
      INTO TABLE @lt_requests.
    IF lt_requests IS INITIAL.
      RETURN.
    ENDIF.

    SELECT trkorr, trfunction, trstatus, as4user, strkorr
      FROM e070
      FOR ALL ENTRIES IN @lt_requests
      WHERE strkorr = @lt_requests-trkorr
      INTO TABLE @lt_tasks.
    IF iv_include_released_tasks = abap_false.
      DELETE lt_tasks WHERE trstatus <> 'D' AND trstatus <> 'L'.
    ENDIF.

    LOOP AT lt_requests INTO ls_request.
      APPEND VALUE #( sign = 'I' option = 'EQ' low = ls_request-trkorr ) TO lt_range.
    ENDLOOP.
    LOOP AT lt_tasks INTO ls_task.
      APPEND VALUE #( sign = 'I' option = 'EQ' low = ls_task-trkorr ) TO lt_range.
    ENDLOOP.

    SELECT trkorr, langu, as4text
      FROM e07t
      WHERE trkorr IN @lt_range
      INTO TABLE @lt_texts.

    SELECT trkorr, COUNT(*) AS object_count
      FROM e071
      WHERE trkorr IN @lt_range
      GROUP BY trkorr
      INTO TABLE @lt_counts.

    SORT lt_requests BY trkorr.
    SORT lt_tasks BY strkorr trkorr.

    LOOP AT lt_requests INTO ls_request.
      CLEAR ls_transport.
      ls_transport-trkorr = ls_request-trkorr.
      ls_transport-owner  = ls_request-as4user.
      ls_transport-status = ls_request-trstatus.
      ls_transport-type   = ls_request-trfunction.
      READ TABLE lt_texts INTO ls_text WITH KEY trkorr = ls_request-trkorr langu = sy-langu.
      IF sy-subrc <> 0.
        READ TABLE lt_texts INTO ls_text WITH TABLE KEY trkorr = ls_request-trkorr.
      ENDIF.
      IF sy-subrc = 0.
        ls_transport-text = ls_text-as4text.
      ENDIF.
      READ TABLE lt_counts INTO ls_count WITH TABLE KEY trkorr = ls_request-trkorr.
      IF sy-subrc = 0.
        ls_transport-object_count = ls_count-object_count.
      ENDIF.

      LOOP AT lt_tasks INTO ls_task WHERE strkorr = ls_request-trkorr.
        CLEAR ls_api_task.
        ls_api_task-trkorr = ls_task-trkorr.
        ls_api_task-owner  = ls_task-as4user.
        ls_api_task-status = ls_task-trstatus.
        ls_api_task-type   = ls_task-trfunction.
        READ TABLE lt_texts INTO ls_text WITH KEY trkorr = ls_task-trkorr langu = sy-langu.
        IF sy-subrc <> 0.
          READ TABLE lt_texts INTO ls_text WITH TABLE KEY trkorr = ls_task-trkorr.
        ENDIF.
        IF sy-subrc = 0.
          ls_api_task-text = ls_text-as4text.
        ENDIF.
        READ TABLE lt_counts INTO ls_count WITH TABLE KEY trkorr = ls_task-trkorr.
        IF sy-subrc = 0.
          ls_api_task-object_count = ls_count-object_count.
        ENDIF.
        APPEND ls_api_task TO ls_transport-tasks.
      ENDLOOP.

      APPEND ls_transport TO rs_result-requests.
    ENDLOOP.

  ENDMETHOD.


  METHOD zif_abapgit_ortec_mcp_service~stage.

    DATA li_repo     TYPE REF TO zif_abapgit_repo_online.
    DATA lo_scope    TYPE REF TO zcl_abapgit_ortec_mcp_scope.
    DATA lo_index    TYPE REF TO zcl_abapgit_ortec_mcp_index.
    DATA lt_changes  TYPE ty_changes.
    DATA lt_new      TYPE zcl_abapgit_ortec_mcp_index=>ty_entries.
    DATA ls_decision TYPE zcl_abapgit_ortec_mcp_rules=>ty_stage_decision.
    DATA ls_entry    TYPE zcl_abapgit_ortec_mcp_index=>ty_entry.
    DATA ls_staged   LIKE LINE OF rs_result-staged.
    DATA ls_skipped  LIKE LINE OF rs_result-skipped.
    DATA lv_branch   TYPE string.

    FIELD-SYMBOLS <ls_change> LIKE LINE OF lt_changes.

    li_repo = get_online_repo( iv_key ).
    check_on_branch( li_repo ).
    lo_scope = create_scope( ii_repo  = li_repo
                             is_scope = is_request-scope ).
    set_git_credentials( li_repo ).

    lt_changes = compute_changes( ii_repo  = li_repo
                                  io_scope = lo_scope ).
    lv_branch = li_repo->get_selected_branch( ).

    LOOP AT lt_changes ASSIGNING <ls_change>.
      ls_decision = zcl_abapgit_ortec_mcp_rules=>stage_decision( iv_lstate        = <ls_change>-lstate
                                                                 iv_rstate        = <ls_change>-rstate
                                                                 iv_local_exists  = <ls_change>-local_exists
                                                                 iv_local_sha1    = <ls_change>-local_sha1
                                                                 iv_remote_exists = <ls_change>-remote_exists
                                                                 iv_remote_sha1   = <ls_change>-remote_sha1
                                                                 iv_force         = is_request-force ).
      IF ls_decision-method IS INITIAL.
        ls_skipped-path     = <ls_change>-path.
        ls_skipped-filename = <ls_change>-filename.
        ls_skipped-reason   = ls_decision-skip.
        APPEND ls_skipped TO rs_result-skipped.
        CONTINUE.
      ENDIF.

      CLEAR ls_entry.
      ls_entry-path       = <ls_change>-path.
      ls_entry-filename   = <ls_change>-filename.
      ls_entry-obj_type   = <ls_change>-obj_type.
      ls_entry-obj_name   = <ls_change>-obj_name.
      ls_entry-method     = ls_decision-method.
      ls_entry-lstate     = <ls_change>-lstate.
      ls_entry-rstate     = <ls_change>-rstate.
      ls_entry-branch     = lv_branch.
      ls_entry-base_sha1  = <ls_change>-remote_sha1.
      ls_entry-local_sha1 = <ls_change>-local_sha1.
      IF ls_decision-method = zif_abapgit_ortec_mcp=>c_method-add.
        ls_entry-data_sha1 = <ls_change>-local_sha1.
        ls_entry-data      = <ls_change>-local_data.
      ENDIF.
      APPEND ls_entry TO lt_new.

      CLEAR ls_staged.
      ls_staged-path      = ls_entry-path.
      ls_staged-filename  = ls_entry-filename.
      ls_staged-method    = ls_entry-method.
      ls_staged-data_sha1 = ls_entry-data_sha1.
      APPEND ls_staged TO rs_result-staged.
    ENDLOOP.

    IF lt_new IS INITIAL.
      RETURN.
    ENDIF.

    lo_index = NEW #( li_repo->zif_abapgit_repo~get_key( ) ).
    LOOP AT lt_new INTO ls_entry.
      lo_index->put( ls_entry ).
    ENDLOOP.
    COMMIT WORK.

  ENDMETHOD.


  METHOD zif_abapgit_ortec_mcp_service~stage_patch.

    DATA li_repo      TYPE REF TO zif_abapgit_repo_online.
    DATA lo_index     TYPE REF TO zcl_abapgit_ortec_mcp_index.
    DATA lo_scope     TYPE REF TO zcl_abapgit_ortec_mcp_scope.
    DATA ls_scope     TYPE zif_abapgit_ortec_mcp=>ty_scope.
    DATA lt_changes   TYPE ty_changes.
    DATA lt_new       TYPE zcl_abapgit_ortec_mcp_index=>ty_entries.
    DATA ls_patch     LIKE LINE OF is_request-patches.
    DATA ls_change    TYPE ty_change.
    DATA ls_entry     TYPE zcl_abapgit_ortec_mcp_index=>ty_entry.
    DATA ls_selection TYPE zcl_abapgit_ortec_mcp_diff=>ty_selection.
    DATA ls_apply     TYPE zcl_abapgit_ortec_mcp_diff=>ty_apply_result.
    DATA ls_staged    LIKE LINE OF rs_result-staged.
    DATA lo_diff      TYPE REF TO zcl_abapgit_ortec_mcp_diff.
    DATA lv_path      TYPE string.
    DATA lv_branch    TYPE string.
    DATA lx_error     TYPE REF TO zcx_abapgit_ortec_mcp.

    li_repo = get_online_repo( iv_key ).
    check_on_branch( li_repo ).

    IF is_request-patches IS INITIAL.
      zcx_abapgit_ortec_mcp=>raise( iv_status = 400
                                    iv_code   = `bad_request`
                                    iv_text   = `patches is empty` ).
    ENDIF.

    " 1. One status computation for all files of the request
    ls_scope-type = zif_abapgit_ortec_mcp=>c_scope-files.
    LOOP AT is_request-patches INTO ls_patch.
      APPEND VALUE #( path     = ls_patch-path
                      filename = ls_patch-filename ) TO ls_scope-files.
    ENDLOOP.
    lo_scope = create_scope( ii_repo  = li_repo
                             is_scope = ls_scope ).
    set_git_credentials( li_repo ).
    lt_changes = compute_changes( ii_repo  = li_repo
                                  io_scope = lo_scope ).
    lv_branch = li_repo->get_selected_branch( ).

    " 2. Validate and apply every patch before anything is written
    LOOP AT is_request-patches INTO ls_patch.
      lv_path = zcl_abapgit_ortec_mcp_scope=>normalize_path( ls_patch-path ).
      READ TABLE lt_changes INTO ls_change WITH KEY path     = lv_path
                                                    filename = ls_patch-filename.
      IF sy-subrc <> 0.
        zcx_abapgit_ortec_mcp=>raise(
          iv_status  = 404
          iv_code    = `file_not_found`
          iv_text    = |{ lv_path }{ ls_patch-filename } has no change between the system and the repository|
          it_details = VALUE #( ( path = lv_path filename = ls_patch-filename reason = `no change` ) ) ).
      ENDIF.

      IF ls_patch-local_sha1 <> ls_change-local_sha1 OR ls_patch-remote_sha1 <> ls_change-remote_sha1.
        zcx_abapgit_ortec_mcp=>raise(
          iv_status  = 409
          iv_code    = `diff_outdated`
          iv_text    = |{ lv_path }{ ls_patch-filename } changed since the diff. Run the diff again.|
          it_details = VALUE #( ( path = lv_path filename = ls_patch-filename reason = `fingerprint differs` ) ) ).
      ENDIF.

      ls_selection-hunks = ls_patch-hunks.
      ls_selection-lines = ls_patch-lines.
      DELETE ls_selection-lines WHERE table_line IS INITIAL.
      IF ls_selection-hunks IS INITIAL AND ls_selection-lines IS INITIAL.
        zcx_abapgit_ortec_mcp=>raise(
          iv_status  = 422
          iv_code    = `empty_selection`
          iv_text    = |No hunk or line selected for { lv_path }{ ls_patch-filename }|
          it_details = VALUE #( ( path = lv_path filename = ls_patch-filename reason = `empty selection` ) ) ).
      ENDIF.

      CLEAR lo_diff.
      IF zcl_abapgit_ortec_mcp_diff=>is_binary( iv_old = ls_change-remote_data
                                                iv_new = ls_change-local_data ) = abap_false.
        TRY.
            lo_diff = zcl_abapgit_ortec_mcp_diff=>create( iv_old     = ls_change-remote_data
                                                          iv_new     = ls_change-local_data
                                                          iv_context = clamp_context( ls_patch-context ) ).
          CATCH zcx_abapgit_exception cx_sy_conversion_error.
            CLEAR lo_diff.
        ENDTRY.
      ENDIF.
      IF lo_diff IS NOT BOUND OR lo_diff->is_patchable( ) = abap_false OR lo_diff->has_changes( ) = abap_false.
        zcx_abapgit_ortec_mcp=>raise(
          iv_status  = 422
          iv_code    = `not_patchable`
          iv_text    = |{ lv_path }{ ls_patch-filename } cannot be staged partially (binary, newline-only or | &&
                       |irregular diff). Stage the whole file.|
          it_details = VALUE #( ( path = lv_path filename = ls_patch-filename reason = `not patchable` ) ) ).
      ENDIF.

      TRY.
          ls_apply = lo_diff->apply( ls_selection ).
        CATCH zcx_abapgit_ortec_mcp INTO lx_error.
          zcx_abapgit_ortec_mcp=>raise(
            iv_status   = lx_error->mv_status
            iv_code     = lx_error->mv_code
            iv_text     = |{ lv_path }{ ls_patch-filename }: { lx_error->mv_text }|
            it_details  = VALUE #( ( path = lv_path filename = ls_patch-filename reason = lx_error->mv_text ) )
            ix_previous = lx_error ).
      ENDTRY.

      CLEAR ls_entry.
      ls_entry-path       = lv_path.
      ls_entry-filename   = ls_patch-filename.
      ls_entry-obj_type   = ls_change-obj_type.
      ls_entry-obj_name   = ls_change-obj_name.
      ls_entry-lstate     = ls_change-lstate.
      ls_entry-rstate     = ls_change-rstate.
      ls_entry-branch     = lv_branch.
      ls_entry-base_sha1  = ls_change-remote_sha1.
      ls_entry-local_sha1 = ls_change-local_sha1.
      IF ls_apply-complete = abap_true.
        " All changes selected: the whole file, byte-exact
        IF ls_change-local_exists = abap_true.
          ls_entry-method    = zif_abapgit_ortec_mcp=>c_method-add.
          ls_entry-data      = ls_change-local_data.
          ls_entry-data_sha1 = ls_change-local_sha1.
        ELSE.
          ls_entry-method = zif_abapgit_ortec_mcp=>c_method-rm.
        ENDIF.
      ELSE.
        ls_entry-method    = zif_abapgit_ortec_mcp=>c_method-add.
        ls_entry-patched   = abap_true.
        ls_entry-selection = ls_selection.
        ls_entry-data      = ls_apply-data.
        ls_entry-data_sha1 = zcl_abapgit_hash=>sha1_blob( ls_apply-data ).
      ENDIF.
      APPEND ls_entry TO lt_new.

      CLEAR ls_staged.
      ls_staged-path      = ls_entry-path.
      ls_staged-filename  = ls_entry-filename.
      ls_staged-method    = ls_entry-method.
      ls_staged-patched   = ls_entry-patched.
      ls_staged-added     = ls_apply-added.
      ls_staged-removed   = ls_apply-removed.
      ls_staged-data_sha1 = ls_entry-data_sha1.
      APPEND ls_staged TO rs_result-staged.
    ENDLOOP.

    " 3. Index
    lo_index = NEW #( li_repo->zif_abapgit_repo~get_key( ) ).
    LOOP AT lt_new INTO ls_entry.
      lo_index->put( ls_entry ).
    ENDLOOP.
    COMMIT WORK.

  ENDMETHOD.


  METHOD zif_abapgit_ortec_mcp_service~status.

    DATA li_repo    TYPE REF TO zif_abapgit_repo_online.
    DATA lo_scope   TYPE REF TO zcl_abapgit_ortec_mcp_scope.
    DATA lt_changes TYPE ty_changes.
    DATA lt_page    TYPE ty_changes.
    DATA lt_list    TYPE zcl_abapgit_ortec_mcp_index=>ty_entries.
    DATA lt_entries TYPE ty_entries_by_file.
    DATA lv_offset  TYPE i.
    DATA lv_limit   TYPE i.
    DATA lv_from    TYPE i.
    DATA lv_to      TYPE i.

    FIELD-SYMBOLS <ls_change> LIKE LINE OF lt_changes.
    FIELD-SYMBOLS <ls_entry>  LIKE LINE OF lt_list.

    li_repo = get_online_repo( iv_key ).
    check_on_branch( li_repo ).
    lo_scope = create_scope( ii_repo  = li_repo
                             is_scope = is_request-scope ).
    set_git_credentials( li_repo ).

    lt_changes = compute_changes( ii_repo  = li_repo
                                  io_scope = lo_scope ).

    rs_result-branch = li_repo->get_selected_branch( ).
    rs_result-head   = li_repo->get_current_remote( ).

    lt_list    = NEW zcl_abapgit_ortec_mcp_index( li_repo->zif_abapgit_repo~get_key( ) )->list( ).
    lt_entries = by_file( lt_list ).

    LOOP AT lt_changes ASSIGNING <ls_change>.
      rs_result-summary-total = rs_result-summary-total + 1.
      CASE <ls_change>-change.
        WHEN zif_abapgit_ortec_mcp=>c_change-added.
          rs_result-summary-added = rs_result-summary-added + 1.
        WHEN zif_abapgit_ortec_mcp=>c_change-modified.
          rs_result-summary-modified = rs_result-summary-modified + 1.
        WHEN zif_abapgit_ortec_mcp=>c_change-deleted.
          rs_result-summary-deleted = rs_result-summary-deleted + 1.
        WHEN zif_abapgit_ortec_mcp=>c_change-remote_ahead.
          rs_result-summary-remote_ahead = rs_result-summary-remote_ahead + 1.
        WHEN zif_abapgit_ortec_mcp=>c_change-diverged.
          rs_result-summary-diverged = rs_result-summary-diverged + 1.
      ENDCASE.
      IF line_exists( lt_entries[ path     = <ls_change>-path
                                  filename = <ls_change>-filename ] ).
        rs_result-summary-staged = rs_result-summary-staged + 1.
      ENDIF.
    ENDLOOP.

    lv_offset = is_request-offset.
    lv_limit  = is_request-limit.
    zcl_abapgit_ortec_mcp_rules=>normalize_paging( CHANGING cv_offset = lv_offset
                                                            cv_limit  = lv_limit ).
    rs_result-offset = lv_offset.
    rs_result-limit  = lv_limit.
    lv_from = lv_offset + 1.
    lv_to   = lv_offset + lv_limit.

    LOOP AT lt_changes ASSIGNING <ls_change> FROM lv_from TO lv_to.
      APPEND <ls_change> TO lt_page.
      APPEND to_status_file( is_change  = <ls_change>
                             it_entries = lt_entries ) TO rs_result-files.
    ENDLOOP.

    IF is_request-with_changed_by = abap_true AND lt_page IS NOT INITIAL.
      add_changed_by( EXPORTING ii_repo    = li_repo
                                it_changes = lt_page
                      CHANGING  ct_files   = rs_result-files ).
    ENDIF.

    LOOP AT lt_list ASSIGNING <ls_entry>.
      APPEND zcl_abapgit_ortec_mcp_index=>to_api( is_entry  = <ls_entry>
                                                  iv_branch = rs_result-branch ) TO rs_result-index.
    ENDLOOP.

  ENDMETHOD.


  METHOD zif_abapgit_ortec_mcp_service~unstage.

    DATA li_repo  TYPE REF TO zif_abapgit_repo_online.
    DATA lo_index TYPE REF TO zcl_abapgit_ortec_mcp_index.
    DATA lt_files TYPE zif_abapgit_ortec_mcp=>ty_file_refs.
    DATA ls_file  LIKE LINE OF lt_files.

    li_repo = get_online_repo( iv_key ).
    lo_index = NEW #( li_repo->zif_abapgit_repo~get_key( ) ).

    IF is_request-all = abap_true.
      rs_result-removed = lo_index->delete_all( ).
    ELSEIF is_request-files IS NOT INITIAL.
      LOOP AT is_request-files INTO ls_file.
        ls_file-path = zcl_abapgit_ortec_mcp_scope=>normalize_path( ls_file-path ).
        APPEND ls_file TO lt_files.
      ENDLOOP.
      rs_result-removed = lo_index->delete_files( lt_files ).
    ELSEIF is_request-objects IS NOT INITIAL.
      rs_result-removed = lo_index->delete_objects( is_request-objects ).
    ELSE.
      zcx_abapgit_ortec_mcp=>raise( iv_status = 400
                                    iv_code   = `bad_request`
                                    iv_text   = `Give files, objects or all: true` ).
    ENDIF.
    COMMIT WORK.

  ENDMETHOD.
ENDCLASS.

