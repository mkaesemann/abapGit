"! Persistent index of the abapGit Agent API (table ZAOG_MCP_INDEX): the staged content per user and repository.
"! See docs/ortec/agent-api, section 8. The caller owns the LUW: this class never runs COMMIT WORK.
CLASS zcl_abapgit_ortec_mcp_index DEFINITION
  PUBLIC
  FINAL
  CREATE PUBLIC.

  PUBLIC SECTION.

    TYPES:
      BEGIN OF ty_entry,
        path       TYPE string,
        filename   TYPE string,
        obj_type   TYPE trobjtype,
        obj_name   TYPE sobj_name,
        method     TYPE zif_abapgit_definitions=>ty_method,
        patched    TYPE abap_bool,
        selection  TYPE zcl_abapgit_ortec_mcp_diff=>ty_selection,
        lstate     TYPE zif_abapgit_git_definitions=>ty_item_state,
        rstate     TYPE zif_abapgit_git_definitions=>ty_item_state,
        branch     TYPE string,
        base_sha1  TYPE zif_abapgit_git_definitions=>ty_sha1,
        local_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1,
        data_sha1  TYPE zif_abapgit_git_definitions=>ty_sha1,
        data       TYPE xstring,
        staged_at  TYPE timestampl,
      END OF ty_entry,
      ty_entries TYPE STANDARD TABLE OF ty_entry WITH DEFAULT KEY.

    TYPES:
      BEGIN OF ty_repo_count,
        repo_key TYPE zaog_mcp_index-repo_key,
        entries  TYPE i,
      END OF ty_repo_count,
      ty_repo_counts TYPE HASHED TABLE OF ty_repo_count WITH UNIQUE KEY repo_key.

    CONSTANTS c_retention_days TYPE i VALUE 30.

    "! Key of a file: SHA1 of path and filename (the path always ends with a slash, so the split is unique)
    CLASS-METHODS file_id
      IMPORTING
        !iv_path          TYPE string
        !iv_filename      TYPE string
      RETURNING
        VALUE(rv_file_id) TYPE zaog_mcp_index-file_id
      RAISING
        zcx_abapgit_exception.
    "! Number of index entries per repository of a user (one read for the repository list)
    CLASS-METHODS count_by_repo
      IMPORTING
        !iv_user         TYPE syuname DEFAULT sy-uname
      RETURNING
        VALUE(rt_counts) TYPE ty_repo_counts.
    "! Deletes the user's entries (all repositories) staged before today minus the retention days
    CLASS-METHODS housekeeping
      IMPORTING
        !iv_user          TYPE syuname DEFAULT sy-uname
        !iv_today         TYPE d DEFAULT sy-datum
      RETURNING
        VALUE(rv_deleted) TYPE i.
    "! Stage for the push: add (content) or rm per entry, with the object as status
    CLASS-METHODS to_stage
      IMPORTING
        !it_entries     TYPE ty_entries
      RETURNING
        VALUE(ro_stage) TYPE REF TO zcl_abapgit_stage
      RAISING
        zcx_abapgit_exception.
    "! API representation (JSON contract); stale = staged on another branch than iv_branch
    CLASS-METHODS to_api
      IMPORTING
        !is_entry     TYPE ty_entry
        !iv_branch    TYPE string
      RETURNING
        VALUE(rs_api) TYPE zif_abapgit_ortec_mcp=>ty_index_entry.
    "! ISO 8601 UTC without fractions (2026-12-10T17:00:00Z); empty for an initial time stamp
    CLASS-METHODS to_iso_timestamp
      IMPORTING
        !iv_timestamp TYPE timestampl
      RETURNING
        VALUE(rv_iso) TYPE string.

    METHODS constructor
      IMPORTING
        !iv_repo_key TYPE zif_abapgit_persistence=>ty_repo-key
        !iv_user     TYPE syuname DEFAULT sy-uname.
    "! All entries of the user and repository, sorted by path and filename
    METHODS list
      RETURNING
        VALUE(rt_entries) TYPE ty_entries.
    "! One entry; initial if the file is not staged
    METHODS read
      IMPORTING
        !iv_path        TYPE string
        !iv_filename    TYPE string
      RETURNING
        VALUE(rs_entry) TYPE ty_entry
      RAISING
        zcx_abapgit_exception.
    "! Inserts or replaces the entry of the file (staging is idempotent)
    METHODS put
      IMPORTING
        !is_entry TYPE ty_entry
      RAISING
        zcx_abapgit_exception.
    METHODS delete_files
      IMPORTING
        !it_files         TYPE zif_abapgit_ortec_mcp=>ty_file_refs
      RETURNING
        VALUE(rv_deleted) TYPE i
      RAISING
        zcx_abapgit_exception.
    METHODS delete_objects
      IMPORTING
        !it_objects       TYPE zif_abapgit_ortec_mcp=>ty_objects
      RETURNING
        VALUE(rv_deleted) TYPE i.
    METHODS delete_all
      RETURNING
        VALUE(rv_deleted) TYPE i.
    METHODS count
      RETURNING
        VALUE(rv_count) TYPE i.
    "! Number of entries staged on another branch than iv_branch
    METHODS count_stale
      IMPORTING
        !iv_branch      TYPE string
      RETURNING
        VALUE(rv_count) TYPE i.

  PROTECTED SECTION.
  PRIVATE SECTION.

    TYPES ty_rows TYPE STANDARD TABLE OF zaog_mcp_index WITH DEFAULT KEY.

    DATA mv_repo_key TYPE zaog_mcp_index-repo_key.
    DATA mv_user TYPE zaog_mcp_index-uname.

    CLASS-METHODS selection_to_json
      IMPORTING
        !is_selection  TYPE zcl_abapgit_ortec_mcp_diff=>ty_selection
      RETURNING
        VALUE(rv_json) TYPE string
      RAISING
        zcx_abapgit_exception.
    CLASS-METHODS selection_from_json
      IMPORTING
        !iv_json            TYPE string
      RETURNING
        VALUE(rs_selection) TYPE zcl_abapgit_ortec_mcp_diff=>ty_selection.
    CLASS-METHODS to_entry
      IMPORTING
        !is_row         TYPE zaog_mcp_index
      RETURNING
        VALUE(rs_entry) TYPE ty_entry.
ENDCLASS.



CLASS zcl_abapgit_ortec_mcp_index IMPLEMENTATION.


  METHOD constructor.
    mv_repo_key = iv_repo_key.
    mv_user     = iv_user.
  ENDMETHOD.


  METHOD count.
    SELECT COUNT(*) FROM zaog_mcp_index
      WHERE uname    = @mv_user
        AND repo_key = @mv_repo_key
      INTO @rv_count.
  ENDMETHOD.


  METHOD count_by_repo.

    DATA lt_keys TYPE STANDARD TABLE OF zaog_mcp_index-repo_key WITH DEFAULT KEY.
    DATA ls_count TYPE ty_repo_count.
    FIELD-SYMBOLS <lv_key> LIKE LINE OF lt_keys.
    FIELD-SYMBOLS <ls_count> LIKE LINE OF rt_counts.

    SELECT repo_key FROM zaog_mcp_index
      WHERE uname = @iv_user
      INTO TABLE @lt_keys.

    LOOP AT lt_keys ASSIGNING <lv_key>.
      READ TABLE rt_counts WITH TABLE KEY repo_key = <lv_key> ASSIGNING <ls_count>.
      IF sy-subrc = 0.
        <ls_count>-entries = <ls_count>-entries + 1.
      ELSE.
        ls_count-repo_key = <lv_key>.
        ls_count-entries  = 1.
        INSERT ls_count INTO TABLE rt_counts.
      ENDIF.
    ENDLOOP.

  ENDMETHOD.


  METHOD count_stale.
    SELECT COUNT(*) FROM zaog_mcp_index
      WHERE uname    = @mv_user
        AND repo_key = @mv_repo_key
        AND branch  <> @iv_branch
      INTO @rv_count.
  ENDMETHOD.


  METHOD delete_all.
    DELETE FROM zaog_mcp_index
      WHERE uname    = @mv_user
        AND repo_key = @mv_repo_key.
    rv_deleted = sy-dbcnt.
  ENDMETHOD.


  METHOD delete_files.

    DATA lt_keys TYPE ty_rows.
    DATA ls_key LIKE LINE OF lt_keys.
    FIELD-SYMBOLS <ls_file> LIKE LINE OF it_files.

    LOOP AT it_files ASSIGNING <ls_file>.
      ls_key-uname    = mv_user.
      ls_key-repo_key = mv_repo_key.
      ls_key-file_id  = file_id( iv_path     = <ls_file>-path
                                 iv_filename = <ls_file>-filename ).
      APPEND ls_key TO lt_keys.
    ENDLOOP.

    SORT lt_keys BY file_id.
    DELETE ADJACENT DUPLICATES FROM lt_keys COMPARING file_id.
    IF lt_keys IS INITIAL.
      RETURN.
    ENDIF.

    DELETE zaog_mcp_index FROM TABLE @lt_keys.
    rv_deleted = sy-dbcnt.

  ENDMETHOD.


  METHOD delete_objects.

    DATA lv_type TYPE zaog_mcp_index-obj_type.
    DATA lv_name TYPE zaog_mcp_index-obj_name.
    FIELD-SYMBOLS <ls_object> LIKE LINE OF it_objects.

    LOOP AT it_objects ASSIGNING <ls_object>.
      lv_type = to_upper( <ls_object>-type ).
      lv_name = to_upper( <ls_object>-name ).
      IF lv_type IS INITIAL OR lv_name IS INITIAL.
        " root files have no object; they are removed by file
        CONTINUE.
      ENDIF.
      DELETE FROM zaog_mcp_index
        WHERE uname    = @mv_user
          AND repo_key = @mv_repo_key
          AND obj_type = @lv_type
          AND obj_name = @lv_name.
      rv_deleted = rv_deleted + sy-dbcnt.
    ENDLOOP.

  ENDMETHOD.


  METHOD file_id.
    rv_file_id = zcl_abapgit_hash=>sha1_string( iv_path && iv_filename ).
  ENDMETHOD.


  METHOD housekeeping.

    CONSTANTS lc_utc TYPE tznzone VALUE 'UTC'.
    DATA lv_date TYPE d.
    DATA lv_time TYPE t.
    DATA lv_short TYPE timestamp.
    DATA lv_limit TYPE timestampl.

    lv_date = iv_today - c_retention_days.
    CONVERT DATE lv_date TIME lv_time INTO TIME STAMP lv_short TIME ZONE lc_utc.
    lv_limit = lv_short.

    DELETE FROM zaog_mcp_index
      WHERE uname     = @iv_user
        AND staged_at < @lv_limit.
    rv_deleted = sy-dbcnt.

  ENDMETHOD.


  METHOD list.

    DATA lt_rows TYPE ty_rows.
    FIELD-SYMBOLS <ls_row> LIKE LINE OF lt_rows.

    SELECT * FROM zaog_mcp_index
      WHERE uname    = @mv_user
        AND repo_key = @mv_repo_key
      INTO TABLE @lt_rows.

    SORT lt_rows BY path filename.
    LOOP AT lt_rows ASSIGNING <ls_row>.
      APPEND to_entry( <ls_row> ) TO rt_entries.
    ENDLOOP.

  ENDMETHOD.


  METHOD put.

    DATA ls_row TYPE zaog_mcp_index.

    IF is_entry-path IS INITIAL OR is_entry-filename IS INITIAL.
      zcx_abapgit_exception=>raise( 'Index entry without path or filename' ).
    ENDIF.
    IF is_entry-method <> zif_abapgit_definitions=>c_method-add
        AND is_entry-method <> zif_abapgit_definitions=>c_method-rm.
      zcx_abapgit_exception=>raise( |Invalid index method "{ is_entry-method }"| ).
    ENDIF.

    ls_row = CORRESPONDING #( is_entry EXCEPT selection ).
    ls_row-uname     = mv_user.
    ls_row-repo_key  = mv_repo_key.
    ls_row-file_id   = file_id( iv_path     = is_entry-path
                                iv_filename = is_entry-filename ).
    ls_row-selection = selection_to_json( is_entry-selection ).
    IF ls_row-staged_at IS INITIAL.
      GET TIME STAMP FIELD ls_row-staged_at.
    ENDIF.

    MODIFY zaog_mcp_index FROM @ls_row.

  ENDMETHOD.


  METHOD read.

    DATA ls_row TYPE zaog_mcp_index.
    DATA lv_file_id TYPE zaog_mcp_index-file_id.

    lv_file_id = file_id( iv_path     = iv_path
                          iv_filename = iv_filename ).

    SELECT SINGLE * FROM zaog_mcp_index
      WHERE uname    = @mv_user
        AND repo_key = @mv_repo_key
        AND file_id  = @lv_file_id
      INTO @ls_row.
    IF sy-subrc = 0.
      rs_entry = to_entry( ls_row ).
    ENDIF.

  ENDMETHOD.


  METHOD selection_from_json.

    IF iv_json IS INITIAL.
      RETURN.
    ENDIF.

    TRY.
        zcl_abapgit_ajson=>parse( iv_json )->to_abap( IMPORTING ev_container = rs_selection ).
      CATCH zcx_abapgit_ajson_error.
        " written by this class only; an unreadable selection is display information, not content
        CLEAR rs_selection.
    ENDTRY.

  ENDMETHOD.


  METHOD selection_to_json.

    DATA li_json TYPE REF TO zif_abapgit_ajson.
    DATA lx_error TYPE REF TO zcx_abapgit_ajson_error.

    IF is_selection IS INITIAL.
      RETURN.
    ENDIF.

    TRY.
        li_json = zcl_abapgit_ajson=>new( iv_keep_item_order = abap_true ).
        li_json->set( iv_path         = `/`
                      iv_val          = is_selection
                      iv_ignore_empty = abap_false ).
        rv_json = li_json->stringify( ).
      CATCH zcx_abapgit_ajson_error INTO lx_error.
        zcx_abapgit_exception=>raise_with_text( lx_error ).
    ENDTRY.

  ENDMETHOD.


  METHOD to_api.
    rs_api-path       = is_entry-path.
    rs_api-filename   = is_entry-filename.
    rs_api-obj_type   = is_entry-obj_type.
    rs_api-obj_name   = is_entry-obj_name.
    rs_api-method     = is_entry-method.
    rs_api-patched    = is_entry-patched.
    rs_api-selection  = is_entry-selection.
    rs_api-lstate     = is_entry-lstate.
    rs_api-rstate     = is_entry-rstate.
    rs_api-branch     = is_entry-branch.
    rs_api-base_sha1  = is_entry-base_sha1.
    rs_api-local_sha1 = is_entry-local_sha1.
    rs_api-data_sha1  = is_entry-data_sha1.
    rs_api-staged_at  = to_iso_timestamp( is_entry-staged_at ).
    rs_api-stale      = xsdbool( is_entry-branch <> iv_branch ).
  ENDMETHOD.


  METHOD to_entry.
    rs_entry = CORRESPONDING #( is_row EXCEPT selection ).
    rs_entry-selection = selection_from_json( is_row-selection ).
  ENDMETHOD.


  METHOD to_iso_timestamp.

    DATA lv_text TYPE string.

    IF iv_timestamp IS INITIAL.
      RETURN.
    ENDIF.

    lv_text = |{ iv_timestamp TIMESTAMP = ISO }|.
    IF strlen( lv_text ) >= 19.
      rv_iso = substring( val = lv_text
                          len = 19 ) && `Z`.
    ENDIF.

  ENDMETHOD.


  METHOD to_stage.

    DATA ls_status TYPE zif_abapgit_definitions=>ty_result.
    FIELD-SYMBOLS <ls_entry> LIKE LINE OF it_entries.

    CREATE OBJECT ro_stage.

    LOOP AT it_entries ASSIGNING <ls_entry>.
      CLEAR ls_status.
      ls_status-obj_type = <ls_entry>-obj_type.
      ls_status-obj_name = <ls_entry>-obj_name.
      ls_status-path     = <ls_entry>-path.
      ls_status-filename = <ls_entry>-filename.
      ls_status-lstate   = <ls_entry>-lstate.
      ls_status-rstate   = <ls_entry>-rstate.

      CASE <ls_entry>-method.
        WHEN zif_abapgit_definitions=>c_method-add.
          ro_stage->add( iv_path     = <ls_entry>-path
                         iv_filename = <ls_entry>-filename
                         iv_data     = <ls_entry>-data
                         is_status   = ls_status ).
        WHEN zif_abapgit_definitions=>c_method-rm.
          ro_stage->rm( iv_path     = <ls_entry>-path
                        iv_filename = <ls_entry>-filename
                        is_status   = ls_status ).
        WHEN OTHERS.
          zcx_abapgit_exception=>raise(
            |Invalid index method "{ <ls_entry>-method }" for { <ls_entry>-path }{ <ls_entry>-filename }| ).
      ENDCASE.
    ENDLOOP.

  ENDMETHOD.
ENDCLASS.
