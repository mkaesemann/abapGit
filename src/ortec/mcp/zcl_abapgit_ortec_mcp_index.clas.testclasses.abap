CLASS ltcl_index DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.

  PRIVATE SECTION.
    CONSTANTS c_repo TYPE zif_abapgit_persistence=>ty_repo-key VALUE '000000000042'.
    CONSTANTS c_other_repo TYPE zif_abapgit_persistence=>ty_repo-key VALUE '000000000043'.
    CONSTANTS c_user TYPE syuname VALUE 'MCP_TEST'.
    CONSTANTS c_other_user TYPE syuname VALUE 'MCP_OTHER'.
    CONSTANTS c_branch TYPE string VALUE `refs/heads/main`.

    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.
    DATA mo_cut TYPE REF TO zcl_abapgit_ortec_mcp_index.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.

    METHODS file_id_is_sha1 FOR TESTING RAISING cx_static_check.
    METHODS put_and_read_roundtrip FOR TESTING RAISING cx_static_check.
    METHODS put_replaces_entry FOR TESTING RAISING cx_static_check.
    METHODS put_rejects_invalid FOR TESTING RAISING cx_static_check.
    METHODS read_unknown_is_initial FOR TESTING RAISING cx_static_check.
    METHODS selection_column FOR TESTING RAISING cx_static_check.
    METHODS list_own_entries_sorted FOR TESTING RAISING cx_static_check.
    METHODS delete_files_counts FOR TESTING RAISING cx_static_check.
    METHODS delete_objects_counts FOR TESTING RAISING cx_static_check.
    METHODS delete_all_and_count FOR TESTING RAISING cx_static_check.
    METHODS count_stale_other_branch FOR TESTING RAISING cx_static_check.
    METHODS count_by_repo_groups FOR TESTING RAISING cx_static_check.
    METHODS housekeeping_old_only FOR TESTING RAISING cx_static_check.
    METHODS to_stage_add_and_rm FOR TESTING RAISING cx_static_check.
    METHODS to_stage_invalid_method FOR TESTING RAISING cx_static_check.
    METHODS to_api_maps_fields FOR TESTING RAISING cx_static_check.
    METHODS iso_timestamp FOR TESTING RAISING cx_static_check.

    METHODS entry
      IMPORTING
        iv_filename     TYPE string
        iv_method       TYPE zif_abapgit_definitions=>ty_method DEFAULT 'A'
        iv_obj_type     TYPE trobjtype DEFAULT 'PROG'
        iv_obj_name     TYPE sobj_name DEFAULT 'ZTEST'
        iv_branch       TYPE string DEFAULT c_branch
      RETURNING
        VALUE(rs_entry) TYPE zcl_abapgit_ortec_mcp_index=>ty_entry.
    METHODS row
      IMPORTING
        iv_user       TYPE syuname
        iv_repo       TYPE zif_abapgit_persistence=>ty_repo-key
        iv_filename   TYPE string
        iv_staged_at  TYPE timestampl
      RETURNING
        VALUE(rs_row) TYPE zaog_mcp_index
      RAISING
        zcx_abapgit_exception.
    METHODS count_rows
      IMPORTING
        iv_user         TYPE syuname
        iv_repo         TYPE zif_abapgit_persistence=>ty_repo-key
      RETURNING
        VALUE(rv_count) TYPE i.
ENDCLASS.


CLASS ltcl_index IMPLEMENTATION.

  METHOD class_setup.
    DATA lt_tables TYPE if_osql_test_environment=>ty_t_sobjnames.

    INSERT CONV #( 'ZAOG_MCP_INDEX' ) INTO TABLE lt_tables.
    gi_environment = cl_osql_test_environment=>create( lt_tables ).
  ENDMETHOD.


  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.


  METHOD setup.
    gi_environment->clear_doubles( ).
    CREATE OBJECT mo_cut
      EXPORTING
        iv_repo_key = c_repo
        iv_user     = c_user.
  ENDMETHOD.


  METHOD entry.
    rs_entry-path      = `/src/`.
    rs_entry-filename  = iv_filename.
    rs_entry-method    = iv_method.
    rs_entry-obj_type  = iv_obj_type.
    rs_entry-obj_name  = iv_obj_name.
    rs_entry-branch    = iv_branch.
    rs_entry-lstate    = 'M'.
    rs_entry-base_sha1 = '1111111111111111111111111111111111111111'.
    IF iv_method = 'A'.
      rs_entry-data       = '41420A'.
      rs_entry-local_sha1 = '2222222222222222222222222222222222222222'.
      rs_entry-data_sha1  = '3333333333333333333333333333333333333333'.
    ENDIF.
  ENDMETHOD.


  METHOD row.
    rs_row-client    = sy-mandt.
    rs_row-uname     = iv_user.
    rs_row-repo_key  = iv_repo.
    rs_row-file_id   = zcl_abapgit_ortec_mcp_index=>file_id( iv_path     = `/src/`
                                                             iv_filename = iv_filename ).
    rs_row-path      = `/src/`.
    rs_row-filename  = iv_filename.
    rs_row-obj_type  = 'PROG'.
    rs_row-obj_name  = 'ZTEST'.
    rs_row-method    = 'A'.
    rs_row-branch    = c_branch.
    rs_row-staged_at = iv_staged_at.
  ENDMETHOD.


  METHOD count_rows.
    SELECT COUNT(*) FROM zaog_mcp_index
      WHERE uname    = @iv_user
        AND repo_key = @iv_repo
      INTO @rv_count.
  ENDMETHOD.


  METHOD file_id_is_sha1.
    DATA lv_id TYPE zaog_mcp_index-file_id.

    lv_id = zcl_abapgit_ortec_mcp_index=>file_id( iv_path     = `/src/`
                                                  iv_filename = `ztest.prog.abap` ).
    cl_abap_unit_assert=>assert_equals( act = lv_id
                                        exp = '608743f4203039ccfb6cc5ccf137c65c6f209d15' ).

    lv_id = zcl_abapgit_ortec_mcp_index=>file_id( iv_path     = `/src/sub/`
                                                  iv_filename = `ztest.prog.abap` ).
    cl_abap_unit_assert=>assert_differs( act = lv_id
                                         exp = '608743f4203039ccfb6cc5ccf137c65c6f209d15' ).
  ENDMETHOD.


  METHOD put_and_read_roundtrip.
    DATA ls_in TYPE zcl_abapgit_ortec_mcp_index=>ty_entry.
    DATA ls_out TYPE zcl_abapgit_ortec_mcp_index=>ty_entry.

    ls_in = entry( `ztest.prog.abap` ).
    ls_in-patched = abap_true.
    APPEND 1 TO ls_in-selection-hunks.
    APPEND 3 TO ls_in-selection-hunks.
    APPEND `+15` TO ls_in-selection-lines.

    mo_cut->put( ls_in ).
    ls_out = mo_cut->read( iv_path     = `/src/`
                           iv_filename = `ztest.prog.abap` ).

    cl_abap_unit_assert=>assert_not_initial( ls_out-staged_at ).
    CLEAR ls_out-staged_at.
    cl_abap_unit_assert=>assert_equals( act = ls_out
                                        exp = ls_in ).
  ENDMETHOD.


  METHOD put_replaces_entry.
    DATA lt_entries TYPE zcl_abapgit_ortec_mcp_index=>ty_entries.

    mo_cut->put( entry( `ztest.prog.abap` ) ).
    mo_cut->put( entry( iv_filename = `ztest.prog.abap`
                        iv_method   = 'R' ) ).

    lt_entries = mo_cut->list( ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_entries )
                                        exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lt_entries[ 1 ]-method
                                        exp = 'R' ).
    cl_abap_unit_assert=>assert_initial( lt_entries[ 1 ]-data ).
  ENDMETHOD.


  METHOD put_rejects_invalid.
    TRY.
        mo_cut->put( entry( iv_filename = `ztest.prog.abap`
                            iv_method   = 'X' ) ).
        cl_abap_unit_assert=>fail( 'invalid method accepted' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.

    TRY.
        mo_cut->put( entry( `` ) ).
        cl_abap_unit_assert=>fail( 'empty filename accepted' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.

    cl_abap_unit_assert=>assert_equals( act = mo_cut->count( )
                                        exp = 0 ).
  ENDMETHOD.


  METHOD read_unknown_is_initial.
    cl_abap_unit_assert=>assert_initial( mo_cut->read( iv_path     = `/src/`
                                                       iv_filename = `zunknown.prog.abap` ) ).
  ENDMETHOD.


  METHOD selection_column.
    DATA ls_entry TYPE zcl_abapgit_ortec_mcp_index=>ty_entry.
    DATA lv_file_id TYPE zaog_mcp_index-file_id.
    DATA lv_selection TYPE string.

    " not patched: no selection stored
    mo_cut->put( entry( `za.prog.abap` ) ).
    lv_file_id = zcl_abapgit_ortec_mcp_index=>file_id( iv_path     = `/src/`
                                                       iv_filename = `za.prog.abap` ).
    SELECT SINGLE selection FROM zaog_mcp_index
      WHERE uname = @c_user AND repo_key = @c_repo AND file_id = @lv_file_id
      INTO @lv_selection.
    cl_abap_unit_assert=>assert_initial( lv_selection ).

    " patched: JSON with both keys
    ls_entry = entry( `zb.prog.abap` ).
    ls_entry-patched = abap_true.
    APPEND 2 TO ls_entry-selection-hunks.
    mo_cut->put( ls_entry ).
    lv_file_id = zcl_abapgit_ortec_mcp_index=>file_id( iv_path     = `/src/`
                                                       iv_filename = `zb.prog.abap` ).
    SELECT SINGLE selection FROM zaog_mcp_index
      WHERE uname = @c_user AND repo_key = @c_repo AND file_id = @lv_file_id
      INTO @lv_selection.
    cl_abap_unit_assert=>assert_equals( act = lv_selection
                                        exp = `{"hunks":[2],"lines":[]}` ).
  ENDMETHOD.


  METHOD list_own_entries_sorted.
    DATA lt_rows TYPE STANDARD TABLE OF zaog_mcp_index WITH DEFAULT KEY.
    DATA lt_entries TYPE zcl_abapgit_ortec_mcp_index=>ty_entries.

    APPEND row( iv_user = c_user iv_repo = c_repo iv_filename = `zb.prog.abap` iv_staged_at = '20261201120000' ) TO lt_rows.
    APPEND row( iv_user = c_user iv_repo = c_repo iv_filename = `za.prog.abap` iv_staged_at = '20261201120000' ) TO lt_rows.
    APPEND row( iv_user = c_other_user iv_repo = c_repo iv_filename = `zc.prog.abap` iv_staged_at = '20261201120000' ) TO lt_rows.
    APPEND row( iv_user = c_user iv_repo = c_other_repo iv_filename = `zd.prog.abap` iv_staged_at = '20261201120000' ) TO lt_rows.
    gi_environment->insert_test_data( lt_rows ).

    lt_entries = mo_cut->list( ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_entries )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = lt_entries[ 1 ]-filename
                                        exp = `za.prog.abap` ).
    cl_abap_unit_assert=>assert_equals( act = lt_entries[ 2 ]-filename
                                        exp = `zb.prog.abap` ).
  ENDMETHOD.


  METHOD delete_files_counts.
    DATA lt_rows TYPE STANDARD TABLE OF zaog_mcp_index WITH DEFAULT KEY.
    DATA lt_files TYPE zif_abapgit_ortec_mcp=>ty_file_refs.

    " insert_test_data replaces the double's content: insert first, then put
    APPEND row( iv_user = c_other_user iv_repo = c_repo iv_filename = `za.prog.abap` iv_staged_at = '20261201120000' ) TO lt_rows.
    gi_environment->insert_test_data( lt_rows ).
    mo_cut->put( entry( `za.prog.abap` ) ).
    mo_cut->put( entry( `zb.prog.abap` ) ).
    mo_cut->put( entry( `zc.prog.abap` ) ).

    lt_files = VALUE #( ( path = `/src/` filename = `za.prog.abap` )
                        ( path = `/src/` filename = `za.prog.abap` )
                        ( path = `/src/` filename = `zx.prog.abap` )
                        ( path = `/src/` filename = `zb.prog.abap` ) ).

    cl_abap_unit_assert=>assert_equals( act = mo_cut->delete_files( lt_files )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = mo_cut->count( )
                                        exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = count_rows( iv_user = c_other_user
                                                          iv_repo = c_repo )
                                        exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = mo_cut->delete_files( VALUE #( ) )
                                        exp = 0 ).
  ENDMETHOD.


  METHOD delete_objects_counts.
    DATA lt_objects TYPE zif_abapgit_ortec_mcp=>ty_objects.

    mo_cut->put( entry( iv_filename = `zx.prog.abap` iv_obj_name = 'ZX' ) ).
    mo_cut->put( entry( iv_filename = `zx.prog.xml` iv_obj_name = 'ZX' ) ).
    mo_cut->put( entry( iv_filename = `zy.clas.abap` iv_obj_type = 'CLAS' iv_obj_name = 'ZY' ) ).
    mo_cut->put( entry( iv_filename = `.abapgit.xml` iv_obj_type = '' iv_obj_name = '' ) ).

    lt_objects = VALUE #( ( type = `prog` name = `zx` )
                          ( type = `` name = `` ) ).

    cl_abap_unit_assert=>assert_equals( act = mo_cut->delete_objects( lt_objects )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = mo_cut->count( )
                                        exp = 2 ).
  ENDMETHOD.


  METHOD delete_all_and_count.
    DATA lt_rows TYPE STANDARD TABLE OF zaog_mcp_index WITH DEFAULT KEY.

    " insert_test_data replaces the double's content: insert first, then put
    APPEND row( iv_user = c_user iv_repo = c_other_repo iv_filename = `zc.prog.abap` iv_staged_at = '20261201120000' ) TO lt_rows.
    gi_environment->insert_test_data( lt_rows ).
    mo_cut->put( entry( `za.prog.abap` ) ).
    mo_cut->put( entry( `zb.prog.abap` ) ).

    cl_abap_unit_assert=>assert_equals( act = mo_cut->count( )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = mo_cut->delete_all( )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = mo_cut->count( )
                                        exp = 0 ).
    cl_abap_unit_assert=>assert_equals( act = count_rows( iv_user = c_user
                                                          iv_repo = c_other_repo )
                                        exp = 1 ).
  ENDMETHOD.


  METHOD count_stale_other_branch.
    mo_cut->put( entry( `za.prog.abap` ) ).
    mo_cut->put( entry( iv_filename = `zb.prog.abap`
                        iv_branch   = `refs/heads/feature` ) ).

    cl_abap_unit_assert=>assert_equals( act = mo_cut->count_stale( c_branch )
                                        exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = mo_cut->count_stale( `refs/heads/feature` )
                                        exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = mo_cut->count_stale( `refs/heads/other` )
                                        exp = 2 ).
  ENDMETHOD.


  METHOD count_by_repo_groups.
    DATA lt_rows TYPE STANDARD TABLE OF zaog_mcp_index WITH DEFAULT KEY.
    DATA lt_counts TYPE zcl_abapgit_ortec_mcp_index=>ty_repo_counts.

    APPEND row( iv_user = c_user iv_repo = c_repo iv_filename = `za.prog.abap` iv_staged_at = '20261201120000' ) TO lt_rows.
    APPEND row( iv_user = c_user iv_repo = c_repo iv_filename = `zb.prog.abap` iv_staged_at = '20261201120000' ) TO lt_rows.
    APPEND row( iv_user = c_user iv_repo = c_other_repo iv_filename = `zc.prog.abap` iv_staged_at = '20261201120000' ) TO lt_rows.
    APPEND row( iv_user = c_other_user iv_repo = c_repo iv_filename = `zd.prog.abap` iv_staged_at = '20261201120000' ) TO lt_rows.
    gi_environment->insert_test_data( lt_rows ).

    lt_counts = zcl_abapgit_ortec_mcp_index=>count_by_repo( c_user ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_counts )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = lt_counts[ repo_key = c_repo ]-entries
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = lt_counts[ repo_key = c_other_repo ]-entries
                                        exp = 1 ).
  ENDMETHOD.


  METHOD housekeeping_old_only.
    DATA lt_rows TYPE STANDARD TABLE OF zaog_mcp_index WITH DEFAULT KEY.

    " limit for 2026-12-10 is 2026-11-10 00:00:00 UTC
    APPEND row( iv_user = c_user iv_repo = c_repo iv_filename = `za.prog.abap` iv_staged_at = '20261101120000' ) TO lt_rows.
    APPEND row( iv_user = c_user iv_repo = c_other_repo iv_filename = `zb.prog.abap` iv_staged_at = '20261109235959' ) TO lt_rows.
    APPEND row( iv_user = c_user iv_repo = c_repo iv_filename = `zc.prog.abap` iv_staged_at = '20261110000000' ) TO lt_rows.
    APPEND row( iv_user = c_other_user iv_repo = c_repo iv_filename = `zd.prog.abap` iv_staged_at = '20261101120000' ) TO lt_rows.
    gi_environment->insert_test_data( lt_rows ).

    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_index=>housekeeping( iv_user  = c_user
                                                                                         iv_today = '20261210' )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = count_rows( iv_user = c_user
                                                          iv_repo = c_repo )
                                        exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = count_rows( iv_user = c_other_user
                                                          iv_repo = c_repo )
                                        exp = 1 ).
  ENDMETHOD.


  METHOD to_stage_add_and_rm.
    DATA lt_entries TYPE zcl_abapgit_ortec_mcp_index=>ty_entries.
    DATA lo_stage TYPE REF TO zcl_abapgit_stage.
    DATA lt_stage TYPE zif_abapgit_definitions=>ty_stage_tt.
    DATA ls_stage LIKE LINE OF lt_stage.

    APPEND entry( `za.prog.abap` ) TO lt_entries.
    APPEND entry( iv_filename = `zb.prog.abap`
                  iv_method   = 'R' ) TO lt_entries.

    lo_stage = zcl_abapgit_ortec_mcp_index=>to_stage( lt_entries ).
    lt_stage = lo_stage->get_all( ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_stage )
                                        exp = 2 ).

    READ TABLE lt_stage INTO ls_stage WITH KEY file-path = `/src/` file-filename = `za.prog.abap`.
    cl_abap_unit_assert=>assert_subrc( ).
    cl_abap_unit_assert=>assert_equals( act = ls_stage-method
                                        exp = zif_abapgit_definitions=>c_method-add ).
    cl_abap_unit_assert=>assert_equals( act = ls_stage-file-data
                                        exp = '41420A' ).
    cl_abap_unit_assert=>assert_equals( act = ls_stage-status-obj_type
                                        exp = 'PROG' ).
    cl_abap_unit_assert=>assert_equals( act = ls_stage-status-obj_name
                                        exp = 'ZTEST' ).
    cl_abap_unit_assert=>assert_equals( act = ls_stage-status-filename
                                        exp = `za.prog.abap` ).
    cl_abap_unit_assert=>assert_equals( act = ls_stage-status-lstate
                                        exp = 'M' ).

    READ TABLE lt_stage INTO ls_stage WITH KEY file-path = `/src/` file-filename = `zb.prog.abap`.
    cl_abap_unit_assert=>assert_subrc( ).
    cl_abap_unit_assert=>assert_equals( act = ls_stage-method
                                        exp = zif_abapgit_definitions=>c_method-rm ).
    cl_abap_unit_assert=>assert_initial( ls_stage-file-data ).
  ENDMETHOD.


  METHOD to_stage_invalid_method.
    DATA lt_entries TYPE zcl_abapgit_ortec_mcp_index=>ty_entries.
    DATA ls_entry TYPE zcl_abapgit_ortec_mcp_index=>ty_entry.

    ls_entry = entry( `za.prog.abap` ).
    ls_entry-method = 'X'.
    APPEND ls_entry TO lt_entries.

    TRY.
        zcl_abapgit_ortec_mcp_index=>to_stage( lt_entries ).
        cl_abap_unit_assert=>fail( 'invalid method accepted' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.


  METHOD to_api_maps_fields.
    DATA ls_entry TYPE zcl_abapgit_ortec_mcp_index=>ty_entry.
    DATA ls_api TYPE zif_abapgit_ortec_mcp=>ty_index_entry.

    ls_entry = entry( `za.prog.abap` ).
    ls_entry-patched = abap_true.
    APPEND 2 TO ls_entry-selection-hunks.
    ls_entry-staged_at = '20261210170000.1234567'.

    ls_api = zcl_abapgit_ortec_mcp_index=>to_api( is_entry  = ls_entry
                                                  iv_branch = `refs/heads/feature` ).

    cl_abap_unit_assert=>assert_equals( act = ls_api-path
                                        exp = `/src/` ).
    cl_abap_unit_assert=>assert_equals( act = ls_api-filename
                                        exp = `za.prog.abap` ).
    cl_abap_unit_assert=>assert_equals( act = ls_api-obj_type
                                        exp = `PROG` ).
    cl_abap_unit_assert=>assert_equals( act = ls_api-obj_name
                                        exp = `ZTEST` ).
    cl_abap_unit_assert=>assert_equals( act = ls_api-method
                                        exp = `A` ).
    cl_abap_unit_assert=>assert_equals( act = ls_api-patched
                                        exp = abap_true ).
    cl_abap_unit_assert=>assert_equals( act = ls_api-selection
                                        exp = ls_entry-selection ).
    cl_abap_unit_assert=>assert_equals( act = ls_api-lstate
                                        exp = `M` ).
    cl_abap_unit_assert=>assert_equals( act = ls_api-rstate
                                        exp = `` ).
    cl_abap_unit_assert=>assert_equals( act = ls_api-data_sha1
                                        exp = `3333333333333333333333333333333333333333` ).
    cl_abap_unit_assert=>assert_equals( act = ls_api-staged_at
                                        exp = `2026-12-10T17:00:00Z` ).
    cl_abap_unit_assert=>assert_equals( act = ls_api-stale
                                        exp = abap_true ).

    ls_api = zcl_abapgit_ortec_mcp_index=>to_api( is_entry  = ls_entry
                                                  iv_branch = c_branch ).
    cl_abap_unit_assert=>assert_equals( act = ls_api-stale
                                        exp = abap_false ).
  ENDMETHOD.


  METHOD iso_timestamp.
    DATA lv_ts TYPE timestampl.

    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_index=>to_iso_timestamp( lv_ts )
                                        exp = `` ).

    lv_ts = '20261231235959.9999999'.
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_index=>to_iso_timestamp( lv_ts )
                                        exp = `2026-12-31T23:59:59Z` ).

    lv_ts = '20260102030405'.
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_index=>to_iso_timestamp( lv_ts )
                                        exp = `2026-01-02T03:04:05Z` ).
  ENDMETHOD.

ENDCLASS.
