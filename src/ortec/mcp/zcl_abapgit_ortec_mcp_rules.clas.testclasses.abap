CLASS ltcl_rules DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.

  PRIVATE SECTION.
    CONSTANTS c_sha_a TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'.
    CONSTANTS c_sha_b TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb'.
    CONSTANTS c_sha_c TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE 'cccccccccccccccccccccccccccccccccccccccc'.

    METHODS change_of FOR TESTING.
    METHODS stage_unchanged FOR TESTING.
    METHODS stage_local_change FOR TESTING.
    METHODS stage_remote_changes FOR TESTING.
    METHODS remote_check_add FOR TESTING.
    METHODS remote_check_new_file FOR TESTING.
    METHODS remote_check_rm FOR TESTING.
    METHODS git_auth_error FOR TESTING.
    METHODS newline_only FOR TESTING.
    METHODS branch_valid FOR TESTING RAISING cx_static_check.
    METHODS branch_invalid FOR TESTING.
    METHODS branch_switch FOR TESTING RAISING cx_static_check.
    METHODS message_split_and_lf FOR TESTING RAISING cx_static_check.
    METHODS message_required FOR TESTING.
    METHODS paging FOR TESTING.
    METHODS sha1 FOR TESTING.

    METHODS decide
      IMPORTING
        iv_lstate          TYPE zif_abapgit_git_definitions=>ty_item_state
        iv_rstate          TYPE zif_abapgit_git_definitions=>ty_item_state
        iv_local           TYPE zif_abapgit_git_definitions=>ty_sha1
        iv_remote          TYPE zif_abapgit_git_definitions=>ty_sha1
        iv_force           TYPE abap_bool DEFAULT abap_false
      RETURNING
        VALUE(rs_decision) TYPE zcl_abapgit_ortec_mcp_rules=>ty_stage_decision.
    METHODS check
      IMPORTING
        iv_method        TYPE zif_abapgit_definitions=>ty_method
        iv_base          TYPE zif_abapgit_git_definitions=>ty_sha1
        iv_data          TYPE zif_abapgit_git_definitions=>ty_sha1
        iv_remote        TYPE zif_abapgit_git_definitions=>ty_sha1
      RETURNING
        VALUE(rv_result) TYPE string.
    METHODS switch_code
      IMPORTING
        iv_user_branch   TYPE abap_bool
        iv_commit        TYPE string
        iv_shared        TYPE abap_bool
      RETURNING
        VALUE(rv_code)   TYPE string.
    METHODS assert_branch_invalid
      IMPORTING
        iv_name TYPE string.
ENDCLASS.


CLASS ltcl_rules IMPLEMENTATION.

  METHOD decide.
    " an empty sha1 means: the file does not exist on that side
    rs_decision = zcl_abapgit_ortec_mcp_rules=>stage_decision(
      iv_lstate        = iv_lstate
      iv_rstate        = iv_rstate
      iv_local_exists  = xsdbool( iv_local IS NOT INITIAL )
      iv_local_sha1    = iv_local
      iv_remote_exists = xsdbool( iv_remote IS NOT INITIAL )
      iv_remote_sha1   = iv_remote
      iv_force         = iv_force ).
  ENDMETHOD.


  METHOD check.
    rv_result = zcl_abapgit_ortec_mcp_rules=>check_against_remote(
      iv_method        = iv_method
      iv_base_sha1     = iv_base
      iv_data_sha1     = iv_data
      iv_remote_exists = xsdbool( iv_remote IS NOT INITIAL )
      iv_remote_sha1   = iv_remote )-result.
  ENDMETHOD.


  METHOD switch_code.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.

    TRY.
        zcl_abapgit_ortec_mcp_rules=>check_branch_switch( iv_user_branch_active = iv_user_branch
                                                          iv_selected_commit    = iv_commit
                                                          iv_shared             = iv_shared ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        rv_code = |{ lx_error->mv_status } { lx_error->mv_code }|.
    ENDTRY.
  ENDMETHOD.


  METHOD assert_branch_invalid.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.

    TRY.
        zcl_abapgit_ortec_mcp_rules=>normalize_branch( iv_name ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
    ENDTRY.
    cl_abap_unit_assert=>assert_bound( act = lx_error
                                       msg = |"{ iv_name }" accepted| ).
    cl_abap_unit_assert=>assert_equals( act = lx_error->mv_status
                                        exp = 400 ).
  ENDMETHOD.


  METHOD change_of.
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_rules=>change_of( iv_lstate = ' ' iv_rstate = ' ' )
                                        exp = `` ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_rules=>change_of( iv_lstate = 'A' iv_rstate = ' ' )
                                        exp = `added` ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_rules=>change_of( iv_lstate = 'M' iv_rstate = ' ' )
                                        exp = `modified` ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_rules=>change_of( iv_lstate = '*' iv_rstate = ' ' )
                                        exp = `modified` ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_rules=>change_of( iv_lstate = 'D' iv_rstate = ' ' )
                                        exp = `deleted` ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_rules=>change_of( iv_lstate = ' ' iv_rstate = 'M' )
                                        exp = `remote_ahead` ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_rules=>change_of( iv_lstate = 'M' iv_rstate = 'D' )
                                        exp = `diverged` ).
  ENDMETHOD.


  METHOD stage_unchanged.
    cl_abap_unit_assert=>assert_equals( act = decide( iv_lstate = 'M' iv_rstate = ' ' iv_local = c_sha_a iv_remote = c_sha_a )
                                        exp = VALUE zcl_abapgit_ortec_mcp_rules=>ty_stage_decision( skip = `unchanged` ) ).
    cl_abap_unit_assert=>assert_equals( act = decide( iv_lstate = 'D' iv_rstate = 'D' iv_local = '' iv_remote = '' iv_force = abap_true )
                                        exp = VALUE zcl_abapgit_ortec_mcp_rules=>ty_stage_decision( skip = `unchanged` ) ).
  ENDMETHOD.


  METHOD stage_local_change.
    cl_abap_unit_assert=>assert_equals( act = decide( iv_lstate = 'M' iv_rstate = ' ' iv_local = c_sha_a iv_remote = c_sha_b )-method
                                        exp = 'A' ).
    cl_abap_unit_assert=>assert_equals( act = decide( iv_lstate = 'A' iv_rstate = ' ' iv_local = c_sha_a iv_remote = '' )-method
                                        exp = 'A' ).
    cl_abap_unit_assert=>assert_equals( act = decide( iv_lstate = 'D' iv_rstate = ' ' iv_local = '' iv_remote = c_sha_b )-method
                                        exp = 'R' ).
  ENDMETHOD.


  METHOD stage_remote_changes.
    cl_abap_unit_assert=>assert_equals( act = decide( iv_lstate = ' ' iv_rstate = 'M' iv_local = c_sha_a iv_remote = c_sha_b )
                                        exp = VALUE zcl_abapgit_ortec_mcp_rules=>ty_stage_decision( skip = `remote_ahead` ) ).
    cl_abap_unit_assert=>assert_equals( act = decide( iv_lstate = ' ' iv_rstate = 'M' iv_local = c_sha_a iv_remote = c_sha_b
                                                      iv_force = abap_true )-method
                                        exp = 'A' ).
    cl_abap_unit_assert=>assert_equals( act = decide( iv_lstate = 'D' iv_rstate = 'M' iv_local = '' iv_remote = c_sha_b )
                                        exp = VALUE zcl_abapgit_ortec_mcp_rules=>ty_stage_decision( skip = `diverged` ) ).
    cl_abap_unit_assert=>assert_equals( act = decide( iv_lstate = 'D' iv_rstate = 'M' iv_local = '' iv_remote = c_sha_b
                                                      iv_force = abap_true )-method
                                        exp = 'R' ).
    " added in the repository only: force removes it again
    cl_abap_unit_assert=>assert_equals( act = decide( iv_lstate = ' ' iv_rstate = 'A' iv_local = '' iv_remote = c_sha_b
                                                      iv_force = abap_true )-method
                                        exp = 'R' ).
  ENDMETHOD.


  METHOD remote_check_add.
    cl_abap_unit_assert=>assert_equals( act = check( iv_method = 'A' iv_base = c_sha_a iv_data = c_sha_c iv_remote = c_sha_a )
                                        exp = `ok` ).
    cl_abap_unit_assert=>assert_equals( act = check( iv_method = 'A' iv_base = c_sha_a iv_data = c_sha_c iv_remote = c_sha_c )
                                        exp = `already_committed` ).
    cl_abap_unit_assert=>assert_equals( act = check( iv_method = 'A' iv_base = c_sha_a iv_data = c_sha_c iv_remote = c_sha_b )
                                        exp = `conflict` ).
    cl_abap_unit_assert=>assert_equals( act = check( iv_method = 'A' iv_base = c_sha_a iv_data = c_sha_c iv_remote = '' )
                                        exp = `conflict` ).
    cl_abap_unit_assert=>assert_equals( act = check( iv_method = 'X' iv_base = c_sha_a iv_data = c_sha_c iv_remote = c_sha_a )
                                        exp = `conflict` ).
  ENDMETHOD.


  METHOD remote_check_new_file.
    DATA ls_check TYPE zcl_abapgit_ortec_mcp_rules=>ty_remote_check.

    cl_abap_unit_assert=>assert_equals( act = check( iv_method = 'A' iv_base = '' iv_data = c_sha_c iv_remote = '' )
                                        exp = `ok` ).
    cl_abap_unit_assert=>assert_equals( act = check( iv_method = 'A' iv_base = '' iv_data = c_sha_c iv_remote = c_sha_c )
                                        exp = `already_committed` ).

    ls_check = zcl_abapgit_ortec_mcp_rules=>check_against_remote( iv_method        = 'A'
                                                                  iv_base_sha1     = ''
                                                                  iv_data_sha1     = c_sha_c
                                                                  iv_remote_exists = abap_true
                                                                  iv_remote_sha1   = c_sha_b ).
    cl_abap_unit_assert=>assert_equals( act = ls_check-result
                                        exp = `conflict` ).
    cl_abap_unit_assert=>assert_char_cp( act = ls_check-reason
                                         exp = '*added*' ).
  ENDMETHOD.


  METHOD remote_check_rm.
    cl_abap_unit_assert=>assert_equals( act = check( iv_method = 'R' iv_base = c_sha_a iv_data = '' iv_remote = c_sha_a )
                                        exp = `ok` ).
    cl_abap_unit_assert=>assert_equals( act = check( iv_method = 'R' iv_base = c_sha_a iv_data = '' iv_remote = '' )
                                        exp = `already_committed` ).
    cl_abap_unit_assert=>assert_equals( act = check( iv_method = 'R' iv_base = c_sha_a iv_data = '' iv_remote = c_sha_b )
                                        exp = `conflict` ).
  ENDMETHOD.


  METHOD git_auth_error.
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_mcp_rules=>is_git_auth_error( `Unauthorized access. Check your credentials` ) ).
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_mcp_rules=>is_git_auth_error( `Unauthorized access to resource (HTTP 401). Check your credentials` ) ).
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_mcp_rules=>is_git_auth_error( `Access to resource forbidden (HTTP 403)` ) ).
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_mcp_rules=>is_git_auth_error( `Resource access temporarily redirected (HTTP 302). Check the URL` ) ).
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_mcp_rules=>is_git_auth_error( `Proxy authentication required (HTTP 407). Check your credentials` ) ).
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_mcp_rules=>is_git_auth_error( `Branch not found` ) ).
  ENDMETHOD.


  METHOD newline_only.
    DATA lv_a TYPE xstring.
    DATA lv_a_lf TYPE xstring.
    DATA lv_a_crlf TYPE xstring.
    DATA lv_a_lf_lf TYPE xstring.
    DATA lv_b TYPE xstring.
    DATA lv_ab TYPE xstring.
    DATA lv_lf TYPE xstring.
    DATA lv_empty TYPE xstring.

    lv_a       = '61'.
    lv_a_lf    = '610A'.
    lv_a_crlf  = '610D0A'.
    lv_a_lf_lf = '610A0A'.
    lv_b       = '62'.
    lv_ab      = '6162'.
    lv_lf      = '0A'.

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_mcp_rules=>is_newline_only( iv_local = lv_a_lf iv_remote = lv_a ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_mcp_rules=>is_newline_only( iv_local = lv_a iv_remote = lv_a_lf ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_mcp_rules=>is_newline_only( iv_local = lv_a_crlf iv_remote = lv_a ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_mcp_rules=>is_newline_only( iv_local = lv_lf iv_remote = lv_empty ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_mcp_rules=>is_newline_only( iv_local = lv_a_lf iv_remote = lv_a_lf ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_mcp_rules=>is_newline_only( iv_local = lv_a_lf iv_remote = lv_b ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_mcp_rules=>is_newline_only( iv_local = lv_ab iv_remote = lv_a ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_mcp_rules=>is_newline_only( iv_local = lv_a_lf_lf iv_remote = lv_a ) ).
  ENDMETHOD.


  METHOD branch_valid.
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_rules=>normalize_branch( `feature/x` )
                                        exp = `refs/heads/feature/x` ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_rules=>normalize_branch( `refs/heads/main` )
                                        exp = `refs/heads/main` ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_rules=>normalize_branch( ` my branch ` )
                                        exp = `refs/heads/my-branch` ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_rules=>normalize_branch( `ortec/feature/1.134.x/agent-api` )
                                        exp = `refs/heads/ortec/feature/1.134.x/agent-api` ).
  ENDMETHOD.


  METHOD branch_invalid.
    assert_branch_invalid( `` ).
    assert_branch_invalid( `refs/heads/` ).
    assert_branch_invalid( `a..b` ).
    assert_branch_invalid( `a/` ).
    assert_branch_invalid( `a.lock` ).
    assert_branch_invalid( `a~1` ).
    assert_branch_invalid( `x:y` ).
    assert_branch_invalid( `a//b` ).
    assert_branch_invalid( `feature/.hidden` ).
    assert_branch_invalid( `a@{1}` ).
  ENDMETHOD.


  METHOD branch_switch.
    cl_abap_unit_assert=>assert_equals( act = switch_code( iv_user_branch = abap_true iv_commit = `` iv_shared = abap_false )
                                        exp = `` ).
    cl_abap_unit_assert=>assert_equals( act = switch_code( iv_user_branch = abap_false iv_commit = `` iv_shared = abap_false )
                                        exp = `409 shared_branch_switch` ).
    cl_abap_unit_assert=>assert_equals( act = switch_code( iv_user_branch = abap_false iv_commit = `` iv_shared = abap_true )
                                        exp = `` ).
    cl_abap_unit_assert=>assert_equals( act = switch_code( iv_user_branch = abap_true iv_commit = `abc` iv_shared = abap_false )
                                        exp = `409 shared_branch_switch` ).
    cl_abap_unit_assert=>assert_equals( act = switch_code( iv_user_branch = abap_true iv_commit = `abc` iv_shared = abap_true )
                                        exp = `` ).

    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_rules=>branch_scope( abap_true )
                                        exp = `user` ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_rules=>branch_scope( abap_false )
                                        exp = `repository` ).
  ENDMETHOD.


  METHOD message_split_and_lf.
    DATA lv_message TYPE string.
    DATA lv_body TYPE string.

    zcl_abapgit_ortec_mcp_rules=>normalize_message( EXPORTING iv_message = ` Fix x `
                                                              iv_body    = ``
                                                    IMPORTING ev_message = lv_message
                                                              ev_body    = lv_body ).
    cl_abap_unit_assert=>assert_equals( act = lv_message
                                        exp = `Fix x` ).
    cl_abap_unit_assert=>assert_initial( lv_body ).

    zcl_abapgit_ortec_mcp_rules=>normalize_message( EXPORTING iv_message = |Subject\r\nline 2|
                                                              iv_body    = |Body\r\nmore\r\n|
                                                    IMPORTING ev_message = lv_message
                                                              ev_body    = lv_body ).
    cl_abap_unit_assert=>assert_equals( act = lv_message
                                        exp = `Subject` ).
    cl_abap_unit_assert=>assert_equals( act = lv_body
                                        exp = |line 2\n\nBody\nmore| ).

    zcl_abapgit_ortec_mcp_rules=>normalize_message( EXPORTING iv_message = |Subject\nrest|
                                                              iv_body    = ``
                                                    IMPORTING ev_message = lv_message
                                                              ev_body    = lv_body ).
    cl_abap_unit_assert=>assert_equals( act = lv_message
                                        exp = `Subject` ).
    cl_abap_unit_assert=>assert_equals( act = lv_body
                                        exp = `rest` ).
  ENDMETHOD.


  METHOD message_required.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.
    DATA lv_message TYPE string.
    DATA lv_body TYPE string.

    TRY.
        zcl_abapgit_ortec_mcp_rules=>normalize_message( EXPORTING iv_message = |  \r\n |
                                                                  iv_body    = `body`
                                                        IMPORTING ev_message = lv_message
                                                                  ev_body    = lv_body ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
    ENDTRY.
    cl_abap_unit_assert=>assert_bound( lx_error ).
    cl_abap_unit_assert=>assert_equals( act = lx_error->mv_code
                                        exp = `message_required` ).
    cl_abap_unit_assert=>assert_equals( act = lx_error->mv_status
                                        exp = 400 ).
  ENDMETHOD.


  METHOD paging.
    DATA lv_offset TYPE i.
    DATA lv_limit TYPE i.

    lv_offset = -1.
    lv_limit  = 0.
    zcl_abapgit_ortec_mcp_rules=>normalize_paging( CHANGING cv_offset = lv_offset
                                                            cv_limit  = lv_limit ).
    cl_abap_unit_assert=>assert_equals( act = lv_offset
                                        exp = 0 ).
    cl_abap_unit_assert=>assert_equals( act = lv_limit
                                        exp = 500 ).

    lv_offset = 5.
    lv_limit  = 10000.
    zcl_abapgit_ortec_mcp_rules=>normalize_paging( CHANGING cv_offset = lv_offset
                                                            cv_limit  = lv_limit ).
    cl_abap_unit_assert=>assert_equals( act = lv_offset
                                        exp = 5 ).
    cl_abap_unit_assert=>assert_equals( act = lv_limit
                                        exp = 5000 ).
  ENDMETHOD.


  METHOD sha1.
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_mcp_rules=>is_sha1( `608743f4203039ccfb6cc5ccf137c65c6f209d15` ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_mcp_rules=>is_sha1( `608743F4203039CCFB6CC5CCF137C65C6F209D15` ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_mcp_rules=>is_sha1( `608743f4203039ccfb6cc5ccf137c65c6f209d1` ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_mcp_rules=>is_sha1( `` ) ).
  ENDMETHOD.

ENDCLASS.
