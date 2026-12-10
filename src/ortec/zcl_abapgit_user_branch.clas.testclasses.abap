"! User-branch feature against the real ORTEC persistence of the current
"! user. SETUP snapshots the user's raw ORTEC record from the abapGit DB,
"! TEARDOWN restores it byte for byte (or deletes it if it did not exist),
"! so the user's real settings and repository entries are never changed.
"! Only a dedicated test URL is used for user-branch entries.
CLASS ltcl_user_branch DEFINITION FOR TESTING
  RISK LEVEL HARMLESS
  DURATION SHORT FINAL.

  PRIVATE SECTION.
    CONSTANTS c_url        TYPE string VALUE 'https://zaog-test.example.com/zaog_test_user_branch.git'.
    CONSTANTS c_url_other  TYPE string VALUE 'https://zaog-test.example.com/zaog_test_no_user_branch.git'.
    CONSTANTS c_branch     TYPE string VALUE 'refs/heads/zaog_test_user_branch'.
    CONSTANTS c_branch_std TYPE string VALUE 'refs/heads/main'.

    TYPES:
      BEGIN OF ty_full,
        key    TYPE zif_abapgit_persistence=>ty_repo-key,
        url    TYPE string,
        branch TYPE string,
      END OF ty_full,
      ty_full_tt TYPE STANDARD TABLE OF ty_full WITH EMPTY KEY,
      BEGIN OF ty_no_url,
        key    TYPE zif_abapgit_persistence=>ty_repo-key,
        branch TYPE string,
      END OF ty_no_url,
      ty_no_url_tt TYPE STANDARD TABLE OF ty_no_url WITH EMPTY KEY,
      BEGIN OF ty_no_branch,
        key TYPE zif_abapgit_persistence=>ty_repo-key,
        url TYPE string,
      END OF ty_no_branch,
      ty_no_branch_tt TYPE STANDARD TABLE OF ty_no_branch WITH EMPTY KEY,
      BEGIN OF ty_no_key,
        url    TYPE string,
        branch TYPE string,
      END OF ty_no_key,
      ty_no_key_tt TYPE STANDARD TABLE OF ty_no_key WITH EMPTY KEY.

    DATA mv_record_existed TYPE abap_bool.
    DATA mv_record         TYPE zif_abapgit_persistence=>ty_content-data_str.

    METHODS setup RAISING zcx_abapgit_exception.
    METHODS teardown RAISING zcx_abapgit_exception.

    METHODS use_flag_roundtrip FOR TESTING RAISING zcx_abapgit_exception.
    METHODS inactive_is_noop FOR TESTING RAISING zcx_abapgit_exception.
    METHODS active_select_and_get FOR TESTING RAISING zcx_abapgit_exception.
    METHODS selected_branch_fallbacks FOR TESTING RAISING zcx_abapgit_exception.
    METHODS warning_header_when_active FOR TESTING RAISING zcx_abapgit_exception.
    METHODS repo_list_missing_url FOR TESTING RAISING zcx_abapgit_exception.
    METHODS repo_list_missing_branch FOR TESTING RAISING zcx_abapgit_exception.
    METHODS repo_list_missing_key FOR TESTING RAISING zcx_abapgit_exception.
    METHODS repo_list_without_user_branch FOR TESTING RAISING zcx_abapgit_exception.
    METHODS repo_list_unknown_repo FOR TESTING RAISING zcx_abapgit_exception.
ENDCLASS.


CLASS ltcl_user_branch IMPLEMENTATION.

  METHOD setup.
    TRY.
        mv_record = zcl_abapgit_persistence_db=>get_instance( )->read(
          iv_type  = zcl_abapgit_persistence_ortec=>c_type_ortec
          iv_value = sy-uname ).
        mv_record_existed = abap_true.
      CATCH zcx_abapgit_not_found.
        mv_record_existed = abap_false.
    ENDTRY.
  ENDMETHOD.

  METHOD teardown.
    IF mv_record_existed = abap_true.
      zcl_abapgit_persistence_db=>get_instance( )->modify(
        iv_type  = zcl_abapgit_persistence_ortec=>c_type_ortec
        iv_value = sy-uname
        iv_data  = mv_record ).
    ELSE.
      TRY.
          zcl_abapgit_persistence_db=>get_instance( )->delete(
            iv_type  = zcl_abapgit_persistence_ortec=>c_type_ortec
            iv_value = sy-uname ).
        CATCH zcx_abapgit_exception ##NO_HANDLER.
      ENDTRY.
    ENDIF.
    CALL FUNCTION 'DB_COMMIT'.
  ENDMETHOD.

  METHOD use_flag_roundtrip.
    zcl_abapgit_user_branch=>set_use_user_branch( abap_true ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_user_branch=>get_use_user_branch( ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_user_branch=>is_user_branch_active( ) ).

    " Anything but ABAP_TRUE is normalized to ABAP_FALSE
    zcl_abapgit_user_branch=>set_use_user_branch( 'Y' ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_user_branch=>get_use_user_branch( ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_user_branch=>is_user_branch_active( ) ).
  ENDMETHOD.

  METHOD inactive_is_noop.
    DATA lt_no_url TYPE ty_no_url_tt.

    zcl_abapgit_user_branch=>set_use_user_branch( abap_false ).

    zcl_abapgit_user_branch=>select_branch( iv_url = c_url iv_branch = c_branch ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_user_branch=>get_user_branch( c_url ) ).
    cl_abap_unit_assert=>assert_not_bound( zcl_abapgit_user_branch=>get_obj_check_warning_header( ) ).

    " Inactive: the list is not inspected at all, even if fields are missing
    lt_no_url = VALUE #( ( key = '1' branch = c_branch_std ) ).
    zcl_abapgit_user_branch=>set_user_branch_in_repo_list( CHANGING ct_overview = lt_no_url ).
    cl_abap_unit_assert=>assert_equals( act = lt_no_url[ 1 ]-branch exp = c_branch_std ).
  ENDMETHOD.

  METHOD active_select_and_get.
    zcl_abapgit_user_branch=>set_use_user_branch( abap_true ).

    zcl_abapgit_user_branch=>select_branch( iv_url = c_url iv_branch = c_branch ).

    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_user_branch=>get_user_branch( c_url )
                                        exp = c_branch ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_user_branch=>get_user_branch( c_url_other ) ).
  ENDMETHOD.

  METHOD selected_branch_fallbacks.
    DATA ls_repo TYPE zif_abapgit_persistence=>ty_repo.

    zcl_abapgit_user_branch=>set_use_user_branch( abap_true ).
    zcl_abapgit_user_branch=>select_branch( iv_url = c_url iv_branch = c_branch ).

    ls_repo-url         = c_url.
    ls_repo-branch_name = c_branch_std.
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_user_branch=>get_selected_branch( ls_repo )
                                        exp = c_branch ).

    " Active, but no user branch stored for this repository
    ls_repo-url = c_url_other.
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_user_branch=>get_selected_branch( ls_repo )
                                        exp = c_branch_std ).

    " Inactive: always the repository branch
    zcl_abapgit_user_branch=>set_use_user_branch( abap_false ).
    ls_repo-url = c_url.
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_user_branch=>get_selected_branch( ls_repo )
                                        exp = c_branch_std ).
  ENDMETHOD.

  METHOD warning_header_when_active.
    zcl_abapgit_user_branch=>set_use_user_branch( abap_true ).

    cl_abap_unit_assert=>assert_bound( zcl_abapgit_user_branch=>get_obj_check_warning_header( ) ).
  ENDMETHOD.

  METHOD repo_list_missing_url.
    DATA lt_list TYPE ty_no_url_tt.

    zcl_abapgit_user_branch=>set_use_user_branch( abap_true ).
    lt_list = VALUE #( ( key = '1' branch = c_branch_std ) ).

    TRY.
        zcl_abapgit_user_branch=>set_user_branch_in_repo_list( CHANGING ct_overview = lt_list ).
        cl_abap_unit_assert=>fail( 'Exception expected' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( ) exp = '*URL*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD repo_list_missing_branch.
    DATA lt_list TYPE ty_no_branch_tt.

    zcl_abapgit_user_branch=>set_use_user_branch( abap_true ).
    lt_list = VALUE #( ( key = '1' url = c_url_other ) ).

    TRY.
        zcl_abapgit_user_branch=>set_user_branch_in_repo_list( CHANGING ct_overview = lt_list ).
        cl_abap_unit_assert=>fail( 'Exception expected' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( ) exp = '*BRANCH*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD repo_list_missing_key.
    DATA lt_list TYPE ty_no_key_tt.

    zcl_abapgit_user_branch=>set_use_user_branch( abap_true ).
    lt_list = VALUE #( ( url = c_url_other branch = c_branch_std ) ).

    TRY.
        zcl_abapgit_user_branch=>set_user_branch_in_repo_list( CHANGING ct_overview = lt_list ).
        cl_abap_unit_assert=>fail( 'Exception expected' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( ) exp = '*KEY*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD repo_list_without_user_branch.
    DATA lt_list TYPE ty_full_tt.

    zcl_abapgit_user_branch=>set_use_user_branch( abap_true ).
    lt_list = VALUE #( ( key = '1' url = c_url_other branch = c_branch_std ) ).

    zcl_abapgit_user_branch=>set_user_branch_in_repo_list( CHANGING ct_overview = lt_list ).

    cl_abap_unit_assert=>assert_equals( act = lt_list[ 1 ]-branch exp = c_branch_std ).
  ENDMETHOD.

  METHOD repo_list_unknown_repo.
    DATA lt_list TYPE ty_full_tt.

    " A stored user branch makes the method look up the repository; a
    " non-existing test key must fail without touching any real repository
    zcl_abapgit_user_branch=>set_use_user_branch( abap_true ).
    zcl_abapgit_user_branch=>select_branch( iv_url = c_url iv_branch = c_branch ).
    lt_list = VALUE #( ( key = 'ZAOGTEST9999' url = c_url branch = c_branch_std ) ).

    TRY.
        zcl_abapgit_user_branch=>set_user_branch_in_repo_list( CHANGING ct_overview = lt_list ).
        cl_abap_unit_assert=>fail( 'Exception expected' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
    cl_abap_unit_assert=>assert_equals( act = lt_list[ 1 ]-branch exp = c_branch_std ).
  ENDMETHOD.

ENDCLASS.
