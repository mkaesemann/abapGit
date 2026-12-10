CLASS ltcl_pull_buffer DEFINITION DEFERRED.
CLASS zcl_abapgit_pull_buffer DEFINITION LOCAL FRIENDS ltcl_pull_buffer.

"! Pull buffer round trip through ZABAPGIT_BLOB with a dedicated test
"! URL/branch; the test rows are removed in SETUP and TEARDOWN.
CLASS ltcl_pull_buffer DEFINITION FOR TESTING
  RISK LEVEL HARMLESS
  DURATION SHORT FINAL.

  PRIVATE SECTION.
    CONSTANTS c_url    TYPE string VALUE 'https://zaog-test.example.com/zaog_test_pull_buffer.git'.
    CONSTANTS c_branch TYPE string VALUE 'refs/heads/zaog_test_pull_buffer'.
    CONSTANTS c_sha_1  TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE '1111111111111111111111111111111111111111'.
    CONSTANTS c_sha_2  TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE '2222222222222222222222222222222222222222'.

    METHODS setup.
    METHODS teardown.
    METHODS drop_test_rows.
    METHODS store.

    METHODS read_current_commit FOR TESTING.
    METHODS read_outdated_commit FOR TESTING.
    METHODS read_nothing_buffered FOR TESTING.
    METHODS pull_malformed_url_raises FOR TESTING.
ENDCLASS.


CLASS ltcl_pull_buffer IMPLEMENTATION.

  METHOD setup.
    drop_test_rows( ).
  ENDMETHOD.

  METHOD teardown.
    drop_test_rows( ).
  ENDMETHOD.

  METHOD drop_test_rows.
    DATA lv_key TYPE string.

    " Same key derivation as ZCL_ABAPGIT_BLOB_BUFFER=>GET_DB_KEY
    TRY.
        cl_abap_message_digest=>calculate_hash_for_char(
          EXPORTING
            if_algorithm  = |SHA512|
            if_data       = c_url && cl_abap_char_utilities=>horizontal_tab && c_branch
          IMPORTING
            ef_hashstring = lv_key ).
      CATCH cx_abap_message_digest.
        cl_abap_unit_assert=>fail( 'Could not derive test key' ).
    ENDTRY.
    zcl_abapgit_blob_buffer=>drop_remote_branch( lv_key ).
  ENDMETHOD.

  METHOD store.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_files   TYPE zif_abapgit_git_definitions=>ty_files_tt.

    lt_objects = VALUE #( ( sha1 = c_sha_2 type = zif_abapgit_git_definitions=>c_type-blob data = '41' ) ).
    lt_files   = VALUE #( ( path = '/src/' filename = 'zaog_test.prog.abap' sha1 = c_sha_2 data = '41' ) ).

    zcl_abapgit_pull_buffer=>store_branch_in_buffer(
      iv_url         = c_url
      iv_branch_name = c_branch
      iv_commit      = c_sha_1
      it_objects     = lt_objects
      it_files       = lt_files ).
  ENDMETHOD.

  METHOD read_current_commit.
    DATA ls_result TYPE zcl_abapgit_git_porcelain=>ty_pull_result.

    store( ).

    ls_result = zcl_abapgit_pull_buffer=>read_if_current(
      iv_url         = c_url
      iv_branch_name = c_branch
      iv_remote_sha  = c_sha_1 ).

    cl_abap_unit_assert=>assert_equals( act = ls_result-commit exp = c_sha_1 ).
    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-objects ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = ls_result-files[ 1 ]-filename exp = 'zaog_test.prog.abap' ).
  ENDMETHOD.

  METHOD read_outdated_commit.
    DATA ls_result TYPE zcl_abapgit_git_porcelain=>ty_pull_result.

    store( ).

    ls_result = zcl_abapgit_pull_buffer=>read_if_current(
      iv_url         = c_url
      iv_branch_name = c_branch
      iv_remote_sha  = c_sha_2 ).

    cl_abap_unit_assert=>assert_initial( ls_result ).
  ENDMETHOD.

  METHOD read_nothing_buffered.
    DATA ls_result TYPE zcl_abapgit_git_porcelain=>ty_pull_result.

    ls_result = zcl_abapgit_pull_buffer=>read_if_current(
      iv_url         = c_url
      iv_branch_name = c_branch
      iv_remote_sha  = c_sha_1 ).

    cl_abap_unit_assert=>assert_initial( ls_result ).
  ENDMETHOD.

  METHOD pull_malformed_url_raises.
    " A malformed URL fails during URL parsing, before any HTTP client exists
    TRY.
        zcl_abapgit_pull_buffer=>pull_buffered_branch(
          iv_url         = 'zaog-test-not-a-url'
          iv_branch_name = c_branch ).
        cl_abap_unit_assert=>fail( 'Exception expected' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

ENDCLASS.
