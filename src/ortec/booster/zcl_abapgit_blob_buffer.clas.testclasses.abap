CLASS ltcl_blob_buffer DEFINITION DEFERRED.
CLASS zcl_abapgit_blob_buffer DEFINITION LOCAL FRIENDS ltcl_blob_buffer.

"! ZABAPGIT_BLOB round trip with a dedicated test URL/branch; the test rows
"! are removed in SETUP and TEARDOWN.
CLASS ltcl_blob_buffer DEFINITION FOR TESTING
  RISK LEVEL HARMLESS
  DURATION SHORT FINAL.

  PRIVATE SECTION.
    CONSTANTS c_sha_1 TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE '1111111111111111111111111111111111111111'.
    CONSTANTS c_sha_2 TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE '2222222222222222222222222222222222222222'.

    DATA ms_branch TYPE zcl_abapgit_blob_buffer=>ty_branch_key.

    METHODS setup.
    METHODS teardown.
    METHODS save
      IMPORTING iv_commit TYPE zif_abapgit_git_definitions=>ty_sha1.

    METHODS db_key_is_stable_hash FOR TESTING.
    METHODS save_and_read_back FOR TESTING.
    METHODS save_overwrites FOR TESTING.
    METHODS read_unknown_branch FOR TESTING.
    METHODS drop_removes_rows FOR TESTING.
    METHODS compression_error_skips_save FOR TESTING.
    METHODS digest_error_gives_empty_key FOR TESTING.
ENDCLASS.


CLASS ltcl_blob_buffer IMPLEMENTATION.

  METHOD setup.
    ms_branch = VALUE #( url    = 'https://zaog-test.example.com/zaog_test_blob_buffer.git'
                         branch = 'refs/heads/zaog_test_blob_buffer' ).
    zcl_abapgit_blob_buffer=>drop_remote_branch( zcl_abapgit_blob_buffer=>get_db_key( ms_branch ) ).
  ENDMETHOD.

  METHOD teardown.
    zcl_abapgit_blob_buffer=>gv_test_fail_compression = abap_false.
    zcl_abapgit_blob_buffer=>gv_test_fail_digest      = abap_false.
    zcl_abapgit_blob_buffer=>drop_remote_branch( zcl_abapgit_blob_buffer=>get_db_key( ms_branch ) ).
  ENDMETHOD.

  METHOD save.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_files   TYPE zif_abapgit_git_definitions=>ty_files_tt.

    lt_objects = VALUE #( ( sha1 = iv_commit type = zif_abapgit_git_definitions=>c_type-commit data = '41' ) ).
    lt_files   = VALUE #( ( path = '/src/' filename = 'zaog_test.prog.abap' sha1 = iv_commit data = '42' ) ).

    zcl_abapgit_blob_buffer=>save_remote_branch(
      is_branch  = ms_branch
      i_commit   = iv_commit
      it_objects = lt_objects
      it_files   = lt_files ).
  ENDMETHOD.

  METHOD db_key_is_stable_hash.
    DATA(lv_key) = zcl_abapgit_blob_buffer=>get_db_key( ms_branch ).

    cl_abap_unit_assert=>assert_equals( act = strlen( lv_key ) exp = 128 ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_blob_buffer=>get_db_key( ms_branch ) exp = lv_key ).
    cl_abap_unit_assert=>assert_differs(
      act = zcl_abapgit_blob_buffer=>get_db_key( VALUE #( url = ms_branch-url branch = 'refs/heads/other' ) )
      exp = lv_key ).
  ENDMETHOD.

  METHOD save_and_read_back.
    DATA lv_commit  TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_files   TYPE zif_abapgit_git_definitions=>ty_files_tt.

    save( c_sha_1 ).

    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_blob_buffer=>get_remote_branch_key( ms_branch )
                                        exp = c_sha_1 ).

    zcl_abapgit_blob_buffer=>get_remote_branch(
      EXPORTING is_branch  = ms_branch
      IMPORTING e_commit   = lv_commit
                et_objects = lt_objects
                et_files   = lt_files ).

    cl_abap_unit_assert=>assert_equals( act = lv_commit exp = c_sha_1 ).
    cl_abap_unit_assert=>assert_equals( act = lt_objects[ 1 ]-data exp = '41' ).
    cl_abap_unit_assert=>assert_equals( act = lt_files[ 1 ]-filename exp = 'zaog_test.prog.abap' ).
  ENDMETHOD.

  METHOD save_overwrites.
    save( c_sha_1 ).
    save( c_sha_2 ).

    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_blob_buffer=>get_remote_branch_key( ms_branch )
                                        exp = c_sha_2 ).
  ENDMETHOD.

  METHOD read_unknown_branch.
    DATA lv_commit  TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_files   TYPE zif_abapgit_git_definitions=>ty_files_tt.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_blob_buffer=>get_remote_branch_key( ms_branch ) ).

    zcl_abapgit_blob_buffer=>get_remote_branch(
      EXPORTING is_branch  = ms_branch
      IMPORTING e_commit   = lv_commit
                et_objects = lt_objects
                et_files   = lt_files ).

    cl_abap_unit_assert=>assert_initial( lv_commit ).
    cl_abap_unit_assert=>assert_initial( lt_objects ).
    cl_abap_unit_assert=>assert_initial( lt_files ).
  ENDMETHOD.

  METHOD drop_removes_rows.
    save( c_sha_1 ).

    " DROP_REMOTE_BRANCH expects the stored (hashed) key, not the branch name
    zcl_abapgit_blob_buffer=>drop_remote_branch( zcl_abapgit_blob_buffer=>get_db_key( ms_branch ) ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_blob_buffer=>get_remote_branch_key( ms_branch ) ).
  ENDMETHOD.

  METHOD compression_error_skips_save.
    " A compression failure while packing the payload skips the cache write
    " (buffering is an optimization) and leaves the previous rows untouched.
    save( c_sha_1 ).

    zcl_abapgit_blob_buffer=>gv_test_fail_compression = abap_true.
    save( c_sha_2 ).
    zcl_abapgit_blob_buffer=>gv_test_fail_compression = abap_false.

    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_blob_buffer=>get_remote_branch_key( ms_branch )
                                        exp = c_sha_1 ).
  ENDMETHOD.

  METHOD digest_error_gives_empty_key.
    " A message digest failure yields an empty key instead of an exception.
    zcl_abapgit_blob_buffer=>gv_test_fail_digest = abap_true.
    DATA(lv_key) = zcl_abapgit_blob_buffer=>get_db_key( ms_branch ).
    zcl_abapgit_blob_buffer=>gv_test_fail_digest = abap_false.

    cl_abap_unit_assert=>assert_initial( lv_key ).
  ENDMETHOD.

ENDCLASS.
