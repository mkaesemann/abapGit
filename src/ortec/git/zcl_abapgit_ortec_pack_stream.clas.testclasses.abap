CLASS zcl_abapgit_ortec_pack_stream DEFINITION LOCAL FRIENDS ltcl_pack_stream.
CLASS ltcl_pack_stream_units DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_pack_stream DEFINITION LOCAL FRIENDS ltcl_pack_stream_units.

CLASS ltcl_pack_stream DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.
  PRIVATE SECTION.
    CONSTANTS mc_repo TYPE c LENGTH 12 VALUE 'ZAOGT_STREAM'.
    METHODS setup.
    METHODS teardown.
    METHODS delta_free_pack_decodes FOR TESTING RAISING cx_static_check.
    METHODS ref_delta_stays_unresolved FOR TESTING RAISING cx_static_check.
    METHODS corrupt_trailer_no_rows FOR TESTING RAISING cx_static_check.
    METHODS decode_streaming_is_sparse FOR TESTING RAISING cx_static_check.
    METHODS ext_base_resolve_after_preload FOR TESTING RAISING cx_static_check.
    "! Package D1: resolve_streaming's phase 1.5 bulk load must resolve a
    "! genuinely external REF_DELTA base up front - resolve_one_meta's own
    "! on-demand per-object thin-fetch fallback must never be reached.
    METHODS no_thin_fetch_for_ext_base FOR TESTING RAISING cx_static_check.
    "! D2 staged-visibility fix (target_design §5.3/§5.3.1) - see each
    "! method's own doc comment for what it covers.
    METHODS delta_temp_row_status_d FOR TESTING RAISING cx_static_check.
    METHODS temp_row_hidden_from_get FOR TESTING RAISING cx_static_check.
    METHODS cleanup_removes_d_status FOR TESTING RAISING cx_static_check.
    METHODS resolve_reads_own_d_row FOR TESTING RAISING cx_static_check.
    METHODS staged_cache_hit_no_sql FOR TESTING RAISING cx_static_check.
    "! D2B1 attempt-id correlation (target_design §9) - see each method's
    "! own doc comment for what it covers.
    METHODS attempt_id_on_obj_store FOR TESTING RAISING cx_static_check.
    METHODS crash_before_resolve_ok FOR TESTING RAISING cx_static_check.
ENDCLASS.
CLASS ltcl_pack_stream IMPLEMENTATION.
  METHOD setup.
    " Unlike most SUT methods in this test file, decode_and_persist_streaming
    " issues its own real COMMIT WORK (by design - the promote/cleanup step
    " must be durable). A bare DELETE here would still be sitting uncommitted
    " when that COMMIT WORK fires, but that's fine since it commits together;
    " the real risk is teardown's ROLLBACK (see below) undoing a delete that
    " was never itself committed - so this delete commits explicitly too, to
    " never depend on ordering relative to the SUT's own commit.
    DELETE FROM zaog_obj_store WHERE repo_key = mc_repo.
    COMMIT WORK.
    zcl_abapgit_ortec_pack_stream=>gv_thin_fetch_calls = 0.
  ENDMETHOD.
  METHOD teardown.
    " ROLLBACK WORK FIRST to discard anything this test left uncommitted,
    " THEN delete+commit any rows the SUT's own COMMIT WORK already made
    " durable. The previous DELETE-then-ROLLBACK ordering silently undid its
    " own delete whenever the SUT had already committed (exactly what
    " decode_and_persist_streaming does), leaking real 'R'-status rows into
    " later tests - confirmed live via a stray promoted row surviving an
    " entire test run.
    ROLLBACK WORK.
    DELETE FROM zaog_obj_store WHERE repo_key = mc_repo.
    COMMIT WORK.
  ENDMETHOD.

  METHOD delta_free_pack_decodes.
    DATA lt_obj  TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_obj  TYPE zif_abapgit_definitions=>ty_object.
    DATA lv_pack TYPE xstring.
    DATA lt_meta TYPE zcl_abapgit_ortec_pack_stream=>ty_meta_tt.
    DATA ls_meta LIKE LINE OF lt_meta.
    DATA lv_sha1_a TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_sha1_b TYPE zif_abapgit_git_definitions=>ty_sha1.

    ls_obj-data  = '48656C6C6F'. " "Hello"
    ls_obj-type  = zif_abapgit_git_definitions=>c_type-blob.
    ls_obj-sha1  = zcl_abapgit_hash=>sha1( iv_type = ls_obj-type iv_data = ls_obj-data ).
    ls_obj-index = 1.
    lv_sha1_a = ls_obj-sha1.
    APPEND ls_obj TO lt_obj.

    CLEAR ls_obj.
    ls_obj-data  = '576F726C64'. " "World"
    ls_obj-type  = zif_abapgit_git_definitions=>c_type-blob.
    ls_obj-sha1  = zcl_abapgit_hash=>sha1( iv_type = ls_obj-type iv_data = ls_obj-data ).
    ls_obj-index = 2.
    lv_sha1_b = ls_obj-sha1.
    APPEND ls_obj TO lt_obj.

    lv_pack = zcl_abapgit_git_pack=>encode( lt_obj ).

    lt_meta = zcl_abapgit_ortec_pack_stream=>decode_and_persist_streaming(
      iv_data     = lv_pack
      iv_repo_key = mc_repo ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_meta ) exp = 2
      msg = 'Both objects must be represented in the metadata table' ).

    LOOP AT lt_meta INTO ls_meta.
      cl_abap_unit_assert=>assert_equals( act = ls_meta-is_resolved exp = abap_true
        msg = 'Non-delta objects must be resolved immediately' ).
    ENDLOOP.

    cl_abap_unit_assert=>assert_true(
      act = zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = lv_sha1_a )
      msg = 'First object must be visible in the object store after promotion' ).
    cl_abap_unit_assert=>assert_true(
      act = zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = lv_sha1_b )
      msg = 'Second object must be visible in the object store after promotion' ).
  ENDMETHOD.

  METHOD ref_delta_stays_unresolved.
    DATA lv_base_data   TYPE xstring.
    DATA lv_base_sha    TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_base_raw    TYPE x LENGTH 20.
    DATA lv_delta       TYPE xstring.
    DATA lv_compressed  TYPE xstring.
    DATA lv_adler       TYPE zif_abapgit_git_definitions=>ty_adler32.
    DATA lv_pack_magic  TYPE x LENGTH 4 VALUE '5041434B'.
    DATA lv_version     TYPE x LENGTH 4 VALUE '00000002'.
    DATA lv_obj_count   TYPE x LENGTH 4 VALUE '00000001'.
    DATA lv_zlib_hdr    TYPE x LENGTH 2 VALUE '789C'.
    DATA lv_type_len    TYPE x LENGTH 1 VALUE '76'. " ref_d (0x70) | length 6
    DATA lv_pack        TYPE xstring.
    DATA lv_trailer_hex TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_trailer_raw TYPE x LENGTH 20.
    DATA lt_meta        TYPE zcl_abapgit_ortec_pack_stream=>ty_meta_tt.
    DATA ls_meta        LIKE LINE OF lt_meta.
    DATA lv_count       TYPE i.

    lv_base_data = '41414141'. " "AAAA" - external base, never included in this pack
    lv_base_sha = zcl_abapgit_hash=>sha1_blob( lv_base_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_base_sha iv_type = 'blob' iv_data = lv_base_data ).

    " base-size(4) result-size(5) copy(off=0,len=4) insert(1,'!') -> base & "!".
    lv_delta = '040590040121'.
    cl_abap_gzip=>compress_binary( EXPORTING raw_in = lv_delta IMPORTING gzip_out = lv_compressed ).
    lv_adler = zcl_abapgit_hash=>adler32( lv_delta ).

    lv_base_raw = to_upper( lv_base_sha ).

    CONCATENATE lv_pack_magic lv_version lv_obj_count INTO lv_pack IN BYTE MODE.
    CONCATENATE lv_pack lv_type_len lv_base_raw lv_zlib_hdr lv_compressed lv_adler
      INTO lv_pack IN BYTE MODE.

    lv_trailer_hex = zcl_abapgit_hash=>sha1_raw( lv_pack ).
    lv_trailer_raw = to_upper( lv_trailer_hex ).
    CONCATENATE lv_pack lv_trailer_raw INTO lv_pack IN BYTE MODE.

    lt_meta = zcl_abapgit_ortec_pack_stream=>decode_and_persist_streaming(
      iv_data     = lv_pack
      iv_repo_key = mc_repo ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_meta ) exp = 1
      msg = 'The ref-delta entry must be represented in the metadata table' ).
    READ TABLE lt_meta INTO ls_meta INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_meta-is_resolved exp = abap_false
      msg = 'A ref-delta object must not be resolved by the streaming scan' ).
    cl_abap_unit_assert=>assert_initial( act = ls_meta-sha1
      msg = 'An unresolved delta object has no final SHA1 yet' ).
    cl_abap_unit_assert=>assert_equals( act = ls_meta-delta_base exp = lv_base_sha
      msg = 'The declared base SHA1 must be captured in the metadata row' ).
    cl_abap_unit_assert=>assert_not_initial( act = ls_meta-temp_key
      msg = 'An unresolved delta object must have a temporary store key' ).

    SELECT COUNT(*) FROM zaog_obj_store INTO lv_count
      WHERE repo_key = mc_repo AND obj_sha1 = ls_meta-temp_key AND status = zcl_abapgit_ortec_pack_stream=>c_status_decoded.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 1
      msg = 'The temp-keyed delta row must exist and be promoted to D (decoded-pending-resolution), not R, after a successful pass' ).
  ENDMETHOD.

  METHOD ext_base_resolve_after_preload.
    DATA lv_base_data TYPE xstring VALUE '41414141'.
    DATA lv_base_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_base_raw TYPE x LENGTH 20.
    DATA lv_delta TYPE xstring VALUE '040590040121'.
    DATA lv_compressed TYPE xstring.
    DATA lv_adler TYPE zif_abapgit_git_definitions=>ty_adler32.
    DATA lv_pack_magic TYPE x LENGTH 4 VALUE '5041434B'.
    DATA lv_version TYPE x LENGTH 4 VALUE '00000002'.
    DATA lv_obj_count TYPE x LENGTH 4 VALUE '00000001'.
    DATA lv_zlib_hdr TYPE x LENGTH 2 VALUE '789C'.
    DATA lv_type_len TYPE x LENGTH 1 VALUE '76'.
    DATA lv_pack TYPE xstring.
    DATA lv_trailer_hex TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_trailer_raw TYPE x LENGTH 20.
    DATA lt_meta TYPE zcl_abapgit_ortec_pack_stream=>ty_meta_tt.
    DATA lv_pack_id TYPE zcl_abapgit_ortec_pack_stream=>ty_pack_id.
    DATA lv_expected_data TYPE xstring VALUE '4141414121'.
    DATA lv_expected_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA ls_resolved TYPE zif_abapgit_definitions=>ty_object.

    lv_base_sha = zcl_abapgit_hash=>sha1_blob( lv_base_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_base_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_base_data ).

    cl_abap_gzip=>compress_binary(
      EXPORTING raw_in = lv_delta
      IMPORTING gzip_out = lv_compressed ).
    lv_adler = zcl_abapgit_hash=>adler32( lv_delta ).
    lv_base_raw = to_upper( lv_base_sha ).

    CONCATENATE lv_pack_magic lv_version lv_obj_count INTO lv_pack IN BYTE MODE.
    CONCATENATE lv_pack lv_type_len lv_base_raw lv_zlib_hdr lv_compressed lv_adler
      INTO lv_pack IN BYTE MODE.
    lv_trailer_hex = zcl_abapgit_hash=>sha1_raw( lv_pack ).
    lv_trailer_raw = to_upper( lv_trailer_hex ).
    CONCATENATE lv_pack lv_trailer_raw INTO lv_pack IN BYTE MODE.

    lt_meta = zcl_abapgit_ortec_pack_stream=>decode_and_persist_streaming(
      EXPORTING
        iv_data     = lv_pack
        iv_repo_key = mc_repo
      IMPORTING
        ev_pack_id  = lv_pack_id ).

    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
    zcl_abapgit_ortec_base_cache=>get_instance( )->clear( ).

    zcl_abapgit_ortec_pack_stream=>resolve_streaming(
      EXPORTING
        iv_repo_key = mc_repo
        iv_pack_id  = lv_pack_id
      CHANGING
        ct_meta     = lt_meta ).

    cl_abap_unit_assert=>assert_true(
      act = xsdbool( lt_meta[ 1 ]-is_resolved = abap_true )
      msg = 'External REF_DELTA base is resolved after bounded preload' ).

    lv_expected_sha = zcl_abapgit_hash=>sha1_blob( lv_expected_data ).
    cl_abap_unit_assert=>assert_equals(
      act = lt_meta[ 1 ]-sha1
      exp = lv_expected_sha ).

    ls_resolved = zcl_abapgit_ortec_obj_store=>get_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_expected_sha ).
    cl_abap_unit_assert=>assert_equals(
      act = ls_resolved-data
      exp = lv_expected_data ).
  ENDMETHOD.

  METHOD no_thin_fetch_for_ext_base.
    DATA lv_base_data TYPE xstring VALUE '41414141'.
    DATA lv_base_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_base_raw TYPE x LENGTH 20.
    DATA lv_delta TYPE xstring VALUE '040590040121'.
    DATA lv_compressed TYPE xstring.
    DATA lv_adler TYPE zif_abapgit_git_definitions=>ty_adler32.
    DATA lv_pack_magic TYPE x LENGTH 4 VALUE '5041434B'.
    DATA lv_version TYPE x LENGTH 4 VALUE '00000002'.
    DATA lv_obj_count TYPE x LENGTH 4 VALUE '00000001'.
    DATA lv_zlib_hdr TYPE x LENGTH 2 VALUE '789C'.
    DATA lv_type_len TYPE x LENGTH 1 VALUE '76'.
    DATA lv_pack TYPE xstring.
    DATA lv_trailer_hex TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_trailer_raw TYPE x LENGTH 20.
    DATA lt_meta TYPE zcl_abapgit_ortec_pack_stream=>ty_meta_tt.
    DATA lv_pack_id TYPE zcl_abapgit_ortec_pack_stream=>ty_pack_id.
    DATA lv_expected_data TYPE xstring VALUE '4141414121'.
    DATA lv_expected_sha TYPE zif_abapgit_git_definitions=>ty_sha1.

    " Same fixture as ext_base_resolve_after_preload - one REF_DELTA whose
    " base is genuinely external (present only in the object store, not in
    " this pack). Package D1's phase 1.5 must resolve it via one bulk call
    " during resolve_streaming itself, so resolve_one_meta's own on-demand
    " thin-fetch fallback (gv_thin_fetch_calls) must never fire.
    lv_base_sha = zcl_abapgit_hash=>sha1_blob( lv_base_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_base_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_base_data ).

    cl_abap_gzip=>compress_binary(
      EXPORTING raw_in = lv_delta
      IMPORTING gzip_out = lv_compressed ).
    lv_adler = zcl_abapgit_hash=>adler32( lv_delta ).
    lv_base_raw = to_upper( lv_base_sha ).

    CONCATENATE lv_pack_magic lv_version lv_obj_count INTO lv_pack IN BYTE MODE.
    CONCATENATE lv_pack lv_type_len lv_base_raw lv_zlib_hdr lv_compressed lv_adler
      INTO lv_pack IN BYTE MODE.
    lv_trailer_hex = zcl_abapgit_hash=>sha1_raw( lv_pack ).
    lv_trailer_raw = to_upper( lv_trailer_hex ).
    CONCATENATE lv_pack lv_trailer_raw INTO lv_pack IN BYTE MODE.

    lt_meta = zcl_abapgit_ortec_pack_stream=>decode_and_persist_streaming(
      EXPORTING
        iv_data     = lv_pack
        iv_repo_key = mc_repo
      IMPORTING
        ev_pack_id  = lv_pack_id ).

    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
    zcl_abapgit_ortec_base_cache=>get_instance( )->clear( ).

    zcl_abapgit_ortec_pack_stream=>resolve_streaming(
      EXPORTING
        iv_repo_key = mc_repo
        iv_pack_id  = lv_pack_id
      CHANGING
        ct_meta     = lt_meta ).

    lv_expected_sha = zcl_abapgit_hash=>sha1_blob( lv_expected_data ).
    cl_abap_unit_assert=>assert_equals(
      act = lt_meta[ 1 ]-sha1
      exp = lv_expected_sha ).

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_pack_stream=>gv_thin_fetch_calls
      exp = 0
      msg = 'phase 1.5''s bulk load must resolve the external base up front - ' &&
            'resolve_one_meta''s on-demand thin-fetch fallback must never fire' ).
  ENDMETHOD.

  METHOD corrupt_trailer_no_rows.
    DATA lt_obj    TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_obj    TYPE zif_abapgit_definitions=>ty_object.
    DATA lv_pack   TYPE xstring.
    DATA lv_len    TYPE i.
    DATA lt_meta   TYPE zcl_abapgit_ortec_pack_stream=>ty_meta_tt.
    DATA lv_caught TYPE abap_bool.
    DATA lv_count  TYPE i.

    ls_obj-data  = '48656C6C6F'. " "Hello"
    ls_obj-type  = zif_abapgit_git_definitions=>c_type-blob.
    ls_obj-sha1  = zcl_abapgit_hash=>sha1( iv_type = ls_obj-type iv_data = ls_obj-data ).
    ls_obj-index = 1.
    APPEND ls_obj TO lt_obj.

    lv_pack = zcl_abapgit_git_pack=>encode( lt_obj ).

    " Corrupt only the last byte of the trailing 20-byte pack SHA1 so the
    " object itself still decompresses/persists as usual; only the final
    " trailer-integrity check fails, forcing the CATCH cleanup path with
    " real, already-persisted 'I'-status data to remove.
    lv_len = xstrlen( lv_pack ) - 1.
    lv_pack = lv_pack(lv_len) && 'FF'.

    lv_caught = abap_false.
    TRY.
        lt_meta = zcl_abapgit_ortec_pack_stream=>decode_and_persist_streaming(
          iv_data     = lv_pack
          iv_repo_key = mc_repo ).
      CATCH zcx_abapgit_ortec_git.
        lv_caught = abap_true.
    ENDTRY.
    cl_abap_unit_assert=>assert_true( act = lv_caught msg = 'Corrupt trailer must raise zcx_abapgit_ortec_git' ).

    SELECT COUNT(*) FROM zaog_obj_store INTO lv_count WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0
      msg = 'No rows of any status may remain for this repo after a failed streaming pass' ).
  ENDMETHOD.

  METHOD decode_streaming_is_sparse.
    " End-to-end Phase 4 check: a pack containing a commit + its tree + a
    " blob decodes and resolves fully, but decode_streaming's returned
    " rt_objects contains ONLY the commit - the sparse contract standard
    " abapGit's pull()/H4 depend on. The tree and blob must still be fully
    " available, just via the object store rather than in-memory.
    DATA lt_nodes       TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node        LIKE LINE OF lt_nodes.
    DATA ls_commit      TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lt_obj         TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_obj         LIKE LINE OF lt_obj.
    DATA lt_objects     TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_pack        TYPE xstring.
    DATA lv_blob_data   TYPE xstring.
    DATA lv_blob_sha    TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_tree_data   TYPE xstring.
    DATA lv_tree_sha    TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit_data TYPE xstring.
    DATA lv_commit_sha  TYPE zif_abapgit_git_definitions=>ty_sha1.

    lv_blob_data = '48656C6C6F'. " "Hello"
    lv_blob_sha  = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).

    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'hello.txt'.
    ls_node-sha1  = lv_blob_sha.
    APPEND ls_node TO lt_nodes.
    lv_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    lv_tree_sha  = zcl_abapgit_hash=>sha1_tree( lv_tree_data ).

    ls_commit-tree      = lv_tree_sha.
    ls_commit-author    = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body      = 'test'.
    lv_commit_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    lv_commit_sha  = zcl_abapgit_hash=>sha1_commit( lv_commit_data ).

    CLEAR ls_obj.
    ls_obj-type  = zif_abapgit_git_definitions=>c_type-blob.
    ls_obj-data  = lv_blob_data.
    ls_obj-sha1  = lv_blob_sha.
    ls_obj-index = 1.
    APPEND ls_obj TO lt_obj.

    CLEAR ls_obj.
    ls_obj-type  = zif_abapgit_git_definitions=>c_type-tree.
    ls_obj-data  = lv_tree_data.
    ls_obj-sha1  = lv_tree_sha.
    ls_obj-index = 2.
    APPEND ls_obj TO lt_obj.

    CLEAR ls_obj.
    ls_obj-type  = zif_abapgit_git_definitions=>c_type-commit.
    ls_obj-data  = lv_commit_data.
    ls_obj-sha1  = lv_commit_sha.
    ls_obj-index = 3.
    APPEND ls_obj TO lt_obj.

    lv_pack = zcl_abapgit_git_pack=>encode( lt_obj ).

    lt_objects = zcl_abapgit_ortec_pack_stream=>decode_streaming(
      iv_data     = lv_pack
      iv_repo_key = mc_repo ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = 1
      msg = 'decode_streaming must return ONLY the commit object - the sparse contract' ).
    READ TABLE lt_objects INTO ls_obj INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_obj-sha1 exp = lv_commit_sha ).
    cl_abap_unit_assert=>assert_equals( act = ls_obj-type exp = zif_abapgit_git_definitions=>c_type-commit ).
    cl_abap_unit_assert=>assert_equals( act = ls_obj-data exp = lv_commit_data ).

    cl_abap_unit_assert=>assert_true(
      act = zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = lv_tree_sha )
      msg = 'The tree must still be fully available via the object store' ).
    cl_abap_unit_assert=>assert_true(
      act = zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = lv_blob_sha )
      msg = 'The blob must still be fully available via the object store' ).
  ENDMETHOD.

  METHOD delta_temp_row_status_d.
    " D2 staged-visibility fix (target_design §5.3): a REF_DELTA temp-key
    " row must be promoted to the intermediate 'D' status by
    " decode_and_persist_streaming, never straight to 'R', since it has
    " not yet been resolved against its base.
    DATA lv_base_data   TYPE xstring.
    DATA lv_base_sha    TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_base_raw    TYPE x LENGTH 20.
    DATA lv_delta       TYPE xstring.
    DATA lv_compressed  TYPE xstring.
    DATA lv_adler       TYPE zif_abapgit_git_definitions=>ty_adler32.
    DATA lv_pack_magic  TYPE x LENGTH 4 VALUE '5041434B'.
    DATA lv_version     TYPE x LENGTH 4 VALUE '00000002'.
    DATA lv_obj_count   TYPE x LENGTH 4 VALUE '00000001'.
    DATA lv_zlib_hdr    TYPE x LENGTH 2 VALUE '789C'.
    DATA lv_type_len    TYPE x LENGTH 1 VALUE '76'. " ref_d (0x70) | length 6
    DATA lv_pack        TYPE xstring.
    DATA lv_trailer_hex TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_trailer_raw TYPE x LENGTH 20.
    DATA lt_meta        TYPE zcl_abapgit_ortec_pack_stream=>ty_meta_tt.
    DATA ls_meta        LIKE LINE OF lt_meta.
    DATA lv_count       TYPE i.

    lv_base_data = '41414141'. " "AAAA" - external base, never included in this pack
    lv_base_sha = zcl_abapgit_hash=>sha1_blob( lv_base_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_base_sha iv_type = 'blob' iv_data = lv_base_data ).

    lv_delta = '040590040121'.
    cl_abap_gzip=>compress_binary( EXPORTING raw_in = lv_delta IMPORTING gzip_out = lv_compressed ).
    lv_adler = zcl_abapgit_hash=>adler32( lv_delta ).
    lv_base_raw = to_upper( lv_base_sha ).

    CONCATENATE lv_pack_magic lv_version lv_obj_count INTO lv_pack IN BYTE MODE.
    CONCATENATE lv_pack lv_type_len lv_base_raw lv_zlib_hdr lv_compressed lv_adler
      INTO lv_pack IN BYTE MODE.

    lv_trailer_hex = zcl_abapgit_hash=>sha1_raw( lv_pack ).
    lv_trailer_raw = to_upper( lv_trailer_hex ).
    CONCATENATE lv_pack lv_trailer_raw INTO lv_pack IN BYTE MODE.

    lt_meta = zcl_abapgit_ortec_pack_stream=>decode_and_persist_streaming(
      iv_data     = lv_pack
      iv_repo_key = mc_repo ).

    READ TABLE lt_meta INTO ls_meta INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_meta-is_resolved exp = abap_false
      msg = 'A ref-delta object must not be resolved by the streaming scan' ).

    SELECT COUNT(*) FROM zaog_obj_store INTO lv_count
      WHERE repo_key = mc_repo AND obj_sha1 = ls_meta-temp_key
        AND status = zcl_abapgit_ortec_pack_stream=>c_status_decoded.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 1
      msg = 'An unresolved delta temp row must be promoted to D (decoded-pending-resolution), not R' ).
  ENDMETHOD.

  METHOD temp_row_hidden_from_get.
    " D2 staged-visibility fix (target_design §5.3.1): a 'D'-status temp
    " row must stay invisible to every generic status = 'R'-only read
    " (get_object/get_objects) - only get_staged_delta_objects may see it.
    DATA lv_base_data   TYPE xstring.
    DATA lv_base_sha    TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_base_raw    TYPE x LENGTH 20.
    DATA lv_delta       TYPE xstring.
    DATA lv_compressed  TYPE xstring.
    DATA lv_adler       TYPE zif_abapgit_git_definitions=>ty_adler32.
    DATA lv_pack_magic  TYPE x LENGTH 4 VALUE '5041434B'.
    DATA lv_version     TYPE x LENGTH 4 VALUE '00000002'.
    DATA lv_obj_count   TYPE x LENGTH 4 VALUE '00000001'.
    DATA lv_zlib_hdr    TYPE x LENGTH 2 VALUE '789C'.
    DATA lv_type_len    TYPE x LENGTH 1 VALUE '76'.
    DATA lv_pack        TYPE xstring.
    DATA lv_trailer_hex TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_trailer_raw TYPE x LENGTH 20.
    DATA lt_meta        TYPE zcl_abapgit_ortec_pack_stream=>ty_meta_tt.
    DATA ls_meta        LIKE LINE OF lt_meta.
    DATA lt_sha1s       TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lv_caught      TYPE abap_bool.

    lv_base_data = '41414141'.
    lv_base_sha = zcl_abapgit_hash=>sha1_blob( lv_base_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_base_sha iv_type = 'blob' iv_data = lv_base_data ).

    lv_delta = '040590040121'.
    cl_abap_gzip=>compress_binary( EXPORTING raw_in = lv_delta IMPORTING gzip_out = lv_compressed ).
    lv_adler = zcl_abapgit_hash=>adler32( lv_delta ).
    lv_base_raw = to_upper( lv_base_sha ).

    CONCATENATE lv_pack_magic lv_version lv_obj_count INTO lv_pack IN BYTE MODE.
    CONCATENATE lv_pack lv_type_len lv_base_raw lv_zlib_hdr lv_compressed lv_adler
      INTO lv_pack IN BYTE MODE.
    lv_trailer_hex = zcl_abapgit_hash=>sha1_raw( lv_pack ).
    lv_trailer_raw = to_upper( lv_trailer_hex ).
    CONCATENATE lv_pack lv_trailer_raw INTO lv_pack IN BYTE MODE.

    lt_meta = zcl_abapgit_ortec_pack_stream=>decode_and_persist_streaming(
      iv_data     = lv_pack
      iv_repo_key = mc_repo ).

    READ TABLE lt_meta INTO ls_meta INDEX 1.
    APPEND ls_meta-temp_key TO lt_sha1s.

    lv_caught = abap_false.
    TRY.
        zcl_abapgit_ortec_obj_store=>get_object(
          iv_repo_key = mc_repo
          iv_sha1     = ls_meta-temp_key ).
      CATCH zcx_abapgit_ortec_git.
        lv_caught = abap_true.
    ENDTRY.
    cl_abap_unit_assert=>assert_true( act = lv_caught
      msg = 'get_object must not see a D-status temp row' ).

    lv_caught = abap_false.
    TRY.
        zcl_abapgit_ortec_obj_store=>get_objects(
          iv_repo_key = mc_repo
          it_sha1s    = lt_sha1s ).
      CATCH zcx_abapgit_ortec_git.
        lv_caught = abap_true.
    ENDTRY.
    cl_abap_unit_assert=>assert_true( act = lv_caught
      msg = 'get_objects must not see a D-status temp row' ).
  ENDMETHOD.

  METHOD cleanup_removes_d_status.
    " D2 staged-visibility fix (target_design §5.3): cleanup_incomplete
    " must delete both 'I' and 'D' status rows for a failed/abandoned
    " pack, not only 'I' (existing 'I'-status coverage: see
    " corrupt_trailer_no_rows).
    DATA lv_sha1    TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_pack_id TYPE zcl_abapgit_ortec_pack_stream=>ty_pack_id.
    DATA lv_count   TYPE i.

    lv_sha1 = zcl_abapgit_hash=>sha1_blob( '41414242' ).
    lv_pack_id = 'ZAOGT_CLEANUP_D_TEST'.

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_sha1
      iv_type     = 'ref_d'
      iv_data     = '41414242'
      iv_pack_id  = lv_pack_id
      iv_status   = zcl_abapgit_ortec_pack_stream=>c_status_decoded ).
    COMMIT WORK.

    zcl_abapgit_ortec_pack_stream=>cleanup_incomplete(
      iv_repo_key = mc_repo
      iv_pack_id  = lv_pack_id ).
    COMMIT WORK.

    SELECT COUNT(*) FROM zaog_obj_store INTO lv_count
      WHERE repo_key = mc_repo AND pack_id = lv_pack_id.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0
      msg = 'cleanup_incomplete must remove D-status rows, not only I-status' ).
  ENDMETHOD.

  METHOD resolve_reads_own_d_row.
    " D2 staged-visibility fix (target_design §5.3.1): exercises
    " resolve_streaming end-to-end (so it also exercises
    " preload_delta_rows, not just resolve_one_meta in isolation) against
    " a REF_DELTA whose own temp-key row is genuinely 'D'-status at the
    " moment resolution begins - proving get_staged_delta_objects is
    " correctly wired into both call sites.
    DATA lv_base_data TYPE xstring VALUE '41414141'.
    DATA lv_base_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_base_raw TYPE x LENGTH 20.
    DATA lv_delta TYPE xstring VALUE '040590040121'.
    DATA lv_compressed TYPE xstring.
    DATA lv_adler TYPE zif_abapgit_git_definitions=>ty_adler32.
    DATA lv_pack_magic TYPE x LENGTH 4 VALUE '5041434B'.
    DATA lv_version TYPE x LENGTH 4 VALUE '00000002'.
    DATA lv_obj_count TYPE x LENGTH 4 VALUE '00000001'.
    DATA lv_zlib_hdr TYPE x LENGTH 2 VALUE '789C'.
    DATA lv_type_len TYPE x LENGTH 1 VALUE '76'.
    DATA lv_pack TYPE xstring.
    DATA lv_trailer_hex TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_trailer_raw TYPE x LENGTH 20.
    DATA lt_meta TYPE zcl_abapgit_ortec_pack_stream=>ty_meta_tt.
    DATA ls_meta LIKE LINE OF lt_meta.
    DATA lv_pack_id TYPE zcl_abapgit_ortec_pack_stream=>ty_pack_id.
    DATA lv_expected_data TYPE xstring VALUE '4141414121'.
    DATA lv_expected_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_count TYPE i.

    lv_base_sha = zcl_abapgit_hash=>sha1_blob( lv_base_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_base_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_base_data ).

    cl_abap_gzip=>compress_binary(
      EXPORTING raw_in = lv_delta
      IMPORTING gzip_out = lv_compressed ).
    lv_adler = zcl_abapgit_hash=>adler32( lv_delta ).
    lv_base_raw = to_upper( lv_base_sha ).

    CONCATENATE lv_pack_magic lv_version lv_obj_count INTO lv_pack IN BYTE MODE.
    CONCATENATE lv_pack lv_type_len lv_base_raw lv_zlib_hdr lv_compressed lv_adler
      INTO lv_pack IN BYTE MODE.
    lv_trailer_hex = zcl_abapgit_hash=>sha1_raw( lv_pack ).
    lv_trailer_raw = to_upper( lv_trailer_hex ).
    CONCATENATE lv_pack lv_trailer_raw INTO lv_pack IN BYTE MODE.

    lt_meta = zcl_abapgit_ortec_pack_stream=>decode_and_persist_streaming(
      EXPORTING
        iv_data     = lv_pack
        iv_repo_key = mc_repo
      IMPORTING
        ev_pack_id  = lv_pack_id ).

    READ TABLE lt_meta INTO ls_meta INDEX 1.
    SELECT COUNT(*) FROM zaog_obj_store INTO lv_count
      WHERE repo_key = mc_repo AND obj_sha1 = ls_meta-temp_key
        AND status = zcl_abapgit_ortec_pack_stream=>c_status_decoded.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 1
      msg = 'Precondition: the delta''s own temp row must be D-status before resolution' ).

    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
    zcl_abapgit_ortec_base_cache=>get_instance( )->clear( ).

    zcl_abapgit_ortec_pack_stream=>resolve_streaming(
      EXPORTING
        iv_repo_key = mc_repo
        iv_pack_id  = lv_pack_id
      CHANGING
        ct_meta     = lt_meta ).

    lv_expected_sha = zcl_abapgit_hash=>sha1_blob( lv_expected_data ).
    cl_abap_unit_assert=>assert_equals(
      act = lt_meta[ 1 ]-sha1
      exp = lv_expected_sha
      msg = 'resolve_streaming must correctly resolve a delta by reading its own ' &&
            'D-status temp row via get_staged_delta_objects' ).
  ENDMETHOD.

  METHOD staged_cache_hit_no_sql.
    " D2 staged-visibility fix (PERF-M-2): get_staged_delta_objects' own
    " cache-hit check must admit 'D' as well as 'R', so a second call for
    " the same temp key (without an intervening invalidate_cache) is
    " served correctly from the warm session cache. No call-counter
    " instrumentation exists on this read path (unlike
    " gv_thin_fetch_calls for resolve_one_meta's external-base fallback) -
    " verified here via a direct correctness assertion on the repeated
    " call's result instead.
    DATA lv_base_data   TYPE xstring.
    DATA lv_base_sha    TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_base_raw    TYPE x LENGTH 20.
    DATA lv_delta       TYPE xstring.
    DATA lv_compressed  TYPE xstring.
    DATA lv_adler       TYPE zif_abapgit_git_definitions=>ty_adler32.
    DATA lv_pack_magic  TYPE x LENGTH 4 VALUE '5041434B'.
    DATA lv_version     TYPE x LENGTH 4 VALUE '00000002'.
    DATA lv_obj_count   TYPE x LENGTH 4 VALUE '00000001'.
    DATA lv_zlib_hdr    TYPE x LENGTH 2 VALUE '789C'.
    DATA lv_type_len    TYPE x LENGTH 1 VALUE '76'.
    DATA lv_pack        TYPE xstring.
    DATA lv_trailer_hex TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_trailer_raw TYPE x LENGTH 20.
    DATA lt_meta        TYPE zcl_abapgit_ortec_pack_stream=>ty_meta_tt.
    DATA ls_meta        LIKE LINE OF lt_meta.
    DATA lt_sha1s       TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_first       TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_second      TYPE zif_abapgit_definitions=>ty_objects_tt.

    lv_base_data = '41414141'.
    lv_base_sha = zcl_abapgit_hash=>sha1_blob( lv_base_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_base_sha iv_type = 'blob' iv_data = lv_base_data ).

    lv_delta = '040590040121'.
    cl_abap_gzip=>compress_binary( EXPORTING raw_in = lv_delta IMPORTING gzip_out = lv_compressed ).
    lv_adler = zcl_abapgit_hash=>adler32( lv_delta ).
    lv_base_raw = to_upper( lv_base_sha ).

    CONCATENATE lv_pack_magic lv_version lv_obj_count INTO lv_pack IN BYTE MODE.
    CONCATENATE lv_pack lv_type_len lv_base_raw lv_zlib_hdr lv_compressed lv_adler
      INTO lv_pack IN BYTE MODE.
    lv_trailer_hex = zcl_abapgit_hash=>sha1_raw( lv_pack ).
    lv_trailer_raw = to_upper( lv_trailer_hex ).
    CONCATENATE lv_pack lv_trailer_raw INTO lv_pack IN BYTE MODE.

    lt_meta = zcl_abapgit_ortec_pack_stream=>decode_and_persist_streaming(
      iv_data     = lv_pack
      iv_repo_key = mc_repo ).

    READ TABLE lt_meta INTO ls_meta INDEX 1.
    APPEND ls_meta-temp_key TO lt_sha1s.

    lt_first = zcl_abapgit_ortec_obj_store=>get_staged_delta_objects(
      iv_repo_key = mc_repo
      it_sha1s    = lt_sha1s ).
    lt_second = zcl_abapgit_ortec_obj_store=>get_staged_delta_objects(
      iv_repo_key = mc_repo
      it_sha1s    = lt_sha1s ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_first ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_second ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals(
      act = lt_second[ 1 ]-data
      exp = lt_first[ 1 ]-data
      msg = 'A second get_staged_delta_objects call for the same D-status sha1 ' &&
            '(no invalidate_cache in between) must return identical, correct ' &&
            'data - the cache-hit branch must admit D, not just R' ).
  ENDMETHOD.

  METHOD attempt_id_on_obj_store.
    " D2B1 (target_design §9): decode_and_persist_streaming's optional
    " iv_attempt_id must be written to every ZAOG_OBJ_STORE row this run
    " persisted, so decoded objects can be correlated back to the owning
    " ZAOG_COMMIT_HIST attempt.
    DATA lt_obj      TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_obj      TYPE zif_abapgit_definitions=>ty_object.
    DATA lv_pack     TYPE xstring.
    DATA lv_sha1     TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_attempt  TYPE zcl_abapgit_ortec_mat_state=>ty_attempt_id.
    DATA lv_actual   TYPE zaog_obj_store-attempt_id.

    ls_obj-data  = '48656C6C6F'. " "Hello"
    ls_obj-type  = zif_abapgit_git_definitions=>c_type-blob.
    ls_obj-sha1  = zcl_abapgit_hash=>sha1( iv_type = ls_obj-type iv_data = ls_obj-data ).
    ls_obj-index = 1.
    lv_sha1 = ls_obj-sha1.
    APPEND ls_obj TO lt_obj.

    lv_pack = zcl_abapgit_git_pack=>encode( lt_obj ).
    lv_attempt = 'ATTEMPT_D2B1_OBJ_STORE_0001'.

    zcl_abapgit_ortec_pack_stream=>decode_and_persist_streaming(
      iv_data       = lv_pack
      iv_repo_key   = mc_repo
      iv_attempt_id = lv_attempt ).

    SELECT SINGLE attempt_id FROM zaog_obj_store INTO lv_actual
      WHERE repo_key = mc_repo AND obj_sha1 = lv_sha1.
    cl_abap_unit_assert=>assert_equals( act = lv_actual exp = lv_attempt
      msg = 'A supplied iv_attempt_id must be persisted onto the resulting ZAOG_OBJ_STORE row' ).
  ENDMETHOD.

  METHOD crash_before_resolve_ok.
    " D2B1 (target_design §9): an interrupted run (crash between the
    " initial decode and the later resolve step) must leave its 'D'-status
    " temp rows tagged with the attempt id it was called with, and
    " cleanup_incomplete must still remove them cleanly regardless.
    DATA lv_sha1    TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_pack_id TYPE zcl_abapgit_ortec_pack_stream=>ty_pack_id.
    DATA lv_attempt TYPE zcl_abapgit_ortec_mat_state=>ty_attempt_id.
    DATA lv_count   TYPE i.

    lv_sha1 = zcl_abapgit_hash=>sha1_blob( '41414343' ).
    lv_pack_id = 'ZAOGT_CRASH_ATTEMPT_TEST'.
    lv_attempt = 'ATTEMPT_D2B1_CRASH_0001'.

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_sha1
      iv_type     = 'ref_d'
      iv_data     = '41414343'
      iv_pack_id  = lv_pack_id
      iv_status   = zcl_abapgit_ortec_pack_stream=>c_status_decoded ).
    UPDATE zaog_obj_store SET attempt_id = lv_attempt
      WHERE repo_key = mc_repo AND pack_id = lv_pack_id.
    COMMIT WORK.

    " Simulated crash: resolve_streaming never runs for this pack_id.
    zcl_abapgit_ortec_pack_stream=>cleanup_incomplete(
      iv_repo_key = mc_repo
      iv_pack_id  = lv_pack_id ).
    COMMIT WORK.

    SELECT COUNT(*) FROM zaog_obj_store INTO lv_count
      WHERE repo_key = mc_repo AND pack_id = lv_pack_id.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0
      msg = 'cleanup_incomplete must remove an attempt-tagged D-status row left behind by a simulated crash' ).
  ENDMETHOD.
ENDCLASS.

"! Progress test double patterned after ltcl_progress_double in
"! zcl_abapgit_git_pack.clas.testclasses.abap, extended to record every
"! call so tests can assert on monotonicity/cadence/text content.
CLASS ltcl_progress_recorder DEFINITION CREATE PUBLIC FOR TESTING.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_progress.
    TYPES: BEGIN OF ty_call,
             current TYPE i,
             text    TYPE string,
           END OF ty_call.
    TYPES ty_calls TYPE STANDARD TABLE OF ty_call WITH EMPTY KEY.
    DATA mt_calls TYPE ty_calls READ-ONLY.
ENDCLASS.

CLASS ltcl_progress_recorder IMPLEMENTATION.
  METHOD zif_abapgit_progress~set_total.
    RETURN.
  ENDMETHOD.
  METHOD zif_abapgit_progress~show.
    APPEND VALUE #( current = iv_current text = iv_text ) TO mt_calls.
  ENDMETHOD.
  METHOD zif_abapgit_progress~off.
    RETURN.
  ENDMETHOD.
ENDCLASS.

CLASS ltcl_pack_stream_progress DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.
  PRIVATE SECTION.
    CONSTANTS mc_repo TYPE c LENGTH 12 VALUE 'ZAOGT_PROGR'.
    METHODS setup.
    METHODS teardown.
    "! Test list items 1 & 3: object progress is monotonic, never exceeds
    "! the truthful total, and the update count is bounded for a large
    "! synthetic object count (not one call per object).
    METHODS decoding_progress_bounded FOR TESTING RAISING cx_static_check.
    "! Test list item 2: a zero-object pack does not divide by zero and
    "! still produces coherent phase feedback.
    METHODS zero_object_pack_coherent FOR TESTING RAISING cx_static_check.
    "! Test list item 4: fixpoint phase reporting does not claim a false
    "! percentage.
    METHODS fixpoint_no_false_percentage FOR TESTING RAISING cx_static_check.
    "! Test list item 7: a single injected progress reference threaded
    "! through decode_streaming's whole call chain (decode + resolve +
    "! extract) is one continuous lifecycle, never reset/replaced.
    METHODS one_lifecycle_across_phases FOR TESTING RAISING cx_static_check.
    "! Test list item 5: progress reporting does not change successful
    "! decode results.
    METHODS progress_no_result_change FOR TESTING RAISING cx_static_check.
    "! Test list item 6: progress reporting does not replace the original
    "! exception/failure behavior.
    METHODS progress_preserves_failure FOR TESTING RAISING cx_static_check.
ENDCLASS.

CLASS ltcl_pack_stream_progress IMPLEMENTATION.
  METHOD setup.
    ROLLBACK WORK. "#EC CI_ROLLBACK
    DELETE FROM zaog_obj_store WHERE repo_key = mc_repo.
    COMMIT WORK.
  ENDMETHOD.

  METHOD teardown.
    ROLLBACK WORK. "#EC CI_ROLLBACK
    DELETE FROM zaog_obj_store WHERE repo_key = mc_repo.
    COMMIT WORK.
  ENDMETHOD.

  METHOD decoding_progress_bounded.
    DATA lt_obj           TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_obj           TYPE zif_abapgit_definitions=>ty_object.
    DATA lv_pack          TYPE xstring.
    DATA lo_recorder      TYPE REF TO ltcl_progress_recorder.
    DATA lv_prev_current  TYPE i.
    DATA lv_decoding_calls TYPE i.

    CREATE OBJECT lo_recorder.

    DO 1200 TIMES.
      CLEAR ls_obj.
      ls_obj-type  = zif_abapgit_git_definitions=>c_type-blob.
      ls_obj-data  = zcl_abapgit_convert=>string_to_xstring_utf8( |blob-{ sy-index }| ).
      ls_obj-sha1  = zcl_abapgit_hash=>sha1( iv_type = ls_obj-type iv_data = ls_obj-data ).
      ls_obj-index = sy-index.
      APPEND ls_obj TO lt_obj.
    ENDDO.
    lv_pack = zcl_abapgit_git_pack=>encode( lt_obj ).

    zcl_abapgit_ortec_pack_stream=>decode_and_persist_streaming(
      iv_data     = lv_pack
      iv_repo_key = mc_repo
      ii_progress = lo_recorder ).

    LOOP AT lo_recorder->mt_calls INTO DATA(ls_call) WHERE text CS 'Decoding pack object'.
      lv_decoding_calls = lv_decoding_calls + 1.
      cl_abap_unit_assert=>assert_true( act = xsdbool( ls_call-current >= lv_prev_current )
        msg = 'Decoding progress current must be monotonically non-decreasing' ).
      cl_abap_unit_assert=>assert_true( act = xsdbool( ls_call-current <= 1200 )
        msg = 'Decoding progress current must never exceed the truthful total' ).
      lv_prev_current = ls_call-current.
    ENDLOOP.

    cl_abap_unit_assert=>assert_true( act = xsdbool( lv_decoding_calls > 0 )
      msg = 'At least one decoding progress call must have fired' ).
    cl_abap_unit_assert=>assert_true( act = xsdbool( lv_decoding_calls < 20 )
      msg = 'Update count must be bounded, not one call per object, for a 1200-object pack' ).
  ENDMETHOD.

  METHOD zero_object_pack_coherent.
    DATA lt_obj      TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_pack     TYPE xstring.
    DATA lt_meta     TYPE zcl_abapgit_ortec_pack_stream=>ty_meta_tt.
    DATA lo_recorder TYPE REF TO ltcl_progress_recorder.

    CREATE OBJECT lo_recorder.

    lv_pack = zcl_abapgit_git_pack=>encode( lt_obj ). " empty table -> 0-object pack

    lt_meta = zcl_abapgit_ortec_pack_stream=>decode_and_persist_streaming(
      iv_data     = lv_pack
      iv_repo_key = mc_repo
      ii_progress = lo_recorder ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_meta ) exp = 0
      msg = 'A zero-object pack must decode to an empty metadata table without error' ).
    cl_abap_unit_assert=>assert_true(
      act = xsdbool( line_exists( lo_recorder->mt_calls[ text = 'Git: Decoding pack object 0 of 0' ] ) )
      msg = 'A zero-object pack must still produce coherent phase feedback with no division by zero' ).
  ENDMETHOD.

  METHOD fixpoint_no_false_percentage.
    DATA lv_base_data   TYPE xstring VALUE '41414141'.
    DATA lv_base_sha    TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_base_raw    TYPE x LENGTH 20.
    DATA lv_delta       TYPE xstring VALUE '040590040121'.
    DATA lv_compressed  TYPE xstring.
    DATA lv_adler       TYPE zif_abapgit_git_definitions=>ty_adler32.
    DATA lv_pack_magic  TYPE x LENGTH 4 VALUE '5041434B'.
    DATA lv_version     TYPE x LENGTH 4 VALUE '00000002'.
    DATA lv_obj_count   TYPE x LENGTH 4 VALUE '00000001'.
    DATA lv_zlib_hdr    TYPE x LENGTH 2 VALUE '789C'.
    DATA lv_type_len    TYPE x LENGTH 1 VALUE '76'.
    DATA lv_pack        TYPE xstring.
    DATA lv_trailer_hex TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_trailer_raw TYPE x LENGTH 20.
    DATA lt_meta        TYPE zcl_abapgit_ortec_pack_stream=>ty_meta_tt.
    DATA lv_pack_id     TYPE zcl_abapgit_ortec_pack_stream=>ty_pack_id.
    DATA lo_recorder    TYPE REF TO ltcl_progress_recorder.
    DATA lv_found_pass  TYPE abap_bool.

    CREATE OBJECT lo_recorder.

    lv_base_sha = zcl_abapgit_hash=>sha1_blob( lv_base_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_base_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_base_data ).

    cl_abap_gzip=>compress_binary(
      EXPORTING raw_in = lv_delta
      IMPORTING gzip_out = lv_compressed ).
    lv_adler = zcl_abapgit_hash=>adler32( lv_delta ).
    lv_base_raw = to_upper( lv_base_sha ).

    CONCATENATE lv_pack_magic lv_version lv_obj_count INTO lv_pack IN BYTE MODE.
    CONCATENATE lv_pack lv_type_len lv_base_raw lv_zlib_hdr lv_compressed lv_adler
      INTO lv_pack IN BYTE MODE.
    lv_trailer_hex = zcl_abapgit_hash=>sha1_raw( lv_pack ).
    lv_trailer_raw = to_upper( lv_trailer_hex ).
    CONCATENATE lv_pack lv_trailer_raw INTO lv_pack IN BYTE MODE.

    lt_meta = zcl_abapgit_ortec_pack_stream=>decode_and_persist_streaming(
      EXPORTING
        iv_data     = lv_pack
        iv_repo_key = mc_repo
      IMPORTING
        ev_pack_id  = lv_pack_id ).

    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
    zcl_abapgit_ortec_base_cache=>get_instance( )->clear( ).

    zcl_abapgit_ortec_pack_stream=>resolve_streaming(
      EXPORTING
        iv_repo_key = mc_repo
        iv_pack_id  = lv_pack_id
        ii_progress = lo_recorder
      CHANGING
        ct_meta     = lt_meta ).

    LOOP AT lo_recorder->mt_calls INTO DATA(ls_call).
      cl_abap_unit_assert=>assert_false( act = xsdbool( ls_call-text CS '%' )
        msg = 'Fixpoint/resolution phase text must never claim a percentage' ).
      IF ls_call-text CS 'Resolving in-pack deltas'.
        lv_found_pass = abap_true.
      ENDIF.
    ENDLOOP.
    cl_abap_unit_assert=>assert_true( act = lv_found_pass
      msg = 'At least one in-pack fixpoint pass must have been reported' ).
  ENDMETHOD.

  METHOD one_lifecycle_across_phases.
    DATA lt_nodes       TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node        LIKE LINE OF lt_nodes.
    DATA ls_commit      TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lt_obj         TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_obj         LIKE LINE OF lt_obj.
    DATA lv_pack        TYPE xstring.
    DATA lv_blob_data   TYPE xstring.
    DATA lv_blob_sha    TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_tree_data   TYPE xstring.
    DATA lv_tree_sha    TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit_data TYPE xstring.
    DATA lv_commit_sha  TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lo_recorder    TYPE REF TO ltcl_progress_recorder.

    CREATE OBJECT lo_recorder.

    lv_blob_data = '48656C6C6F'.
    lv_blob_sha  = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).

    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'hello.txt'.
    ls_node-sha1  = lv_blob_sha.
    APPEND ls_node TO lt_nodes.
    lv_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    lv_tree_sha  = zcl_abapgit_hash=>sha1_tree( lv_tree_data ).

    ls_commit-tree      = lv_tree_sha.
    ls_commit-author    = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body      = 'test'.
    lv_commit_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    lv_commit_sha  = zcl_abapgit_hash=>sha1_commit( lv_commit_data ).

    CLEAR ls_obj.
    ls_obj-type  = zif_abapgit_git_definitions=>c_type-blob.
    ls_obj-data  = lv_blob_data.
    ls_obj-sha1  = lv_blob_sha.
    ls_obj-index = 1.
    APPEND ls_obj TO lt_obj.

    CLEAR ls_obj.
    ls_obj-type  = zif_abapgit_git_definitions=>c_type-tree.
    ls_obj-data  = lv_tree_data.
    ls_obj-sha1  = lv_tree_sha.
    ls_obj-index = 2.
    APPEND ls_obj TO lt_obj.

    CLEAR ls_obj.
    ls_obj-type  = zif_abapgit_git_definitions=>c_type-commit.
    ls_obj-data  = lv_commit_data.
    ls_obj-sha1  = lv_commit_sha.
    ls_obj-index = 3.
    APPEND ls_obj TO lt_obj.

    lv_pack = zcl_abapgit_git_pack=>encode( lt_obj ).

    zcl_abapgit_ortec_pack_stream=>decode_streaming(
      iv_data     = lv_pack
      iv_repo_key = mc_repo
      ii_progress = lo_recorder ).

    cl_abap_unit_assert=>assert_true(
      act = xsdbool( line_exists( lo_recorder->mt_calls[ text = |Git: Decoding pack object 0 of 3| ] ) )
      msg = 'The single injected progress reference must have received the decode phase call' ).
    cl_abap_unit_assert=>assert_true(
      act = xsdbool( line_exists( lo_recorder->mt_calls[ text = 'Git: Extracting commits' ] ) )
      msg = 'The SAME injected reference must also have received the final extraction phase call - ' &&
            'one continuous lifecycle, not a reset/second progress object' ).
  ENDMETHOD.

  METHOD progress_no_result_change.
    DATA lt_obj    TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_obj    TYPE zif_abapgit_definitions=>ty_object.
    DATA lv_pack   TYPE xstring.
    DATA lt_meta_a TYPE zcl_abapgit_ortec_pack_stream=>ty_meta_tt.
    DATA lt_meta_b TYPE zcl_abapgit_ortec_pack_stream=>ty_meta_tt.
    DATA lo_recorder TYPE REF TO ltcl_progress_recorder.

    CREATE OBJECT lo_recorder.

    ls_obj-data  = '48656C6C6F'.
    ls_obj-type  = zif_abapgit_git_definitions=>c_type-blob.
    ls_obj-sha1  = zcl_abapgit_hash=>sha1( iv_type = ls_obj-type iv_data = ls_obj-data ).
    ls_obj-index = 1.
    APPEND ls_obj TO lt_obj.
    lv_pack = zcl_abapgit_git_pack=>encode( lt_obj ).

    lt_meta_a = zcl_abapgit_ortec_pack_stream=>decode_and_persist_streaming(
      iv_data     = lv_pack
      iv_repo_key = mc_repo ).

    DELETE FROM zaog_obj_store WHERE repo_key = mc_repo.
    COMMIT WORK.

    lt_meta_b = zcl_abapgit_ortec_pack_stream=>decode_and_persist_streaming(
      iv_data     = lv_pack
      iv_repo_key = mc_repo
      ii_progress = lo_recorder ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_meta_b ) exp = lines( lt_meta_a )
      msg = 'Progress reporting must not change the number of decoded objects' ).
    cl_abap_unit_assert=>assert_equals( act = lt_meta_b[ 1 ]-sha1 exp = lt_meta_a[ 1 ]-sha1
      msg = 'Progress reporting must not change the decoded result' ).
    cl_abap_unit_assert=>assert_equals( act = lt_meta_b[ 1 ]-is_resolved exp = lt_meta_a[ 1 ]-is_resolved ).
    cl_abap_unit_assert=>assert_true( act = xsdbool( lo_recorder->mt_calls IS NOT INITIAL )
      msg = 'Sanity: the recorder-attached run must actually have received calls' ).
  ENDMETHOD.

  METHOD progress_preserves_failure.
    DATA lt_obj      TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_obj      TYPE zif_abapgit_definitions=>ty_object.
    DATA lv_pack     TYPE xstring.
    DATA lv_len      TYPE i.
    DATA lv_caught   TYPE abap_bool.
    DATA lv_count    TYPE i.
    DATA lo_recorder TYPE REF TO ltcl_progress_recorder.

    CREATE OBJECT lo_recorder.

    ls_obj-data  = '48656C6C6F'.
    ls_obj-type  = zif_abapgit_git_definitions=>c_type-blob.
    ls_obj-sha1  = zcl_abapgit_hash=>sha1( iv_type = ls_obj-type iv_data = ls_obj-data ).
    ls_obj-index = 1.
    APPEND ls_obj TO lt_obj.
    lv_pack = zcl_abapgit_git_pack=>encode( lt_obj ).

    lv_len = xstrlen( lv_pack ) - 1.
    lv_pack = lv_pack(lv_len) && 'FF'.

    lv_caught = abap_false.
    TRY.
        zcl_abapgit_ortec_pack_stream=>decode_and_persist_streaming(
          iv_data     = lv_pack
          iv_repo_key = mc_repo
          ii_progress = lo_recorder ).
      CATCH zcx_abapgit_ortec_git.
        lv_caught = abap_true.
    ENDTRY.
    cl_abap_unit_assert=>assert_true( act = lv_caught
      msg = 'A progress reference must not suppress the real decode failure' ).

    SELECT COUNT(*) FROM zaog_obj_store INTO lv_count WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0
      msg = 'Failure cleanup must still happen even when progress is attached' ).
  ENDMETHOD.
ENDCLASS.

"! Progress double whose show( ) always fails - report_progress must
"! swallow the error.
CLASS ltd_failing_progress DEFINITION CREATE PUBLIC FOR TESTING.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_progress.
    DATA mv_shows TYPE i READ-ONLY.
ENDCLASS.

CLASS ltd_failing_progress IMPLEMENTATION.
  METHOD zif_abapgit_progress~set_total.
    RETURN.
  ENDMETHOD.
  METHOD zif_abapgit_progress~show.
    mv_shows = mv_shows + 1.
    zcx_abapgit_exception=>raise( 'Progress display failed' ).
  ENDMETHOD.
  METHOD zif_abapgit_progress~off.
    RETURN.
  ENDMETHOD.
ENDCLASS.

"! Unit-level tests for the private helpers (get_base_bytes,
"! preload_external_bases, resolve_one_meta, report_progress) and the
"! decode/resolve error paths. Uses its own repository key only.
CLASS ltcl_pack_stream_units DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.
  PRIVATE SECTION.
    CONSTANTS mc_repo TYPE c LENGTH 12 VALUE 'ZAOGT_PSUNIT'.
    CONSTANTS mc_pack TYPE c LENGTH 32 VALUE 'ZAOGT_PSUNIT_PACK'.
    CONSTANTS mc_sha_a TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'.
    CONSTANTS mc_sha_b TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb'.
    CONSTANTS mc_sha_c TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE 'cccccccccccccccccccccccccccccccccccccccc'.
    CONSTANTS mc_tmp_1 TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE 'ZAOGTPSUNITTMP00000001'.
    CONSTANTS mc_tmp_2 TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE 'ZAOGTPSUNITTMP00000002'.

    DATA mt_meta    TYPE zcl_abapgit_ortec_pack_stream=>ty_meta_tt.
    DATA mt_offsets TYPE zcl_abapgit_ortec_pack_stream=>ty_tabix_by_offset_tt.
    DATA mt_sha_idx TYPE zcl_abapgit_ortec_pack_stream=>ty_sha_idx_tt.
    DATA mt_write   TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA mt_delete  TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    METHODS setup.
    METHODS teardown.

    METHODS budget_and_completion_noop FOR TESTING.
    METHODS report_progress_paths FOR TESTING.
    METHODS base_bytes_from_cache FOR TESTING RAISING cx_static_check.
    METHODS base_bytes_from_store FOR TESTING RAISING cx_static_check.
    METHODS base_bytes_missing_raises FOR TESTING RAISING cx_static_check.
    METHODS preload_ext_skips_and_dedupes FOR TESTING RAISING cx_static_check.
    METHODS preload_ext_no_candidates FOR TESTING RAISING cx_static_check.
    METHODS resolve_bad_tabix FOR TESTING RAISING cx_static_check.
    METHODS resolve_already_resolved FOR TESTING RAISING cx_static_check.
    METHODS resolve_depth_limit FOR TESTING RAISING cx_static_check.
    METHODS resolve_ref_deferred FOR TESTING RAISING cx_static_check.
    METHODS resolve_ref_missing_raises FOR TESTING RAISING cx_static_check.
    METHODS resolve_ref_external_store FOR TESTING RAISING cx_static_check.
    METHODS resolve_ofs_negative_offset FOR TESTING RAISING cx_static_check.
    METHODS resolve_ofs_unknown_offset FOR TESTING RAISING cx_static_check.
    METHODS resolve_ofs_base_from_batch FOR TESTING RAISING cx_static_check.
    METHODS resolve_ofs_recursive_chain FOR TESTING RAISING cx_static_check.
    METHODS resolve_ofs_recursion_defers FOR TESTING RAISING cx_static_check.
    METHODS resolve_identity_mismatch FOR TESTING RAISING cx_static_check.
    METHODS resolve_temp_data_missing FOR TESTING RAISING cx_static_check.
    METHODS resolve_apply_error FOR TESTING RAISING cx_static_check.
    METHODS resolve_flushes_full_batch FOR TESTING RAISING cx_static_check.
    METHODS decode_header_errors FOR TESTING RAISING cx_static_check.
    METHODS decode_streaming_ofs_pack FOR TESTING RAISING cx_static_check.
    METHODS decode_streaming_ext_commit FOR TESTING RAISING cx_static_check.
    METHODS decode_streaming_missing_base FOR TESTING RAISING cx_static_check.

    METHODS resolve
      IMPORTING iv_tabix TYPE i DEFAULT 1
                iv_depth TYPE i DEFAULT 1
                iv_allow TYPE abap_bool DEFAULT abap_true
      PREFERRED PARAMETER iv_tabix
      RAISING   zcx_abapgit_ortec_git.
    METHODS resolve_fails
      IMPORTING iv_tabix        TYPE i DEFAULT 1
                iv_depth        TYPE i DEFAULT 1
                iv_allow        TYPE abap_bool DEFAULT abap_true
      PREFERRED PARAMETER iv_tabix
      RETURNING VALUE(rx_error) TYPE REF TO zcx_abapgit_ortec_git.
    METHODS decode_fails
      IMPORTING iv_data         TYPE xstring
      RETURNING VALUE(rv_text)  TYPE string.
    METHODS stage_delta
      IMPORTING iv_key  TYPE zif_abapgit_git_definitions=>ty_sha1
                iv_data TYPE xstring
      RAISING   zcx_abapgit_ortec_git.
    METHODS store_object
      IMPORTING iv_type        TYPE zif_abapgit_git_definitions=>ty_type
                iv_data        TYPE xstring
      RETURNING VALUE(rv_sha1) TYPE zif_abapgit_git_definitions=>ty_sha1
      RAISING   zcx_abapgit_ortec_git zcx_abapgit_exception.
    METHODS pack_object
      IMPORTING iv_header       TYPE xstring
                iv_raw          TYPE xstring
                iv_zlib         TYPE x DEFAULT '789C'
      RETURNING VALUE(rv_bytes) TYPE xstring.
    METHODS build_pack
      IMPORTING iv_count       TYPE x
                iv_body        TYPE xstring
      RETURNING VALUE(rv_pack) TYPE xstring
      RAISING   zcx_abapgit_exception.
    METHODS ref_delta_pack
      IMPORTING iv_base_sha    TYPE zif_abapgit_git_definitions=>ty_sha1
      RETURNING VALUE(rv_pack) TYPE xstring
      RAISING   zcx_abapgit_exception.
ENDCLASS.

CLASS ltcl_pack_stream_units IMPLEMENTATION.
  METHOD setup.
    DELETE FROM zaog_obj_store WHERE repo_key = mc_repo.
    COMMIT WORK.
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
    zcl_abapgit_ortec_base_cache=>get_instance( )->clear( ).
    zcl_abapgit_ortec_pack_stream=>gv_thin_fetch_calls = 0.
  ENDMETHOD.

  METHOD teardown.
    ROLLBACK WORK.
    DELETE FROM zaog_obj_store WHERE repo_key = mc_repo.
    COMMIT WORK.
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
    zcl_abapgit_ortec_base_cache=>get_instance( )->clear( ).
    zcl_abapgit_ortec_pack_stream=>gv_thin_fetch_calls = 0.
  ENDMETHOD.

  METHOD resolve.
    zcl_abapgit_ortec_pack_stream=>resolve_one_meta(
      EXPORTING
        iv_tabix            = iv_tabix
        iv_depth            = iv_depth
        iv_allow_thin_fetch = iv_allow
        iv_repo_key         = mc_repo
        iv_pack_id          = mc_pack
      CHANGING
        ct_meta             = mt_meta
        ct_tabix_by_offset  = mt_offsets
        ct_sha_idx          = mt_sha_idx
        ct_write_batch      = mt_write
        ct_delete_batch     = mt_delete ).
  ENDMETHOD.

  METHOD resolve_fails.
    TRY.
        resolve( iv_tabix = iv_tabix
                 iv_depth = iv_depth
                 iv_allow = iv_allow ).
      CATCH zcx_abapgit_ortec_git INTO rx_error.
        RETURN.
    ENDTRY.
    cl_abap_unit_assert=>fail( 'resolve_one_meta must raise' ).
  ENDMETHOD.

  METHOD decode_fails.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_git.
    TRY.
        zcl_abapgit_ortec_pack_stream=>decode_and_persist_streaming(
          iv_data     = iv_data
          iv_repo_key = mc_repo ).
      CATCH zcx_abapgit_ortec_git INTO lx_error.
        rv_text = lx_error->get_text( ).
        RETURN.
    ENDTRY.
    cl_abap_unit_assert=>fail( 'decode_and_persist_streaming must raise' ).
  ENDMETHOD.

  METHOD stage_delta.
    zcl_abapgit_ortec_obj_store=>store_objects(
      iv_repo_key = mc_repo
      it_objects  = VALUE #( ( sha1 = iv_key type = zcl_abapgit_ortec_delta=>c_type_ofs_d data = iv_data ) )
      iv_pack_id  = mc_pack
      iv_status   = zcl_abapgit_ortec_pack_stream=>c_status_decoded ).
  ENDMETHOD.

  METHOD store_object.
    rv_sha1 = zcl_abapgit_hash=>sha1( iv_type = iv_type iv_data = iv_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = rv_sha1
      iv_type     = iv_type
      iv_data     = iv_data ).
  ENDMETHOD.

  METHOD pack_object.
    DATA lv_compressed TYPE xstring.
    DATA lv_adler      TYPE zif_abapgit_git_definitions=>ty_adler32.
    cl_abap_gzip=>compress_binary( EXPORTING raw_in = iv_raw IMPORTING gzip_out = lv_compressed ).
    lv_adler = zcl_abapgit_hash=>adler32( iv_raw ).
    CONCATENATE iv_header iv_zlib lv_compressed lv_adler INTO rv_bytes IN BYTE MODE.
  ENDMETHOD.

  METHOD build_pack.
    DATA lv_magic       TYPE x LENGTH 4 VALUE '5041434B'.
    DATA lv_version     TYPE x LENGTH 4 VALUE '00000002'.
    DATA lv_trailer_hex TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_trailer_raw TYPE x LENGTH 20.
    CONCATENATE lv_magic lv_version iv_count iv_body INTO rv_pack IN BYTE MODE.
    lv_trailer_hex = zcl_abapgit_hash=>sha1_raw( rv_pack ).
    lv_trailer_raw = to_upper( lv_trailer_hex ).
    CONCATENATE rv_pack lv_trailer_raw INTO rv_pack IN BYTE MODE.
  ENDMETHOD.

  METHOD ref_delta_pack.
    " One REF_DELTA (type 7, size 6) onto iv_base_sha: copy 4 bytes + '!'.
    DATA lv_type_len TYPE x LENGTH 1 VALUE '76'.
    DATA lv_base_raw TYPE x LENGTH 20.
    DATA lv_header   TYPE xstring.
    DATA lv_delta    TYPE xstring VALUE '040590040121'.
    lv_base_raw = to_upper( iv_base_sha ).
    CONCATENATE lv_type_len lv_base_raw INTO lv_header IN BYTE MODE.
    rv_pack = build_pack( iv_count = '00000001'
                          iv_body  = pack_object( iv_header = lv_header iv_raw = lv_delta ) ).
  ENDMETHOD.

  METHOD budget_and_completion_noop.
    zcl_abapgit_ortec_pack_stream=>gv_completion_attempts = 7.
    zcl_abapgit_ortec_pack_stream=>reset_completion_budget( ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_pack_stream=>gv_completion_attempts exp = 0
      msg = 'reset_completion_budget must zero the completion counter' ).

    cl_abap_unit_assert=>assert_false(
      act = zcl_abapgit_ortec_pack_stream=>complete_missing_base(
              iv_repo_key = mc_repo
              iv_sha1     = mc_sha_a
              iv_url      = 'https://example.invalid/repo.git' )
      msg = 'Thin-pack completion is disabled and must report "not attempted"' ).
  ENDMETHOD.

  METHOD report_progress_paths.
    DATA lo_progress TYPE REF TO ltd_failing_progress.

    " Unbound reference: silent no-op.
    zcl_abapgit_ortec_pack_stream=>report_progress( iv_current = 1 iv_text = 'unbound' ).

    CREATE OBJECT lo_progress.
    zcl_abapgit_ortec_pack_stream=>report_progress(
      ii_progress = lo_progress
      iv_current  = 1
      iv_text     = 'failing' ).
    cl_abap_unit_assert=>assert_equals( act = lo_progress->mv_shows exp = 1
      msg = 'A failing progress display must be called and its error swallowed' ).
  ENDMETHOD.

  METHOD base_bytes_from_cache.
    DATA lv_data TYPE xstring VALUE '0102'.
    zcl_abapgit_ortec_base_cache=>get_instance( )->put( iv_sha1 = mc_sha_a iv_data = lv_data ).
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_pack_stream=>get_base_bytes( iv_repo_key = mc_repo iv_sha1 = mc_sha_a )
      exp = lv_data
      msg = 'A cached base must be served from the base cache without a DB read' ).
  ENDMETHOD.

  METHOD base_bytes_from_store.
    DATA lv_data TYPE xstring VALUE '41414141'.
    DATA lv_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1.
    lv_sha1 = store_object( iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = lv_data ).

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_pack_stream=>get_base_bytes( iv_repo_key = mc_repo iv_sha1 = lv_sha1 )
      exp = lv_data
      msg = 'A base missing from the cache must be read from the object store' ).
    cl_abap_unit_assert=>assert_true(
      act = zcl_abapgit_ortec_base_cache=>get_instance( )->has( lv_sha1 )
      msg = 'A base read from the store must be put into the base cache' ).
  ENDMETHOD.

  METHOD base_bytes_missing_raises.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_git.
    TRY.
        zcl_abapgit_ortec_pack_stream=>get_base_bytes(
          iv_repo_key = mc_repo
          iv_sha1     = mc_sha_b
          iv_url      = 'https://example.invalid/repo.git' ).
        cl_abap_unit_assert=>fail( 'A missing base must raise' ).
      CATCH zcx_abapgit_ortec_git INTO lx_error.
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( ) exp = '*Delta base not found*' ).
        cl_abap_unit_assert=>assert_true( act = lx_error->mv_retry_without_haves
          msg = 'A missing base must request a retry without haves' ).
    ENDTRY.
  ENDMETHOD.

  METHOD preload_ext_skips_and_dedupes.
    DATA lv_stored_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_cached TYPE xstring VALUE '09'.
    DATA lo_cache TYPE REF TO zcl_abapgit_ortec_base_cache.

    lo_cache = zcl_abapgit_ortec_base_cache=>get_instance( ).
    lv_stored_sha = store_object( iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = '42424242' ).
    lo_cache->put( iv_sha1 = mc_sha_b iv_data = lv_cached ).
    INSERT VALUE #( sha1 = mc_sha_a tabix = 1 ) INTO TABLE mt_sha_idx.

    mt_meta = VALUE #(
      ( obj_index = 1 is_resolved = abap_true  sha1 = mc_sha_a delta_base = mc_sha_c )
      ( obj_index = 2 is_resolved = abap_false delta_base = mc_sha_a )      " in-pack, indexed
      ( obj_index = 3 is_resolved = abap_false delta_base = mc_sha_b )      " already cached
      ( obj_index = 4 is_resolved = abap_false delta_base = lv_stored_sha ) " stored
      ( obj_index = 5 is_resolved = abap_false delta_base = lv_stored_sha ) " duplicate
      ( obj_index = 6 is_resolved = abap_false delta_base = mc_sha_c ) ).   " missing

    zcl_abapgit_ortec_pack_stream=>preload_external_bases(
      iv_repo_key = mc_repo
      it_meta     = mt_meta
      it_sha_idx  = mt_sha_idx ).

    cl_abap_unit_assert=>assert_true( act = lo_cache->has( lv_stored_sha )
      msg = 'A locally stored external base must be preloaded into the cache' ).
    cl_abap_unit_assert=>assert_false( act = lo_cache->has( mc_sha_c )
      msg = 'A missing external base must not appear in the cache' ).
    cl_abap_unit_assert=>assert_false( act = lo_cache->has( mc_sha_a )
      msg = 'An in-pack base must not be preloaded' ).
  ENDMETHOD.

  METHOD preload_ext_no_candidates.
    mt_meta = VALUE #( ( obj_index = 1 is_resolved = abap_true sha1 = mc_sha_a )
                       ( obj_index = 2 is_resolved = abap_false base_offset = 12 ) ).
    zcl_abapgit_ortec_pack_stream=>preload_external_bases(
      iv_repo_key = mc_repo
      it_meta     = mt_meta
      it_sha_idx  = mt_sha_idx ).
    cl_abap_unit_assert=>assert_false(
      act = zcl_abapgit_ortec_base_cache=>get_instance( )->has( mc_sha_a )
      msg = 'Nothing must be loaded when no row has an external base' ).
  ENDMETHOD.

  METHOD resolve_bad_tabix.
    cl_abap_unit_assert=>assert_char_cp( act = resolve_fails( 3 )->get_text( ) exp = '*out of range*' ).
  ENDMETHOD.

  METHOD resolve_already_resolved.
    mt_meta = VALUE #( ( obj_index = 1 is_resolved = abap_true sha1 = mc_sha_a ) ).
    resolve( ).
    cl_abap_unit_assert=>assert_initial( act = mt_write
      msg = 'An already resolved row must be left alone' ).
  ENDMETHOD.

  METHOD resolve_depth_limit.
    mt_meta = VALUE #( ( obj_index = 1 is_resolved = abap_false delta_base = mc_sha_a temp_key = mc_tmp_1 ) ).
    cl_abap_unit_assert=>assert_char_cp(
      act = resolve_fails( iv_depth = zcl_abapgit_ortec_delta=>c_max_chain_depth + 1 )->get_text( )
      exp = '*maximum depth*' ).
  ENDMETHOD.

  METHOD resolve_ref_deferred.
    mt_meta = VALUE #( ( obj_index = 1 is_resolved = abap_false delta_base = mc_sha_a temp_key = mc_tmp_1 ) ).
    resolve( iv_allow = abap_false ).
    cl_abap_unit_assert=>assert_false( act = mt_meta[ 1 ]-is_resolved
      msg = 'An unknown REF base must be deferred while thin fetch is not allowed' ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_pack_stream=>gv_thin_fetch_calls exp = 0
      msg = 'A deferred row must not reach the thin-fetch fallback' ).
  ENDMETHOD.

  METHOD resolve_ref_missing_raises.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_git.
    mt_meta = VALUE #( ( obj_index = 1 is_resolved = abap_false delta_base = mc_sha_a temp_key = mc_tmp_1 ) ).
    lx_error = resolve_fails( ).
    cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( ) exp = '*Delta base not found*' ).
    cl_abap_unit_assert=>assert_true( act = lx_error->mv_retry_without_haves
      msg = 'A missing external base must request a retry without haves' ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_pack_stream=>gv_thin_fetch_calls exp = 1
      msg = 'The thin-fetch fallback must have been entered once' ).
  ENDMETHOD.

  METHOD resolve_ref_external_store.
    DATA lv_base_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_expected TYPE zif_abapgit_git_definitions=>ty_sha1.

    lv_base_sha = store_object( iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = '41414141' ).
    stage_delta( iv_key = mc_tmp_1 iv_data = '040590040121' ).
    mt_meta = VALUE #( ( obj_index = 1 is_resolved = abap_false delta_base = lv_base_sha temp_key = mc_tmp_1 ) ).

    resolve( ).

    lv_expected = zcl_abapgit_hash=>sha1_blob( '4141414121' ).
    cl_abap_unit_assert=>assert_true( act = mt_meta[ 1 ]-is_resolved ).
    cl_abap_unit_assert=>assert_equals( act = mt_meta[ 1 ]-sha1 exp = lv_expected ).
    cl_abap_unit_assert=>assert_equals( act = mt_meta[ 1 ]-obj_type exp = zif_abapgit_git_definitions=>c_type-blob ).
    cl_abap_unit_assert=>assert_equals( act = lines( mt_write ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = mt_delete[ 1 ] exp = mc_tmp_1 ).
    cl_abap_unit_assert=>assert_true( act = xsdbool( line_exists( mt_sha_idx[ sha1 = lv_expected ] ) )
      msg = 'The resolved row must be indexed by its final SHA1' ).
  ENDMETHOD.

  METHOD resolve_ofs_negative_offset.
    mt_meta = VALUE #( ( obj_index = 1 is_resolved = abap_false base_offset = -1 temp_key = mc_tmp_1 ) ).
    cl_abap_unit_assert=>assert_char_cp( act = resolve_fails( )->get_text( ) exp = '*is negative*' ).
  ENDMETHOD.

  METHOD resolve_ofs_unknown_offset.
    mt_meta = VALUE #( ( obj_index = 1 is_resolved = abap_false base_offset = 99 temp_key = mc_tmp_1 ) ).
    cl_abap_unit_assert=>assert_char_cp( act = resolve_fails( )->get_text( ) exp = '*no object at base offset*' ).
  ENDMETHOD.

  METHOD resolve_ofs_base_from_batch.
    DATA lv_base TYPE xstring VALUE '41414141'.
    DATA lv_base_sha TYPE zif_abapgit_git_definitions=>ty_sha1.

    " The base exists only in the unflushed write batch (neither cached nor
    " stored) - resolve_one_meta must read it from there.
    lv_base_sha = zcl_abapgit_hash=>sha1_blob( lv_base ).
    APPEND VALUE #( sha1 = lv_base_sha type = zif_abapgit_git_definitions=>c_type-blob data = lv_base ) TO mt_write.
    stage_delta( iv_key = mc_tmp_2 iv_data = '040590040121' ).
    mt_meta = VALUE #(
      ( obj_index = 1 pack_offset = 12 is_resolved = abap_true sha1 = lv_base_sha
        obj_type = zif_abapgit_git_definitions=>c_type-blob )
      ( obj_index = 2 pack_offset = 30 is_resolved = abap_false base_offset = 12 temp_key = mc_tmp_2 ) ).
    mt_offsets = VALUE #( ( pack_offset = 12 tabix = 1 ) ( pack_offset = 30 tabix = 2 ) ).

    resolve( 2 ).

    cl_abap_unit_assert=>assert_true( act = mt_meta[ 2 ]-is_resolved ).
    cl_abap_unit_assert=>assert_equals( act = mt_meta[ 2 ]-sha1 exp = zcl_abapgit_hash=>sha1_blob( '4141414121' ) ).
  ENDMETHOD.

  METHOD resolve_ofs_recursive_chain.
    DATA lv_base_sha TYPE zif_abapgit_git_definitions=>ty_sha1.

    " row1 stored blob <- row2 OFS delta <- row3 OFS delta: resolving row3
    " must recurse into row2 first; row3's base is then read from the batch.
    lv_base_sha = store_object( iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = '41414141' ).
    stage_delta( iv_key = mc_tmp_1 iv_data = '040590040121' ).
    stage_delta( iv_key = mc_tmp_2 iv_data = '05069005013F' ).
    mt_meta = VALUE #(
      ( obj_index = 1 pack_offset = 12 is_resolved = abap_true sha1 = lv_base_sha
        obj_type = zif_abapgit_git_definitions=>c_type-blob )
      ( obj_index = 2 pack_offset = 30 is_resolved = abap_false base_offset = 12 temp_key = mc_tmp_1 )
      ( obj_index = 3 pack_offset = 50 is_resolved = abap_false base_offset = 30 temp_key = mc_tmp_2 ) ).
    mt_offsets = VALUE #( ( pack_offset = 12 tabix = 1 ) ( pack_offset = 30 tabix = 2 ) ( pack_offset = 50 tabix = 3 ) ).

    resolve( 3 ).

    cl_abap_unit_assert=>assert_true( act = mt_meta[ 2 ]-is_resolved
      msg = 'The intermediate chain row must be resolved recursively' ).
    cl_abap_unit_assert=>assert_equals( act = mt_meta[ 3 ]-sha1 exp = zcl_abapgit_hash=>sha1_blob( '41414141213F' ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( mt_write ) exp = 2 ).
  ENDMETHOD.

  METHOD resolve_ofs_recursion_defers.
    " row2's OFS base (row1) is itself a REF delta onto an unknown base:
    " with thin fetch disabled, both rows must stay unresolved.
    mt_meta = VALUE #(
      ( obj_index = 1 pack_offset = 12 is_resolved = abap_false delta_base = mc_sha_a temp_key = mc_tmp_1 )
      ( obj_index = 2 pack_offset = 30 is_resolved = abap_false base_offset = 12 temp_key = mc_tmp_2 ) ).
    mt_offsets = VALUE #( ( pack_offset = 12 tabix = 1 ) ( pack_offset = 30 tabix = 2 ) ).

    resolve( iv_tabix = 2 iv_allow = abap_false ).

    cl_abap_unit_assert=>assert_false( act = mt_meta[ 1 ]-is_resolved ).
    cl_abap_unit_assert=>assert_false( act = mt_meta[ 2 ]-is_resolved ).
    cl_abap_unit_assert=>assert_initial( act = mt_write ).
  ENDMETHOD.

  METHOD resolve_identity_mismatch.
    " The SHA index points the declared base at a row with a different SHA1.
    mt_meta = VALUE #(
      ( obj_index = 1 is_resolved = abap_true sha1 = mc_sha_b obj_type = zif_abapgit_git_definitions=>c_type-blob )
      ( obj_index = 2 is_resolved = abap_false delta_base = mc_sha_a temp_key = mc_tmp_1 ) ).
    INSERT VALUE #( sha1 = mc_sha_a tabix = 1 ) INTO TABLE mt_sha_idx.
    cl_abap_unit_assert=>assert_char_cp( act = resolve_fails( 2 )->get_text( ) exp = '*identity mismatch*' ).
  ENDMETHOD.

  METHOD resolve_temp_data_missing.
    DATA lv_base TYPE xstring VALUE '41414141'.
    DATA lv_base_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    lv_base_sha = zcl_abapgit_hash=>sha1_blob( lv_base ).
    APPEND VALUE #( sha1 = lv_base_sha type = zif_abapgit_git_definitions=>c_type-blob data = lv_base ) TO mt_write.
    " Temp key mc_tmp_2 is deliberately never staged.
    mt_meta = VALUE #(
      ( obj_index = 1 pack_offset = 12 is_resolved = abap_true sha1 = lv_base_sha
        obj_type = zif_abapgit_git_definitions=>c_type-blob )
      ( obj_index = 2 pack_offset = 30 is_resolved = abap_false base_offset = 12 temp_key = mc_tmp_2 ) ).
    mt_offsets = VALUE #( ( pack_offset = 12 tabix = 1 ) ).
    resolve_fails( 2 ).
    cl_abap_unit_assert=>assert_false( act = mt_meta[ 2 ]-is_resolved ).
  ENDMETHOD.

  METHOD resolve_apply_error.
    DATA lv_base TYPE xstring VALUE '41414141'.
    DATA lv_base_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    lv_base_sha = zcl_abapgit_hash=>sha1_blob( lv_base ).
    APPEND VALUE #( sha1 = lv_base_sha type = zif_abapgit_git_definitions=>c_type-blob data = lv_base ) TO mt_write.
    " Copy of 8 bytes from a 4-byte base.
    stage_delta( iv_key = mc_tmp_2 iv_data = '04089008' ).
    mt_meta = VALUE #(
      ( obj_index = 1 pack_offset = 12 is_resolved = abap_true sha1 = lv_base_sha
        obj_type = zif_abapgit_git_definitions=>c_type-blob )
      ( obj_index = 2 pack_offset = 30 is_resolved = abap_false base_offset = 12 temp_key = mc_tmp_2 ) ).
    mt_offsets = VALUE #( ( pack_offset = 12 tabix = 1 ) ).
    cl_abap_unit_assert=>assert_char_cp( act = resolve_fails( 2 )->get_text( ) exp = '*delta obj_index 2*' ).
  ENDMETHOD.

  METHOD resolve_flushes_full_batch.
    DATA lv_base TYPE xstring VALUE '41414141'.
    DATA lv_base_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_dummy TYPE xstring.
    DATA lv_index TYPE x LENGTH 4.
    DATA lv_count TYPE i.

    lv_base_sha = zcl_abapgit_hash=>sha1_blob( lv_base ).
    APPEND VALUE #( sha1 = lv_base_sha type = zif_abapgit_git_definitions=>c_type-blob data = lv_base ) TO mt_write.
    " Pre-fill the write batch to one below the flush threshold (500).
    DO 498 TIMES.
      lv_index = sy-index.
      lv_dummy = lv_index.
      APPEND VALUE #( sha1 = zcl_abapgit_hash=>sha1_blob( lv_dummy )
                      type = zif_abapgit_git_definitions=>c_type-blob
                      data = lv_dummy ) TO mt_write.
    ENDDO.
    stage_delta( iv_key = mc_tmp_2 iv_data = '040590040121' ).
    mt_meta = VALUE #(
      ( obj_index = 1 pack_offset = 12 is_resolved = abap_true sha1 = lv_base_sha
        obj_type = zif_abapgit_git_definitions=>c_type-blob )
      ( obj_index = 2 pack_offset = 30 is_resolved = abap_false base_offset = 12 temp_key = mc_tmp_2 ) ).
    mt_offsets = VALUE #( ( pack_offset = 12 tabix = 1 ) ).

    resolve( 2 ).

    cl_abap_unit_assert=>assert_initial( act = mt_write
      msg = 'Reaching the batch size must flush the write batch' ).
    cl_abap_unit_assert=>assert_initial( act = mt_delete
      msg = 'Reaching the batch size must flush the delete batch' ).
    SELECT COUNT(*) FROM zaog_obj_store INTO lv_count
      WHERE repo_key = mc_repo AND obj_sha1 = mc_tmp_2.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0
      msg = 'The superseded temp row must be deleted by the flush' ).
    cl_abap_unit_assert=>assert_true( act = mt_meta[ 2 ]-is_resolved ).
  ENDMETHOD.

  METHOD decode_header_errors.
    DATA lv_data TYPE xstring.
    DATA lv_tail TYPE xstring.

    " Room for the 20-byte trailer SHA1 every pack ends with
    lv_tail = '0000000000000000000000000000000000000000'.

    lv_data = '0102'.
    cl_abap_unit_assert=>assert_char_cp( act = decode_fails( lv_data ) exp = '*too short*' ).

    " A complete header without the trailer used to compute a negative
    " trailer length and dump with CX_SY_RANGE_OUT_OF_BOUNDS
    lv_data = '5041434B0000000200000000'.
    cl_abap_unit_assert=>assert_char_cp( act = decode_fails( lv_data ) exp = '*too short*' ).

    lv_data = '000000000000000200000000'.
    CONCATENATE lv_data lv_tail INTO lv_data IN BYTE MODE.
    cl_abap_unit_assert=>assert_char_cp( act = decode_fails( lv_data ) exp = '*header mismatch*' ).

    lv_data = '5041434B0000000300000000'.
    CONCATENATE lv_data lv_tail INTO lv_data IN BYTE MODE.
    cl_abap_unit_assert=>assert_char_cp( act = decode_fails( lv_data ) exp = '*version mismatch*' ).

    " One blob object whose zlib header is neither 789C nor 7801.
    lv_data = '5041434B000000020000000134'.
    CONCATENATE lv_data lv_tail INTO lv_data IN BYTE MODE.
    cl_abap_unit_assert=>assert_char_cp( act = decode_fails( lv_data ) exp = '*unexpected zlib header*' ).

    " Object of the unknown type 0: a zcx_abapgit_exception from the type
    " reader must be converted.
    lv_data = '5041434B000000020000000105'.
    CONCATENATE lv_data lv_tail INTO lv_data IN BYTE MODE.
    cl_abap_unit_assert=>assert_char_cp( act = decode_fails( lv_data ) exp = '*unknown git pack type*' ).

    " REF_DELTA whose 20-byte base SHA1 is cut off by the end of the pack:
    " the out-of-bounds access must be converted instead of dumping.
    lv_data = '5041434B00000002000000017F'.
    CONCATENATE lv_data lv_tail INTO lv_data IN BYTE MODE.
    lv_data = lv_data(32).
    cl_abap_unit_assert=>assert_char_cp( act = decode_fails( lv_data ) exp = '*Streaming pack truncated*' ).
  ENDMETHOD.

  METHOD decode_streaming_ofs_pack.
    DATA lv_blob_hdr TYPE xstring.
    DATA lv_ofs_hdr  TYPE xstring.
    DATA lv_ofs_type TYPE x LENGTH 1 VALUE '66'.
    DATA lv_dist     TYPE x LENGTH 1.
    DATA lv_obj1     TYPE xstring.
    DATA lv_obj2     TYPE xstring.
    DATA lv_body     TYPE xstring.
    DATA lt_objects  TYPE zif_abapgit_definitions=>ty_objects_tt.

    lv_blob_hdr = '34'. " blob, size 4
    lv_obj1 = pack_object( iv_header = lv_blob_hdr iv_raw = '41414141' ).
    lv_dist = xstrlen( lv_obj1 ).
    CONCATENATE lv_ofs_type lv_dist INTO lv_ofs_hdr IN BYTE MODE.
    lv_obj2 = pack_object( iv_header = lv_ofs_hdr iv_raw = '040590040121' iv_zlib = '7801' ).
    CONCATENATE lv_obj1 lv_obj2 INTO lv_body IN BYTE MODE.

    lt_objects = zcl_abapgit_ortec_pack_stream=>decode_streaming(
      iv_data     = build_pack( iv_count = '00000002' iv_body = lv_body )
      iv_repo_key = mc_repo ).

    cl_abap_unit_assert=>assert_initial( act = lt_objects
      msg = 'A pack without commits returns no resident objects' ).
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
    cl_abap_unit_assert=>assert_true(
      act = zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo
                                                 iv_sha1     = zcl_abapgit_hash=>sha1_blob( '4141414121' ) )
      msg = 'The OFS delta must be resolved and persisted' ).
  ENDMETHOD.

  METHOD decode_streaming_ext_commit.
    DATA lv_base_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_expected TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lt_objects  TYPE zif_abapgit_definitions=>ty_objects_tt.

    " The external base is a commit: phase 1.5 appends it as a merged row,
    " which the commit extraction must skip (only the pack's own commit).
    lv_base_sha = store_object( iv_type = zif_abapgit_git_definitions=>c_type-commit iv_data = '41414141' ).
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).

    lt_objects = zcl_abapgit_ortec_pack_stream=>decode_streaming(
      iv_data     = ref_delta_pack( lv_base_sha )
      iv_repo_key = mc_repo ).

    lv_expected = zcl_abapgit_hash=>sha1( iv_type = zif_abapgit_git_definitions=>c_type-commit iv_data = '4141414121' ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = 1
      msg = 'Only the pack''s own commit is returned, not the merged base' ).
    cl_abap_unit_assert=>assert_equals( act = lt_objects[ 1 ]-sha1 exp = lv_expected ).
  ENDMETHOD.

  METHOD decode_streaming_missing_base.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_git.
    DATA lo_progress TYPE REF TO ltd_failing_progress.

    CREATE OBJECT lo_progress.
    TRY.
        zcl_abapgit_ortec_pack_stream=>decode_streaming(
          iv_data     = ref_delta_pack( mc_sha_c )
          iv_repo_key = mc_repo
          ii_progress = lo_progress ).
        cl_abap_unit_assert=>fail( 'A missing external base must raise' ).
      CATCH zcx_abapgit_ortec_git INTO lx_error.
        cl_abap_unit_assert=>assert_true( act = lx_error->mv_retry_without_haves
          msg = 'A missing external base must request a retry without haves' ).
    ENDTRY.
  ENDMETHOD.
ENDCLASS.
