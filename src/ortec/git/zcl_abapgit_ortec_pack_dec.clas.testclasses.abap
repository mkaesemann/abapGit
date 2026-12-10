CLASS ltcl_zlib_fallback DEFINITION DEFERRED.
CLASS ltcl_pack_dec_cov DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_pack_dec DEFINITION LOCAL FRIENDS ltcl_zlib_fallback ltcl_pack_dec_cov.

"! Progress double: counts SHOW calls, optionally failing them
CLASS ltd_progress DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_progress.
    DATA mv_calls TYPE i.
    DATA mv_fail TYPE abap_bool.
ENDCLASS.

CLASS ltd_progress IMPLEMENTATION.
  METHOD zif_abapgit_progress~show.
    mv_calls = mv_calls + 1.
    IF mv_fail = abap_true.
      zcx_abapgit_exception=>raise( 'progress display failed' ).
    ENDIF.
  ENDMETHOD.
  METHOD zif_abapgit_progress~set_total ##NEEDED.
  ENDMETHOD.
  METHOD zif_abapgit_progress~off ##NEEDED.
  ENDMETHOD.
ENDCLASS.

"! Tests for {@link ZCL_ABAPGIT_ORTEC_PACK_DEC}.
"! Verifies the full decode_and_persist and crash-resume flow.
"! All DB access goes to ABAP SQL test doubles of the ZAOG git tables,
"! never to the live DB; the doubles are cleared before every test.
CLASS ltcl_pack_decoder DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.
  PRIVATE SECTION.
    "! Repo key of all test rows
    CONSTANTS mc_repo TYPE c LENGTH 12 VALUE 'ZAOG_TEST_PD'.
    "! Fixed pack ID used when simulating a crashed session
    CONSTANTS mc_pack TYPE c LENGTH 32 VALUE 'TESTPACK00000000000000000000001A'.
    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.
    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.
    METHODS teardown.
    "! decode_and_persist with pre-decoded objects: verifies fast path writes
    "! all five tables and cleans up raw_pack on success.
    METHODS decode_populates_all FOR TESTING RAISING cx_static_check.
    "! decode_and_persist without pre-decoded objects: exercises resumable_decode
    "! (full decompression) and verifies the same post-conditions.
    METHODS decode_from_pack     FOR TESTING RAISING cx_static_check.
    "! resume_decode when active session + raw_pack exist: re-decodes and
    "! persists all objects, marks session complete, removes raw_pack.
    METHODS resume_after_partial FOR TESTING RAISING cx_static_check.
    "! resume_decode with no active session: must return empty, no side effects.
    METHODS resume_no_session    FOR TESTING RAISING cx_static_check.
    "! decode_and_persist when resumable_decode fails after temp rows were
    "! already written (corrupt trailing pack SHA1): verifies the CATCH
    "! zcx_abapgit_exception cleanup block removes every temp/meta/raw row
    "! it created, instead of leaving orphaned data for a future resume
    "! attempt to stumble over.
    METHODS cleanup_after_decode_failure FOR TESTING RAISING cx_static_check.
    "! Regression: resumable_decode's bulk external-delta-base prefetch merge
    "! never set the merged objects' -index, so every prefetched base
    "! defaulted to index = 0 and collided in resolve_all's UNIQUE-KEY
    "! obj_index side-index, causing a delta correctly found by SHA1 to be
    "! resolved against a completely different, unrelated prefetched base
    "! ("Delta base identity mismatch"). Forces two distinct external bases
    "! to be bulk-prefetched in one decode_and_persist call.
    METHODS prefetch_bases_do_not_collide FOR TESTING RAISING cx_static_check.
    "! peek_object_count must read the pack-header object count without
    "! decompressing anything, return 0 for a real zero-object pack (the
    "! "you already have everything" server response), and return -1
    "! (never 0) for data too short/malformed to contain a header, so
    "! callers cannot mistake "can't tell yet" for "confirmed empty".
    METHODS peek_object_count_cases FOR TESTING RAISING cx_static_check.
    "! Package D1 acceptance: resuming a crashed/active decode session (the
    "! resume_decode -> resumable_decode entry point, not decode_and_persist)
    "! whose pack contains a REF_DELTA against a genuinely external base
    "! must still resolve correctly - phase 1.5's bulk external-base load
    "! must fire on the RESUME path exactly as it does on the normal path.
    METHODS partial_recovery_resumes FOR TESTING RAISING cx_static_check.
ENDCLASS.
CLASS ltcl_pack_decoder IMPLEMENTATION.
  METHOD class_setup.
    gi_environment = cl_osql_test_environment=>create( VALUE #(
      ( 'ZAOG_OBJ_STORE' )
      ( 'ZAOG_OBJ_INDEX' )
      ( 'ZAOG_OBJ_COVER' )
      ( 'ZAOG_OBJ_PIDX' )
      ( 'ZAOG_COMMIT_HIST' )
      ( 'ZAOG_REPO_STATE' )
      ( 'ZAOG_PACK_META' )
      ( 'ZAOG_PACK_IDX' )
      ( 'ZAOG_RAW_PACK' )
      ( 'ZAOG_FETCH_SESS' ) ) ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    gi_environment->clear_doubles( ).
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
  ENDMETHOD.

  METHOD teardown.
    " releases a repo enqueue lock (scope 2) a failed test may still hold
    ROLLBACK WORK. "#EC CI_ROLLBACK
  ENDMETHOD.

  METHOD decode_populates_all.
    DATA lt_obj  TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_obj  TYPE zif_abapgit_definitions=>ty_object.
    DATA lv_pack TYPE xstring.
    ls_obj-sha1 = 'aaf4c61ddcc5e8a2dabede0f3b482cd9aea9434d'.
    ls_obj-type = 'blob'. ls_obj-data = '48656C6C6F'. ls_obj-index = 1.
    APPEND ls_obj TO lt_obj.
    lv_pack = zcl_abapgit_git_pack=>encode( lt_obj ).
    DATA lt_res TYPE zif_abapgit_definitions=>ty_objects_tt.
    lt_res = zcl_abapgit_ortec_pack_dec=>decode_and_persist(
      iv_data    = lv_pack
      iv_repo_key = mc_repo
      it_objects  = lt_obj ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_res ) exp = 1 msg = '1 object returned' ).
    cl_abap_unit_assert=>assert_true(
      act = zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = 'aaf4c61ddcc5e8a2dabede0f3b482cd9aea9434d' )
      msg = 'Object must be in obj_store' ).
    DATA ls_meta TYPE zaog_pack_meta.
    SELECT SINGLE * FROM zaog_pack_meta INTO ls_meta WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_subrc( msg = 'pack_meta must exist' ).
    cl_abap_unit_assert=>assert_equals( act = ls_meta-status exp = 'C' msg = 'pack_meta complete' ).
    DATA lv_idx TYPE i.
    SELECT COUNT(*) FROM zaog_pack_idx INTO lv_idx WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_idx exp = 1 msg = 'pack_idx has 1 entry' ).
    DATA ls_sess TYPE zaog_fetch_sess.
    SELECT SINGLE * FROM zaog_fetch_sess INTO ls_sess WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_subrc( msg = 'fetch_sess must exist' ).
    cl_abap_unit_assert=>assert_equals( act = ls_sess-status exp = 'C' msg = 'session complete' ).
    DATA lv_raw TYPE i.
    SELECT COUNT(*) FROM zaog_raw_pack INTO lv_raw WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_raw exp = 0 msg = 'raw_pack cleaned up' ).
  ENDMETHOD.

  METHOD decode_from_pack.
    " it_objects intentionally NOT supplied: exercises resumable_decode.
    DATA lt_obj  TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_obj  TYPE zif_abapgit_definitions=>ty_object.
    DATA lv_pack TYPE xstring.
    DATA lt_res  TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1.
    ls_obj-data  = '48656C6C6F'. " ASCII: Hello
    ls_obj-type  = zif_abapgit_git_definitions=>c_type-blob.
    ls_obj-sha1  = zcl_abapgit_hash=>sha1( iv_type = ls_obj-type iv_data = ls_obj-data ).
    ls_obj-index = 1. APPEND ls_obj TO lt_obj.
    lv_sha1 = ls_obj-sha1.
    lv_pack = zcl_abapgit_git_pack=>encode( lt_obj ).
    lt_res = zcl_abapgit_ortec_pack_dec=>decode_and_persist(
      iv_data     = lv_pack
      iv_repo_key = mc_repo ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_res ) exp = 1 msg = '1 object decoded from pack' ).
    cl_abap_unit_assert=>assert_true(
      act = zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = lv_sha1 )
      msg = 'Decoded object in obj_store' ).
    DATA ls_sess TYPE zaog_fetch_sess.
    SELECT SINGLE * FROM zaog_fetch_sess INTO ls_sess WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_subrc( msg = 'Session exists' ).
    cl_abap_unit_assert=>assert_equals( act = ls_sess-status exp = 'C' msg = 'Session complete' ).
    DATA lv_raw TYPE i.
    SELECT COUNT(*) FROM zaog_raw_pack INTO lv_raw WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_raw exp = 0 msg = 'raw_pack cleaned up after decode' ).
    " The pack index row of the object is promoted to decoded with its real SHA1
    DATA ls_idx TYPE zaog_pack_idx.
    SELECT SINGLE * FROM zaog_pack_idx INTO ls_idx WHERE repo_key = mc_repo AND obj_index = 1.
    cl_abap_unit_assert=>assert_subrc( msg = 'Pack index row exists' ).
    cl_abap_unit_assert=>assert_equals( act = ls_idx-dec_status exp = 'D' msg = 'Pack index row decoded' ).
    cl_abap_unit_assert=>assert_equals( act = ls_idx-obj_sha1 exp = lv_sha1 msg = 'Pack index row has the real SHA1' ).
  ENDMETHOD.

  METHOD resume_after_partial.
    " Simulate crash: raw_pack stored + active session, nothing in obj_store yet.
    DATA lt_obj  TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_obj  TYPE zif_abapgit_definitions=>ty_object.
    DATA lv_pack TYPE xstring.
    DATA ls_raw  TYPE zaog_raw_pack.
    DATA ls_sess TYPE zaog_fetch_sess.
    DATA lt_res  TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_ts   TYPE timestampl.
    ls_obj-data  = '48656C6C6F'. " ASCII: Hello
    ls_obj-type  = zif_abapgit_git_definitions=>c_type-blob.
    ls_obj-sha1  = zcl_abapgit_hash=>sha1( iv_type = ls_obj-type iv_data = ls_obj-data ).
    ls_obj-index = 1. APPEND ls_obj TO lt_obj.
    lv_sha1 = ls_obj-sha1.
    lv_pack = zcl_abapgit_git_pack=>encode( lt_obj ).
    " Insert crash-state into DB
    ls_raw-repo_key = mc_repo. ls_raw-pack_id = mc_pack. ls_raw-raw_data = lv_pack.
    MODIFY zaog_raw_pack FROM ls_raw.
    GET TIME STAMP FIELD lv_ts.
    ls_sess-session_id = 'RESSESTEST000000000000000000001A'.
    ls_sess-repo_key   = mc_repo. ls_sess-pack_id    = mc_pack.
    ls_sess-phase      = 'D'.     ls_sess-obj_done   = 0. ls_sess-obj_total = 1.
    ls_sess-status     = 'A'.     ls_sess-created_at = lv_ts. ls_sess-updated_at = lv_ts.
    INSERT zaog_fetch_sess FROM ls_sess.
    COMMIT WORK.
    " Resume
    lt_res = zcl_abapgit_ortec_pack_dec=>resume_decode( mc_repo ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_res ) exp = 1 msg = '1 object after resume' ).
    cl_abap_unit_assert=>assert_true(
      act = zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = lv_sha1 )
      msg = 'Object in obj_store after resume' ).
    SELECT SINGLE * FROM zaog_fetch_sess INTO ls_sess WHERE repo_key = mc_repo AND status = 'C'.
    cl_abap_unit_assert=>assert_subrc( msg = 'Session must be complete after resume' ).
    DATA lv_raw TYPE i.
    SELECT COUNT(*) FROM zaog_raw_pack INTO lv_raw WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_raw exp = 0 msg = 'raw_pack cleaned up after resume' ).
  ENDMETHOD.

  METHOD resume_no_session.
    DATA lt_res TYPE zif_abapgit_definitions=>ty_objects_tt.
    lt_res = zcl_abapgit_ortec_pack_dec=>resume_decode( mc_repo ).
    cl_abap_unit_assert=>assert_initial( act = lt_res msg = 'No session = empty result' ).
  ENDMETHOD.

  METHOD cleanup_after_decode_failure.
    DATA lt_obj    TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_obj    TYPE zif_abapgit_definitions=>ty_object.
    DATA lv_pack   TYPE xstring.
    DATA lv_len    TYPE i.
    DATA lt_res    TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_caught TYPE abap_bool.
    DATA lv_count  TYPE i.

    ls_obj-data  = '48656C6C6F'. " ASCII: Hello
    ls_obj-type  = zif_abapgit_git_definitions=>c_type-blob.
    ls_obj-sha1  = zcl_abapgit_hash=>sha1( iv_type = ls_obj-type iv_data = ls_obj-data ).
    ls_obj-index = 1.
    APPEND ls_obj TO lt_obj.

    lv_pack = zcl_abapgit_git_pack=>encode( lt_obj ).

    " Corrupt only the last byte of the trailing 20-byte pack SHA1 so every
    " object still decompresses and parses correctly, and temp rows are
    " persisted as usual; only the final trailer-integrity check fails,
    " forcing decode_and_persist into its CATCH zcx_abapgit_exception
    " cleanup path with real, already-committed temp data to remove.
    lv_len = xstrlen( lv_pack ) - 1.
    lv_pack = lv_pack(lv_len) && 'FF'.

    lv_caught = abap_false.
    TRY.
        lt_res = zcl_abapgit_ortec_pack_dec=>decode_and_persist(
          iv_data     = lv_pack
          iv_repo_key = mc_repo ).
      CATCH zcx_abapgit_exception.
        lv_caught = abap_true.
    ENDTRY.
    cl_abap_unit_assert=>assert_true( act = lv_caught msg = 'Corrupt trailer must raise zcx_abapgit_exception' ).

    SELECT COUNT(*) FROM zaog_obj_store INTO lv_count WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0 msg = 'obj_store temp rows cleaned up after failure' ).

    SELECT COUNT(*) FROM zaog_pack_idx INTO lv_count WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0 msg = 'pack_idx rows cleaned up after failure' ).

    SELECT COUNT(*) FROM zaog_pack_meta INTO lv_count WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0 msg = 'pack_meta row cleaned up after failure' ).

    SELECT COUNT(*) FROM zaog_raw_pack INTO lv_count WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0 msg = 'raw_pack cleaned up after failure' ).
  ENDMETHOD.

  METHOD prefetch_bases_do_not_collide.
    DATA lv_base1_data TYPE xstring.
    DATA lv_base2_data TYPE xstring.
    DATA lv_base1_sha   TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_base2_sha   TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_base1_raw   TYPE x LENGTH 20.
    DATA lv_base2_raw   TYPE x LENGTH 20.
    DATA lv_delta       TYPE xstring.
    DATA lv_compressed  TYPE xstring.
    DATA lv_adler       TYPE zif_abapgit_git_definitions=>ty_adler32.
    DATA lv_pack_magic  TYPE x LENGTH 4 VALUE '5041434B'.
    DATA lv_version     TYPE x LENGTH 4 VALUE '00000002'.
    DATA lv_obj_count   TYPE x LENGTH 4 VALUE '00000002'.
    DATA lv_zlib_hdr    TYPE x LENGTH 2 VALUE '789C'.
    DATA lv_type_len    TYPE x LENGTH 1 VALUE '76'. " ref_d (0x70) | length 6, no continuation
    DATA lv_pack        TYPE xstring.
    DATA lv_trailer_hex TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_trailer_raw TYPE x LENGTH 20.
    DATA lt_res         TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_expect1_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_expect2_sha TYPE zif_abapgit_git_definitions=>ty_sha1.

    lv_base1_data = '41414141'. " "AAAA"
    lv_base2_data = '42424242'. " "BBBB"
    lv_base1_sha = zcl_abapgit_hash=>sha1_blob( lv_base1_data ).
    lv_base2_sha = zcl_abapgit_hash=>sha1_blob( lv_base2_data ).

    " Both bases stored externally (as if from a prior fetch) - NEITHER is
    " included in this pack, forcing resumable_decode's bulk external-base
    " prefetch (the buggy merge loop) to fire for both.
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_base1_sha iv_type = 'blob' iv_data = lv_base1_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_base2_sha iv_type = 'blob' iv_data = lv_base2_data ).

    " Delta: base-size(4) result-size(5), copy(off=0,len=4), insert(1,'!')
    " -> applies identically to any 4-byte base, producing base & "!". Both
    " pack entries use this exact same delta; they are distinguished only
    " by their declared (20-byte raw) base SHA1.
    lv_delta = '040590040121'.
    cl_abap_gzip=>compress_binary( EXPORTING raw_in = lv_delta IMPORTING gzip_out = lv_compressed ).
    lv_adler = zcl_abapgit_hash=>adler32( lv_delta ).

    lv_base1_raw = to_upper( lv_base1_sha ).
    lv_base2_raw = to_upper( lv_base2_sha ).

    CONCATENATE lv_pack_magic lv_version lv_obj_count INTO lv_pack IN BYTE MODE.
    CONCATENATE lv_pack lv_type_len lv_base1_raw lv_zlib_hdr lv_compressed lv_adler
      INTO lv_pack IN BYTE MODE.
    CONCATENATE lv_pack lv_type_len lv_base2_raw lv_zlib_hdr lv_compressed lv_adler
      INTO lv_pack IN BYTE MODE.

    lv_trailer_hex = zcl_abapgit_hash=>sha1_raw( lv_pack ).
    lv_trailer_raw = to_upper( lv_trailer_hex ).
    CONCATENATE lv_pack lv_trailer_raw INTO lv_pack IN BYTE MODE.

    lt_res = zcl_abapgit_ortec_pack_dec=>decode_and_persist(
      iv_data     = lv_pack
      iv_repo_key = mc_repo ).

    lv_expect1_sha = zcl_abapgit_hash=>sha1_blob( '4141414121' ). " "AAAA!"
    lv_expect2_sha = zcl_abapgit_hash=>sha1_blob( '4242424221' ). " "BBBB!"

    READ TABLE lt_res TRANSPORTING NO FIELDS
      WITH KEY type COMPONENTS type = zif_abapgit_git_definitions=>c_type-blob sha1 = lv_expect1_sha.
    cl_abap_unit_assert=>assert_subrc(
      msg = 'The delta declaring base1 must resolve against base1 ("AAAA!"), not collide with base2' ).

    READ TABLE lt_res TRANSPORTING NO FIELDS
      WITH KEY type COMPONENTS type = zif_abapgit_git_definitions=>c_type-blob sha1 = lv_expect2_sha.
    cl_abap_unit_assert=>assert_subrc(
      msg = 'The delta declaring base2 must resolve against base2 ("BBBB!"), not collide with base1' ).
  ENDMETHOD.

  METHOD peek_object_count_cases.
    DATA lv_data TYPE xstring.

    " Too short to contain a full 12-byte header.
    lv_data = '5041434B0000'.
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_pack_dec=>peek_object_count( lv_data )
      exp = -1
      msg = 'Data shorter than the header must return -1, never 0' ).

    " Well-formed PACK header (magic + version 2) declaring zero objects -
    " the real "you already have everything" server response shape.
    lv_data = '5041434B0000000200000000'.
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_pack_dec=>peek_object_count( lv_data )
      exp = 0
      msg = 'A well-formed zero-object pack header must be recognized as 0' ).

    " Well-formed PACK header declaring 3 objects.
    lv_data = '5041434B0000000200000003'.
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_pack_dec=>peek_object_count( lv_data )
      exp = 3
      msg = 'A non-zero declared object count must be read correctly' ).

    " Long enough but missing the PACK magic entirely.
    lv_data = '000000000000000000000000'.
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_pack_dec=>peek_object_count( lv_data )
      exp = -1
      msg = 'Data without the PACK magic must return -1, never 0' ).
  ENDMETHOD.

  METHOD partial_recovery_resumes.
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
    DATA lv_type_len    TYPE x LENGTH 1 VALUE '76'. " ref_d (0x70) | length 6, no continuation
    DATA lv_pack        TYPE xstring.
    DATA lv_trailer_hex TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_trailer_raw TYPE x LENGTH 20.
    DATA lt_res         TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_expect_sha  TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA ls_raw         TYPE zaog_raw_pack.
    DATA ls_sess        TYPE zaog_fetch_sess.
    DATA lv_ts          TYPE timestampl.

    " External base "AAAA" - stored as if from a prior fetch, NOT included
    " in this pack, forcing resumable_decode's D1 phase 1.5 bulk external-
    " base load to fire when the session below is resumed.
    lv_base_data = '41414141'.
    lv_base_sha  = zcl_abapgit_hash=>sha1_blob( lv_base_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_base_sha iv_type = 'blob' iv_data = lv_base_data ).

    " Single REF_DELTA entry: base-size(4) result-size(5), copy(off=0,len=4),
    " insert(1,'!') -> "AAAA!".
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

    " Simulate crash-state: raw pack stored + an ACTIVE session with zero
    " objects done yet (resumable_decode has never run for this pack) -
    " mirrors resume_after_partial's own crash-state shape, but this pack's
    " sole object is a REF_DELTA against a genuinely external base.
    ls_raw-repo_key = mc_repo. ls_raw-pack_id = mc_pack. ls_raw-raw_data = lv_pack.
    MODIFY zaog_raw_pack FROM ls_raw.
    GET TIME STAMP FIELD lv_ts.
    ls_sess-session_id = 'RESSESTEST000000000000000000002B'.
    ls_sess-repo_key   = mc_repo. ls_sess-pack_id    = mc_pack.
    ls_sess-phase      = 'D'.     ls_sess-obj_done   = 0. ls_sess-obj_total = 1.
    ls_sess-status     = 'A'.     ls_sess-created_at = lv_ts. ls_sess-updated_at = lv_ts.
    INSERT zaog_fetch_sess FROM ls_sess.
    COMMIT WORK.

    lt_res = zcl_abapgit_ortec_pack_dec=>resume_decode( mc_repo ).

    lv_expect_sha = zcl_abapgit_hash=>sha1_blob( '4141414121' ). " "AAAA!"
    cl_abap_unit_assert=>assert_equals( act = lines( lt_res ) exp = 1
      msg = 'The resumed decode must produce exactly this pack''s own 1 object, not the ' &&
            'merged external base too' ).
    cl_abap_unit_assert=>assert_true(
      act = zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = lv_expect_sha )
      msg = 'The REF_DELTA resolved against its external base during resume must be persisted' ).

    SELECT SINGLE * FROM zaog_fetch_sess INTO ls_sess WHERE repo_key = mc_repo AND status = 'C'.
    cl_abap_unit_assert=>assert_subrc( msg = 'Session must be complete after resume' ).

    DATA lv_raw_count TYPE i.
    SELECT COUNT(*) FROM zaog_raw_pack INTO lv_raw_count WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_raw_count exp = 0
      msg = 'raw_pack cleaned up after resume even when phase 1.5 fired' ).
  ENDMETHOD.
ENDCLASS.

"! Slow zlib fallback (copied from upstream abapGit 1.134 ZCL_ABAPGIT_GIT_PACK) behind the
"! kernel stream inflate of STREAM_DECOMPRESS. Ports the upstream zlib-end test cases.
CLASS ltcl_zlib_fallback DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.
  PRIVATE SECTION.
    "! Zlib output of another implementation (stored blocks), followed by more pack bytes:
    "! STREAM_DECOMPRESS must return the data and the exact DEFLATE length.
    METHODS stream_foreign_zlib FOR TESTING RAISING zcx_abapgit_exception.
    "! The same through DECOMPRESS_FALLBACK: recompressing differs, the Adler-32 search finds the end.
    METHODS fallback_foreign_zlib FOR TESTING RAISING zcx_abapgit_exception.
    "! Kernel-compressed data: DECOMPRESS_FALLBACK finds the end by recompressing.
    METHODS fallback_kernel_zlib FOR TESTING RAISING zcx_abapgit_exception.
    "! Upstream pack_checksum_overlaps_eob: Adler-32 00000000 directly after a stream ending in 00.
    METHODS checksum_overlaps_eob FOR TESTING RAISING zcx_abapgit_exception.
    "! A length that does not match the object header must raise, not return wrong data.
    METHODS wrong_length_raises FOR TESTING RAISING zcx_abapgit_exception.
    METHODS zlib_end_false_hit FOR TESTING.
    METHODS zlib_end_corrupt_checksum FOR TESTING RAISING zcx_abapgit_exception.
    METHODS zlib_end_corrupt_adjacent FOR TESTING RAISING zcx_abapgit_exception.
    METHODS zlib_end_corrupt_short FOR TESTING.
    METHODS stored_deflate
      IMPORTING iv_data          TYPE xstring
      RETURNING VALUE(rv_stream) TYPE xstring.
ENDCLASS.

CLASS ltcl_zlib_fallback IMPLEMENTATION.

  METHOD stored_deflate.
    " DEFLATE stream of uncompressed blocks (RFC 1951, BTYPE 00). Valid for every
    " inflater, but never what the kernel produces when compressing.
    DATA lv_offset TYPE i.
    DATA lv_chunk  TYPE i.
    DATA lv_final  TYPE x LENGTH 1.
    DATA lv_len    TYPE x LENGTH 2.
    DATA lv_nlen   TYPE x LENGTH 2.

    DO.
      lv_chunk = xstrlen( iv_data ) - lv_offset.
      IF lv_chunk > 65535.
        lv_chunk = 65535.
        lv_final = '00'.
      ELSE.
        lv_final = '01'.
      ENDIF.
      lv_len  = lv_chunk.
      lv_nlen = 65535 - lv_chunk.
      CONCATENATE rv_stream lv_final lv_len+1(1) lv_len(1) lv_nlen+1(1) lv_nlen(1)
        iv_data+lv_offset(lv_chunk) INTO rv_stream IN BYTE MODE.
      lv_offset = lv_offset + lv_chunk.
      IF lv_final = '01'.
        EXIT.
      ENDIF.
    ENDDO.
  ENDMETHOD.

  METHOD stream_foreign_zlib.
    " The next pack object follows directly behind the checksum
    CONSTANTS lc_next TYPE x LENGTH 4 VALUE '3A789CFF'.

    DATA lv_data         TYPE xstring.
    DATA lv_stream       TYPE xstring.
    DATA lv_input        TYPE xstring.
    DATA lv_adler32      TYPE zif_abapgit_git_definitions=>ty_adler32.
    DATA lv_decompressed TYPE xstring.
    DATA lv_len          TYPE i.

    lv_data = zcl_abapgit_convert=>string_to_xstring_utf8( 'Compressed by another zlib, ORTEC' ).
    lv_adler32 = zcl_abapgit_hash=>adler32( lv_data ).
    lv_stream = stored_deflate( lv_data ).
    CONCATENATE lv_stream lv_adler32 lc_next INTO lv_input IN BYTE MODE.

    zcl_abapgit_ortec_pack_dec=>stream_decompress(
      EXPORTING
        iv_data           = lv_input
        iv_expected_len   = xstrlen( lv_data )
      IMPORTING
        ev_decompressed   = lv_decompressed
        ev_compressed_len = lv_len ).

    cl_abap_unit_assert=>assert_equals( exp = lv_data
                                        act = lv_decompressed ).
    cl_abap_unit_assert=>assert_equals( exp = xstrlen( lv_stream )
                                        act = lv_len ).
  ENDMETHOD.

  METHOD fallback_foreign_zlib.
    CONSTANTS lc_next TYPE x LENGTH 4 VALUE '3A789CFF'.

    DATA lv_data         TYPE xstring.
    DATA lv_stream       TYPE xstring.
    DATA lv_input        TYPE xstring.
    DATA lv_adler32      TYPE zif_abapgit_git_definitions=>ty_adler32.
    DATA lv_decompressed TYPE xstring.
    DATA lv_len          TYPE i.

    lv_data = zcl_abapgit_convert=>string_to_xstring_utf8( 'Fallback finds the Adler-32 end, ORTEC' ).
    lv_adler32 = zcl_abapgit_hash=>adler32( lv_data ).
    lv_stream = stored_deflate( lv_data ).
    CONCATENATE lv_stream lv_adler32 lc_next INTO lv_input IN BYTE MODE.

    zcl_abapgit_ortec_pack_dec=>decompress_fallback(
      EXPORTING
        iv_data           = lv_input
        iv_expected_len   = xstrlen( lv_data )
      IMPORTING
        ev_decompressed   = lv_decompressed
        ev_compressed_len = lv_len ).

    cl_abap_unit_assert=>assert_equals( exp = lv_data
                                        act = lv_decompressed ).
    cl_abap_unit_assert=>assert_equals( exp = xstrlen( lv_stream )
                                        act = lv_len ).
  ENDMETHOD.

  METHOD fallback_kernel_zlib.
    CONSTANTS lc_next TYPE x LENGTH 2 VALUE 'FFFF'.

    DATA lv_text         TYPE string.
    DATA lv_data         TYPE xstring.
    DATA lv_compressed   TYPE xstring.
    DATA lv_input        TYPE xstring.
    DATA lv_adler32      TYPE zif_abapgit_git_definitions=>ty_adler32.
    DATA lv_decompressed TYPE xstring.
    DATA lv_len          TYPE i.

    DO 50 TIMES.
      lv_text = |{ lv_text }line { sy-index } of a blob compressed by the kernel itself\n|.
    ENDDO.
    lv_data = zcl_abapgit_convert=>string_to_xstring_utf8( lv_text ).
    lv_adler32 = zcl_abapgit_hash=>adler32( lv_data ).
    cl_abap_gzip=>compress_binary(
      EXPORTING
        raw_in   = lv_data
      IMPORTING
        gzip_out = lv_compressed ).
    CONCATENATE lv_compressed lv_adler32 lc_next INTO lv_input IN BYTE MODE.

    zcl_abapgit_ortec_pack_dec=>decompress_fallback(
      EXPORTING
        iv_data           = lv_input
        iv_expected_len   = xstrlen( lv_data )
      IMPORTING
        ev_decompressed   = lv_decompressed
        ev_compressed_len = lv_len ).

    cl_abap_unit_assert=>assert_equals( exp = lv_data
                                        act = lv_decompressed ).
    cl_abap_unit_assert=>assert_equals( exp = xstrlen( lv_compressed )
                                        act = lv_len ).
  ENDMETHOD.

  METHOD checksum_overlaps_eob.
    " 600-byte blob compressed by zlib level 1 (from upstream pack_checksum_overlaps_eob). Its
    " Adler-32 is 00000000, and the stream ends with the byte 00 (end-of-block code and padding
    " only). Without that last byte the kernel already returns all 600 bytes, so a checksum hit
    " one byte early must be rejected. Pack header 12 bytes, object header B825, zlib header 7801.
    CONSTANTS lc_pack1 TYPE x LENGTH 46
      VALUE '5041434B0000000200000001B82578010B63A00310543276094D2BE790D4B2F689CDAB17503472A683AD082B1811'.
    CONSTANTS lc_pack2 TYPE x LENGTH 34
      VALUE '4C3AB2FCFE8F5CB0020000000000BA069217AC353F145F416109445EAF542A863D6A'.
    CONSTANTS lc_checksum TYPE x LENGTH 4 VALUE '00000000'.

    DATA lv_pack         TYPE xstring.
    DATA lv_input        TYPE xstring.
    DATA lv_decompressed TYPE xstring.
    DATA lv_len          TYPE i.
    DATA lv_exp_len      TYPE i.
    DATA lv_tail         TYPE x LENGTH 4.

    CONCATENATE lc_pack1 lc_pack2 INTO lv_pack IN BYTE MODE.
    lv_input = lv_pack+16.
    " DEFLATE data ends before the 4-byte Adler-32 and the 20-byte pack checksum
    lv_exp_len = xstrlen( lv_input ) - 24.

    zcl_abapgit_ortec_pack_dec=>stream_decompress(
      EXPORTING
        iv_data           = lv_input
        iv_expected_len   = 600
      IMPORTING
        ev_decompressed   = lv_decompressed
        ev_compressed_len = lv_len ).
    cl_abap_unit_assert=>assert_equals( exp = 600
                                        act = xstrlen( lv_decompressed ) ).
    cl_abap_unit_assert=>assert_equals( exp = lv_exp_len
                                        act = lv_len ).
    lv_tail = lv_input+lv_len(4).
    cl_abap_unit_assert=>assert_equals( exp = lc_checksum
                                        act = lv_tail ).

    zcl_abapgit_ortec_pack_dec=>decompress_fallback(
      EXPORTING
        iv_data           = lv_input
        iv_expected_len   = 600
      IMPORTING
        ev_decompressed   = lv_decompressed
        ev_compressed_len = lv_len ).
    cl_abap_unit_assert=>assert_equals( exp = 600
                                        act = xstrlen( lv_decompressed ) ).
    cl_abap_unit_assert=>assert_equals( exp = lv_exp_len
                                        act = lv_len ).
  ENDMETHOD.

  METHOD wrong_length_raises.
    DATA lv_data         TYPE xstring.
    DATA lv_stream       TYPE xstring.
    DATA lv_input        TYPE xstring.
    DATA lv_adler32      TYPE zif_abapgit_git_definitions=>ty_adler32.
    DATA lv_decompressed TYPE xstring.
    DATA lv_len          TYPE i.

    lv_data = zcl_abapgit_convert=>string_to_xstring_utf8( 'Length does not match the header' ).
    lv_adler32 = zcl_abapgit_hash=>adler32( lv_data ).
    lv_stream = stored_deflate( lv_data ).
    CONCATENATE lv_stream lv_adler32 INTO lv_input IN BYTE MODE.

    TRY.
        zcl_abapgit_ortec_pack_dec=>stream_decompress(
          EXPORTING
            iv_data           = lv_input
            iv_expected_len   = xstrlen( lv_data ) + 1
          IMPORTING
            ev_decompressed   = lv_decompressed
            ev_compressed_len = lv_len ).
        cl_abap_unit_assert=>fail( 'Length mismatch not detected' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD zlib_end_false_hit.
    " 31744 zero bytes followed by 7F7F0100 have the Adler-32 checksum 7F7F0100,
    " so the checksum also occurs inside the stream, before its end
    CONSTANTS lc_tail TYPE x LENGTH 4 VALUE '7F7F0100'.
    CONSTANTS lc_next TYPE x LENGTH 2 VALUE 'FFFF'.

    DATA lv_zeros   TYPE xstring.
    DATA lv_data    TYPE xstring.
    DATA lv_stream  TYPE xstring.
    DATA lv_input   TYPE xstring.
    DATA lv_adler32 TYPE zif_abapgit_git_definitions=>ty_adler32.
    DATA lv_offset  TYPE i.

    lv_zeros = '00'.
    DO 15 TIMES. " 2^15 = 32768 bytes
      CONCATENATE lv_zeros lv_zeros INTO lv_zeros IN BYTE MODE.
    ENDDO.
    lv_zeros = lv_zeros(31744).
    CONCATENATE lv_zeros lc_tail INTO lv_data IN BYTE MODE.

    lv_adler32 = zcl_abapgit_hash=>adler32( lv_data ).
    cl_abap_unit_assert=>assert_equals( exp = lc_tail
                                        act = lv_adler32 ).

    lv_stream = stored_deflate( lv_data ).
    CONCATENATE lv_stream lv_adler32 lc_next INTO lv_input IN BYTE MODE.

    FIND FIRST OCCURRENCE OF lv_adler32 IN lv_input IN BYTE MODE MATCH OFFSET lv_offset.
    cl_abap_unit_assert=>assert_equals( exp = xstrlen( lv_stream ) - 4
                                        act = lv_offset ).

    cl_abap_unit_assert=>assert_equals(
      exp = xstrlen( lv_stream )
      act = zcl_abapgit_ortec_pack_dec=>find_zlib_end( iv_data         = lv_input
                                                       iv_decompressed = lv_data ) ).
  ENDMETHOD.

  METHOD zlib_end_corrupt_checksum.
    " The checksum at the real end is corrupt, the right one follows later.
    " The kernel would decompress up to the later one, the end must not be found there.
    CONSTANTS lc_corrupt TYPE x LENGTH 4 VALUE '00000000'.
    CONSTANTS lc_filler  TYPE x LENGTH 12 VALUE 'FFFFFFFFFFFFFFFFFFFFFFFF'.

    DATA lv_data    TYPE xstring.
    DATA lv_stream  TYPE xstring.
    DATA lv_input   TYPE xstring.
    DATA lv_adler32 TYPE zif_abapgit_git_definitions=>ty_adler32.

    lv_data = zcl_abapgit_convert=>string_to_xstring_utf8( 'Corrupt checksum at the end of the stream' ).
    lv_adler32 = zcl_abapgit_hash=>adler32( lv_data ).
    lv_stream = stored_deflate( lv_data ).
    CONCATENATE lv_stream lc_corrupt lc_filler lv_adler32 INTO lv_input IN BYTE MODE.

    cl_abap_unit_assert=>assert_equals(
      exp = -1
      act = zcl_abapgit_ortec_pack_dec=>find_zlib_end( iv_data         = lv_input
                                                       iv_decompressed = lv_data ) ).
  ENDMETHOD.

  METHOD zlib_end_corrupt_adjacent.
    " The right checksum follows directly after the corrupt one at the real end
    CONSTANTS lc_corrupt TYPE x LENGTH 4 VALUE '00000000'.

    DATA lv_data    TYPE xstring.
    DATA lv_stream  TYPE xstring.
    DATA lv_input   TYPE xstring.
    DATA lv_adler32 TYPE zif_abapgit_git_definitions=>ty_adler32.

    lv_data = zcl_abapgit_convert=>string_to_xstring_utf8( 'Corrupt checksum, right one directly behind' ).
    lv_adler32 = zcl_abapgit_hash=>adler32( lv_data ).
    lv_stream = stored_deflate( lv_data ).
    CONCATENATE lv_stream lc_corrupt lv_adler32 INTO lv_input IN BYTE MODE.

    cl_abap_unit_assert=>assert_equals(
      exp = -1
      act = zcl_abapgit_ortec_pack_dec=>find_zlib_end( iv_data         = lv_input
                                                       iv_decompressed = lv_data ) ).
  ENDMETHOD.

  METHOD zlib_end_corrupt_short.
    " Empty blob: fixed-Huffman final block with only the end-of-block code, two bytes.
    " Its checksum is 00000001; a corrupt one is followed by the right one.
    CONSTANTS lc_input TYPE x LENGTH 10 VALUE '0300FFFFFFFF00000001'.

    DATA lv_input TYPE xstring.
    DATA lv_empty TYPE xstring.

    lv_input = lc_input.

    cl_abap_unit_assert=>assert_equals(
      exp = -1
      act = zcl_abapgit_ortec_pack_dec=>find_zlib_end( iv_data         = lv_input
                                                       iv_decompressed = lv_empty ) ).
  ENDMETHOD.

ENDCLASS.

"! Coverage of the remaining decoder paths: hand-built packs with OFS/REF deltas, resume from a
"! checkpoint with rehydrated rows, header errors, commit-only decode, locks and progress.
CLASS ltcl_pack_dec_cov DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.
  PRIVATE SECTION.
    CONSTANTS mc_repo TYPE zcl_abapgit_ortec_pack_dec=>ty_repo_key VALUE 'ZAOGT_PDCOV'.
    CONSTANTS mc_pack TYPE zcl_abapgit_ortec_pack_dec=>ty_pack_id VALUE 'ZAOGTPDCOV0000000000000000000001'.
    CONSTANTS mc_sess TYPE zcl_abapgit_ortec_pack_dec=>ty_session_id VALUE 'ZAOGTPDCOVSESSION000000000000001'.
    CONSTANTS:
      BEGIN OF c_bits,
        commit TYPE i VALUE 1,
        tree   TYPE i VALUE 2,
        blob   TYPE i VALUE 3,
        ofs_d  TYPE i VALUE 6,
        ref_d  TYPE i VALUE 7,
      END OF c_bits.

    DATA mv_avoid_timeout TYPE abap_bool.

    "! ABAP SQL test doubles of the ZAOG git tables: no test reads or writes live rows
    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.
    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.
    METHODS teardown.
    "! Resets the decoder's test seams to their production defaults
    METHODS reset_seams.
    "! Appends one pack entry: object header, optional prefix (delta base), zlib stream, Adler-32.
    "! Optional overrides: DEFLATE stream (default kernel-compressed), zlib header (default 789C),
    "! declared size (default payload length) and Adler-32 (default checksum of the payload).
    METHODS add_entry
      IMPORTING iv_type    TYPE i
                iv_prefix  TYPE xstring OPTIONAL
                iv_payload TYPE xstring
                iv_deflate TYPE xstring OPTIONAL
                iv_zlib    TYPE xstring OPTIONAL
                iv_size    TYPE i DEFAULT -1
                iv_adler   TYPE xstring OPTIONAL
      CHANGING  cv_body    TYPE xstring
      RAISING   cx_static_check.
    "! Pack header + body + SHA1 trailer
    METHODS finish_pack
      IMPORTING iv_count       TYPE i
                iv_body        TYPE xstring
      RETURNING VALUE(rv_pack) TYPE xstring
      RAISING   cx_static_check.
    METHODS raw_sha1
      IMPORTING iv_sha1       TYPE zif_abapgit_git_definitions=>ty_sha1
      RETURNING VALUE(rv_raw) TYPE xstring.
    "! blob AAAA, OFS delta -> AAAA!, REF delta -> AAAA?, blob BBBB; exports pack offsets
    METHODS delta_pack
      EXPORTING ev_pack TYPE xstring
                ev_off1 TYPE i
                ev_off2 TYPE i
                ev_off3 TYPE i
                ev_off4 TYPE i
      RAISING   cx_static_check.
    METHODS stored_deflate
      IMPORTING iv_data          TYPE xstring
      RETURNING VALUE(rv_stream) TYPE xstring.
    METHODS assert_decode_raises
      IMPORTING iv_pack TYPE xstring
                iv_msg  TYPE string.
    METHODS insert_session
      IMPORTING iv_obj_done    TYPE i
                iv_curr_offset TYPE i.

    "! OFS and REF deltas in one pack, flushed after every object (commit interval 1)
    METHODS decode_deltas_interval_1 FOR TESTING RAISING cx_static_check.
    "! commit interval 0 falls back to the default; progress is reported
    METHODS decode_default_interval FOR TESTING RAISING cx_static_check.
    "! a failing progress display must not break the decode
    METHODS decode_progress_failure FOR TESTING RAISING cx_static_check.
    METHODS predecoded_interval_1 FOR TESTING RAISING cx_static_check.
    METHODS persist_skips_done FOR TESTING RAISING cx_static_check.
    "! resume from a checkpoint after 3 objects: blob, OFS and REF delta rows are rehydrated
    METHODS resume_rehydrates_checkpoint FOR TESTING RAISING cx_static_check.
    METHODS resume_raw_pack_lost FOR TESTING RAISING cx_static_check.
    METHODS resume_lock_held_no_session FOR TESTING RAISING cx_static_check.
    METHODS resume_bad_checkpoint_raises FOR TESTING RAISING cx_static_check.
    METHODS header_errors_clean_up FOR TESTING RAISING cx_static_check.
    METHODS commits_only FOR TESTING RAISING cx_static_check.
    METHODS commits_only_errors FOR TESTING RAISING cx_static_check.
    METHODS type_bits FOR TESTING RAISING cx_static_check.
    METHODS length_varint FOR TESTING RAISING cx_static_check.
    "! pure ABAP inflate tolerates up to two bytes before the checksum
    METHODS zlib_checksum_position FOR TESTING RAISING cx_static_check.
    METHODS lock_invalid_and_foreign FOR TESTING RAISING cx_static_check.
    "! a stored block with an inconsistent NLEN: whatever the kernel does with it, the
    "! result must be the payload with the exact DEFLATE length (ABAP inflate ignores NLEN)
    METHODS bad_nlen_uses_abap_inflate FOR TESTING RAISING cx_static_check.
    "! a checkpoint without surviving temp rows only decodes the remaining objects
    METHODS resume_checkpoint_no_rows FOR TESTING RAISING cx_static_check.
    "! Legacy decode (opt6 off, opt1 off): kernel 789C stream found by recompressing, foreign
    "! 789C and 7801 streams inflated in ABAP; redispatch interval 0 runs the timeout check
    METHODS legacy_decode_paths FOR TESTING RAISING cx_static_check.
    "! Legacy decode with the Adler-32 scan (opt1 on) for foreign 789C and kernel 7801 streams
    METHODS legacy_adler_scan_paths FOR TESTING RAISING cx_static_check.
    "! Adler-32 scan without a hit falls back to the ABAP inflate, which rejects the checksum
    METHODS legacy_scan_miss_raises FOR TESTING RAISING cx_static_check.
    "! Declared object size differs from the kernel-inflated length on both legacy paths
    METHODS legacy_length_mismatch FOR TESTING RAISING cx_static_check.
    METHODS commits_only_needs_opt6 FOR TESTING RAISING cx_static_check.
    "! A failing pack UUID aborts before a session exists and leaves nothing behind
    METHODS uuid_failure_cleans_up FOR TESTING RAISING cx_static_check.
    "! A failing pack index write is tolerated (index is only used for resume)
    METHODS store_idx_failure_ignored FOR TESTING RAISING cx_static_check.
    "! The exponential back-off wait is capped at 2 seconds
    METHODS lock_wait_capped FOR TESTING RAISING cx_static_check.
    "! the pure ABAP inflate consumes nothing from empty input: must raise
    METHODS zlib_empty_input_raises FOR TESTING RAISING cx_static_check.
    METHODS zlib_end_too_short FOR TESTING RAISING cx_static_check.
    "! A tiny computed input slice is raised to the 256 byte minimum
    METHODS kernel_min_input_slice FOR TESTING RAISING cx_static_check.
ENDCLASS.

CLASS ltcl_pack_dec_cov IMPLEMENTATION.

  METHOD class_setup.
    gi_environment = cl_osql_test_environment=>create( VALUE #(
      ( 'ZAOG_OBJ_STORE' )
      ( 'ZAOG_OBJ_INDEX' )
      ( 'ZAOG_OBJ_COVER' )
      ( 'ZAOG_OBJ_PIDX' )
      ( 'ZAOG_COMMIT_HIST' )
      ( 'ZAOG_REPO_STATE' )
      ( 'ZAOG_PACK_META' )
      ( 'ZAOG_PACK_IDX' )
      ( 'ZAOG_RAW_PACK' )
      ( 'ZAOG_FETCH_SESS' ) ) ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    mv_avoid_timeout = zcl_abapgit_ortec_git_switch=>is_avoid_timeout_active( ).
    reset_seams( ).
    gi_environment->clear_doubles( ).
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
    zcl_abapgit_ortec_pack_dec=>release_repo_lock( CONV #( mc_repo ) ).
  ENDMETHOD.

  METHOD teardown.
    ROLLBACK WORK. "#EC CI_ROLLBACK
    reset_seams( ).
    zcl_abapgit_ortec_git_switch=>set_avoid_timeout_active( mv_avoid_timeout ).
    zcl_abapgit_ortec_pack_dec=>release_repo_lock( CONV #( mc_repo ) ).
  ENDMETHOD.

  METHOD reset_seams.
    zcl_abapgit_ortec_pack_dec=>gv_opt6_stream_decompress = zcl_abapgit_ortec_pack_dec=>c_opt6_stream_decompress.
    zcl_abapgit_ortec_pack_dec=>gv_opt1_kernel_adler_scan = zcl_abapgit_ortec_pack_dec=>c_opt1_kernel_adler_scan.
    zcl_abapgit_ortec_pack_dec=>gv_redispatch_interval_s  = zcl_abapgit_ortec_pack_dec=>c_redispatch_interval.
    zcl_abapgit_ortec_pack_dec=>gv_test_fail_uuid         = abap_false.
    zcl_abapgit_ortec_pack_dec=>gv_test_fail_store_idx    = abap_false.
  ENDMETHOD.

  METHOD add_entry.
    DATA lv_byte       TYPE x LENGTH 1.
    DATA lv_int        TYPE i.
    DATA lv_rest       TYPE i.
    DATA lv_size       TYPE i.
    DATA lv_compressed TYPE xstring.
    DATA lv_adler      TYPE xstring.
    DATA lv_zlib       TYPE xstring VALUE '789C'.

    lv_size = xstrlen( iv_payload ).
    IF iv_size >= 0.
      lv_size = iv_size.
    ENDIF.
    lv_rest = lv_size DIV 16.
    lv_int = iv_type * 16 + lv_size MOD 16.
    IF lv_rest > 0.
      lv_int = lv_int + 128.
    ENDIF.
    lv_byte = lv_int.
    CONCATENATE cv_body lv_byte INTO cv_body IN BYTE MODE.
    WHILE lv_rest > 0.
      lv_int = lv_rest MOD 128.
      lv_rest = lv_rest DIV 128.
      IF lv_rest > 0.
        lv_int = lv_int + 128.
      ENDIF.
      lv_byte = lv_int.
      CONCATENATE cv_body lv_byte INTO cv_body IN BYTE MODE.
    ENDWHILE.

    IF iv_deflate IS SUPPLIED.
      lv_compressed = iv_deflate.
    ELSE.
      cl_abap_gzip=>compress_binary( EXPORTING raw_in = iv_payload IMPORTING gzip_out = lv_compressed ).
    ENDIF.
    IF iv_zlib IS SUPPLIED.
      lv_zlib = iv_zlib.
    ENDIF.
    IF iv_adler IS SUPPLIED.
      lv_adler = iv_adler.
    ELSE.
      lv_adler = zcl_abapgit_hash=>adler32( iv_payload ).
    ENDIF.
    CONCATENATE cv_body iv_prefix lv_zlib lv_compressed lv_adler INTO cv_body IN BYTE MODE.
  ENDMETHOD.

  METHOD finish_pack.
    DATA lv_magic   TYPE x LENGTH 4 VALUE '5041434B'.
    DATA lv_version TYPE x LENGTH 4 VALUE '00000002'.
    DATA lv_count   TYPE x LENGTH 4.
    DATA lv_trailer TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_raw     TYPE xstring.

    lv_count = iv_count.
    CONCATENATE lv_magic lv_version lv_count iv_body INTO rv_pack IN BYTE MODE.
    lv_trailer = zcl_abapgit_hash=>sha1_raw( rv_pack ).
    lv_raw = raw_sha1( lv_trailer ).
    CONCATENATE rv_pack lv_raw INTO rv_pack IN BYTE MODE.
  ENDMETHOD.

  METHOD raw_sha1.
    DATA lv_raw TYPE x LENGTH 20.

    lv_raw = to_upper( iv_sha1 ).
    rv_raw = lv_raw.
  ENDMETHOD.

  METHOD delta_pack.
    DATA lv_body   TYPE xstring.
    DATA lv_prefix TYPE xstring.
    DATA lv_byte   TYPE x LENGTH 1.

    ev_off1 = 12.
    add_entry( EXPORTING iv_type = c_bits-blob iv_payload = '41414141' CHANGING cv_body = lv_body ).

    ev_off2 = 12 + xstrlen( lv_body ).
    lv_byte = ev_off2 - ev_off1.
    lv_prefix = lv_byte.
    add_entry( EXPORTING iv_type = c_bits-ofs_d iv_prefix = lv_prefix iv_payload = '040590040121'
               CHANGING cv_body = lv_body ).

    ev_off3 = 12 + xstrlen( lv_body ).
    add_entry( EXPORTING iv_type    = c_bits-ref_d
                         iv_prefix  = raw_sha1( zcl_abapgit_hash=>sha1_blob( '41414141' ) )
                         iv_payload = '04059004013F'
               CHANGING  cv_body    = lv_body ).

    ev_off4 = 12 + xstrlen( lv_body ).
    add_entry( EXPORTING iv_type = c_bits-blob iv_payload = '42424242' CHANGING cv_body = lv_body ).

    ev_pack = finish_pack( iv_count = 4 iv_body = lv_body ).
  ENDMETHOD.

  METHOD stored_deflate.
    DATA lv_len  TYPE x LENGTH 2.
    DATA lv_nlen TYPE x LENGTH 2.
    DATA lv_fin  TYPE x LENGTH 1 VALUE '01'.

    lv_len  = xstrlen( iv_data ).
    lv_nlen = 65535 - xstrlen( iv_data ).
    CONCATENATE lv_fin lv_len+1(1) lv_len(1) lv_nlen+1(1) lv_nlen(1) iv_data INTO rv_stream IN BYTE MODE.
  ENDMETHOD.

  METHOD assert_decode_raises.
    DATA lv_count TYPE i.

    TRY.
        zcl_abapgit_ortec_pack_dec=>decode_and_persist( iv_data = iv_pack iv_repo_key = mc_repo ).
        cl_abap_unit_assert=>fail( iv_msg ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
    SELECT COUNT(*) FROM zaog_raw_pack INTO lv_count WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0 msg = |{ iv_msg }: raw pack removed| ).
    SELECT COUNT(*) FROM zaog_fetch_sess INTO lv_count WHERE repo_key = mc_repo AND status = 'A'.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0 msg = |{ iv_msg }: no active session left| ).
  ENDMETHOD.

  METHOD insert_session.
    DATA ls_sess TYPE zaog_fetch_sess.

    ls_sess-session_id  = mc_sess.
    ls_sess-repo_key    = mc_repo.
    ls_sess-pack_id     = mc_pack.
    ls_sess-phase       = 'D'.
    ls_sess-obj_done    = iv_obj_done.
    ls_sess-obj_total   = 4.
    ls_sess-curr_offset = iv_curr_offset.
    ls_sess-status      = 'A'.
    INSERT zaog_fetch_sess FROM ls_sess.
  ENDMETHOD.

  METHOD decode_deltas_interval_1.
    DATA lv_pack TYPE xstring.
    DATA lt_res  TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_sess TYPE zaog_fetch_sess.

    delta_pack( IMPORTING ev_pack = lv_pack ).
    lt_res = zcl_abapgit_ortec_pack_dec=>decode_and_persist(
      iv_data            = lv_pack
      iv_repo_key        = mc_repo
      iv_commit_interval = 1 ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_res ) exp = 4 ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists(
      iv_repo_key = mc_repo iv_sha1 = zcl_abapgit_hash=>sha1_blob( '4141414121' ) ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists(
      iv_repo_key = mc_repo iv_sha1 = zcl_abapgit_hash=>sha1_blob( '414141413F' ) ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists(
      iv_repo_key = mc_repo iv_sha1 = zcl_abapgit_hash=>sha1_blob( '42424242' ) ) ).
    SELECT SINGLE * FROM zaog_fetch_sess INTO ls_sess WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = ls_sess-status exp = 'C' ).
    cl_abap_unit_assert=>assert_equals( act = ls_sess-obj_done exp = 4 ).
  ENDMETHOD.

  METHOD decode_default_interval.
    DATA lv_pack     TYPE xstring.
    DATA lt_res      TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lo_progress TYPE REF TO ltd_progress.

    lo_progress = NEW #( ).
    delta_pack( IMPORTING ev_pack = lv_pack ).
    lt_res = zcl_abapgit_ortec_pack_dec=>decode_and_persist(
      iv_data            = lv_pack
      iv_repo_key        = mc_repo
      iv_commit_interval = 0
      ii_progress        = lo_progress ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_res ) exp = 4 ).
    cl_abap_unit_assert=>assert_equals( act = lo_progress->mv_calls exp = 2 msg = 'start and end reported' ).
  ENDMETHOD.

  METHOD decode_progress_failure.
    DATA lv_pack     TYPE xstring.
    DATA lt_res      TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lo_progress TYPE REF TO ltd_progress.

    lo_progress = NEW #( ).
    lo_progress->mv_fail = abap_true.
    delta_pack( IMPORTING ev_pack = lv_pack ).
    lt_res = zcl_abapgit_ortec_pack_dec=>decode_and_persist(
      iv_data     = lv_pack
      iv_repo_key = mc_repo
      ii_progress = lo_progress ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_res ) exp = 4 ).
    cl_abap_unit_assert=>assert_equals( act = lo_progress->mv_calls exp = 2 ).
  ENDMETHOD.

  METHOD predecoded_interval_1.
    DATA lt_obj TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_obj TYPE zif_abapgit_definitions=>ty_object.
    DATA lt_res TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_count TYPE i.

    ls_obj-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_obj-data = '31'.
    ls_obj-sha1 = zcl_abapgit_hash=>sha1_blob( ls_obj-data ).
    ls_obj-index = 1.
    APPEND ls_obj TO lt_obj.
    ls_obj-data = '32'.
    ls_obj-sha1 = zcl_abapgit_hash=>sha1_blob( ls_obj-data ).
    ls_obj-index = 2.
    APPEND ls_obj TO lt_obj.

    lt_res = zcl_abapgit_ortec_pack_dec=>decode_and_persist(
      iv_data            = zcl_abapgit_git_pack=>encode( lt_obj )
      iv_repo_key        = mc_repo
      iv_commit_interval = 1
      it_objects         = lt_obj ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_res ) exp = 2 ).
    SELECT COUNT(*) FROM zaog_pack_idx INTO lv_count WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 2 ).
  ENDMETHOD.

  METHOD persist_skips_done.
    DATA lt_obj TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_obj TYPE zif_abapgit_definitions=>ty_object.

    ls_obj-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_obj-data = '31'.
    ls_obj-sha1 = zcl_abapgit_hash=>sha1_blob( ls_obj-data ).
    ls_obj-index = 1.
    APPEND ls_obj TO lt_obj.
    ls_obj-data = '32'.
    ls_obj-sha1 = zcl_abapgit_hash=>sha1_blob( ls_obj-data ).
    ls_obj-index = 2.
    APPEND ls_obj TO lt_obj.

    zcl_abapgit_ortec_pack_dec=>persist_objects(
      iv_repo_key   = mc_repo
      iv_pack_id    = mc_pack
      iv_session_id = mc_sess
      iv_skip_count = 1
      it_objects    = lt_obj ).

    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_obj_store=>exists(
      iv_repo_key = mc_repo iv_sha1 = zcl_abapgit_hash=>sha1_blob( '31' ) ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists(
      iv_repo_key = mc_repo iv_sha1 = zcl_abapgit_hash=>sha1_blob( '32' ) ) ).
  ENDMETHOD.

  METHOD resume_rehydrates_checkpoint.
    DATA lv_pack TYPE xstring.
    DATA lv_off1 TYPE i.
    DATA lv_off2 TYPE i.
    DATA lv_off3 TYPE i.
    DATA lv_off4 TYPE i.
    DATA ls_raw  TYPE zaog_raw_pack.
    DATA lt_idx  TYPE STANDARD TABLE OF zaog_pack_idx WITH DEFAULT KEY.
    DATA lt_objs TYPE STANDARD TABLE OF zaog_obj_store WITH DEFAULT KEY.
    DATA lt_res  TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_t0   TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_t1   TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_t2   TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_t3   TYPE zif_abapgit_git_definitions=>ty_sha1.

    delta_pack( IMPORTING ev_pack = lv_pack ev_off1 = lv_off1 ev_off2 = lv_off2
                          ev_off3 = lv_off3 ev_off4 = lv_off4 ).

    " crash state: raw pack, session after 3 objects, their temp rows ('P')
    ls_raw-repo_key = mc_repo.
    ls_raw-pack_id  = mc_pack.
    ls_raw-raw_data = lv_pack.
    INSERT zaog_raw_pack FROM ls_raw.
    insert_session( iv_obj_done = 3 iv_curr_offset = lv_off4 ).

    lv_t0 = |{ mc_pack }00000000|.
    lv_t1 = |{ mc_pack }00000001|.
    lv_t2 = |{ mc_pack }00000002|.
    lv_t3 = |{ mc_pack }00000003|.
    lt_idx = VALUE #( repo_key = mc_repo pack_id = mc_pack dec_status = 'P'
      ( obj_index = 0 obj_sha1 = lv_t0 obj_type = 'blob' pack_offset = 0 ) " temp row lost: skipped
      ( obj_index = 1 obj_sha1 = lv_t1 obj_type = 'blob' pack_offset = lv_off1 )
      ( obj_index = 2 obj_sha1 = lv_t2 obj_type = 'ofs_d' pack_offset = lv_off2 )
      ( obj_index = 3 obj_sha1 = lv_t3 obj_type = 'ref_d' pack_offset = lv_off3
        delta_base = zcl_abapgit_hash=>sha1_blob( '41414141' ) ) ).
    INSERT zaog_pack_idx FROM TABLE lt_idx.
    lt_objs = VALUE #( repo_key = mc_repo pack_id = mc_pack status = 'P'
      ( obj_sha1 = lv_t1 obj_type = 'blob' obj_data = '41414141' )
      ( obj_sha1 = lv_t2 obj_type = 'ofs_d' obj_data = '040590040121' )
      ( obj_sha1 = lv_t3 obj_type = 'ref_d' obj_data = '04059004013F' ) ).
    INSERT zaog_obj_store FROM TABLE lt_objs.
    COMMIT WORK.

    lt_res = zcl_abapgit_ortec_pack_dec=>resume_decode( mc_repo ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_res ) exp = 4 ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists(
      iv_repo_key = mc_repo iv_sha1 = zcl_abapgit_hash=>sha1_blob( '4141414121' ) ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists(
      iv_repo_key = mc_repo iv_sha1 = zcl_abapgit_hash=>sha1_blob( '414141413F' ) ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists(
      iv_repo_key = mc_repo iv_sha1 = zcl_abapgit_hash=>sha1_blob( '42424242' ) ) ).
  ENDMETHOD.

  METHOD resume_raw_pack_lost.
    DATA lt_res  TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_sess TYPE zaog_fetch_sess.

    insert_session( iv_obj_done = 2 iv_curr_offset = 0 ).
    COMMIT WORK.
    lt_res = zcl_abapgit_ortec_pack_dec=>resume_decode( mc_repo ).
    cl_abap_unit_assert=>assert_initial( lt_res ).
    SELECT SINGLE * FROM zaog_fetch_sess INTO ls_sess WHERE session_id = mc_sess.
    cl_abap_unit_assert=>assert_equals( act = ls_sess-status exp = 'F' ).

    " same with the caller holding the lock
    DELETE FROM zaog_fetch_sess WHERE repo_key = mc_repo.
    insert_session( iv_obj_done = 2 iv_curr_offset = 0 ).
    COMMIT WORK.
    lt_res = zcl_abapgit_ortec_pack_dec=>resume_decode( iv_repo_key = mc_repo iv_lock_held = abap_true ).
    cl_abap_unit_assert=>assert_initial( lt_res ).
    SELECT SINGLE * FROM zaog_fetch_sess INTO ls_sess WHERE session_id = mc_sess.
    cl_abap_unit_assert=>assert_equals( act = ls_sess-status exp = 'F' ).
  ENDMETHOD.

  METHOD resume_lock_held_no_session.
    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_pack_dec=>resume_decode( iv_repo_key = mc_repo iv_lock_held = abap_true ) ).
  ENDMETHOD.

  METHOD resume_bad_checkpoint_raises.
    DATA lv_pack TYPE xstring.
    DATA ls_raw  TYPE zaog_raw_pack.

    delta_pack( IMPORTING ev_pack = lv_pack ).
    ls_raw-repo_key = mc_repo.
    ls_raw-pack_id  = mc_pack.
    ls_raw-raw_data = lv_pack.
    INSERT zaog_raw_pack FROM ls_raw.
    insert_session( iv_obj_done = 0 iv_curr_offset = 100000 ).
    COMMIT WORK.

    TRY.
        zcl_abapgit_ortec_pack_dec=>resume_decode( mc_repo ).
        cl_abap_unit_assert=>fail( 'checkpoint behind the pack end must raise' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.

    TRY.
        zcl_abapgit_ortec_pack_dec=>resume_decode( iv_repo_key = mc_repo iv_lock_held = abap_true ).
        cl_abap_unit_assert=>fail( 'checkpoint behind the pack end must raise (lock held)' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD header_errors_clean_up.
    DATA lv_body TYPE xstring.
    DATA lv_pack TYPE xstring.
    DATA lv_hdr  TYPE x LENGTH 1 VALUE '31'.
    DATA lv_bad  TYPE x LENGTH 4 VALUE 'FFFF0000'.

    assert_decode_raises( iv_pack = '5041434B00000002' iv_msg = 'short pack' ).
    assert_decode_raises( iv_pack = '4E4F5045000000020000000100000000000000000000000000000000'
                          iv_msg  = 'bad magic' ).
    assert_decode_raises( iv_pack = '5041434B000000030000000100000000000000000000000000000000'
                          iv_msg  = 'bad version' ).

    " a blob entry whose stream does not start with a zlib header
    CONCATENATE lv_hdr lv_bad INTO lv_body IN BYTE MODE.
    lv_pack = finish_pack( iv_count = 1 iv_body = lv_body ).
    assert_decode_raises( iv_pack = lv_pack iv_msg = 'bad zlib header' ).
  ENDMETHOD.

  METHOD commits_only.
    DATA lv_body   TYPE xstring.
    DATA lv_pack   TYPE xstring.
    DATA ls_commit TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lt_nodes  TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA lv_tree   TYPE xstring.
    DATA lt_res    TYPE zif_abapgit_definitions=>ty_objects_tt.

    lv_tree = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    ls_commit-tree      = zcl_abapgit_hash=>sha1_tree( lv_tree ).
    ls_commit-author    = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body      = 'commits only'.

    add_entry( EXPORTING iv_type = c_bits-commit iv_payload = zcl_abapgit_git_pack=>encode_commit( ls_commit )
               CHANGING cv_body = lv_body ).
    add_entry( EXPORTING iv_type = c_bits-tree iv_payload = lv_tree CHANGING cv_body = lv_body ).
    add_entry( EXPORTING iv_type = c_bits-blob iv_payload = '41414141' CHANGING cv_body = lv_body ).
    add_entry( EXPORTING iv_type    = c_bits-ref_d
                         iv_prefix  = raw_sha1( zcl_abapgit_hash=>sha1_blob( '41414141' ) )
                         iv_payload = '040590040121'
               CHANGING  cv_body    = lv_body ).
    lv_pack = finish_pack( iv_count = 4 iv_body = lv_body ).

    lt_res = zcl_abapgit_ortec_pack_dec=>decode_commits_only( lv_pack ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_res ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lt_res[ 1 ]-type exp = zif_abapgit_git_definitions=>c_type-commit ).
  ENDMETHOD.

  METHOD commits_only_errors.
    DATA lv_body TYPE xstring.
    DATA lv_pack TYPE xstring.
    DATA lv_hdr  TYPE x LENGTH 1 VALUE '31'.
    DATA lv_bad  TYPE x LENGTH 4 VALUE 'FFFF0000'.
    DATA lt_bad  TYPE STANDARD TABLE OF xstring WITH DEFAULT KEY.
    DATA lv_data TYPE xstring.

    CONCATENATE lv_hdr lv_bad INTO lv_body IN BYTE MODE.
    lv_pack = finish_pack( iv_count = 1 iv_body = lv_body ).
    APPEND '5041434B0000' TO lt_bad.
    APPEND '4E4F5045000000020000000100' TO lt_bad.
    APPEND '5041434B000000030000000100' TO lt_bad.
    APPEND lv_pack TO lt_bad.

    LOOP AT lt_bad INTO lv_data.
      TRY.
          zcl_abapgit_ortec_pack_dec=>decode_commits_only( lv_data ).
          cl_abap_unit_assert=>fail( |case { sy-tabix } must raise| ).
        CATCH zcx_abapgit_exception ##NO_HANDLER.
      ENDTRY.
    ENDLOOP.
  ENDMETHOD.

  METHOD type_bits.
    DATA lv_x TYPE x LENGTH 1.

    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_pack_dec=>get_type( '1F' )
                                        exp = zif_abapgit_git_definitions=>c_type-commit ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_pack_dec=>get_type( '20' )
                                        exp = zif_abapgit_git_definitions=>c_type-tree ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_pack_dec=>get_type( 'B0' )
                                        exp = zif_abapgit_git_definitions=>c_type-blob ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_pack_dec=>get_type( '40' )
                                        exp = zif_abapgit_git_definitions=>c_type-tag ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_pack_dec=>get_type( '60' )
                                        exp = zcl_abapgit_ortec_delta=>c_type_ofs_d ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_pack_dec=>get_type( '70' )
                                        exp = zif_abapgit_git_definitions=>c_type-ref_d ).
    lv_x = '50'.
    TRY.
        zcl_abapgit_ortec_pack_dec=>get_type( lv_x ).
        cl_abap_unit_assert=>fail( 'type 5 is reserved' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD length_varint.
    DATA lv_data TYPE xstring.
    DATA lv_len  TYPE i.

    lv_data = '35AA'.
    zcl_abapgit_ortec_pack_dec=>get_length( IMPORTING ev_length = lv_len CHANGING cv_data = lv_data ).
    cl_abap_unit_assert=>assert_equals( act = lv_len exp = 5 ).
    cl_abap_unit_assert=>assert_equals( act = lv_data exp = 'AA' msg = 'one byte consumed' ).

    " 1 + 10 * 16
    lv_data = '910A'.
    zcl_abapgit_ortec_pack_dec=>get_length( IMPORTING ev_length = lv_len CHANGING cv_data = lv_data ).
    cl_abap_unit_assert=>assert_equals( act = lv_len exp = 161 ).

    " 1 + 127 * 16 + 1 * 2048
    lv_data = 'F1FF01'.
    zcl_abapgit_ortec_pack_dec=>get_length( IMPORTING ev_length = lv_len CHANGING cv_data = lv_data ).
    cl_abap_unit_assert=>assert_equals( act = lv_len exp = 4081 ).

    " continuation bit set but no more data
    lv_data = '91'.
    zcl_abapgit_ortec_pack_dec=>get_length( IMPORTING ev_length = lv_len CHANGING cv_data = lv_data ).
    cl_abap_unit_assert=>assert_equals( act = lv_len exp = 1 ).
  ENDMETHOD.

  METHOD zlib_checksum_position.
    DATA lv_plain  TYPE xstring.
    DATA lv_stream TYPE xstring.
    DATA lv_adler  TYPE zif_abapgit_git_definitions=>ty_adler32.
    DATA lv_data   TYPE xstring.
    DATA lv_out    TYPE xstring.
    DATA lv_junk   TYPE x LENGTH 1 VALUE 'EE'.
    DATA lv_adler_x TYPE xstring.

    lv_plain = '48656C6C6F'.
    lv_adler = zcl_abapgit_hash=>adler32( lv_plain ).
    lv_adler_x = lv_adler.
    lv_stream = stored_deflate( lv_plain ).

    CONCATENATE lv_stream lv_adler INTO lv_data IN BYTE MODE.
    zcl_abapgit_ortec_pack_dec=>zlib_decompress( CHANGING cv_data = lv_data cv_decompressed = lv_out ).
    cl_abap_unit_assert=>assert_equals( act = lv_out exp = lv_plain ).

    lv_adler_x = lv_data.
    cl_abap_unit_assert=>assert_equals( act = xstrlen( lv_adler_x ) exp = 4 msg = 'cursor at the checksum' ).

    " one stray byte before the checksum is skipped
    CONCATENATE lv_stream lv_junk lv_adler INTO lv_data IN BYTE MODE.
    zcl_abapgit_ortec_pack_dec=>zlib_decompress( CHANGING cv_data = lv_data cv_decompressed = lv_out ).
    cl_abap_unit_assert=>assert_equals( act = lv_out exp = lv_plain ).

    CONCATENATE lv_stream lv_junk lv_junk lv_junk lv_adler INTO lv_data IN BYTE MODE.
    TRY.
        zcl_abapgit_ortec_pack_dec=>zlib_decompress( CHANGING cv_data = lv_data cv_decompressed = lv_out ).
        cl_abap_unit_assert=>fail( 'checksum three bytes away must raise' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD lock_invalid_and_foreign.
    DATA lv_lock TYPE zcl_abapgit_ortec_pack_dec=>ty_session_id.

    TRY.
        zcl_abapgit_ortec_pack_dec=>acquire_repo_lock( iv_repo_key = mc_repo iv_max_attempts = 0 ).
        cl_abap_unit_assert=>fail( 'zero attempts must raise' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.

    " a non-cumulative X lock blocks the E lock even for the same owner
    lv_lock = mc_repo.
    CALL FUNCTION 'ENQUEUE_EZAOG_REPO_LOCK'
      EXPORTING
        mode_zaog_fetch_sess = 'X'
        session_id           = lv_lock
        _scope               = '2'
      EXCEPTIONS
        OTHERS               = 1.
    cl_abap_unit_assert=>assert_subrc( msg = 'test lock not set' ).
    TRY.
        zcl_abapgit_ortec_pack_dec=>acquire_repo_lock(
          iv_repo_key     = mc_repo
          iv_max_attempts = 1
          iv_base_wait_ms = 0 ).
        cl_abap_unit_assert=>fail( 'a held lock must time out' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
    CALL FUNCTION 'DEQUEUE_EZAOG_REPO_LOCK'
      EXPORTING
        mode_zaog_fetch_sess = 'X'
        session_id           = lv_lock
        _scope               = '2'.

    zcl_abapgit_ortec_pack_dec=>release_repo_lock( space ).
  ENDMETHOD.

  METHOD bad_nlen_uses_abap_inflate.
    DATA lv_plain  TYPE xstring.
    DATA lv_stream TYPE xstring.
    DATA lv_adler  TYPE zif_abapgit_git_definitions=>ty_adler32.
    DATA lv_input  TYPE xstring.
    DATA lv_out    TYPE xstring.
    DATA lv_len    TYPE i.
    DATA lv_next   TYPE x LENGTH 2 VALUE 'FFFF'.
    DATA lv_head   TYPE x LENGTH 5 VALUE '0105000000'.

    lv_plain = '48656C6C6F'.
    lv_adler = zcl_abapgit_hash=>adler32( lv_plain ).
    " final stored block, LEN 5, NLEN 0000 instead of FFFA
    CONCATENATE lv_head lv_plain INTO lv_stream IN BYTE MODE.
    CONCATENATE lv_stream lv_adler lv_next INTO lv_input IN BYTE MODE.

    zcl_abapgit_ortec_pack_dec=>stream_decompress(
      EXPORTING
        iv_data           = lv_input
        iv_expected_len   = xstrlen( lv_plain )
      IMPORTING
        ev_decompressed   = lv_out
        ev_compressed_len = lv_len ).
    cl_abap_unit_assert=>assert_equals( act = lv_out exp = lv_plain ).
    cl_abap_unit_assert=>assert_equals( act = lv_len exp = xstrlen( lv_stream ) ).
  ENDMETHOD.

  METHOD resume_checkpoint_no_rows.
    DATA lv_pack TYPE xstring.
    DATA lv_off4 TYPE i.
    DATA ls_raw  TYPE zaog_raw_pack.
    DATA lt_res  TYPE zif_abapgit_definitions=>ty_objects_tt.

    delta_pack( IMPORTING ev_pack = lv_pack ev_off4 = lv_off4 ).
    ls_raw-repo_key = mc_repo.
    ls_raw-pack_id  = mc_pack.
    ls_raw-raw_data = lv_pack.
    INSERT zaog_raw_pack FROM ls_raw.
    insert_session( iv_obj_done = 3 iv_curr_offset = lv_off4 ).
    COMMIT WORK.

    lt_res = zcl_abapgit_ortec_pack_dec=>resume_decode( mc_repo ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_res ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lt_res[ 1 ]-sha1 exp = zcl_abapgit_hash=>sha1_blob( '42424242' ) ).
  ENDMETHOD.

  METHOD legacy_decode_paths.
    DATA lv_body TYPE xstring.
    DATA lt_res  TYPE zif_abapgit_definitions=>ty_objects_tt.

    zcl_abapgit_ortec_pack_dec=>gv_opt6_stream_decompress = abap_false.
    zcl_abapgit_ortec_pack_dec=>gv_opt1_kernel_adler_scan = abap_false.
    " every object passes the timeout check; TH_REDISPATCH itself stays off in tests
    zcl_abapgit_ortec_pack_dec=>gv_redispatch_interval_s = 0.
    zcl_abapgit_ortec_git_switch=>set_avoid_timeout_active( abap_false ).

    add_entry( EXPORTING iv_type = c_bits-blob iv_payload = '41414141' CHANGING cv_body = lv_body ).
    add_entry( EXPORTING iv_type    = c_bits-blob
                         iv_payload = '42424242'
                         iv_deflate = stored_deflate( '42424242' )
               CHANGING  cv_body    = lv_body ).
    add_entry( EXPORTING iv_type    = c_bits-blob
                         iv_payload = '43434343'
                         iv_zlib    = '7801'
               CHANGING  cv_body    = lv_body ).

    lt_res = zcl_abapgit_ortec_pack_dec=>decode_and_persist(
      iv_data     = finish_pack( iv_count = 3 iv_body = lv_body )
      iv_repo_key = mc_repo ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_res ) exp = 3 ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists(
      iv_repo_key = mc_repo iv_sha1 = zcl_abapgit_hash=>sha1_blob( '41414141' ) ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists(
      iv_repo_key = mc_repo iv_sha1 = zcl_abapgit_hash=>sha1_blob( '42424242' ) ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists(
      iv_repo_key = mc_repo iv_sha1 = zcl_abapgit_hash=>sha1_blob( '43434343' ) ) ).
  ENDMETHOD.

  METHOD legacy_adler_scan_paths.
    DATA lv_body TYPE xstring.
    DATA lt_res  TYPE zif_abapgit_definitions=>ty_objects_tt.

    zcl_abapgit_ortec_pack_dec=>gv_opt6_stream_decompress = abap_false.
    zcl_abapgit_ortec_pack_dec=>gv_opt1_kernel_adler_scan = abap_true.

    add_entry( EXPORTING iv_type    = c_bits-blob
                         iv_payload = '42424242'
                         iv_deflate = stored_deflate( '42424242' )
               CHANGING  cv_body    = lv_body ).
    add_entry( EXPORTING iv_type    = c_bits-blob
                         iv_payload = '43434343'
                         iv_zlib    = '7801'
               CHANGING  cv_body    = lv_body ).

    lt_res = zcl_abapgit_ortec_pack_dec=>decode_and_persist(
      iv_data     = finish_pack( iv_count = 2 iv_body = lv_body )
      iv_repo_key = mc_repo ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_res ) exp = 2 ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists(
      iv_repo_key = mc_repo iv_sha1 = zcl_abapgit_hash=>sha1_blob( '42424242' ) ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists(
      iv_repo_key = mc_repo iv_sha1 = zcl_abapgit_hash=>sha1_blob( '43434343' ) ) ).
  ENDMETHOD.

  METHOD legacy_scan_miss_raises.
    DATA lv_body TYPE xstring.

    zcl_abapgit_ortec_pack_dec=>gv_opt6_stream_decompress = abap_false.
    zcl_abapgit_ortec_pack_dec=>gv_opt1_kernel_adler_scan = abap_true.

    add_entry( EXPORTING iv_type    = c_bits-blob
                         iv_payload = '42424242'
                         iv_deflate = stored_deflate( '42424242' )
                         iv_adler   = '00000000'
               CHANGING  cv_body    = lv_body ).
    assert_decode_raises( iv_pack = finish_pack( iv_count = 1 iv_body = lv_body )
                          iv_msg  = 'foreign 789C stream with a wrong checksum' ).

    CLEAR lv_body.
    add_entry( EXPORTING iv_type    = c_bits-blob
                         iv_payload = '43434343'
                         iv_zlib    = '7801'
                         iv_adler   = '00000000'
               CHANGING  cv_body    = lv_body ).
    assert_decode_raises( iv_pack = finish_pack( iv_count = 1 iv_body = lv_body )
                          iv_msg  = '7801 stream with a wrong checksum' ).
  ENDMETHOD.

  METHOD legacy_length_mismatch.
    DATA lv_body TYPE xstring.

    zcl_abapgit_ortec_pack_dec=>gv_opt6_stream_decompress = abap_false.
    zcl_abapgit_ortec_pack_dec=>gv_opt1_kernel_adler_scan = abap_false.

    add_entry( EXPORTING iv_type = c_bits-blob iv_payload = '41414141' iv_size = 5
               CHANGING  cv_body = lv_body ).
    assert_decode_raises( iv_pack = finish_pack( iv_count = 1 iv_body = lv_body )
                          iv_msg  = '789C size mismatch' ).

    zcl_abapgit_ortec_pack_dec=>gv_opt1_kernel_adler_scan = abap_true.
    CLEAR lv_body.
    add_entry( EXPORTING iv_type = c_bits-blob iv_payload = '43434343' iv_zlib = '7801' iv_size = 5
               CHANGING  cv_body = lv_body ).
    assert_decode_raises( iv_pack = finish_pack( iv_count = 1 iv_body = lv_body )
                          iv_msg  = '7801 size mismatch' ).
  ENDMETHOD.

  METHOD commits_only_needs_opt6.
    zcl_abapgit_ortec_pack_dec=>gv_opt6_stream_decompress = abap_false.
    TRY.
        zcl_abapgit_ortec_pack_dec=>decode_commits_only( finish_pack( iv_count = 0 iv_body = VALUE #( ) ) ).
        cl_abap_unit_assert=>fail( 'decode_commits_only without opt6 must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( ) exp = '*opt6*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD uuid_failure_cleans_up.
    DATA lv_pack  TYPE xstring.
    DATA lv_count TYPE i.

    zcl_abapgit_ortec_pack_dec=>gv_test_fail_uuid = abap_true.
    delta_pack( IMPORTING ev_pack = lv_pack ).
    assert_decode_raises( iv_pack = lv_pack iv_msg = 'pack UUID failure' ).
    SELECT COUNT(*) FROM zaog_fetch_sess INTO lv_count WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0 msg = 'no session was created' ).
    SELECT COUNT(*) FROM zaog_pack_meta INTO lv_count WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0 ).
  ENDMETHOD.

  METHOD store_idx_failure_ignored.
    DATA lv_pack  TYPE xstring.
    DATA lt_res   TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_obj   TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_count TYPE i.

    zcl_abapgit_ortec_pack_dec=>gv_test_fail_store_idx = abap_true.

    " raw decode, index flushed (and failing) after every object
    delta_pack( IMPORTING ev_pack = lv_pack ).
    lt_res = zcl_abapgit_ortec_pack_dec=>decode_and_persist(
      iv_data            = lv_pack
      iv_repo_key        = mc_repo
      iv_commit_interval = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_res ) exp = 4 ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists(
      iv_repo_key = mc_repo iv_sha1 = zcl_abapgit_hash=>sha1_blob( '4141414121' ) ) ).

    " pre-decoded objects: periodic and final index flush both fail
    lt_obj = VALUE #( ( type = zif_abapgit_git_definitions=>c_type-blob data = '31' index = 1
                        sha1 = zcl_abapgit_hash=>sha1_blob( '31' ) )
                      ( type = zif_abapgit_git_definitions=>c_type-blob data = '32' index = 2
                        sha1 = zcl_abapgit_hash=>sha1_blob( '32' ) ) ).
    zcl_abapgit_ortec_pack_dec=>persist_objects(
      iv_repo_key        = mc_repo
      iv_pack_id         = mc_pack
      iv_session_id      = mc_sess
      iv_commit_interval = 1
      it_objects         = lt_obj ).
    zcl_abapgit_ortec_pack_dec=>persist_objects(
      iv_repo_key   = mc_repo
      iv_pack_id    = mc_pack
      iv_session_id = mc_sess
      it_objects    = lt_obj ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists(
      iv_repo_key = mc_repo iv_sha1 = zcl_abapgit_hash=>sha1_blob( '32' ) ) ).
    SELECT COUNT(*) FROM zaog_pack_idx INTO lv_count WHERE repo_key = mc_repo AND pack_id = mc_pack.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0 msg = 'index writes were suppressed' ).
  ENDMETHOD.

  METHOD lock_wait_capped.
    DATA lv_lock TYPE zcl_abapgit_ortec_pack_dec=>ty_session_id.

    lv_lock = mc_repo.
    CALL FUNCTION 'ENQUEUE_EZAOG_REPO_LOCK'
      EXPORTING
        mode_zaog_fetch_sess = 'X'
        session_id           = lv_lock
        _scope               = '2'
      EXCEPTIONS
        OTHERS               = 1.
    cl_abap_unit_assert=>assert_subrc( msg = 'test lock not set' ).
    TRY.
        " 3000 ms base wait is capped to 2 s for the single attempt
        zcl_abapgit_ortec_pack_dec=>acquire_repo_lock(
          iv_repo_key     = mc_repo
          iv_max_attempts = 1
          iv_base_wait_ms = 3000 ).
        cl_abap_unit_assert=>fail( 'a held lock must time out' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
    CALL FUNCTION 'DEQUEUE_EZAOG_REPO_LOCK'
      EXPORTING
        mode_zaog_fetch_sess = 'X'
        session_id           = lv_lock
        _scope               = '2'.
  ENDMETHOD.

  METHOD zlib_empty_input_raises.
    DATA lv_data TYPE xstring.
    DATA lv_out  TYPE xstring.

    TRY.
        zcl_abapgit_ortec_pack_dec=>zlib_decompress( CHANGING cv_data = lv_data cv_decompressed = lv_out ).
        cl_abap_unit_assert=>fail( 'empty input must raise' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD zlib_end_too_short.
    DATA lv_input TYPE xstring.
    DATA lv_empty TYPE xstring.

    lv_input = '0300'.
    cl_abap_unit_assert=>assert_equals(
      exp = -1
      act = zcl_abapgit_ortec_pack_dec=>find_zlib_end( iv_data         = lv_input
                                                       iv_decompressed = lv_empty ) ).
  ENDMETHOD.

  METHOD kernel_min_input_slice.
    DATA lv_plain      TYPE xstring.
    DATA lv_compressed TYPE xstring.
    DATA lv_adler      TYPE zif_abapgit_git_definitions=>ty_adler32.
    DATA lv_pad        TYPE xstring.
    DATA lv_input      TYPE xstring.
    DATA lv_out        TYPE xstring.
    DATA lv_len        TYPE i.

    lv_plain = zcl_abapgit_convert=>string_to_xstring_utf8( repeat( val = `A` occ = 2000 ) ).
    cl_abap_gzip=>compress_binary( EXPORTING raw_in = lv_plain IMPORTING gzip_out = lv_compressed ).
    lv_adler = zcl_abapgit_hash=>adler32( lv_plain ).
    lv_pad = zcl_abapgit_convert=>string_to_xstring_utf8( repeat( val = `Z` occ = 300 ) ).
    CONCATENATE lv_compressed lv_adler lv_pad INTO lv_input IN BYTE MODE.

    " a negative expected length makes the computed slice smaller than 256 bytes
    zcl_abapgit_ortec_pack_dec=>stream_decompress_kernel(
      EXPORTING
        iv_data           = lv_input
        iv_expected_len   = -4000
      IMPORTING
        ev_decompressed   = lv_out
        ev_compressed_len = lv_len ).
    cl_abap_unit_assert=>assert_equals( act = lv_out exp = lv_plain ).
    cl_abap_unit_assert=>assert_equals( act = lv_len exp = xstrlen( lv_compressed ) ).
  ENDMETHOD.

ENDCLASS.
