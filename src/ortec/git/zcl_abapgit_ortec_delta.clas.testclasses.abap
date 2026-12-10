CLASS zcl_abapgit_ortec_delta DEFINITION LOCAL FRIENDS ltcl_delta.
CLASS ltcl_delta_units DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_delta DEFINITION LOCAL FRIENDS ltcl_delta_units.

CLASS ltcl_delta DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.
  PRIVATE SECTION.
    CONSTANTS mc_repo TYPE c LENGTH 12 VALUE 'ZAOGT_D1DLT'.

    "! ABAP SQL test double of ZAOG_OBJ_STORE: the live object store is never read or written
    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.

    "! Package D1: two REF_DELTA rows declaring the SAME external base must
    "! trigger exactly one bulk-loaded object, not two.
    METHODS bulk_base_dedups_sha1s FOR TESTING RAISING cx_static_check.
    "! Package D1: three distinct external bases must still be resolved in
    "! exactly one bulk_resolve_external_bases/get_objects call.
    METHODS bulk_base_one_call_only FOR TESTING RAISING cx_static_check.
    "! Package D1: every merged external base must receive its own unique
    "! ct_objects index - no shared/defaulted index = 0 collision.
    METHODS bulk_base_unique_index FOR TESTING RAISING cx_static_check.
    "! Package D1: a declared external base that does not exist anywhere
    "! (neither in-pack nor in the object store) must raise.
    METHODS bulk_base_missing_raises FOR TESTING RAISING cx_static_check.
    "! Package D1: a "base" that is itself still an unresolved delta type
    "! (ref_d/ofs_d) must be rejected, never silently accepted as a base.
    METHODS bulk_base_wrong_type_raises FOR TESTING RAISING cx_static_check.
    "! Package D1: a stored row whose data does not hash to its own key
    "! (corruption) must be rejected by bulk_resolve_external_bases's
    "! mandatory hash-verification step.
    METHODS bulk_base_corrupt_hash_raises FOR TESTING RAISING cx_static_check.
    "! Package D1 end-to-end: two REF_DELTA entries sharing one external
    "! base must both resolve correctly against that single loaded base.
    METHODS shared_base_two_deltas FOR TESTING RAISING cx_static_check.
    "! Package D1 end-to-end: a pack mixing an in-pack OFS_DELTA chain with
    "! an external REF_DELTA base must resolve both correctly in one pass.
    METHODS mixed_ref_ofs_chain_ok FOR TESTING RAISING cx_static_check.
    "! Package D1 performance contract: resolve_all with external bases
    "! present must never fall back to resolve_one's on-demand per-object
    "! thin fetch - phase 1.5's bulk load must resolve them all up front.
    METHODS no_sql_in_pack_phase FOR TESTING RAISING cx_static_check.
    "! Package D1 acceptance: two REF_DELTA entries declaring the identical
    "! IN-PACK base SHA1 (not an external base - phase 1 alone must resolve
    "! this, no bulk load involved) must both resolve correctly against
    "! that single shared base - the non-unique "sha" secondary key lookup
    "! in resolve_one must not pick the wrong row or double-count the base.
    METHODS duplicate_declared_sha_ok FOR TESTING RAISING cx_static_check.
    "! Package D1 acceptance: a REF_DELTA whose declared base is genuinely
    "! missing everywhere (not in-pack, not in the object store) must raise
    "! via the FULL resolve_all path - phase 1's sweeps converge with no
    "! progress, phase 1.5's bulk load then raises - not just via a direct
    "! unit call to bulk_resolve_external_bases (see bulk_base_missing_raises).
    METHODS exhausted_recovery_raises FOR TESTING RAISING cx_static_check.
    "! Package D1 acceptance: extends the legacy chain_onto_later_unresolved
    "! shape (a 3-link A->B->C in-pack chain) to the new phase 1.5 path - the
    "! chain's terminal base is now genuinely EXTERNAL, and each successive
    "! link is an OFS_DELTA physically later in the pack. Proves the OFS
    "! branch's recursive resolve_one call correctly terminates through a
    "! phase-1.5-merged external result, not just an in-pack plain object.
    METHODS base_later_in_pack_order FOR TESTING RAISING cx_static_check.
ENDCLASS.

CLASS ltcl_delta IMPLEMENTATION.

  METHOD class_setup.
    gi_environment = cl_osql_test_environment=>create( VALUE #( ( 'ZAOG_OBJ_STORE' ) ) ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    gi_environment->clear_doubles( ).
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
    zcl_abapgit_ortec_delta=>gv_bulk_load_calls = 0.
    zcl_abapgit_ortec_delta=>gv_thin_fetch_calls = 0.
  ENDMETHOD.

  METHOD bulk_base_dedups_sha1s.
    DATA lt_sha1s   TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_base_sha TYPE zif_abapgit_git_definitions=>ty_sha1.

    lv_base_sha = zcl_abapgit_hash=>sha1_blob( '41414141' ). " "AAAA"
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_base_sha iv_type = 'blob' iv_data = '41414141' ).

    APPEND lv_base_sha TO lt_sha1s.
    APPEND lv_base_sha TO lt_sha1s.

    lt_objects = zcl_abapgit_ortec_delta=>bulk_resolve_external_bases(
      iv_repo_key = mc_repo
      it_sha1s    = lt_sha1s ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = 1
      msg = 'A duplicate requested SHA1 must be deduplicated into one loaded object' ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_delta=>gv_bulk_load_calls exp = 1 ).
  ENDMETHOD.

  METHOD bulk_base_one_call_only.
    DATA lt_sha1s   TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_sha1    TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_data    TYPE xstring.

    DATA(lt_sources) = VALUE string_table( ( `41414141` ) ( `42424242` ) ( `43434343` ) ).
    LOOP AT lt_sources INTO DATA(lv_hex).
      lv_data = lv_hex.
      lv_sha1 = zcl_abapgit_hash=>sha1_blob( lv_data ).
      zcl_abapgit_ortec_obj_store=>store_object(
        iv_repo_key = mc_repo iv_sha1 = lv_sha1 iv_type = 'blob' iv_data = lv_data ).
      APPEND lv_sha1 TO lt_sha1s.
    ENDLOOP.

    lt_objects = zcl_abapgit_ortec_delta=>bulk_resolve_external_bases(
      iv_repo_key = mc_repo
      it_sha1s    = lt_sha1s ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = 3 ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_delta=>gv_bulk_load_calls exp = 1
      msg = 'Three distinct external bases must still cost exactly one bulk call' ).
  ENDMETHOD.

  METHOD bulk_base_unique_index.
    DATA lt_objects    TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object     LIKE LINE OF lt_objects.
    DATA lt_offset_map TYPE zcl_abapgit_ortec_delta=>ty_offset_map_tt.
    DATA lt_ofs_meta   TYPE zcl_abapgit_ortec_delta=>ty_ofs_meta_tt.
    DATA lv_base1_sha  TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_base2_sha  TYPE zif_abapgit_git_definitions=>ty_sha1.

    lv_base1_sha = zcl_abapgit_hash=>sha1_blob( '41414141' ). " "AAAA"
    lv_base2_sha = zcl_abapgit_hash=>sha1_blob( '42424242' ). " "BBBB"
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_base1_sha iv_type = 'blob' iv_data = '41414141' ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_base2_sha iv_type = 'blob' iv_data = '42424242' ).

    CLEAR ls_object.
    ls_object-type  = zif_abapgit_git_definitions=>c_type-ref_d.
    ls_object-sha1  = lv_base1_sha.
    ls_object-data  = '040590040121'.
    ls_object-index = 1.
    APPEND ls_object TO lt_objects.
    INSERT VALUE #( pack_offset = 0 obj_index = 1 ) INTO TABLE lt_offset_map.

    CLEAR ls_object.
    ls_object-type  = zif_abapgit_git_definitions=>c_type-ref_d.
    ls_object-sha1  = lv_base2_sha.
    ls_object-data  = '040590040121'.
    ls_object-index = 2.
    APPEND ls_object TO lt_objects.
    INSERT VALUE #( pack_offset = 10 obj_index = 2 ) INTO TABLE lt_offset_map.

    zcl_abapgit_ortec_delta=>resolve_all(
      EXPORTING
        it_offset_map = lt_offset_map
        it_ofs_meta   = lt_ofs_meta
        iv_repo_key   = mc_repo
      CHANGING
        ct_objects    = lt_objects ).

    DATA lt_merged_indexes TYPE HASHED TABLE OF i WITH UNIQUE KEY table_line.
    LOOP AT lt_objects INTO ls_object WHERE index > 2.
      cl_abap_unit_assert=>assert_true(
        act = xsdbool( NOT line_exists( lt_merged_indexes[ table_line = ls_object-index ] ) )
        msg = 'Every merged external base must have a distinct index - no shared/defaulted index' ).
      INSERT ls_object-index INTO TABLE lt_merged_indexes.
    ENDLOOP.
    cl_abap_unit_assert=>assert_equals( act = lines( lt_merged_indexes ) exp = 2 ).

    READ TABLE lt_objects INTO ls_object WITH KEY index = 1.
    cl_abap_unit_assert=>assert_equals( act = ls_object-data exp = '4141414121'
      msg = 'The first delta must resolve against its own base "AAAA", not the second' ).
    READ TABLE lt_objects INTO ls_object WITH KEY index = 2.
    cl_abap_unit_assert=>assert_equals( act = ls_object-data exp = '4242424221'
      msg = 'The second delta must resolve against its own base "BBBB", not the first' ).
  ENDMETHOD.

  METHOD bulk_base_missing_raises.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    APPEND 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb' TO lt_sha1s.

    TRY.
        zcl_abapgit_ortec_delta=>bulk_resolve_external_bases(
          iv_repo_key = mc_repo
          it_sha1s    = lt_sha1s ).
        cl_abap_unit_assert=>fail( 'A genuinely missing external base must raise' ).
      CATCH zcx_abapgit_exception.
    ENDTRY.
  ENDMETHOD.

  METHOD bulk_base_wrong_type_raises.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lv_sha1  TYPE zif_abapgit_git_definitions=>ty_sha1.

    " A row stored under a still-unresolved delta type can never be a valid
    " base - simulates a corrupted/incompletely-decoded object store row.
    lv_sha1 = 'cccccccccccccccccccccccccccccccccccccccc'.
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_sha1
      iv_type     = zif_abapgit_git_definitions=>c_type-ref_d
      iv_data     = '0102030405' ).
    APPEND lv_sha1 TO lt_sha1s.

    TRY.
        zcl_abapgit_ortec_delta=>bulk_resolve_external_bases(
          iv_repo_key = mc_repo
          it_sha1s    = lt_sha1s ).
        cl_abap_unit_assert=>fail( 'A base row that is itself an unresolved delta type must raise' ).
      CATCH zcx_abapgit_exception.
    ENDTRY.
  ENDMETHOD.

  METHOD bulk_base_corrupt_hash_raises.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lv_sha1  TYPE zif_abapgit_git_definitions=>ty_sha1.

    " Store real blob data under a SHA1 key that does NOT match its own
    " content - simulates on-disk/table corruption.
    lv_sha1 = 'dddddddddddddddddddddddddddddddddddddddd'.
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_sha1
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = '41414141' ). " "AAAA" does not hash to lv_sha1
    APPEND lv_sha1 TO lt_sha1s.

    TRY.
        zcl_abapgit_ortec_delta=>bulk_resolve_external_bases(
          iv_repo_key = mc_repo
          it_sha1s    = lt_sha1s ).
        cl_abap_unit_assert=>fail( 'A base whose data does not hash to its own key must raise' ).
      CATCH zcx_abapgit_exception.
    ENDTRY.
  ENDMETHOD.

  METHOD shared_base_two_deltas.
    DATA lt_objects    TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object     LIKE LINE OF lt_objects.
    DATA lt_offset_map TYPE zcl_abapgit_ortec_delta=>ty_offset_map_tt.
    DATA lt_ofs_meta   TYPE zcl_abapgit_ortec_delta=>ty_ofs_meta_tt.
    DATA lv_base_sha   TYPE zif_abapgit_git_definitions=>ty_sha1.

    lv_base_sha = zcl_abapgit_hash=>sha1_blob( '48656C6C6F' ). " "Hello"
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_base_sha iv_type = 'blob' iv_data = '48656C6C6F' ).

    " Both deltas declare the SAME external base and apply the same
    " "Hello" -> "Hello!" transform.
    CLEAR ls_object.
    ls_object-type  = zif_abapgit_git_definitions=>c_type-ref_d.
    ls_object-sha1  = lv_base_sha.
    ls_object-data  = '050690050121'.
    ls_object-index = 1.
    APPEND ls_object TO lt_objects.
    INSERT VALUE #( pack_offset = 0 obj_index = 1 ) INTO TABLE lt_offset_map.

    CLEAR ls_object.
    ls_object-type  = zif_abapgit_git_definitions=>c_type-ref_d.
    ls_object-sha1  = lv_base_sha.
    ls_object-data  = '050690050121'.
    ls_object-index = 2.
    APPEND ls_object TO lt_objects.
    INSERT VALUE #( pack_offset = 10 obj_index = 2 ) INTO TABLE lt_offset_map.

    zcl_abapgit_ortec_delta=>resolve_all(
      EXPORTING
        it_offset_map = lt_offset_map
        it_ofs_meta   = lt_ofs_meta
        iv_repo_key   = mc_repo
      CHANGING
        ct_objects    = lt_objects ).

    READ TABLE lt_objects INTO ls_object WITH KEY index = 1.
    cl_abap_unit_assert=>assert_equals( act = ls_object-data exp = '48656C6C6F21' ).
    READ TABLE lt_objects INTO ls_object WITH KEY index = 2.
    cl_abap_unit_assert=>assert_equals( act = ls_object-data exp = '48656C6C6F21' ).

    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_delta=>gv_bulk_load_calls exp = 1
      msg = 'Two deltas sharing one external base must still cost exactly one bulk call' ).
  ENDMETHOD.

  METHOD mixed_ref_ofs_chain_ok.
    DATA lt_objects    TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object     LIKE LINE OF lt_objects.
    DATA lt_offset_map TYPE zcl_abapgit_ortec_delta=>ty_offset_map_tt.
    DATA lt_ofs_meta   TYPE zcl_abapgit_ortec_delta=>ty_ofs_meta_tt.
    DATA lv_base_sha   TYPE zif_abapgit_git_definitions=>ty_sha1.

    " External base "Hello" (loaded via phase 1.5).
    lv_base_sha = zcl_abapgit_hash=>sha1_blob( '48656C6C6F' ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_base_sha iv_type = 'blob' iv_data = '48656C6C6F' ).

    " Object 1: REF_DELTA against the external base -> "Hello!".
    CLEAR ls_object.
    ls_object-type  = zif_abapgit_git_definitions=>c_type-ref_d.
    ls_object-sha1  = lv_base_sha.
    ls_object-data  = '050690050121'.
    ls_object-index = 1.
    APPEND ls_object TO lt_objects.
    INSERT VALUE #( pack_offset = 0 obj_index = 1 ) INTO TABLE lt_offset_map.

    " Object 2: in-pack OFS_DELTA chained onto object 1 -> "Hello!!".
    CLEAR ls_object.
    ls_object-type  = zcl_abapgit_ortec_delta=>c_type_ofs_d.
    ls_object-data  = '060790060121'.
    ls_object-index = 2.
    APPEND ls_object TO lt_objects.
    INSERT VALUE #( pack_offset = 20 obj_index = 2 ) INTO TABLE lt_offset_map.
    INSERT VALUE #( obj_index = 2 base_offset = 0 ) INTO TABLE lt_ofs_meta.

    zcl_abapgit_ortec_delta=>resolve_all(
      EXPORTING
        it_offset_map = lt_offset_map
        it_ofs_meta   = lt_ofs_meta
        iv_repo_key   = mc_repo
      CHANGING
        ct_objects    = lt_objects ).

    READ TABLE lt_objects INTO ls_object WITH KEY index = 1.
    cl_abap_unit_assert=>assert_equals( act = ls_object-data exp = '48656C6C6F21'
      msg = 'The externally-based REF_DELTA must resolve to "Hello!"' ).
    READ TABLE lt_objects INTO ls_object WITH KEY index = 2.
    cl_abap_unit_assert=>assert_equals( act = ls_object-data exp = '48656C6C6F2121'
      msg = 'The in-pack OFS_DELTA chained onto the external-based delta must resolve to "Hello!!"' ).
  ENDMETHOD.

  METHOD no_sql_in_pack_phase.
    DATA lt_objects    TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object     LIKE LINE OF lt_objects.
    DATA lt_offset_map TYPE zcl_abapgit_ortec_delta=>ty_offset_map_tt.
    DATA lt_ofs_meta   TYPE zcl_abapgit_ortec_delta=>ty_ofs_meta_tt.
    DATA lv_base_sha   TYPE zif_abapgit_git_definitions=>ty_sha1.

    lv_base_sha = zcl_abapgit_hash=>sha1_blob( '48656C6C6F' ). " "Hello"
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_base_sha iv_type = 'blob' iv_data = '48656C6C6F' ).

    CLEAR ls_object.
    ls_object-type  = zif_abapgit_git_definitions=>c_type-ref_d.
    ls_object-sha1  = lv_base_sha.
    ls_object-data  = '050690050121'.
    ls_object-index = 1.
    APPEND ls_object TO lt_objects.
    INSERT VALUE #( pack_offset = 0 obj_index = 1 ) INTO TABLE lt_offset_map.

    zcl_abapgit_ortec_delta=>resolve_all(
      EXPORTING
        it_offset_map = lt_offset_map
        it_ofs_meta   = lt_ofs_meta
        iv_repo_key   = mc_repo
      CHANGING
        ct_objects    = lt_objects ).

    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_delta=>gv_bulk_load_calls exp = 1
      msg = 'External base loading must go through exactly one bulk call' ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_delta=>gv_thin_fetch_calls exp = 0
      msg = 'Phase 1.5''s bulk load must resolve every external base up front - resolve_one''s ' &&
            'on-demand per-object thin-fetch fallback must never be reached' ).
  ENDMETHOD.

  METHOD duplicate_declared_sha_ok.
    DATA lt_objects    TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object     LIKE LINE OF lt_objects.
    DATA lt_offset_map TYPE zcl_abapgit_ortec_delta=>ty_offset_map_tt.
    DATA lt_ofs_meta   TYPE zcl_abapgit_ortec_delta=>ty_ofs_meta_tt.
    DATA lv_hi_sha     TYPE zif_abapgit_git_definitions=>ty_sha1.

    lv_hi_sha = zcl_abapgit_hash=>sha1_blob( '4869' ). " "Hi"

    " Object 1: REF_DELTA declaring lv_hi_sha as its base.
    CLEAR ls_object.
    ls_object-type  = zif_abapgit_git_definitions=>c_type-ref_d.
    ls_object-sha1  = lv_hi_sha.
    ls_object-data  = '020390020121'.
    ls_object-index = 1.
    APPEND ls_object TO lt_objects.
    INSERT VALUE #( pack_offset = 0 obj_index = 1 ) INTO TABLE lt_offset_map.

    " Object 2: a SECOND, independent REF_DELTA declaring the IDENTICAL
    " base SHA1 as object 1 - not an external base, resolvable purely
    " in-pack once object 3 (the real base) is reached.
    CLEAR ls_object.
    ls_object-type  = zif_abapgit_git_definitions=>c_type-ref_d.
    ls_object-sha1  = lv_hi_sha.
    ls_object-data  = '020390020121'.
    ls_object-index = 2.
    APPEND ls_object TO lt_objects.
    INSERT VALUE #( pack_offset = 10 obj_index = 2 ) INTO TABLE lt_offset_map.

    " Object 3: the real, already-resolved base "Hi", shared by both deltas.
    CLEAR ls_object.
    ls_object-type  = zif_abapgit_git_definitions=>c_type-blob.
    ls_object-data  = '4869'.
    ls_object-sha1  = lv_hi_sha.
    ls_object-index = 3.
    APPEND ls_object TO lt_objects.
    INSERT VALUE #( pack_offset = 20 obj_index = 3 ) INTO TABLE lt_offset_map.

    zcl_abapgit_ortec_delta=>resolve_all(
      EXPORTING
        it_offset_map = lt_offset_map
        it_ofs_meta   = lt_ofs_meta
        iv_repo_key   = mc_repo
      CHANGING
        ct_objects    = lt_objects ).

    READ TABLE lt_objects INTO ls_object WITH KEY index = 1.
    cl_abap_unit_assert=>assert_equals( act = ls_object-data exp = '486921'
      msg = 'The first delta must resolve against the shared in-pack base "Hi"' ).
    READ TABLE lt_objects INTO ls_object WITH KEY index = 2.
    cl_abap_unit_assert=>assert_equals( act = ls_object-data exp = '486921'
      msg = 'The second delta declaring the identical base SHA1 must resolve correctly too' ).

    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_delta=>gv_bulk_load_calls exp = 0
      msg = 'A base resolvable purely in-pack must never trigger an external bulk load' ).
  ENDMETHOD.

  METHOD exhausted_recovery_raises.
    DATA lt_objects    TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object     LIKE LINE OF lt_objects.
    DATA lt_offset_map TYPE zcl_abapgit_ortec_delta=>ty_offset_map_tt.
    DATA lt_ofs_meta   TYPE zcl_abapgit_ortec_delta=>ty_ofs_meta_tt.
    DATA lv_caught     TYPE abap_bool.

    " REF_DELTA declaring a base that exists NOWHERE - not in-pack, never
    " stored. Phase 1's sweeps converge with zero progress (no in-pack
    " candidate), then phase 1.5's bulk load must raise.
    CLEAR ls_object.
    ls_object-type  = zif_abapgit_git_definitions=>c_type-ref_d.
    ls_object-sha1  = 'ffffffffffffffffffffffffffffffffffffffff'.
    ls_object-data  = '020390020121'.
    ls_object-index = 1.
    APPEND ls_object TO lt_objects.
    INSERT VALUE #( pack_offset = 0 obj_index = 1 ) INTO TABLE lt_offset_map.

    lv_caught = abap_false.
    TRY.
        zcl_abapgit_ortec_delta=>resolve_all(
          EXPORTING
            it_offset_map = lt_offset_map
            it_ofs_meta   = lt_ofs_meta
            iv_repo_key   = mc_repo
          CHANGING
            ct_objects    = lt_objects ).
      CATCH zcx_abapgit_exception.
        lv_caught = abap_true.
    ENDTRY.

    cl_abap_unit_assert=>assert_true( act = lv_caught
      msg = 'resolve_all must raise once sweeps are exhausted and the declared base is ' &&
            'genuinely missing everywhere - not silently leave the delta unresolved' ).
  ENDMETHOD.

  METHOD base_later_in_pack_order.
    " Extends the legacy chain_onto_later_unresolved shape (a 3-link A->B->C
    " in-pack chain, each link one further step "later in the pack") to
    " phase 1.5: the chain's terminal base is now genuinely EXTERNAL instead
    " of in-pack, and each successive link is an OFS_DELTA physically later
    " in the pack (OFS's format-guaranteed backward offset makes REF_DELTA's
    " "unresolved sibling" ambiguity moot here - resolve_one's OFS branch
    " recursively resolves its base on demand, so this specifically proves
    " that recursion correctly terminates at a phase-1.5-merged external
    " result, not just at an already in-pack plain object).
    DATA lt_objects    TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object     LIKE LINE OF lt_objects.
    DATA lt_offset_map TYPE zcl_abapgit_ortec_delta=>ty_offset_map_tt.
    DATA lt_ofs_meta   TYPE zcl_abapgit_ortec_delta=>ty_ofs_meta_tt.
    DATA lv_x_sha      TYPE zif_abapgit_git_definitions=>ty_sha1.

    " X = "Hi" (2 bytes) - a genuinely EXTERNAL base, resolvable only via
    " phase 1.5's bulk load, never present in this pack.
    lv_x_sha = zcl_abapgit_hash=>sha1_blob( '4869' ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_x_sha iv_type = 'blob' iv_data = '4869' ).

    " Object 1: REF_DELTA against the external base X -> "Hi!" (3 bytes).
    CLEAR ls_object.
    ls_object-type  = zif_abapgit_git_definitions=>c_type-ref_d.
    ls_object-sha1  = lv_x_sha.
    ls_object-data  = '020390020121'.
    ls_object-index = 1.
    APPEND ls_object TO lt_objects.
    INSERT VALUE #( pack_offset = 0 obj_index = 1 ) INTO TABLE lt_offset_map.

    " Object 2: OFS_DELTA physically later, chained onto object 1
    " -> "Hi!!" (4 bytes).
    CLEAR ls_object.
    ls_object-type  = zcl_abapgit_ortec_delta=>c_type_ofs_d.
    ls_object-data  = '030490030121'.
    ls_object-index = 2.
    APPEND ls_object TO lt_objects.
    INSERT VALUE #( pack_offset = 20 obj_index = 2 ) INTO TABLE lt_offset_map.
    INSERT VALUE #( obj_index = 2 base_offset = 0 ) INTO TABLE lt_ofs_meta.

    " Object 3: OFS_DELTA physically even later, chained onto object 2
    " -> "Hi!!!" (5 bytes). A third, deeper "later in pack order" step
    " beyond mixed_ref_ofs_chain_ok's single-link extension.
    CLEAR ls_object.
    ls_object-type  = zcl_abapgit_ortec_delta=>c_type_ofs_d.
    ls_object-data  = '040590040121'.
    ls_object-index = 3.
    APPEND ls_object TO lt_objects.
    INSERT VALUE #( pack_offset = 40 obj_index = 3 ) INTO TABLE lt_offset_map.
    INSERT VALUE #( obj_index = 3 base_offset = 20 ) INTO TABLE lt_ofs_meta.

    zcl_abapgit_ortec_delta=>resolve_all(
      EXPORTING
        it_offset_map = lt_offset_map
        it_ofs_meta   = lt_ofs_meta
        iv_repo_key   = mc_repo
      CHANGING
        ct_objects    = lt_objects ).

    READ TABLE lt_objects INTO ls_object WITH KEY index = 1.
    cl_abap_unit_assert=>assert_equals( act = ls_object-data exp = '486921'
      msg = 'The externally-based REF_DELTA must resolve to "Hi!"' ).
    READ TABLE lt_objects INTO ls_object WITH KEY index = 2.
    cl_abap_unit_assert=>assert_equals( act = ls_object-data exp = '48692121'
      msg = 'The first OFS_DELTA chained onto it must resolve to "Hi!!"' ).
    READ TABLE lt_objects INTO ls_object WITH KEY index = 3.
    cl_abap_unit_assert=>assert_equals( act = ls_object-data exp = '4869212121'
      msg = 'The second, deeper OFS_DELTA link must resolve to "Hi!!!" - proving the ' &&
            'recursive OFS resolution chain terminates correctly through a phase-1.5-' &&
            'merged external result, not just an in-pack plain object' ).

    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_delta=>gv_bulk_load_calls exp = 1
      msg = 'The single external base X must be loaded via exactly one bulk call' ).
  ENDMETHOD.

ENDCLASS.


"! Byte-level units (get_offset, apply, skip_size_header) and the error
"! paths of resolve_all/resolve_one. Object-store rows only in an ABAP SQL
"! test double of ZAOG_OBJ_STORE, cleared before every test.
CLASS ltcl_delta_units DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.
  PRIVATE SECTION.
    CONSTANTS mc_repo TYPE c LENGTH 12 VALUE 'ZAOGT_D1DLU'.
    "! "Hello"
    CONSTANTS mc_hello TYPE xstring VALUE '48656C6C6F'.

    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.

    METHODS assert_apply_raises
      IMPORTING iv_delta TYPE xstring
                iv_msg   TYPE csequence.
    METHODS assert_resolve_raises
      IMPORTING it_objects    TYPE zif_abapgit_definitions=>ty_objects_tt
                it_offset_map TYPE zcl_abapgit_ortec_delta=>ty_offset_map_tt
                it_ofs_meta   TYPE zcl_abapgit_ortec_delta=>ty_ofs_meta_tt
                iv_pattern    TYPE csequence.
    METHODS blob_and_ofs
      IMPORTING iv_delta      TYPE xstring
      EXPORTING et_objects    TYPE zif_abapgit_definitions=>ty_objects_tt
                et_offset_map TYPE zcl_abapgit_ortec_delta=>ty_offset_map_tt
      RAISING   zcx_abapgit_exception.

    METHODS offset_single_byte FOR TESTING RAISING cx_static_check.
    METHODS offset_multi_byte FOR TESTING RAISING cx_static_check.
    METHODS offset_empty_raises FOR TESTING RAISING cx_static_check.
    METHODS offset_truncated_raises FOR TESTING RAISING cx_static_check.
    "! Copy instruction with every offset (4) and length (3) byte present.
    METHODS apply_copy_all_flags FOR TESTING RAISING cx_static_check.
    METHODS apply_multibyte_header FOR TESTING RAISING cx_static_check.
    "! A decoded copy length of 0 means 65536 (git delta format quirk).
    METHODS apply_zero_length_is_64k FOR TESTING RAISING cx_static_check.
    METHODS apply_copy_exceeds_base FOR TESTING RAISING cx_static_check.
    METHODS apply_truncated_copy_args FOR TESTING RAISING cx_static_check.
    METHODS apply_reserved_instruction FOR TESTING RAISING cx_static_check.
    METHODS apply_insert_exceeds_stream FOR TESTING RAISING cx_static_check.
    METHODS apply_truncated_header FOR TESTING RAISING cx_static_check.
    METHODS bulk_blank_sha1s_no_call FOR TESTING RAISING cx_static_check.
    METHODS ofs_missing_meta_raises FOR TESTING RAISING cx_static_check.
    METHODS ofs_negative_offset_raises FOR TESTING RAISING cx_static_check.
    METHODS ofs_unknown_offset_raises FOR TESTING RAISING cx_static_check.
    METHODS ofs_unknown_index_raises FOR TESTING RAISING cx_static_check.
    "! A chain longer than c_max_chain_depth raises instead of recursing on.
    METHODS chain_too_deep_raises FOR TESTING RAISING cx_static_check.
    "! An apply failure is re-raised with base/delta/depth diagnostics.
    METHODS apply_error_adds_context FOR TESTING RAISING cx_static_check.
    METHODS resolve_one_bad_tabix FOR TESTING RAISING cx_static_check.
    "! The defensive per-object thin fetch (dead in resolve_all's normal
    "! path) loads the base from the object store and resolves the delta.
    METHODS thin_fetch_resolves FOR TESTING RAISING cx_static_check.
    METHODS thin_fetch_missing_raises FOR TESTING RAISING cx_static_check.
    METHODS apply_header_only_is_empty FOR TESTING RAISING cx_static_check.
    METHODS resolve_all_empty_noop FOR TESTING RAISING cx_static_check.
    "! In an in-pack-only sweep, a base row that is not registered in the
    "! index side table is treated as "not yet resolvable" (no fetch, no raise).
    METHODS sweep_unindexed_base_waits FOR TESTING RAISING cx_static_check.
    "! A REF_DELTA without a declared base SHA1 skips the bulk load (blank
    "! SHA1s are ignored) and fails in the final pass instead.
    METHODS blank_base_sha1_raises FOR TESTING RAISING cx_static_check.
    "! The defensive identity check fires when the side index points the
    "! found base at a row with a different SHA1.
    METHODS ref_identity_mismatch_raises FOR TESTING RAISING cx_static_check.
    "! An OFS base whose side-index tabix is outside ct_objects raises.
    METHODS ofs_base_tabix_out_of_range FOR TESTING RAISING cx_static_check.
    "! In an in-pack-only sweep, an OFS delta whose base is a not yet
    "! resolvable REF_DELTA stays unresolved (no raise).
    METHODS ofs_on_open_ref_waits FOR TESTING RAISING cx_static_check.
ENDCLASS.

CLASS ltcl_delta_units IMPLEMENTATION.

  METHOD class_setup.
    gi_environment = cl_osql_test_environment=>create( VALUE #( ( 'ZAOG_OBJ_STORE' ) ) ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    gi_environment->clear_doubles( ).
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
    zcl_abapgit_ortec_delta=>gv_bulk_load_calls = 0.
    zcl_abapgit_ortec_delta=>gv_thin_fetch_calls = 0.
  ENDMETHOD.

  METHOD assert_apply_raises.
    TRY.
        zcl_abapgit_ortec_delta=>apply( iv_base = mc_hello iv_delta = iv_delta ).
        cl_abap_unit_assert=>fail( |Must raise: { iv_msg }| ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD assert_resolve_raises.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    lt_objects = it_objects.
    TRY.
        zcl_abapgit_ortec_delta=>resolve_all(
          EXPORTING
            it_offset_map = it_offset_map
            it_ofs_meta   = it_ofs_meta
            iv_repo_key   = mc_repo
          CHANGING
            ct_objects    = lt_objects ).
        cl_abap_unit_assert=>fail( |Must raise { iv_pattern }| ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( )
          exp = iv_pattern ).
    ENDTRY.
  ENDMETHOD.

  METHOD blob_and_ofs.
    " Object 1: plain blob "Hello" at offset 0; object 2: OFS delta at offset 10.
    CLEAR: et_objects, et_offset_map.
    APPEND VALUE #( type  = zif_abapgit_git_definitions=>c_type-blob
                    sha1  = zcl_abapgit_hash=>sha1_blob( mc_hello )
                    data  = mc_hello
                    index = 1 ) TO et_objects.
    APPEND VALUE #( type  = zcl_abapgit_ortec_delta=>c_type_ofs_d
                    data  = iv_delta
                    index = 2 ) TO et_objects.
    INSERT VALUE #( pack_offset = 0 obj_index = 1 ) INTO TABLE et_offset_map.
    INSERT VALUE #( pack_offset = 10 obj_index = 2 ) INTO TABLE et_offset_map.
  ENDMETHOD.

  METHOD offset_single_byte.
    DATA lv_data TYPE xstring VALUE '0507'.
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_delta=>get_offset( CHANGING cv_data = lv_data )
      exp = 5 ).
    cl_abap_unit_assert=>assert_equals( act = lv_data exp = '07'
      msg = 'Only the varint byte must be consumed' ).
  ENDMETHOD.

  METHOD offset_multi_byte.
    DATA lv_data TYPE xstring.

    " ((0x01 + 1) << 7) | 0x00 = 256
    lv_data = '8100'.
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_delta=>get_offset( CHANGING cv_data = lv_data )
      exp = 256 ).
    cl_abap_unit_assert=>assert_initial( lv_data ).

    " ((0x7F + 1) << 7) | 0x7F = 16511
    lv_data = 'FF7F'.
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_delta=>get_offset( CHANGING cv_data = lv_data )
      exp = 16511 ).
  ENDMETHOD.

  METHOD offset_empty_raises.
    DATA lv_data TYPE xstring.
    TRY.
        zcl_abapgit_ortec_delta=>get_offset( CHANGING cv_data = lv_data ).
        cl_abap_unit_assert=>fail( 'Empty input must raise' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD offset_truncated_raises.
    DATA lv_data TYPE xstring VALUE '81'.
    TRY.
        zcl_abapgit_ortec_delta=>get_offset( CHANGING cv_data = lv_data ).
        cl_abap_unit_assert=>fail( 'A continuation byte without follow-up must raise' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.

    " Too many continuation bytes overflow the integer offset
    lv_data = 'FFFFFFFFFF7F'.
    TRY.
        zcl_abapgit_ortec_delta=>get_offset( CHANGING cv_data = lv_data ).
        cl_abap_unit_assert=>fail( 'An overflowing varint must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( ) exp = '*decode error*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD apply_copy_all_flags.
    " Header 05/03, copy 0xFF: offset 01 00 00 00 = 1, length 03 00 00 = 3 -> "ell"
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_delta=>apply( iv_base = mc_hello iv_delta = '0503FF01000000030000' )
      exp = '656C6C' ).
  ENDMETHOD.

  METHOD apply_multibyte_header.
    " Base size as two-byte varint (85 01), then copy all + insert "!"
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_delta=>apply( iv_base = mc_hello iv_delta = '85010690050121' )
      exp = '48656C6C6F21' ).
  ENDMETHOD.

  METHOD apply_zero_length_is_64k.
    TRY.
        zcl_abapgit_ortec_delta=>apply( iv_base = mc_hello iv_delta = '050580' ).
        cl_abap_unit_assert=>fail( 'Length 0 = 65536 must exceed a 5 byte base' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( )
          exp = '*length 65536*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD apply_copy_exceeds_base.
    " offset 4 + length 5 > 5
    assert_apply_raises( iv_delta = '0505910405'
                         iv_msg   = 'copy beyond base' ).
    " Highest offset byte FF: FF * 16777216 overflows the integer offset
    assert_apply_raises( iv_delta = '050588FF'
                         iv_msg   = 'copy offset overflow' ).
  ENDMETHOD.

  METHOD apply_truncated_copy_args.
    DATA lv_delta TYPE xstring.
    DATA lv_instr TYPE x LENGTH 1.

    " Each copy flag bit announces one more argument byte that is missing.
    DATA(lt_instr) = VALUE string_table( ( `81` ) ( `82` ) ( `84` ) ( `88` ) ( `90` ) ( `A0` ) ( `C0` ) ).
    LOOP AT lt_instr INTO DATA(lv_hex).
      lv_instr = lv_hex.
      lv_delta = '0505'.
      CONCATENATE lv_delta lv_instr INTO lv_delta IN BYTE MODE.
      assert_apply_raises( iv_delta = lv_delta
                           iv_msg   = |truncated copy { lv_hex }| ).
    ENDLOOP.
  ENDMETHOD.

  METHOD apply_reserved_instruction.
    assert_apply_raises( iv_delta = '050500'
                         iv_msg   = 'reserved 0x00' ).
  ENDMETHOD.

  METHOD apply_insert_exceeds_stream.
    assert_apply_raises( iv_delta = '05050541'
                         iv_msg   = 'insert of 5 bytes with 1 left' ).
  ENDMETHOD.

  METHOD apply_truncated_header.
    assert_apply_raises( iv_delta = VALUE #( )
                         iv_msg   = 'empty delta' ).
    assert_apply_raises( iv_delta = '85'
                         iv_msg   = 'base size varint cut' ).
    assert_apply_raises( iv_delta = '05'
                         iv_msg   = 'result size missing' ).
  ENDMETHOD.

  METHOD bulk_blank_sha1s_no_call.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    APPEND INITIAL LINE TO lt_sha1s.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_delta=>bulk_resolve_external_bases(
      iv_repo_key = mc_repo
      it_sha1s    = lt_sha1s ) ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_delta=>gv_bulk_load_calls exp = 0 ).
  ENDMETHOD.

  METHOD ofs_missing_meta_raises.
    blob_and_ofs( EXPORTING iv_delta      = '050690050121'
                  IMPORTING et_objects    = DATA(lt_objects)
                            et_offset_map = DATA(lt_offset_map) ).
    assert_resolve_raises( it_objects    = lt_objects
                           it_offset_map = lt_offset_map
                           it_ofs_meta   = VALUE #( )
                           iv_pattern    = '*no recorded base offset*' ).
  ENDMETHOD.

  METHOD ofs_negative_offset_raises.
    blob_and_ofs( EXPORTING iv_delta      = '050690050121'
                  IMPORTING et_objects    = DATA(lt_objects)
                            et_offset_map = DATA(lt_offset_map) ).
    assert_resolve_raises( it_objects    = lt_objects
                           it_offset_map = lt_offset_map
                           it_ofs_meta   = VALUE #( ( obj_index = 2 base_offset = -1 ) )
                           iv_pattern    = '*is negative*' ).
  ENDMETHOD.

  METHOD ofs_unknown_offset_raises.
    blob_and_ofs( EXPORTING iv_delta      = '050690050121'
                  IMPORTING et_objects    = DATA(lt_objects)
                            et_offset_map = DATA(lt_offset_map) ).
    assert_resolve_raises( it_objects    = lt_objects
                           it_offset_map = lt_offset_map
                           it_ofs_meta   = VALUE #( ( obj_index = 2 base_offset = 99 ) )
                           iv_pattern    = '*no object found at base offset 99*' ).
  ENDMETHOD.

  METHOD ofs_unknown_index_raises.
    blob_and_ofs( EXPORTING iv_delta      = '050690050121'
                  IMPORTING et_objects    = DATA(lt_objects)
                            et_offset_map = DATA(lt_offset_map) ).
    " Offset 30 maps to an object index that is not part of ct_objects.
    INSERT VALUE #( pack_offset = 30 obj_index = 7 ) INTO TABLE lt_offset_map.
    assert_resolve_raises( it_objects    = lt_objects
                           it_offset_map = lt_offset_map
                           it_ofs_meta   = VALUE #( ( obj_index = 2 base_offset = 30 ) )
                           iv_pattern    = '*object index 7 not found*' ).
  ENDMETHOD.

  METHOD chain_too_deep_raises.
    DATA lt_objects    TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_offset_map TYPE zcl_abapgit_ortec_delta=>ty_offset_map_tt.
    DATA lt_ofs_meta   TYPE zcl_abapgit_ortec_delta=>ty_ofs_meta_tt.
    DATA lv_count      TYPE i.

    " Objects 1..65 are OFS deltas, each based on the NEXT object, so the
    " first ascending sweep has to recurse 65 levels deep to reach the blob.
    lv_count = zcl_abapgit_ortec_delta=>c_max_chain_depth + 1.
    DO lv_count TIMES.
      APPEND VALUE #( type  = zcl_abapgit_ortec_delta=>c_type_ofs_d
                      data  = '050690050121'
                      index = sy-index ) TO lt_objects.
      INSERT VALUE #( pack_offset = ( sy-index - 1 ) * 10 obj_index = sy-index ) INTO TABLE lt_offset_map.
      INSERT VALUE #( obj_index = sy-index base_offset = sy-index * 10 ) INTO TABLE lt_ofs_meta.
    ENDDO.
    APPEND VALUE #( type  = zif_abapgit_git_definitions=>c_type-blob
                    sha1  = zcl_abapgit_hash=>sha1_blob( mc_hello )
                    data  = mc_hello
                    index = lv_count + 1 ) TO lt_objects.
    INSERT VALUE #( pack_offset = lv_count * 10 obj_index = lv_count + 1 ) INTO TABLE lt_offset_map.

    assert_resolve_raises( it_objects    = lt_objects
                           it_offset_map = lt_offset_map
                           it_ofs_meta   = lt_ofs_meta
                           iv_pattern    = '*exceeds maximum depth 64*' ).
  ENDMETHOD.

  METHOD apply_error_adds_context.
    blob_and_ofs( EXPORTING iv_delta      = '050500'
                  IMPORTING et_objects    = DATA(lt_objects)
                            et_offset_map = DATA(lt_offset_map) ).
    assert_resolve_raises( it_objects    = lt_objects
                           it_offset_map = lt_offset_map
                           it_ofs_meta   = VALUE #( ( obj_index = 2 base_offset = 0 ) )
                           iv_pattern    = 'Reserved delta instruction*depth 1' ).
  ENDMETHOD.

  METHOD resolve_one_bad_tabix.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_by_index TYPE zcl_abapgit_ortec_delta=>ty_tabix_by_index_tt.

    TRY.
        zcl_abapgit_ortec_delta=>resolve_one(
          EXPORTING
            iv_tabix      = 1
            iv_depth      = 1
            it_offset_map = VALUE #( )
            it_ofs_meta   = VALUE #( )
            iv_repo_key   = mc_repo
          CHANGING
            ct_objects        = lt_objects
            ct_tabix_by_index = lt_by_index ).
        cl_abap_unit_assert=>fail( 'Index out of range must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( )
          exp = '*out of range*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD thin_fetch_resolves.
    DATA lt_objects  TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_by_index TYPE zcl_abapgit_ortec_delta=>ty_tabix_by_index_tt.
    DATA lv_base_sha TYPE zif_abapgit_git_definitions=>ty_sha1.

    lv_base_sha = zcl_abapgit_hash=>sha1_blob( mc_hello ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_base_sha iv_type = 'blob' iv_data = mc_hello ).

    APPEND VALUE #( type  = zif_abapgit_git_definitions=>c_type-ref_d
                    sha1  = lv_base_sha
                    data  = '050690050121'
                    index = 1 ) TO lt_objects.
    INSERT VALUE #( obj_index = 1 tabix = 1 ) INTO TABLE lt_by_index.

    zcl_abapgit_ortec_delta=>resolve_one(
      EXPORTING
        iv_tabix      = 1
        iv_depth      = 1
        it_offset_map = VALUE #( )
        it_ofs_meta   = VALUE #( )
        iv_repo_key   = mc_repo
      CHANGING
        ct_objects        = lt_objects
        ct_tabix_by_index = lt_by_index ).

    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_delta=>gv_thin_fetch_calls exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = 2
      msg = 'The thin-fetched base is appended to ct_objects' ).
    cl_abap_unit_assert=>assert_equals( act = lt_objects[ 2 ]-index exp = 2
      msg = 'The thin-fetched base gets a fresh unique index' ).
    cl_abap_unit_assert=>assert_equals( act = lt_objects[ 1 ]-data exp = '48656C6C6F21' ).
    cl_abap_unit_assert=>assert_equals( act = lt_objects[ 1 ]-type exp = zif_abapgit_git_definitions=>c_type-blob ).
    cl_abap_unit_assert=>assert_true( xsdbool( line_exists( lt_by_index[ obj_index = 2 ] ) ) ).
  ENDMETHOD.

  METHOD thin_fetch_missing_raises.
    DATA lt_objects  TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_by_index TYPE zcl_abapgit_ortec_delta=>ty_tabix_by_index_tt.

    APPEND VALUE #( type  = zif_abapgit_git_definitions=>c_type-ref_d
                    sha1  = 'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee'
                    data  = '050690050121'
                    index = 1 ) TO lt_objects.
    INSERT VALUE #( obj_index = 1 tabix = 1 ) INTO TABLE lt_by_index.

    TRY.
        zcl_abapgit_ortec_delta=>resolve_one(
          EXPORTING
            iv_tabix      = 1
            iv_depth      = 1
            it_offset_map = VALUE #( )
            it_ofs_meta   = VALUE #( )
            iv_repo_key   = mc_repo
          CHANGING
            ct_objects        = lt_objects
            ct_tabix_by_index = lt_by_index ).
        cl_abap_unit_assert=>fail( 'A base missing in pack and store must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( )
          exp = 'Delta base not found*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD apply_header_only_is_empty.
    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_delta=>apply( iv_base = mc_hello iv_delta = '0500' ) ).
    " Multi-byte result size varint, still no instructions.
    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_delta=>apply( iv_base = mc_hello iv_delta = '058501' ) ).
  ENDMETHOD.

  METHOD resolve_all_empty_noop.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    zcl_abapgit_ortec_delta=>resolve_all(
      EXPORTING
        it_offset_map = VALUE #( )
        it_ofs_meta   = VALUE #( )
        iv_repo_key   = mc_repo
      CHANGING
        ct_objects    = lt_objects ).

    cl_abap_unit_assert=>assert_initial( lt_objects ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_delta=>gv_bulk_load_calls exp = 0 ).
  ENDMETHOD.

  METHOD sweep_unindexed_base_waits.
    DATA lt_objects  TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_by_index TYPE zcl_abapgit_ortec_delta=>ty_tabix_by_index_tt.
    DATA lv_base_sha TYPE zif_abapgit_git_definitions=>ty_sha1.

    lv_base_sha = zcl_abapgit_hash=>sha1_blob( mc_hello ).
    APPEND VALUE #( type  = zif_abapgit_git_definitions=>c_type-ref_d
                    sha1  = lv_base_sha
                    data  = '050690050121'
                    index = 1 ) TO lt_objects.
    APPEND VALUE #( type  = zif_abapgit_git_definitions=>c_type-blob
                    sha1  = lv_base_sha
                    data  = mc_hello
                    index = 2 ) TO lt_objects.
    " Side index deliberately left without an entry for object 2.
    INSERT VALUE #( obj_index = 1 tabix = 1 ) INTO TABLE lt_by_index.

    zcl_abapgit_ortec_delta=>resolve_one(
      EXPORTING
        iv_tabix            = 1
        iv_depth            = 1
        it_offset_map       = VALUE #( )
        it_ofs_meta         = VALUE #( )
        iv_repo_key         = mc_repo
        iv_allow_thin_fetch = abap_false
      CHANGING
        ct_objects        = lt_objects
        ct_tabix_by_index = lt_by_index ).

    cl_abap_unit_assert=>assert_equals( act = lt_objects[ 1 ]-type exp = zif_abapgit_git_definitions=>c_type-ref_d
      msg = 'Entry must stay unresolved for a later sweep' ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_delta=>gv_thin_fetch_calls exp = 0 ).
  ENDMETHOD.

  METHOD blank_base_sha1_raises.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    APPEND VALUE #( type  = zif_abapgit_git_definitions=>c_type-ref_d
                    data  = '050690050121'
                    index = 1 ) TO lt_objects.

    assert_resolve_raises( it_objects    = lt_objects
                           it_offset_map = VALUE #( ( pack_offset = 0 obj_index = 1 ) )
                           it_ofs_meta   = VALUE #( )
                           iv_pattern    = 'Delta base not found*' ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_delta=>gv_bulk_load_calls exp = 0 ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_delta=>gv_thin_fetch_calls exp = 1 ).
  ENDMETHOD.

  METHOD ref_identity_mismatch_raises.
    DATA lt_objects  TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_by_index TYPE zcl_abapgit_ortec_delta=>ty_tabix_by_index_tt.
    DATA lv_base_sha TYPE zif_abapgit_git_definitions=>ty_sha1.

    lv_base_sha = zcl_abapgit_hash=>sha1_blob( mc_hello ).
    APPEND VALUE #( type  = zif_abapgit_git_definitions=>c_type-ref_d
                    sha1  = lv_base_sha
                    data  = '050690050121'
                    index = 1 ) TO lt_objects.
    APPEND VALUE #( type  = zif_abapgit_git_definitions=>c_type-blob
                    sha1  = lv_base_sha
                    data  = mc_hello
                    index = 2 ) TO lt_objects.
    APPEND VALUE #( type  = zif_abapgit_git_definitions=>c_type-blob
                    sha1  = 'dddddddddddddddddddddddddddddddddddddddd'
                    data  = mc_hello
                    index = 3 ) TO lt_objects.
    " Object 2 is found by SHA1, but its side-index entry points at row 3.
    INSERT VALUE #( obj_index = 1 tabix = 1 ) INTO TABLE lt_by_index.
    INSERT VALUE #( obj_index = 2 tabix = 3 ) INTO TABLE lt_by_index.

    TRY.
        zcl_abapgit_ortec_delta=>resolve_one(
          EXPORTING
            iv_tabix      = 1
            iv_depth      = 1
            it_offset_map = VALUE #( )
            it_ofs_meta   = VALUE #( )
            iv_repo_key   = mc_repo
          CHANGING
            ct_objects        = lt_objects
            ct_tabix_by_index = lt_by_index ).
        cl_abap_unit_assert=>fail( 'A base with a different identity must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( )
          exp = 'Delta base identity mismatch*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD ofs_base_tabix_out_of_range.
    DATA lt_by_index TYPE zcl_abapgit_ortec_delta=>ty_tabix_by_index_tt.

    blob_and_ofs( EXPORTING iv_delta      = '050690050121'
                  IMPORTING et_objects    = DATA(lt_objects)
                            et_offset_map = DATA(lt_offset_map) ).
    INSERT VALUE #( obj_index = 1 tabix = 9 ) INTO TABLE lt_by_index.
    INSERT VALUE #( obj_index = 2 tabix = 2 ) INTO TABLE lt_by_index.

    TRY.
        zcl_abapgit_ortec_delta=>resolve_one(
          EXPORTING
            iv_tabix      = 2
            iv_depth      = 1
            it_offset_map = lt_offset_map
            it_ofs_meta   = VALUE #( ( obj_index = 2 base_offset = 0 ) )
            iv_repo_key   = mc_repo
          CHANGING
            ct_objects        = lt_objects
            ct_tabix_by_index = lt_by_index ).
        cl_abap_unit_assert=>fail( 'A base row outside ct_objects must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( )
          exp = '*object index 1 not found*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD ofs_on_open_ref_waits.
    DATA lt_objects  TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_by_index TYPE zcl_abapgit_ortec_delta=>ty_tabix_by_index_tt.

    APPEND VALUE #( type  = zif_abapgit_git_definitions=>c_type-ref_d
                    sha1  = 'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee'
                    data  = '050690050121'
                    index = 1 ) TO lt_objects.
    APPEND VALUE #( type  = zcl_abapgit_ortec_delta=>c_type_ofs_d
                    data  = '050690050121'
                    index = 2 ) TO lt_objects.
    INSERT VALUE #( obj_index = 1 tabix = 1 ) INTO TABLE lt_by_index.
    INSERT VALUE #( obj_index = 2 tabix = 2 ) INTO TABLE lt_by_index.

    zcl_abapgit_ortec_delta=>resolve_one(
      EXPORTING
        iv_tabix            = 2
        iv_depth            = 1
        it_offset_map       = VALUE #( ( pack_offset = 0 obj_index = 1 ) ( pack_offset = 10 obj_index = 2 ) )
        it_ofs_meta         = VALUE #( ( obj_index = 2 base_offset = 0 ) )
        iv_repo_key         = mc_repo
        iv_allow_thin_fetch = abap_false
      CHANGING
        ct_objects        = lt_objects
        ct_tabix_by_index = lt_by_index ).

    cl_abap_unit_assert=>assert_equals( act = lt_objects[ 2 ]-type exp = zcl_abapgit_ortec_delta=>c_type_ofs_d
      msg = 'OFS entry must stay unresolved for a later sweep' ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_delta=>gv_thin_fetch_calls exp = 0 ).
  ENDMETHOD.

ENDCLASS.
