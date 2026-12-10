CLASS zcl_abapgit_ortec_walk_prep DEFINITION LOCAL FRIENDS ltcl_walk_prep.
CLASS ltcl_walk_prep_paths DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_walk_prep DEFINITION LOCAL FRIENDS ltcl_walk_prep_paths.

CLASS ltcl_walk_prep DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.
  PRIVATE SECTION.
    CONSTANTS mc_repo TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key VALUE 'ZAOG_TST_WP'.

    "! ABAP SQL test doubles: every read and write of the ZAOG tables goes to the doubles, never to the live DB
    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.
    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.

    METHODS build_blob
      IMPORTING iv_text       TYPE string
      RETURNING VALUE(rs_obj) TYPE zif_abapgit_definitions=>ty_object.

    METHODS build_tree
      IMPORTING it_nodes      TYPE zcl_abapgit_git_pack=>ty_nodes_tt
      RETURNING VALUE(rs_obj) TYPE zif_abapgit_definitions=>ty_object.

    METHODS store_obj
      IMPORTING iv_repo TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key
                is_obj  TYPE zif_abapgit_definitions=>ty_object.

    METHODS tree_from_store_and_nested FOR TESTING RAISING cx_static_check.
    METHODS sibling_frontier_trees     FOR TESTING RAISING cx_static_check.
    METHODS missing_tree_raises        FOR TESTING RAISING cx_static_check.
    METHODS wrong_type_tree_raises     FOR TESTING RAISING cx_static_check.
    METHODS it_objects_tree_added      FOR TESTING RAISING cx_static_check.
    METHODS duplicate_child_once       FOR TESTING RAISING cx_static_check.

    METHODS complete_graph_is_noop FOR TESTING RAISING cx_static_check.
    METHODS fetch_blobs_bulk_consumes FOR TESTING RAISING cx_static_check.
    METHODS bulk_drains_across_batches FOR TESTING RAISING cx_static_check.
    METHODS oversized_blob_single_batch FOR TESTING RAISING cx_static_check.

    METHODS fetch_window_progress FOR TESTING RAISING cx_static_check.
    METHODS duplicate_remaining_drained FOR TESTING RAISING cx_static_check.
ENDCLASS.

CLASS ltcl_walk_prep IMPLEMENTATION.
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

  METHOD fetch_window_progress.

    DATA lt_sha1s     TYPE
      zif_abapgit_git_definitions=>ty_sha1_tt.

    DATA lt_remaining TYPE
      zif_abapgit_git_definitions=>ty_sha1_tt.

    DATA lv_data TYPE xstring.

    DO 3 TIMES.

      lv_data =
        zcl_abapgit_convert=>string_to_xstring_utf8(
          |fetch-window-{ sy-index }| ).

      DATA(lv_sha1) =
        zcl_abapgit_hash=>sha1_blob( lv_data ).

      zcl_abapgit_ortec_obj_store=>store_object(
        iv_repo_key = mc_repo
        iv_sha1     = lv_sha1
        iv_type     =
          zif_abapgit_git_definitions=>c_type-blob
        iv_data     = lv_data ).

      APPEND lv_sha1 TO lt_sha1s.

    ENDDO.

    lt_remaining = lt_sha1s.

    DATA(lt_objects) =
      zcl_abapgit_ortec_walk_prep=>fetch_blobs_bulk(
        EXPORTING
          iv_repo_key = mc_repo
          it_sha1s    = lt_remaining
        CHANGING
          ct_remaining_sha1s = lt_remaining ).

    cl_abap_unit_assert=>assert_equals(
      act = lines( lt_objects )
      exp = 3 ).

    cl_abap_unit_assert=>assert_initial(
      act = lt_remaining ).

  ENDMETHOD.


  METHOD duplicate_remaining_drained.
    DATA lt_requested TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_remaining TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_data TYPE xstring.
    DATA lv_loaded_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1.

    lv_data = '4455504C4943415445'.
    lv_loaded_sha1 = zcl_abapgit_hash=>sha1_blob( lv_data ).

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_loaded_sha1
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_data ).

    APPEND lv_loaded_sha1 TO lt_requested.
    APPEND lv_loaded_sha1 TO lt_remaining.
    APPEND lv_loaded_sha1 TO lt_remaining.

    lt_objects = zcl_abapgit_ortec_walk_prep=>fetch_blobs_bulk(
      EXPORTING
        iv_repo_key = mc_repo
        it_sha1s    = lt_requested
      CHANGING
        ct_remaining_sha1s = lt_remaining ).

    cl_abap_unit_assert=>assert_equals(
      act = lines( lt_objects )
      exp = 1
      msg = 'The loaded blob is returned exactly once' ).

    cl_abap_unit_assert=>assert_initial(
      act = lt_remaining
      msg = 'Every duplicate occurrence is removed by the linear rebuild' ).
  ENDMETHOD.

  METHOD build_blob.
    DATA lv_data TYPE xstring.

    TRY.
        lv_data = zcl_abapgit_convert=>string_to_xstring_utf8( iv_text ).
        rs_obj-type = zif_abapgit_git_definitions=>c_type-blob.
        rs_obj-sha1 = zcl_abapgit_hash=>sha1_blob( lv_data ).
        rs_obj-data = lv_data.
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>fail( msg = lx_error->get_text( ) ).
    ENDTRY.
  ENDMETHOD.

  METHOD build_tree.
    DATA lv_data TYPE xstring.

    TRY.
        lv_data = zcl_abapgit_git_pack=>encode_tree( it_nodes ).
        rs_obj-type = zif_abapgit_git_definitions=>c_type-tree.
        rs_obj-sha1 = zcl_abapgit_hash=>sha1_tree( lv_data ).
        rs_obj-data = lv_data.
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>fail( msg = lx_error->get_text( ) ).
    ENDTRY.
  ENDMETHOD.

  METHOD store_obj.
    TRY.
        zcl_abapgit_ortec_obj_store=>store_object(
            iv_repo_key = iv_repo
            iv_sha1     = is_obj-sha1
            iv_type     = is_obj-type
            iv_data     = is_obj-data ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>fail( msg = lx_error->get_text( ) ).
    ENDTRY.
  ENDMETHOD.

  METHOD tree_from_store_and_nested.
    DATA ls_blob_obj   TYPE zif_abapgit_definitions=>ty_object.
    DATA ls_child_obj  TYPE zif_abapgit_definitions=>ty_object.
    DATA ls_root_obj   TYPE zif_abapgit_definitions=>ty_object.
    DATA lt_child_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA lt_root_nodes  TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_child_node  TYPE zcl_abapgit_git_pack=>ty_node.
    DATA ls_root_node   TYPE zcl_abapgit_git_pack=>ty_node.
    DATA lt_ct_objects  TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_tree_objs   TYPE zif_abapgit_definitions=>ty_objects_tt.

    ls_blob_obj = build_blob( 'child' ).
    store_obj( iv_repo = mc_repo is_obj = ls_blob_obj ).

    ls_child_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_child_node-name  = 'leaf.txt'.
    ls_child_node-sha1  = ls_blob_obj-sha1.
    APPEND ls_child_node TO lt_child_nodes.

    ls_child_obj = build_tree( lt_child_nodes ).
    store_obj( iv_repo = mc_repo is_obj = ls_child_obj ).

    ls_root_node-chmod = zif_abapgit_git_definitions=>c_chmod-dir.
    ls_root_node-name  = 'sub'.
    ls_root_node-sha1  = ls_child_obj-sha1.
    APPEND ls_root_node TO lt_root_nodes.

    ls_root_obj = build_tree( lt_root_nodes ).
    store_obj( iv_repo = mc_repo is_obj = ls_root_obj ).

    lt_tree_objs = zcl_abapgit_ortec_walk_prep=>warm_trees(
      EXPORTING
        iv_repo_key  = mc_repo
        iv_root_tree = ls_root_obj-sha1
        it_objects   = VALUE zif_abapgit_definitions=>ty_objects_tt( )
      CHANGING
        ct_objects   = lt_ct_objects ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_ct_objects ) exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_tree_objs ) exp = 2 ).
  ENDMETHOD.

  METHOD sibling_frontier_trees.
    DATA ls_first_obj   TYPE zif_abapgit_definitions=>ty_object.
    DATA ls_second_obj  TYPE zif_abapgit_definitions=>ty_object.
    DATA ls_root_obj    TYPE zif_abapgit_definitions=>ty_object.
    DATA lt_first_nodes  TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA lt_second_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA lt_root_nodes   TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node        TYPE zcl_abapgit_git_pack=>ty_node.
    DATA lt_ct_objects  TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_tree_objs   TYPE zif_abapgit_definitions=>ty_objects_tt.

    DATA ls_first_blob TYPE zif_abapgit_definitions=>ty_object.
    DATA ls_second_blob TYPE zif_abapgit_definitions=>ty_object.
    DATA lt_first_blob_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA lt_second_blob_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_first_blob_node TYPE zcl_abapgit_git_pack=>ty_node.
    DATA ls_second_blob_node TYPE zcl_abapgit_git_pack=>ty_node.

    ls_first_blob = build_blob( 'one' ).
    store_obj( iv_repo = mc_repo is_obj = ls_first_blob ).
    ls_first_blob_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_first_blob_node-name = 'one.txt'.
    ls_first_blob_node-sha1 = ls_first_blob-sha1.
    APPEND ls_first_blob_node TO lt_first_blob_nodes.

    ls_second_blob = build_blob( 'two' ).
    store_obj( iv_repo = mc_repo is_obj = ls_second_blob ).
    ls_second_blob_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_second_blob_node-name = 'two.txt'.
    ls_second_blob_node-sha1 = ls_second_blob-sha1.
    APPEND ls_second_blob_node TO lt_second_blob_nodes.

    ls_first_obj = build_tree( lt_first_blob_nodes ).
    store_obj( iv_repo = mc_repo is_obj = ls_first_obj ).
    ls_second_obj = build_tree( lt_second_blob_nodes ).
    store_obj( iv_repo = mc_repo is_obj = ls_second_obj ).

    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-dir.
    ls_node-name  = 'one'.
    ls_node-sha1  = ls_first_obj-sha1.
    APPEND ls_node TO lt_root_nodes.

    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-dir.
    ls_node-name  = 'two'.
    ls_node-sha1  = ls_second_obj-sha1.
    APPEND ls_node TO lt_root_nodes.

    ls_root_obj = build_tree( lt_root_nodes ).
    store_obj( iv_repo = mc_repo is_obj = ls_root_obj ).

    lt_tree_objs = zcl_abapgit_ortec_walk_prep=>warm_trees(
      EXPORTING
        iv_repo_key  = mc_repo
        iv_root_tree = ls_root_obj-sha1
        it_objects   = VALUE zif_abapgit_definitions=>ty_objects_tt( )
      CHANGING
        ct_objects   = lt_ct_objects ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_ct_objects ) exp = 3 ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_tree_objs ) exp = 3 ).
  ENDMETHOD.

  METHOD missing_tree_raises.
    DATA ls_root_obj   TYPE zif_abapgit_definitions=>ty_object.
    DATA lt_root_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node       TYPE zcl_abapgit_git_pack=>ty_node.
    DATA lv_ok         TYPE abap_bool.
    DATA lt_ct_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-dir.
    ls_node-name  = 'missing'.
    ls_node-sha1  = '1111111111111111111111111111111111111111'.
    APPEND ls_node TO lt_root_nodes.

    ls_root_obj = build_tree( lt_root_nodes ).
    store_obj( iv_repo = mc_repo is_obj = ls_root_obj ).

    TRY.
        zcl_abapgit_ortec_walk_prep=>warm_trees(
          EXPORTING
            iv_repo_key  = mc_repo
            iv_root_tree = ls_root_obj-sha1
            it_objects   = VALUE zif_abapgit_definitions=>ty_objects_tt( )
          CHANGING
            ct_objects   = lt_ct_objects ).
        lv_ok = abap_false.
      CATCH zcx_abapgit_ortec_git.
        lv_ok = abap_true.
    ENDTRY.

    cl_abap_unit_assert=>assert_equals( act = lv_ok exp = abap_true ).
  ENDMETHOD.

  METHOD wrong_type_tree_raises.
    DATA ls_blob_obj   TYPE zif_abapgit_definitions=>ty_object.
    DATA ls_root_obj   TYPE zif_abapgit_definitions=>ty_object.
    DATA lt_root_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node       TYPE zcl_abapgit_git_pack=>ty_node.
    DATA lv_ok         TYPE abap_bool.
    DATA lt_ct_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    ls_blob_obj = build_blob( 'blob' ).
    store_obj( iv_repo = mc_repo is_obj = ls_blob_obj ).

    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-dir.
    ls_node-name  = 'wrong'.
    ls_node-sha1  = ls_blob_obj-sha1.
    APPEND ls_node TO lt_root_nodes.

    ls_root_obj = build_tree( lt_root_nodes ).
    store_obj( iv_repo = mc_repo is_obj = ls_root_obj ).

    TRY.
        zcl_abapgit_ortec_walk_prep=>warm_trees(
          EXPORTING
            iv_repo_key  = mc_repo
            iv_root_tree = ls_root_obj-sha1
            it_objects   = VALUE zif_abapgit_definitions=>ty_objects_tt( )
          CHANGING
            ct_objects   = lt_ct_objects ).
        lv_ok = abap_false.
      CATCH zcx_abapgit_ortec_git.
        lv_ok = abap_true.
    ENDTRY.

    cl_abap_unit_assert=>assert_equals( act = lv_ok exp = abap_true ).
  ENDMETHOD.

  METHOD it_objects_tree_added.
    DATA ls_child_obj  TYPE zif_abapgit_definitions=>ty_object.
    DATA ls_root_obj   TYPE zif_abapgit_definitions=>ty_object.
    DATA lt_child_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA lt_root_nodes  TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node       TYPE zcl_abapgit_git_pack=>ty_node.
    DATA lt_objects    TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_ct_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_tree_objs  TYPE zif_abapgit_definitions=>ty_objects_tt.

    ls_child_obj = build_tree( lt_child_nodes ).
    APPEND ls_child_obj TO lt_objects.

    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-dir.
    ls_node-name  = 'child'.
    ls_node-sha1  = ls_child_obj-sha1.
    APPEND ls_node TO lt_root_nodes.

    ls_root_obj = build_tree( lt_root_nodes ).
    APPEND ls_root_obj TO lt_objects.

    lt_tree_objs = zcl_abapgit_ortec_walk_prep=>warm_trees(
      EXPORTING
        iv_repo_key  = mc_repo
        iv_root_tree = ls_root_obj-sha1
        it_objects   = lt_objects
      CHANGING
        ct_objects   = lt_ct_objects ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_ct_objects ) exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_tree_objs ) exp = 2 ).
  ENDMETHOD.

  METHOD duplicate_child_once.
    DATA ls_child_obj  TYPE zif_abapgit_definitions=>ty_object.
    DATA ls_root_obj   TYPE zif_abapgit_definitions=>ty_object.
    DATA lt_child_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA lt_root_nodes  TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node       TYPE zcl_abapgit_git_pack=>ty_node.
    DATA lt_ct_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_tree_objs  TYPE zif_abapgit_definitions=>ty_objects_tt.

    ls_child_obj = build_tree( lt_child_nodes ).
    store_obj( iv_repo = mc_repo is_obj = ls_child_obj ).

    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-dir.
    ls_node-name  = 'one'.
    ls_node-sha1  = ls_child_obj-sha1.
    APPEND ls_node TO lt_root_nodes.

    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-dir.
    ls_node-name  = 'two'.
    ls_node-sha1  = ls_child_obj-sha1.
    APPEND ls_node TO lt_root_nodes.

    ls_root_obj = build_tree( lt_root_nodes ).
    store_obj( iv_repo = mc_repo is_obj = ls_root_obj ).

    lt_tree_objs = zcl_abapgit_ortec_walk_prep=>warm_trees(
      EXPORTING
        iv_repo_key  = mc_repo
        iv_root_tree = ls_root_obj-sha1
        it_objects   = VALUE zif_abapgit_definitions=>ty_objects_tt( )
      CHANGING
        ct_objects   = lt_ct_objects ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_ct_objects ) exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_tree_objs ) exp = 2 ).
  ENDMETHOD.

  METHOD complete_graph_is_noop.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_tree_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_tree_node TYPE zcl_abapgit_git_pack=>ty_node.
    DATA lv_blob_data TYPE xstring.
    DATA lv_blob_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_tree_data TYPE xstring.
    DATA lv_tree_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA ls_object TYPE zif_abapgit_definitions=>ty_object.
    DATA lt_ct_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_blob_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    lv_blob_data = '48656C6C6F'.
    lv_blob_sha = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).

    ls_tree_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_tree_node-name  = 'hello.txt'.
    ls_tree_node-sha1  = lv_blob_sha.
    APPEND ls_tree_node TO lt_tree_nodes.

    lv_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_tree_nodes ).
    lv_tree_sha = zcl_abapgit_hash=>sha1_tree( lv_tree_data ).

    ls_object-sha1 = lv_blob_sha.
    ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_object-data = lv_blob_data.
    APPEND ls_object TO lt_objects.

    ls_object-sha1 = lv_tree_sha.
    ls_object-type = zif_abapgit_git_definitions=>c_type-tree.
    ls_object-data = lv_tree_data.
    APPEND ls_object TO lt_objects.

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_blob_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_blob_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_tree_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-tree
      iv_data     = lv_tree_data ).

    lt_blob_sha1s = zcl_abapgit_ortec_walk_prep=>prewarm(
      EXPORTING
      iv_repo_key  = mc_repo
      iv_commit    = '0000000000000000000000000000000000000000'
      iv_url       = 'https://example.test/repo.git'
      iv_root_tree = lv_tree_sha
      it_objects   = lt_objects
      CHANGING ct_objects = lt_ct_objects ).

    cl_abap_unit_assert=>assert_initial( act = lt_blob_sha1s msg = 'Complete graph returns no warm blob SHA1s' ).
    cl_abap_unit_assert=>assert_initial( act = lt_ct_objects msg = 'Complete graph leaves warm object buffer empty' ).
  ENDMETHOD.

  METHOD fetch_blobs_bulk_consumes.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_remaining TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_blob_data TYPE xstring.
    DATA lv_first_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_second_sha TYPE zif_abapgit_git_definitions=>ty_sha1.

    lv_blob_data = '41'.
    lv_first_sha = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_first_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_blob_data ).

    lv_blob_data = '42'.
    lv_second_sha = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_second_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_blob_data ).

    APPEND lv_first_sha TO lt_sha1s.
    APPEND lv_second_sha TO lt_sha1s.
    lt_remaining = lt_sha1s.

    lt_objects = zcl_abapgit_ortec_walk_prep=>fetch_blobs_bulk(
      EXPORTING
      iv_repo_key         = mc_repo
      it_sha1s            = lt_sha1s
      CHANGING ct_remaining_sha1s = lt_remaining ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = 2 msg = 'Bulk fetch returns every available blob' ).
    cl_abap_unit_assert=>assert_initial( act = lt_remaining msg = 'Bulk fetch drains the remaining SHA1 list' ).
  ENDMETHOD.

  METHOD bulk_drains_across_batches.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_remaining TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_blob_data TYPE xstring.
    DATA lv_large_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_small_sha TYPE zif_abapgit_git_definitions=>ty_sha1.

    lv_blob_data = zcl_abapgit_convert=>string_to_xstring_utf8( iv_string = repeat( val = 'A' occ = 268435457 ) ).
    lv_large_sha = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_large_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_blob_data ).

    lv_blob_data = '42'.
    lv_small_sha = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_small_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_blob_data ).

    APPEND lv_large_sha TO lt_sha1s.
    APPEND lv_small_sha TO lt_sha1s.
    lt_remaining = lt_sha1s.

    lt_objects = zcl_abapgit_ortec_walk_prep=>fetch_blobs_bulk(
      EXPORTING
      iv_repo_key         = mc_repo
      it_sha1s            = lt_sha1s
      CHANGING ct_remaining_sha1s = lt_remaining ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = 1 msg = 'First batch returns only the oversized blob' ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_remaining ) exp = 1 msg = 'The small blob remains for a later batch' ).
    READ TABLE lt_remaining WITH KEY table_line = lv_small_sha TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc( msg = 'The small blob is still pending after the first batch' ).

    CLEAR lt_objects.
    lt_objects = zcl_abapgit_ortec_walk_prep=>fetch_blobs_bulk(
      EXPORTING
      iv_repo_key         = mc_repo
      it_sha1s            = lt_remaining
      CHANGING ct_remaining_sha1s = lt_remaining ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = 1 msg = 'Second batch returns the remaining small blob' ).
    cl_abap_unit_assert=>assert_initial( act = lt_remaining msg = 'The remaining SHA1 list is fully drained after the second batch' ).
  ENDMETHOD.

  METHOD oversized_blob_single_batch.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_remaining TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_blob_data TYPE xstring.
    DATA lv_blob_sha TYPE zif_abapgit_git_definitions=>ty_sha1.

    lv_blob_data = zcl_abapgit_convert=>string_to_xstring_utf8( iv_string = repeat( val = 'A' occ = 268435457 ) ).
    lv_blob_sha = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_blob_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_blob_data ).

    APPEND lv_blob_sha TO lt_sha1s.
    lt_remaining = lt_sha1s.

    lt_objects = zcl_abapgit_ortec_walk_prep=>fetch_blobs_bulk(
      EXPORTING
      iv_repo_key         = mc_repo
      it_sha1s            = lt_sha1s
      CHANGING ct_remaining_sha1s = lt_remaining ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = 1 msg = 'Oversized blob still returns a single object' ).
    cl_abap_unit_assert=>assert_initial( act = lt_remaining msg = 'Oversized blob still drains remaining SHA1s' ).
  ENDMETHOD.
ENDCLASS.


"! prewarm/has_complete_object_graph/collect_blob_shas/topup_missing_blobs
"! decision paths and the fetch_blobs_bulk guard/window branches. Uses its
"! own repo key; window sizes are driven by patching OBJ_SIZE of small
"! stored blobs instead of storing tens of MB.
CLASS ltcl_walk_prep_paths DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.
  PRIVATE SECTION.
    CONSTANTS mc_repo TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key VALUE 'ZAOG_TST_WP2'.
    "! Never opted into the ORTEC cache: a needed remote fetch must raise.
    CONSTANTS mc_url TYPE string VALUE 'https://example.invalid/walk-prep-not-opted-in.git'.

    "! ABAP SQL test doubles for the ZAOG tables and ZABAPGIT (ORTEC repository settings read by the
    "! opt-in check in missing_obj): no test reads or writes live rows
    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.
    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.
    METHODS teardown.
    METHODS cleanup.
    METHODS blob
      IMPORTING iv_text       TYPE string
                iv_store      TYPE abap_bool DEFAULT abap_true
      RETURNING VALUE(rs_obj) TYPE zif_abapgit_definitions=>ty_object
      RAISING   cx_static_check.
    METHODS tree
      IMPORTING it_nodes      TYPE zcl_abapgit_git_pack=>ty_nodes_tt
                iv_store      TYPE abap_bool DEFAULT abap_true
      RETURNING VALUE(rs_obj) TYPE zif_abapgit_definitions=>ty_object
      RAISING   cx_static_check.
    METHODS corrupt_tree
      RETURNING VALUE(rs_obj) TYPE zif_abapgit_definitions=>ty_object.
    METHODS set_size
      IMPORTING iv_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1
                iv_size TYPE i.
    METHODS bulk
      IMPORTING it_sha1s          TYPE zif_abapgit_git_definitions=>ty_sha1_tt
      CHANGING  ct_remaining      TYPE zif_abapgit_git_definitions=>ty_sha1_tt
      RETURNING VALUE(rt_objects) TYPE zif_abapgit_definitions=>ty_objects_tt
      RAISING   zcx_abapgit_ortec_git.

    METHODS graph_initial_root_complete FOR TESTING RAISING cx_static_check.
    METHODS graph_missing_root FOR TESTING RAISING cx_static_check.
    METHODS graph_undecodable_tree FOR TESTING RAISING cx_static_check.
    METHODS graph_missing_blob FOR TESTING RAISING cx_static_check.
    METHODS graph_nested_complete FOR TESTING RAISING cx_static_check.
    METHODS prewarm_without_url_or_root FOR TESTING RAISING cx_static_check.
    "! Incomplete in-memory graph, but every tree and blob is in the store:
    "! trees are warmed into ct_objects, blob SHA1s returned, no fetch.
    METHODS prewarm_store_complete FOR TESTING RAISING cx_static_check.
    METHODS prewarm_tree_without_blobs FOR TESTING RAISING cx_static_check.
    "! A blob missing everywhere triggers the top-up, which must refuse a
    "! remote fetch for a repository that did not opt in.
    METHODS prewarm_missing_blob_raises FOR TESTING RAISING cx_static_check.
    METHODS topup_all_present_noop FOR TESTING RAISING cx_static_check.
    METHODS collect_undecodable_raises FOR TESTING RAISING cx_static_check.
    METHODS collect_dedups_and_skips_dirs FOR TESTING RAISING cx_static_check.
    METHODS warm_undecodable_tree_raises FOR TESTING RAISING cx_static_check.
    METHODS bulk_guard_inputs FOR TESTING RAISING cx_static_check.
    METHODS bulk_duplicate_request_once FOR TESTING RAISING cx_static_check.
    METHODS bulk_not_found_raises FOR TESTING RAISING cx_static_check.
    METHODS bulk_negative_size_raises FOR TESTING RAISING cx_static_check.
    METHODS bulk_byte_budget_window FOR TESTING RAISING cx_static_check.
    METHODS bulk_oversized_stops_window FOR TESTING RAISING cx_static_check.
    METHODS bulk_wrong_type_raises FOR TESTING RAISING cx_static_check.
    "! The key window is capped at 2000 SHA1s; the window is checked before
    "! any payload is read, so unknown SHA1s raise for the first entry.
    METHODS bulk_key_window_capped FOR TESTING RAISING cx_static_check.
    METHODS bulk_without_remaining_list FOR TESTING RAISING cx_static_check.
    METHODS graph_empty_subtree_complete FOR TESTING RAISING cx_static_check.
    METHODS warm_tree_already_buffered FOR TESTING RAISING cx_static_check.
    "! Seam GV_TEST_FAIL_SQL: a failing metadata SELECT is wrapped with
    "! the original exception as PREVIOUS.
    METHODS bulk_sql_failure_raises FOR TESTING RAISING cx_static_check.
    "! Seam GR_TEST_OBJECTS: an inconsistent store read (nothing returned,
    "! or only an unrequested object) must raise instead of losing blobs.
    METHODS bulk_store_returns_nothing FOR TESTING RAISING cx_static_check.
    METHODS bulk_store_returns_other FOR TESTING RAISING cx_static_check.
    METHODS warm_frontier_missing_raises FOR TESTING RAISING cx_static_check.
ENDCLASS.

CLASS ltcl_walk_prep_paths IMPLEMENTATION.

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
      ( 'ZAOG_FETCH_SESS' )
      ( 'ZABAPGIT' ) ) ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    cleanup( ).
    gi_environment->clear_doubles( ).
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
  ENDMETHOD.

  METHOD teardown.
    cleanup( ).
  ENDMETHOD.

  METHOD cleanup.
    CLEAR zcl_abapgit_ortec_walk_prep=>gv_test_fail_sql.
    CLEAR zcl_abapgit_ortec_walk_prep=>gr_test_objects.
  ENDMETHOD.

  METHOD blob.
    rs_obj-type = zif_abapgit_git_definitions=>c_type-blob.
    rs_obj-data = zcl_abapgit_convert=>string_to_xstring_utf8( iv_text ).
    rs_obj-sha1 = zcl_abapgit_hash=>sha1_blob( rs_obj-data ).
    IF iv_store = abap_true.
      zcl_abapgit_ortec_obj_store=>store_object(
        iv_repo_key = mc_repo
        iv_sha1     = rs_obj-sha1
        iv_type     = rs_obj-type
        iv_data     = rs_obj-data ).
    ENDIF.
  ENDMETHOD.

  METHOD tree.
    rs_obj-type = zif_abapgit_git_definitions=>c_type-tree.
    rs_obj-data = zcl_abapgit_git_pack=>encode_tree( it_nodes ).
    rs_obj-sha1 = zcl_abapgit_hash=>sha1_tree( rs_obj-data ).
    IF iv_store = abap_true.
      zcl_abapgit_ortec_obj_store=>store_object(
        iv_repo_key = mc_repo
        iv_sha1     = rs_obj-sha1
        iv_type     = rs_obj-type
        iv_data     = rs_obj-data ).
    ENDIF.
  ENDMETHOD.

  METHOD corrupt_tree.
    " "123 x" NUL + 20 byte SHA1: decode_tree rejects the unknown mode 123.
    rs_obj-type = zif_abapgit_git_definitions=>c_type-tree.
    rs_obj-sha1 = 'abcdef0000000000000000000000000000000001'.
    rs_obj-data = '313233207800' && '1111111111111111111111111111111111111111'.
  ENDMETHOD.

  METHOD set_size.
    UPDATE zaog_obj_store SET obj_size = @iv_size
      WHERE repo_key = @mc_repo
        AND obj_sha1 = @iv_sha1.
    COMMIT WORK.
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
  ENDMETHOD.

  METHOD bulk.
    rt_objects = zcl_abapgit_ortec_walk_prep=>fetch_blobs_bulk(
      EXPORTING
        iv_repo_key        = mc_repo
        it_sha1s           = it_sha1s
      CHANGING
        ct_remaining_sha1s = ct_remaining ).
  ENDMETHOD.

  METHOD graph_initial_root_complete.
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_walk_prep=>has_complete_object_graph(
      iv_root_tree = ''
      it_objects   = VALUE #( ) ) ).
  ENDMETHOD.

  METHOD graph_missing_root.
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_walk_prep=>has_complete_object_graph(
      iv_root_tree = 'abcdef0000000000000000000000000000000002'
      it_objects   = VALUE #( ) ) ).
  ENDMETHOD.

  METHOD graph_undecodable_tree.
    DATA(ls_tree) = corrupt_tree( ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_walk_prep=>has_complete_object_graph(
      iv_root_tree = ls_tree-sha1
      it_objects   = VALUE #( ( ls_tree ) ) ) ).
  ENDMETHOD.

  METHOD graph_missing_blob.
    DATA(ls_blob) = blob( iv_text = 'graph-missing' iv_store = abap_false ).
    DATA(ls_root) = tree( iv_store = abap_false
                          it_nodes = VALUE #( ( chmod = zif_abapgit_git_definitions=>c_chmod-file
                                                name  = 'a.txt'
                                                sha1  = ls_blob-sha1 ) ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_walk_prep=>has_complete_object_graph(
      iv_root_tree = ls_root-sha1
      it_objects   = VALUE #( ( ls_root ) ) ) ).
  ENDMETHOD.

  METHOD graph_nested_complete.
    DATA(ls_blob) = blob( iv_text = 'graph-nested' iv_store = abap_false ).
    DATA(ls_sub) = tree( iv_store = abap_false
                         it_nodes = VALUE #( ( chmod = zif_abapgit_git_definitions=>c_chmod-executable
                                               name  = 'run.sh'
                                               sha1  = ls_blob-sha1 ) ) ).
    DATA(ls_root) = tree( iv_store = abap_false
                          it_nodes = VALUE #( ( chmod = zif_abapgit_git_definitions=>c_chmod-dir
                                                name  = 'sub'
                                                sha1  = ls_sub-sha1 )
                                              ( chmod = zif_abapgit_git_definitions=>c_chmod-file
                                                name  = 'b.txt'
                                                sha1  = ls_blob-sha1 ) ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_walk_prep=>has_complete_object_graph(
      iv_root_tree = ls_root-sha1
      it_objects   = VALUE #( ( ls_root ) ( ls_sub ) ( ls_blob ) ) ) ).
  ENDMETHOD.

  METHOD prewarm_without_url_or_root.
    DATA lt_ct_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_walk_prep=>prewarm(
      EXPORTING
        iv_repo_key  = mc_repo
        iv_commit    = ''
        iv_url       = ''
        iv_root_tree = 'abcdef0000000000000000000000000000000003'
        it_objects   = VALUE #( )
      CHANGING
        ct_objects   = lt_ct_objects ) ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_walk_prep=>prewarm(
      EXPORTING
        iv_repo_key  = mc_repo
        iv_commit    = ''
        iv_url       = mc_url
        iv_root_tree = ''
        it_objects   = VALUE #( )
      CHANGING
        ct_objects   = lt_ct_objects ) ).
    cl_abap_unit_assert=>assert_initial( lt_ct_objects ).
  ENDMETHOD.

  METHOD prewarm_store_complete.
    DATA lt_ct_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    DATA(ls_blob) = blob( 'prewarm-stored' ).
    DATA(ls_root) = tree( VALUE #( ( chmod = zif_abapgit_git_definitions=>c_chmod-file
                                     name  = 'c.txt'
                                     sha1  = ls_blob-sha1 ) ) ).

    DATA(lt_blob_sha1s) = zcl_abapgit_ortec_walk_prep=>prewarm(
      EXPORTING
        iv_repo_key  = mc_repo
        iv_commit    = ''
        iv_url       = mc_url
        iv_root_tree = ls_root-sha1
        it_objects   = VALUE #( )
      CHANGING
        ct_objects   = lt_ct_objects ).

    cl_abap_unit_assert=>assert_equals( act = lt_blob_sha1s exp = VALUE zif_abapgit_git_definitions=>ty_sha1_tt( ( ls_blob-sha1 ) ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_ct_objects ) exp = 1
      msg = 'The root tree is warmed into ct_objects' ).
  ENDMETHOD.

  METHOD prewarm_tree_without_blobs.
    DATA lt_ct_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    DATA(ls_empty) = tree( VALUE #( ) ).
    DATA(ls_root) = tree( VALUE #( ( chmod = zif_abapgit_git_definitions=>c_chmod-dir
                                     name  = 'empty'
                                     sha1  = ls_empty-sha1 ) ) ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_walk_prep=>prewarm(
      EXPORTING
        iv_repo_key  = mc_repo
        iv_commit    = ''
        iv_url       = mc_url
        iv_root_tree = ls_root-sha1
        it_objects   = VALUE #( )
      CHANGING
        ct_objects   = lt_ct_objects ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_ct_objects ) exp = 2 ).
  ENDMETHOD.

  METHOD prewarm_missing_blob_raises.
    DATA lt_ct_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    DATA(ls_blob) = blob( iv_text = 'prewarm-missing' iv_store = abap_false ).
    DATA(ls_root) = tree( VALUE #( ( chmod = zif_abapgit_git_definitions=>c_chmod-file
                                     name  = 'd.txt'
                                     sha1  = ls_blob-sha1 ) ) ).
    TRY.
        zcl_abapgit_ortec_walk_prep=>prewarm(
          EXPORTING
            iv_repo_key  = mc_repo
            iv_commit    = 'abcdef0000000000000000000000000000000004'
            iv_url       = mc_url
            iv_root_tree = ls_root-sha1
            it_objects   = VALUE #( )
          CHANGING
            ct_objects   = lt_ct_objects ).
        cl_abap_unit_assert=>fail( 'Missing blob without opt-in must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( )
          exp = '*remote fetch is not available*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD topup_all_present_noop.
    DATA(ls_blob) = blob( 'topup-present' ).
    " All present: must return before reaching ensure_available's fetch gate.
    zcl_abapgit_ortec_walk_prep=>topup_missing_blobs(
      iv_repo_key   = mc_repo
      iv_url        = mc_url
      iv_commit     = ''
      it_blob_sha1s = VALUE #( ( ls_blob-sha1 ) ) ).
  ENDMETHOD.

  METHOD collect_undecodable_raises.
    TRY.
        zcl_abapgit_ortec_walk_prep=>collect_blob_shas( VALUE #( ( corrupt_tree( ) ) ) ).
        cl_abap_unit_assert=>fail( 'Undecodable tree must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( )
          exp = '*could not be decoded*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD collect_dedups_and_skips_dirs.
    DATA(ls_blob) = blob( iv_text = 'collect' iv_store = abap_false ).
    DATA(ls_link) = blob( iv_text = 'link-target' iv_store = abap_false ).
    DATA(ls_root) = tree( iv_store = abap_false
                          it_nodes = VALUE #( ( chmod = zif_abapgit_git_definitions=>c_chmod-file
                                                name  = 'a.txt'
                                                sha1  = ls_blob-sha1 )
                                              ( chmod = zif_abapgit_git_definitions=>c_chmod-file
                                                name  = 'b.txt'
                                                sha1  = ls_blob-sha1 )
                                              ( chmod = zif_abapgit_git_definitions=>c_chmod-symbolic_link
                                                name  = 'l'
                                                sha1  = ls_link-sha1 )
                                              ( chmod = zif_abapgit_git_definitions=>c_chmod-dir
                                                name  = 'sub'
                                                sha1  = 'abcdef0000000000000000000000000000000005' ) ) ).

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_walk_prep=>collect_blob_shas( VALUE #( ( ls_root ) ) )
      exp = VALUE zif_abapgit_git_definitions=>ty_sha1_tt( ( ls_blob-sha1 ) ( ls_link-sha1 ) ) ).
  ENDMETHOD.

  METHOD warm_undecodable_tree_raises.
    DATA lt_ct_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA(ls_tree) = corrupt_tree( ).

    TRY.
        zcl_abapgit_ortec_walk_prep=>warm_trees(
          EXPORTING
            iv_repo_key  = mc_repo
            iv_root_tree = ls_tree-sha1
            it_objects   = VALUE #( ( ls_tree ) )
          CHANGING
            ct_objects   = lt_ct_objects ).
        cl_abap_unit_assert=>fail( 'Undecodable tree must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( )
          exp = '*could not be decoded*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD bulk_guard_inputs.
    DATA lt_remaining TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    lt_remaining = VALUE #( ( 'abcdef0000000000000000000000000000000006' ) ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_walk_prep=>fetch_blobs_bulk(
      EXPORTING
        iv_repo_key        = ''
        it_sha1s           = lt_remaining
      CHANGING
        ct_remaining_sha1s = lt_remaining ) ).
    cl_abap_unit_assert=>assert_initial( bulk( EXPORTING it_sha1s = VALUE #( )
                                               CHANGING  ct_remaining = lt_remaining ) ).
    cl_abap_unit_assert=>assert_initial( bulk( EXPORTING it_sha1s = VALUE #( ( '' ) )
                                               CHANGING  ct_remaining = lt_remaining ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_remaining ) exp = 1
      msg = 'Guard exits must leave the remaining list untouched' ).
  ENDMETHOD.

  METHOD bulk_duplicate_request_once.
    DATA lt_remaining TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    DATA(ls_blob) = blob( 'bulk-dup' ).
    lt_remaining = VALUE #( ( ls_blob-sha1 ) ).

    cl_abap_unit_assert=>assert_equals(
      act = lines( bulk( EXPORTING it_sha1s = VALUE #( ( ls_blob-sha1 ) ( ls_blob-sha1 ) )
                         CHANGING  ct_remaining = lt_remaining ) )
      exp = 1 ).
    cl_abap_unit_assert=>assert_initial( lt_remaining ).
  ENDMETHOD.

  METHOD bulk_not_found_raises.
    DATA lt_remaining TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    CONSTANTS lc_missing TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE 'abcdef0000000000000000000000000000000007'.
    CONSTANTS lc_other TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE 'abcdef0000000000000000000000000000000008'.

    lt_remaining = VALUE #( ( lc_missing ) ( lc_other ) ( lc_missing ) ).
    TRY.
        bulk( EXPORTING it_sha1s = VALUE #( ( lc_missing ) )
              CHANGING  ct_remaining = lt_remaining ).
        cl_abap_unit_assert=>fail( 'Unknown blob must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( )
          exp = '*not found in object store*' ).
    ENDTRY.
    cl_abap_unit_assert=>assert_equals(
      act = lt_remaining
      exp = VALUE zif_abapgit_git_definitions=>ty_sha1_tt( ( lc_other ) )
      msg = 'Every occurrence of the impossible SHA1 is dropped so the caller cannot loop forever' ).
  ENDMETHOD.

  METHOD bulk_negative_size_raises.
    DATA lt_remaining TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    DATA(ls_blob) = blob( 'bulk-negative' ).
    set_size( iv_sha1 = ls_blob-sha1 iv_size = -1 ).
    lt_remaining = VALUE #( ( ls_blob-sha1 ) ).

    TRY.
        bulk( EXPORTING it_sha1s = lt_remaining
              CHANGING  ct_remaining = lt_remaining ).
        cl_abap_unit_assert=>fail( 'Negative stored size must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( )
          exp = '*invalid stored size*' ).
    ENDTRY.
    cl_abap_unit_assert=>assert_initial( lt_remaining ).
  ENDMETHOD.

  METHOD bulk_byte_budget_window.
    DATA lt_remaining TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    " Three blobs declaring 40 MB each: the 64 MB window holds only one.
    DATA(ls_a) = blob( 'budget-a' ).
    DATA(ls_b) = blob( 'budget-b' ).
    DATA(ls_c) = blob( 'budget-c' ).
    set_size( iv_sha1 = ls_a-sha1 iv_size = 40000000 ).
    set_size( iv_sha1 = ls_b-sha1 iv_size = 40000000 ).
    set_size( iv_sha1 = ls_c-sha1 iv_size = 40000000 ).
    lt_remaining = VALUE #( ( ls_a-sha1 ) ( ls_b-sha1 ) ( ls_c-sha1 ) ).

    lt_objects = bulk( EXPORTING it_sha1s = lt_remaining
                       CHANGING  ct_remaining = lt_remaining ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lt_objects[ 1 ]-sha1 exp = ls_a-sha1 ).
    cl_abap_unit_assert=>assert_equals(
      act = lt_remaining
      exp = VALUE zif_abapgit_git_definitions=>ty_sha1_tt( ( ls_b-sha1 ) ( ls_c-sha1 ) ) ).
  ENDMETHOD.

  METHOD bulk_oversized_stops_window.
    DATA lt_remaining TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    " A small blob followed by one declaring > 64 MB: the oversized one is
    " left for its own later window instead of joining the current one.
    DATA(ls_small) = blob( 'oversized-small' ).
    DATA(ls_big) = blob( 'oversized-big' ).
    set_size( iv_sha1 = ls_big-sha1 iv_size = 70000000 ).
    lt_remaining = VALUE #( ( ls_small-sha1 ) ( ls_big-sha1 ) ).

    lt_objects = bulk( EXPORTING it_sha1s = lt_remaining
                       CHANGING  ct_remaining = lt_remaining ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lt_objects[ 1 ]-sha1 exp = ls_small-sha1 ).
    cl_abap_unit_assert=>assert_equals(
      act = lt_remaining
      exp = VALUE zif_abapgit_git_definitions=>ty_sha1_tt( ( ls_big-sha1 ) ) ).
  ENDMETHOD.

  METHOD bulk_wrong_type_raises.
    DATA lt_remaining TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    DATA(ls_tree) = tree( VALUE #( ) ).
    lt_remaining = VALUE #( ( ls_tree-sha1 ) ).

    TRY.
        bulk( EXPORTING it_sha1s = lt_remaining
              CHANGING  ct_remaining = lt_remaining ).
        cl_abap_unit_assert=>fail( 'A tree requested as blob must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( )
          exp = '*expected type blob*' ).
    ENDTRY.
    cl_abap_unit_assert=>assert_initial( lt_remaining ).
  ENDMETHOD.

  METHOD bulk_key_window_capped.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_remaining TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lv_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1.

    DO 2001 TIMES.
      lv_sha1 = |{ sy-index WIDTH = 40 ALIGN = RIGHT PAD = '0' }|.
      APPEND lv_sha1 TO lt_sha1s.
    ENDDO.

    TRY.
        bulk( EXPORTING it_sha1s = lt_sha1s
              CHANGING  ct_remaining = lt_remaining ).
        cl_abap_unit_assert=>fail( 'Unknown SHA1s must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( )
          exp = |*{ lt_sha1s[ 1 ] }*not found*| ).
    ENDTRY.
  ENDMETHOD.

  METHOD bulk_without_remaining_list.
    DATA lt_remaining TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    DATA(ls_blob) = blob( 'bulk-no-remaining' ).
    cl_abap_unit_assert=>assert_equals(
      act = lines( bulk( EXPORTING it_sha1s = VALUE #( ( ls_blob-sha1 ) )
                         CHANGING  ct_remaining = lt_remaining ) )
      exp = 1 ).
    cl_abap_unit_assert=>assert_initial( lt_remaining ).
  ENDMETHOD.

  METHOD graph_empty_subtree_complete.
    DATA(ls_empty) = tree( iv_store = abap_false it_nodes = VALUE #( ) ).
    DATA(ls_root) = tree( iv_store = abap_false
                          it_nodes = VALUE #( ( chmod = zif_abapgit_git_definitions=>c_chmod-dir
                                                name  = 'empty'
                                                sha1  = ls_empty-sha1 ) ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_walk_prep=>has_complete_object_graph(
      iv_root_tree = ls_root-sha1
      it_objects   = VALUE #( ( ls_root ) ( ls_empty ) ) ) ).
  ENDMETHOD.

  METHOD warm_tree_already_buffered.
    DATA lt_ct_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    DATA(ls_root) = tree( iv_store = abap_false it_nodes = VALUE #( ) ).
    APPEND ls_root TO lt_ct_objects.

    DATA(lt_trees) = zcl_abapgit_ortec_walk_prep=>warm_trees(
      EXPORTING
        iv_repo_key  = mc_repo
        iv_root_tree = ls_root-sha1
        it_objects   = VALUE #( ( ls_root ) )
      CHANGING
        ct_objects   = lt_ct_objects ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_ct_objects ) exp = 1
      msg = 'An already buffered tree is not appended twice' ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_trees ) exp = 1 ).
  ENDMETHOD.

  METHOD bulk_sql_failure_raises.
    DATA lt_remaining TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    DATA(ls_blob) = blob( 'bulk-sql-failure' ).
    lt_remaining = VALUE #( ( ls_blob-sha1 ) ).
    zcl_abapgit_ortec_walk_prep=>gv_test_fail_sql = abap_true.

    TRY.
        bulk( EXPORTING it_sha1s = lt_remaining
              CHANGING  ct_remaining = lt_remaining ).
        cl_abap_unit_assert=>fail( 'A failing metadata read must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( )
          exp = '*metadata read failed for 1 SHA1*' ).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->previous IS INSTANCE OF cx_sy_open_sql_db ) ).
    ENDTRY.
    cl_abap_unit_assert=>assert_equals( act = lines( lt_remaining ) exp = 1
      msg = 'A failed read must not consume the remaining list' ).
  ENDMETHOD.

  METHOD bulk_store_returns_nothing.
    DATA lt_remaining TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_injected TYPE zif_abapgit_definitions=>ty_objects_tt.

    DATA(ls_blob) = blob( 'bulk-store-empty' ).
    lt_remaining = VALUE #( ( ls_blob-sha1 ) ).
    zcl_abapgit_ortec_walk_prep=>gr_test_objects = REF #( lt_injected ).

    TRY.
        bulk( EXPORTING it_sha1s = lt_remaining
              CHANGING  ct_remaining = lt_remaining ).
        cl_abap_unit_assert=>fail( 'An empty store read must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( )
          exp = '*returned no objects for 1 candidates*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD bulk_store_returns_other.
    DATA lt_remaining TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_injected TYPE zif_abapgit_definitions=>ty_objects_tt.

    DATA(ls_blob) = blob( 'bulk-store-requested' ).
    DATA(ls_other) = blob( iv_text = 'bulk-store-unrequested' iv_store = abap_false ).
    APPEND ls_other TO lt_injected.
    lt_remaining = VALUE #( ( ls_blob-sha1 ) ).
    zcl_abapgit_ortec_walk_prep=>gr_test_objects = REF #( lt_injected ).

    TRY.
        bulk( EXPORTING it_sha1s = lt_remaining
              CHANGING  ct_remaining = lt_remaining ).
        cl_abap_unit_assert=>fail( 'A candidate missing from the store read must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( )
          exp = |*{ ls_blob-sha1 }*selected but not returned*| ).
    ENDTRY.
  ENDMETHOD.

  METHOD warm_frontier_missing_raises.
    DATA lt_ct_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_injected TYPE zif_abapgit_definitions=>ty_objects_tt.

    zcl_abapgit_ortec_walk_prep=>gr_test_objects = REF #( lt_injected ).

    TRY.
        zcl_abapgit_ortec_walk_prep=>warm_trees(
          EXPORTING
            iv_repo_key  = mc_repo
            iv_root_tree = 'abcdef0000000000000000000000000000000009'
            it_objects   = VALUE #( )
          CHANGING
            ct_objects   = lt_ct_objects ).
        cl_abap_unit_assert=>fail( 'A tree absent from the frontier must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( )
          exp = '*missing from frontier*' ).
    ENDTRY.
    cl_abap_unit_assert=>assert_initial( lt_ct_objects ).
  ENDMETHOD.

ENDCLASS.
