CLASS zcl_abapgit_ortec_walk_prep DEFINITION
  PUBLIC FINAL
  CREATE PUBLIC.

  PUBLIC SECTION.
    CLASS-METHODS prewarm
      IMPORTING iv_repo_key          TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key
                iv_commit            TYPE zif_abapgit_git_definitions=>ty_sha1
                iv_url               TYPE string
                iv_root_tree         TYPE zif_abapgit_git_definitions=>ty_sha1
                it_objects           TYPE zif_abapgit_definitions=>ty_objects_tt
      CHANGING  ct_objects           TYPE zif_abapgit_definitions=>ty_objects_tt
      RETURNING VALUE(rt_blob_sha1s) TYPE zif_abapgit_git_definitions=>ty_sha1_tt
      RAISING   zcx_abapgit_ortec_git
                zcx_abapgit_auth_required.

    CLASS-METHODS fetch_blobs_bulk
      IMPORTING iv_repo_key        TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key
                it_sha1s           TYPE zif_abapgit_git_definitions=>ty_sha1_tt
      CHANGING  ct_remaining_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt
      RETURNING VALUE(rt_objects)  TYPE zif_abapgit_definitions=>ty_objects_tt
      RAISING   zcx_abapgit_ortec_git.

  PRIVATE SECTION.
    CLASS-METHODS warm_trees
      IMPORTING iv_repo_key            TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key
                iv_root_tree           TYPE zif_abapgit_git_definitions=>ty_sha1
                it_objects             TYPE zif_abapgit_definitions=>ty_objects_tt
      CHANGING  ct_objects             TYPE zif_abapgit_definitions=>ty_objects_tt
      RETURNING VALUE(rt_tree_objects) TYPE zif_abapgit_definitions=>ty_objects_tt
      RAISING   zcx_abapgit_ortec_git.

    CLASS-METHODS collect_blob_shas
      IMPORTING it_tree_objects      TYPE zif_abapgit_definitions=>ty_objects_tt
      RETURNING VALUE(rt_blob_sha1s) TYPE zif_abapgit_git_definitions=>ty_sha1_tt
      RAISING   zcx_abapgit_ortec_git.

    CLASS-METHODS topup_missing_blobs
      IMPORTING iv_repo_key   TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key
                iv_url        TYPE string
                iv_commit     TYPE zif_abapgit_git_definitions=>ty_sha1
                it_blob_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt
      RAISING   zcx_abapgit_ortec_git
                zcx_abapgit_auth_required.

    CLASS-METHODS has_complete_object_graph
      IMPORTING iv_root_tree       TYPE zif_abapgit_git_definitions=>ty_sha1
                it_objects         TYPE zif_abapgit_definitions=>ty_objects_tt
      RETURNING VALUE(rv_complete) TYPE abap_bool.

    " Unit-test seams (set only by the local test class, initial/unbound in
    " production): GV_TEST_FAIL_SQL simulates a failing metadata SELECT,
    " GR_TEST_OBJECTS replaces the object-store read result to simulate an
    " inconsistent store.
    CLASS-DATA gv_test_fail_sql TYPE abap_bool.
    CLASS-DATA gr_test_objects TYPE REF TO zif_abapgit_definitions=>ty_objects_tt.

    CLASS-METHODS raise_if_test_fail_sql
      RAISING cx_sy_open_sql_db.

    "! ZCL_ABAPGIT_ORTEC_OBJ_STORE=>GET_OBJECTS (test seam)
    CLASS-METHODS get_store_objects
      IMPORTING iv_repo_key       TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key
                it_sha1s          TYPE zif_abapgit_git_definitions=>ty_sha1_tt
                iv_bulk_fetch     TYPE abap_bool
      RETURNING VALUE(rt_objects) TYPE zif_abapgit_definitions=>ty_objects_tt
      RAISING   zcx_abapgit_ortec_git.
ENDCLASS.


CLASS zcl_abapgit_ortec_walk_prep IMPLEMENTATION.
  METHOD collect_blob_shas.
    DATA lt_nodes      TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA lt_seen_blobs TYPE HASHED TABLE OF zif_abapgit_git_definitions=>ty_sha1 WITH UNIQUE KEY table_line.
    DATA lt_blob_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    FIELD-SYMBOLS <ls_node>        LIKE LINE OF lt_nodes.

    FIELD-SYMBOLS <ls_tree_object> LIKE LINE OF it_tree_objects.

    LOOP AT it_tree_objects ASSIGNING <ls_tree_object>.
      TRY.
          lt_nodes = zcl_abapgit_git_pack=>decode_tree( <ls_tree_object>-data ).
        CATCH zcx_abapgit_exception.
          zcx_abapgit_ortec_git=>raise( |Tree { <ls_tree_object>-sha1 } could not be decoded| ).
      ENDTRY.

      LOOP AT lt_nodes ASSIGNING <ls_node>.
        CASE <ls_node>-chmod.
          WHEN zif_abapgit_git_definitions=>c_chmod-file
            OR zif_abapgit_git_definitions=>c_chmod-executable
            OR zif_abapgit_git_definitions=>c_chmod-symbolic_link.
            IF NOT line_exists( lt_seen_blobs[ table_line = <ls_node>-sha1 ] ).
              INSERT <ls_node>-sha1 INTO TABLE lt_seen_blobs.
              APPEND <ls_node>-sha1 TO lt_blob_sha1s.
            ENDIF.
          WHEN OTHERS.
            CONTINUE.
        ENDCASE.
      ENDLOOP.
    ENDLOOP.

    rt_blob_sha1s = lt_blob_sha1s.
  ENDMETHOD.

  METHOD fetch_blobs_bulk.

    CONSTANTS lc_key_chunk_size TYPE i VALUE 2000.
    CONSTANTS lc_byte_budget    TYPE i VALUE 67108864.

    TYPES:
      BEGIN OF ty_metadata,
        obj_sha1 TYPE zaog_obj_store-obj_sha1,
        obj_size TYPE zaog_obj_store-obj_size,
      END OF ty_metadata.

    DATA lt_requested TYPE
      zif_abapgit_git_definitions=>ty_sha1_tt.

    DATA lt_requested_set TYPE HASHED TABLE OF
      zif_abapgit_git_definitions=>ty_sha1
      WITH UNIQUE KEY table_line.

    DATA lt_metadata TYPE HASHED TABLE OF ty_metadata
      WITH UNIQUE KEY obj_sha1.

    DATA ls_metadata TYPE ty_metadata.

    DATA lt_candidates TYPE
      zif_abapgit_git_definitions=>ty_sha1_tt.

    DATA lt_loaded_sha1s TYPE HASHED TABLE OF
      zif_abapgit_git_definitions=>ty_sha1
      WITH UNIQUE KEY table_line.

    DATA lt_new_remaining TYPE
      zif_abapgit_git_definitions=>ty_sha1_tt.

    DATA lv_this_bytes  TYPE i.
    DATA lv_total_bytes TYPE int8.

    FIELD-SYMBOLS <lv_sha1> LIKE LINE OF it_sha1s.

    IF iv_repo_key IS INITIAL
        OR it_sha1s IS INITIAL.
      RETURN.
    ENDIF.

    " Build one bounded and unique key window.
    "
    " The internal-table JOIN avoids expansion into one DBSL marker per
    " repository blob. The explicit window also bounds transfer of the
    " temporary internal-table data source and the following metadata result.
    LOOP AT it_sha1s ASSIGNING <lv_sha1>
      WHERE table_line IS NOT INITIAL.

      IF line_exists(
           lt_requested_set[
             table_line = <lv_sha1> ] ).
        CONTINUE.
      ENDIF.

      INSERT <lv_sha1>
        INTO TABLE lt_requested_set.

      APPEND <lv_sha1>
        TO lt_requested.

      IF lines( lt_requested ) >= lc_key_chunk_size.
        EXIT.
      ENDIF.

    ENDLOOP.

    IF lt_requested IS INITIAL.
      RETURN.
    ENDIF.

    TRY.
        raise_if_test_fail_sql( ).

        " Database-side join with the bounded internal key table.
        "
        " Only OBJ_SHA1 and OBJ_SIZE are transferred. Blob payload is loaded
        " later and only for the byte-budgeted candidate subset.
        SELECT store~obj_sha1,
               store~obj_size
          FROM zaog_obj_store AS store
          INNER JOIN @lt_requested AS requested
            ON store~obj_sha1 = requested~table_line
          WHERE store~repo_key = @iv_repo_key
            AND store~status   = 'R'
          INTO TABLE @lt_metadata
          ##itab_db_select.

      CATCH cx_sy_open_sql_db INTO DATA(lx_sql).

        RAISE EXCEPTION TYPE zcx_abapgit_ortec_git
          EXPORTING
            iv_text  =
                       |Bulk blob metadata read failed for | &&
                       |{ lines( lt_requested ) } SHA1 values|
            previous = lx_sql.

    ENDTRY.

    CLEAR lv_total_bytes.

    " Select one bounded payload window from this key window.
    LOOP AT lt_requested ASSIGNING <lv_sha1>.

      READ TABLE lt_metadata
        WITH TABLE KEY
          obj_sha1 = <lv_sha1>
        INTO ls_metadata.

      IF sy-subrc <> 0.

        " Remove every duplicate defensively so the caller's WHILE loop
        " cannot remain stuck on an impossible SHA1.
        DELETE ct_remaining_sha1s
          WHERE table_line = <lv_sha1>.

        zcx_abapgit_ortec_git=>raise(
          |Blob { <lv_sha1> } not found in object store| ).

      ENDIF.

      lv_this_bytes = ls_metadata-obj_size.

      IF lv_this_bytes < 0.

        DELETE ct_remaining_sha1s
          WHERE table_line = <lv_sha1>.

        zcx_abapgit_ortec_git=>raise(
          |Blob { <lv_sha1> } has an invalid stored size| ).

      ENDIF.

      " Preserve support for one blob larger than the normal window.
      " Such an object is processed alone. This matches the previous
      " behavior while preventing additional blobs from sharing its window.
      IF lv_this_bytes > lc_byte_budget.

        IF lt_candidates IS INITIAL.
          APPEND <lv_sha1> TO lt_candidates.
        ENDIF.

        EXIT.

      ENDIF.

      IF lt_candidates IS NOT INITIAL
          AND lv_total_bytes + lv_this_bytes > lc_byte_budget.
        EXIT.
      ENDIF.

      APPEND <lv_sha1> TO lt_candidates.

      lv_total_bytes =
        lv_total_bytes + lv_this_bytes.

    ENDLOOP.

    " LT_CANDIDATES is never initial here: LT_REQUESTED is not initial and
    " its first entry either raises above or is appended (the oversized
    " branch and the byte-budget EXIT both require a non-initial list
    " before they can skip an entry).

    " The candidate list is limited both by key count and declared payload.
    " GET_OBJECTS may therefore load only the active reconstruction window.
    DATA(lt_objects) =
      get_store_objects(
        iv_repo_key   = iv_repo_key
        it_sha1s      = lt_candidates
        iv_bulk_fetch = abap_true ).

    IF lt_objects IS INITIAL.

      zcx_abapgit_ortec_git=>raise(
        |Bulk blob reconstruction returned no objects for | &&
        |{ lines( lt_candidates ) } candidates| ).

    ENDIF.

    LOOP AT lt_objects INTO DATA(ls_object).

      IF NOT line_exists(
           lt_requested_set[
             table_line = ls_object-sha1 ] ).
        CONTINUE.
      ENDIF.

      IF ls_object-type <>
           zif_abapgit_git_definitions=>c_type-blob.

        DELETE ct_remaining_sha1s
          WHERE table_line = ls_object-sha1.

        zcx_abapgit_ortec_git=>raise(
          |Object { ls_object-sha1 } expected type blob, | &&
          |got { ls_object-type }| ).

      ENDIF.

      INSERT ls_object-sha1 INTO TABLE lt_loaded_sha1s.

      APPEND ls_object TO rt_objects.

    ENDLOOP.

    " Defensive completeness check for the selected candidate set.
    LOOP AT lt_candidates ASSIGNING <lv_sha1>.

      READ TABLE lt_loaded_sha1s
        WITH TABLE KEY table_line = <lv_sha1>
        TRANSPORTING NO FIELDS.

      IF sy-subrc <> 0.
        zcx_abapgit_ortec_git=>raise(
          |Blob { <lv_sha1> } was selected but not returned| ).
      ENDIF.

    ENDLOOP.

    " Rebuild the remaining list once. This replaces one full standard-table
    " DELETE WHERE scan per loaded object with O(n) iteration plus O(1)
    " hashed lookups.
    LOOP AT ct_remaining_sha1s ASSIGNING <lv_sha1>.

      READ TABLE lt_loaded_sha1s
        WITH TABLE KEY table_line = <lv_sha1>
        TRANSPORTING NO FIELDS.

      IF sy-subrc <> 0.
        APPEND <lv_sha1> TO lt_new_remaining.
      ENDIF.

    ENDLOOP.

    ct_remaining_sha1s = lt_new_remaining.

  ENDMETHOD.

  METHOD has_complete_object_graph.
    DATA lt_queue       TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lv_tree_sha    TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA ls_tree_object TYPE zif_abapgit_definitions=>ty_object.
    DATA lt_nodes       TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node        TYPE zcl_abapgit_git_pack=>ty_node.

    IF iv_root_tree IS INITIAL.
      rv_complete = abap_true.
      RETURN.
    ENDIF.

    APPEND iv_root_tree TO lt_queue.

    WHILE lt_queue IS NOT INITIAL.
      READ TABLE lt_queue INDEX 1 INTO lv_tree_sha.
      DELETE lt_queue INDEX 1.

      READ TABLE it_objects INTO ls_tree_object
           WITH KEY type COMPONENTS type = zif_abapgit_git_definitions=>c_type-tree
                                    sha1 = lv_tree_sha.
      IF sy-subrc <> 0.
        rv_complete = abap_false.
        RETURN.
      ENDIF.

      TRY.
          lt_nodes = zcl_abapgit_git_pack=>decode_tree( ls_tree_object-data ).
        CATCH zcx_abapgit_exception.
          rv_complete = abap_false.
          RETURN.
      ENDTRY.

      LOOP AT lt_nodes INTO ls_node.
        CASE ls_node-chmod.
          WHEN zif_abapgit_git_definitions=>c_chmod-dir.
            APPEND ls_node-sha1 TO lt_queue.
          WHEN zif_abapgit_git_definitions=>c_chmod-file
            OR zif_abapgit_git_definitions=>c_chmod-executable
            OR zif_abapgit_git_definitions=>c_chmod-symbolic_link
            OR zif_abapgit_git_definitions=>c_chmod-submodule.
            IF NOT line_exists( it_objects[
                                              KEY type
                                              type = zif_abapgit_git_definitions=>c_type-blob
                                              sha1 = ls_node-sha1 ] ).
              rv_complete = abap_false.
              RETURN.
            ENDIF.
          WHEN OTHERS.
            rv_complete = abap_false.
            RETURN.
        ENDCASE.
      ENDLOOP.
    ENDWHILE.

    rv_complete = abap_true.
  ENDMETHOD.

  METHOD prewarm.
    DATA lt_tree_objects  TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_blob_sha1s    TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_missing_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    IF iv_url IS INITIAL OR iv_root_tree IS INITIAL.
      RETURN.
    ENDIF.

    IF has_complete_object_graph(
           iv_root_tree = iv_root_tree
           it_objects   = it_objects ) = abap_true.
      RETURN.
    ENDIF.

    lt_tree_objects = warm_trees(
                        EXPORTING
                          iv_repo_key  = iv_repo_key
                          iv_root_tree = iv_root_tree
                          it_objects   = it_objects
                        CHANGING
                          ct_objects   = ct_objects ).

    lt_blob_sha1s = collect_blob_shas( lt_tree_objects ).
    rt_blob_sha1s = lt_blob_sha1s.

    IF lt_blob_sha1s IS INITIAL.
      RETURN.
    ENDIF.

    lt_missing_sha1s = zcl_abapgit_ortec_obj_store=>get_missing_sha1s(
                           iv_repo_key = iv_repo_key
                           it_sha1s    = lt_blob_sha1s ).

    IF lt_missing_sha1s IS INITIAL.
      RETURN.
    ENDIF.

    topup_missing_blobs(
        iv_repo_key   = iv_repo_key
        iv_url        = iv_url
        iv_commit     = iv_commit
        it_blob_sha1s = lt_missing_sha1s ).
  ENDMETHOD.

  METHOD topup_missing_blobs.
    DATA lt_missing_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    lt_missing_sha1s = zcl_abapgit_ortec_obj_store=>get_missing_sha1s(
                           iv_repo_key = iv_repo_key
                           it_sha1s    = it_blob_sha1s ).

    IF lt_missing_sha1s IS INITIAL.
      RETURN.
    ENDIF.

    zcl_abapgit_ortec_missing_obj=>ensure_available(
        iv_repo_key = iv_repo_key
        iv_url      = iv_url
        iv_commit   = iv_commit
        it_sha1s    = lt_missing_sha1s ).
  ENDMETHOD.

  METHOD warm_trees.
    DATA lt_tree_objects           TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_nodes                  TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA lt_current_trees          TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_seen_trees             TYPE HASHED TABLE OF zif_abapgit_git_definitions=>ty_sha1 WITH UNIQUE KEY table_line.
    DATA lt_next_trees             TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_current_frontier_objs  TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_missing_frontier_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_frontier_matches       TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_frontier_lookup        TYPE HASHED TABLE OF zif_abapgit_git_definitions=>ty_sha1 WITH UNIQUE KEY table_line.
    DATA lv_tree_sha               TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA ls_tree_object            TYPE zif_abapgit_definitions=>ty_object.
    DATA ls_frontier_match         TYPE zif_abapgit_definitions=>ty_object.
    DATA ls_node                   TYPE zcl_abapgit_git_pack=>ty_node.

    FIELD-SYMBOLS <ls_node> LIKE LINE OF lt_nodes.

    APPEND iv_root_tree TO lt_current_trees.
    INSERT iv_root_tree INTO TABLE lt_seen_trees.

    WHILE lt_current_trees IS NOT INITIAL.
      CLEAR lt_next_trees.
      CLEAR lt_current_frontier_objs.
      CLEAR lt_missing_frontier_sha1s.
      CLEAR lt_frontier_lookup.

      LOOP AT lt_current_trees INTO lv_tree_sha.
        CLEAR ls_tree_object.
        READ TABLE it_objects INTO ls_tree_object
             WITH KEY type COMPONENTS type = zif_abapgit_git_definitions=>c_type-tree
                                      sha1 = lv_tree_sha.
        IF sy-subrc = 0.
          APPEND ls_tree_object TO lt_current_frontier_objs.
        ELSE.
          APPEND lv_tree_sha TO lt_missing_frontier_sha1s.
        ENDIF.
      ENDLOOP.

      IF lt_missing_frontier_sha1s IS NOT INITIAL.
        DATA(lt_db_frontier_objs) = get_store_objects(
                                     iv_repo_key   = iv_repo_key
                                     it_sha1s      = lt_missing_frontier_sha1s
                                     iv_bulk_fetch = abap_false ).
        APPEND LINES OF lt_db_frontier_objs TO lt_current_frontier_objs.
      ENDIF.

      LOOP AT lt_current_trees INTO lv_tree_sha.
        CLEAR lt_frontier_matches.
        READ TABLE lt_current_frontier_objs INTO ls_tree_object
             WITH TABLE KEY sha COMPONENTS sha1 = lv_tree_sha.
        IF sy-subrc <> 0.
          zcx_abapgit_ortec_git=>raise( |Tree { lv_tree_sha } missing from frontier| ).
        ENDIF.

        IF ls_tree_object-type <> zif_abapgit_git_definitions=>c_type-tree.
          zcx_abapgit_ortec_git=>raise( |Tree { lv_tree_sha } has wrong type| ).
        ENDIF.
        ls_tree_object = ls_tree_object.

        IF NOT line_exists( ct_objects[
                                          KEY type
                                          type = zif_abapgit_git_definitions=>c_type-tree
                                          sha1 = ls_tree_object-sha1 ] ).
          APPEND ls_tree_object TO ct_objects.
        ENDIF.
        APPEND ls_tree_object TO lt_tree_objects.

        TRY.
            lt_nodes = zcl_abapgit_git_pack=>decode_tree( ls_tree_object-data ).
          CATCH zcx_abapgit_exception.
            zcx_abapgit_ortec_git=>raise( |Tree { ls_tree_object-sha1 } could not be decoded| ).
        ENDTRY.

        LOOP AT lt_nodes ASSIGNING <ls_node>.
          CASE <ls_node>-chmod.
            WHEN zif_abapgit_git_definitions=>c_chmod-dir.
              IF NOT line_exists( lt_seen_trees[ table_line = <ls_node>-sha1 ] ).
                INSERT <ls_node>-sha1 INTO TABLE lt_seen_trees.
                APPEND <ls_node>-sha1 TO lt_next_trees.
              ENDIF.
            WHEN OTHERS.
              CONTINUE.
          ENDCASE.
        ENDLOOP.
      ENDLOOP.
      lt_current_trees = lt_next_trees.
    ENDWHILE.

    rt_tree_objects = lt_tree_objects.
  ENDMETHOD.

  METHOD raise_if_test_fail_sql.
    IF gv_test_fail_sql = abap_true.
      RAISE EXCEPTION TYPE cx_sy_open_sql_db.
    ENDIF.
  ENDMETHOD.

  METHOD get_store_objects.
    IF gr_test_objects IS BOUND.
      rt_objects = gr_test_objects->*.
      RETURN.
    ENDIF.
    rt_objects = zcl_abapgit_ortec_obj_store=>get_objects(
                   iv_repo_key   = iv_repo_key
                   it_sha1s      = it_sha1s
                   iv_bulk_fetch = iv_bulk_fetch ).
  ENDMETHOD.
ENDCLASS.

