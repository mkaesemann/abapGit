CLASS ltcl_diff DEFINITION FINAL FOR TESTING
  DURATION SHORT
  RISK LEVEL HARMLESS.

  PRIVATE SECTION.

    CLASS-METHODS to_x
      IMPORTING
        !iv_text       TYPE string
      RETURNING
        VALUE(rv_data) TYPE xstring
      RAISING
        zcx_abapgit_exception.

    CLASS-METHODS to_s
      IMPORTING
        !iv_data       TYPE xstring
      RETURNING
        VALUE(rv_text) TYPE string
      RAISING
        zcx_abapgit_exception.

    CLASS-METHODS lines_text
      IMPORTING
        !iv_count      TYPE i
        !iv_change_at  TYPE i OPTIONAL
        !iv_change_at2 TYPE i OPTIONAL
      RETURNING
        VALUE(rv_text) TYPE string.

    CLASS-METHODS row
      IMPORTING
        !iv_result    TYPE c
        !iv_old_num   TYPE i OPTIONAL
        !iv_old       TYPE string OPTIONAL
        !iv_new_num   TYPE i OPTIONAL
        !iv_new       TYPE string OPTIONAL
      RETURNING
        VALUE(rs_row) TYPE zif_abapgit_definitions=>ty_diff.

    "! Rows: a | b -> B (update) | + c | d   (old: a b d, new: a B c d)
    CLASS-METHODS handcrafted
      RETURNING
        VALUE(ro_diff) TYPE REF TO zcl_abapgit_ortec_mcp_diff
      RAISING
        zcx_abapgit_exception.

    METHODS single_change_unified FOR TESTING RAISING cx_static_check.
    METHODS single_change_apply_all FOR TESTING RAISING cx_static_check.
    METHODS identical_has_no_hunks FOR TESTING RAISING cx_static_check.
    METHODS distant_changes_two_hunks FOR TESTING RAISING cx_static_check.
    METHODS near_changes_one_hunk FOR TESTING RAISING cx_static_check.
    METHODS apply_first_hunk_only FOR TESTING RAISING cx_static_check.
    METHODS line_add_only_of_update FOR TESTING RAISING cx_static_check.
    METHODS line_remove_only_of_update FOR TESTING RAISING cx_static_check.
    METHODS line_range FOR TESTING RAISING cx_static_check.
    METHODS line_order_git_like FOR TESTING RAISING cx_static_check.
    METHODS invalid_selector FOR TESTING RAISING cx_static_check.
    METHODS unchanged_line_selector FOR TESTING RAISING cx_static_check.
    METHODS unknown_hunk FOR TESTING RAISING cx_static_check.
    METHODS empty_selection FOR TESTING RAISING cx_static_check.
    METHODS new_file FOR TESTING RAISING cx_static_check.
    METHODS deleted_file_complete FOR TESTING RAISING cx_static_check.
    METHODS inconsistent_rows_unpatchable FOR TESTING RAISING cx_static_check.
    METHODS no_trailing_newline_kept FOR TESTING RAISING cx_static_check.
    METHODS binary_detection FOR TESTING RAISING cx_static_check.
    METHODS hidden_change_shown FOR TESTING RAISING cx_static_check.
    METHODS newline_follows_last_line FOR TESTING RAISING cx_static_check.
    METHODS newline_of_unselected_tail FOR TESTING RAISING cx_static_check.
    METHODS second_hunk_and_stats FOR TESTING RAISING cx_static_check.
ENDCLASS.


CLASS ltcl_diff IMPLEMENTATION.

  METHOD to_x.
    rv_data = zcl_abapgit_convert=>string_to_xstring_utf8( iv_text ).
  ENDMETHOD.

  METHOD to_s.
    rv_text = zcl_abapgit_convert=>xstring_to_string_utf8( iv_data ).
  ENDMETHOD.

  METHOD lines_text.
    DATA lv_line TYPE string.
    DO iv_count TIMES.
      lv_line = |line { sy-index }|.
      IF sy-index = iv_change_at OR sy-index = iv_change_at2.
        lv_line = |CHANGED { sy-index }|.
      ENDIF.
      rv_text = rv_text && lv_line && cl_abap_char_utilities=>newline.
    ENDDO.
  ENDMETHOD.

  METHOD row.
    rs_row-result = iv_result.
    IF iv_old_num > 0.
      rs_row-old_num = iv_old_num.
      rs_row-old     = iv_old.
    ENDIF.
    IF iv_new_num > 0.
      rs_row-new_num = iv_new_num.
      rs_row-new     = iv_new.
    ENDIF.
  ENDMETHOD.

  METHOD handcrafted.
    DATA lt_rows TYPE zif_abapgit_definitions=>ty_diffs_tt.
    APPEND row( iv_result = zif_abapgit_definitions=>c_diff-unchanged
                iv_old_num = 1 iv_old = `a` iv_new_num = 1 iv_new = `a` ) TO lt_rows.
    APPEND row( iv_result = zif_abapgit_definitions=>c_diff-update
                iv_old_num = 2 iv_old = `b` iv_new_num = 2 iv_new = `B` ) TO lt_rows.
    APPEND row( iv_result = zif_abapgit_definitions=>c_diff-insert
                iv_new_num = 3 iv_new = `c` ) TO lt_rows.
    APPEND row( iv_result = zif_abapgit_definitions=>c_diff-unchanged
                iv_old_num = 3 iv_old = `d` iv_new_num = 4 iv_new = `d` ) TO lt_rows.
    ro_diff = zcl_abapgit_ortec_mcp_diff=>create_from_rows(
      it_rows = lt_rows
      iv_old  = to_x( |a\nb\nd\n| )
      iv_new  = to_x( |a\nB\nc\nd\n| ) ).
  ENDMETHOD.

  METHOD single_change_unified.
    DATA lo_diff TYPE REF TO zcl_abapgit_ortec_mcp_diff.
    lo_diff = zcl_abapgit_ortec_mcp_diff=>create( iv_old = to_x( |a\nb\nc\n| )
                                                  iv_new = to_x( |a\nB\nc\n| ) ).
    cl_abap_unit_assert=>assert_equals(
      act = lo_diff->render_unified( `/src/x.prog.abap` )
      exp = |--- a/src/x.prog.abap\n+++ b/src/x.prog.abap\n@@ -1,3 +1,3 @@ [hunk 1]\n a\n-b\n+B\n c\n| ).
    cl_abap_unit_assert=>assert_true( lo_diff->is_patchable( ) ).
  ENDMETHOD.

  METHOD single_change_apply_all.
    DATA lo_diff TYPE REF TO zcl_abapgit_ortec_mcp_diff.
    DATA ls_sel TYPE zcl_abapgit_ortec_mcp_diff=>ty_selection.
    DATA ls_result TYPE zcl_abapgit_ortec_mcp_diff=>ty_apply_result.
    lo_diff = zcl_abapgit_ortec_mcp_diff=>create( iv_old = to_x( |a\nb\nc\n| )
                                                  iv_new = to_x( |a\nB\nc\n| ) ).
    APPEND 1 TO ls_sel-hunks.
    ls_result = lo_diff->apply( ls_sel ).
    cl_abap_unit_assert=>assert_true( ls_result-complete ).
    cl_abap_unit_assert=>assert_equals( act = ls_result-data
                                        exp = to_x( |a\nB\nc\n| ) ).
  ENDMETHOD.

  METHOD identical_has_no_hunks.
    DATA lo_diff TYPE REF TO zcl_abapgit_ortec_mcp_diff.
    lo_diff = zcl_abapgit_ortec_mcp_diff=>create( iv_old = to_x( |a\nb\n| )
                                                  iv_new = to_x( |a\nb\n| ) ).
    cl_abap_unit_assert=>assert_false( lo_diff->has_changes( ) ).
    cl_abap_unit_assert=>assert_initial( lo_diff->render_unified( `/src/x.prog.abap` ) ).
  ENDMETHOD.

  METHOD distant_changes_two_hunks.
    DATA lo_diff TYPE REF TO zcl_abapgit_ortec_mcp_diff.
    DATA lt_hunks TYPE zcl_abapgit_ortec_mcp_diff=>ty_hunks.
    " changes at 2 and 10: 7 unchanged lines between > 2 * 3 context
    lo_diff = zcl_abapgit_ortec_mcp_diff=>create( iv_old = to_x( lines_text( 20 ) )
                                                  iv_new = to_x( lines_text( iv_count     = 20
                                                                             iv_change_at  = 2
                                                                             iv_change_at2 = 10 ) ) ).
    lt_hunks = lo_diff->get_hunks( ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_hunks )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = lt_hunks[ 1 ]-header
                                        exp = `@@ -1,5 +1,5 @@ [hunk 1]` ).
    cl_abap_unit_assert=>assert_equals( act = lt_hunks[ 2 ]-header
                                        exp = `@@ -7,7 +7,7 @@ [hunk 2]` ).
  ENDMETHOD.

  METHOD near_changes_one_hunk.
    DATA lo_diff TYPE REF TO zcl_abapgit_ortec_mcp_diff.
    " changes at 2 and 9: 6 unchanged lines between = 2 * 3 context
    lo_diff = zcl_abapgit_ortec_mcp_diff=>create( iv_old = to_x( lines_text( 20 ) )
                                                  iv_new = to_x( lines_text( iv_count     = 20
                                                                             iv_change_at  = 2
                                                                             iv_change_at2 = 9 ) ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( lo_diff->get_hunks( ) )
                                        exp = 1 ).
  ENDMETHOD.

  METHOD apply_first_hunk_only.
    DATA lo_diff TYPE REF TO zcl_abapgit_ortec_mcp_diff.
    DATA ls_sel TYPE zcl_abapgit_ortec_mcp_diff=>ty_selection.
    DATA ls_result TYPE zcl_abapgit_ortec_mcp_diff=>ty_apply_result.
    lo_diff = zcl_abapgit_ortec_mcp_diff=>create( iv_old = to_x( lines_text( 20 ) )
                                                  iv_new = to_x( lines_text( iv_count     = 20
                                                                             iv_change_at  = 2
                                                                             iv_change_at2 = 15 ) ) ).
    APPEND 1 TO ls_sel-hunks.
    ls_result = lo_diff->apply( ls_sel ).
    cl_abap_unit_assert=>assert_false( ls_result-complete ).
    cl_abap_unit_assert=>assert_equals( act = to_s( ls_result-data )
                                        exp = lines_text( iv_count    = 20
                                                          iv_change_at = 2 ) ).
    cl_abap_unit_assert=>assert_equals( act = ls_result-added
                                        exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = ls_result-removed
                                        exp = 1 ).
  ENDMETHOD.

  METHOD line_add_only_of_update.
    DATA ls_sel TYPE zcl_abapgit_ortec_mcp_diff=>ty_selection.
    " add B but keep b
    APPEND `+2` TO ls_sel-lines.
    cl_abap_unit_assert=>assert_equals( act = to_s( handcrafted( )->apply( ls_sel )-data )
                                        exp = |a\nb\nB\nd\n| ).
  ENDMETHOD.

  METHOD line_remove_only_of_update.
    DATA ls_sel TYPE zcl_abapgit_ortec_mcp_diff=>ty_selection.
    APPEND ` -2 ` TO ls_sel-lines.
    cl_abap_unit_assert=>assert_equals( act = to_s( handcrafted( )->apply( ls_sel )-data )
                                        exp = |a\nd\n| ).
  ENDMETHOD.

  METHOD line_range.
    DATA ls_sel TYPE zcl_abapgit_ortec_mcp_diff=>ty_selection.
    APPEND `+2-3` TO ls_sel-lines.
    cl_abap_unit_assert=>assert_equals( act = to_s( handcrafted( )->apply( ls_sel )-data )
                                        exp = |a\nb\nB\nc\nd\n| ).
  ENDMETHOD.

  METHOD line_order_git_like.
    DATA lt_lines TYPE zcl_abapgit_ortec_mcp_diff=>ty_lines.
    DATA lv_kinds TYPE string.
    FIELD-SYMBOLS <ls_line> LIKE LINE OF lt_lines.
    lt_lines = handcrafted( )->get_lines( ).
    LOOP AT lt_lines ASSIGNING <ls_line>.
      " "=" for context: a blank c field would vanish in the concatenation
      IF <ls_line>-kind = zcl_abapgit_ortec_mcp_diff=>c_kind-context.
        lv_kinds = lv_kinds && `=`.
      ELSE.
        lv_kinds = lv_kinds && <ls_line>-kind.
      ENDIF.
      lv_kinds = lv_kinds && <ls_line>-text && `;`.
    ENDLOOP.
    cl_abap_unit_assert=>assert_equals( act = lv_kinds
                                        exp = `=a;-b;+B;+c;=d;` ).
    cl_abap_unit_assert=>assert_true( handcrafted( )->is_patchable( ) ).
  ENDMETHOD.

  METHOD invalid_selector.
    DATA ls_sel TYPE zcl_abapgit_ortec_mcp_diff=>ty_selection.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.
    APPEND `2` TO ls_sel-lines.
    TRY.
        handcrafted( )->apply( ls_sel ).
        cl_abap_unit_assert=>fail( 'exception expected' ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        cl_abap_unit_assert=>assert_equals( act = lx_error->mv_code
                                            exp = `invalid_selection` ).
        cl_abap_unit_assert=>assert_equals( act = lx_error->mv_status
                                            exp = 400 ).
    ENDTRY.
  ENDMETHOD.

  METHOD unchanged_line_selector.
    DATA ls_sel TYPE zcl_abapgit_ortec_mcp_diff=>ty_selection.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.
    APPEND `+1` TO ls_sel-lines. " line 1 is context
    TRY.
        handcrafted( )->apply( ls_sel ).
        cl_abap_unit_assert=>fail( 'exception expected' ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        cl_abap_unit_assert=>assert_equals( act = lx_error->mv_code
                                            exp = `invalid_selection` ).
    ENDTRY.
  ENDMETHOD.

  METHOD unknown_hunk.
    DATA ls_sel TYPE zcl_abapgit_ortec_mcp_diff=>ty_selection.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.
    APPEND 2 TO ls_sel-hunks.
    TRY.
        handcrafted( )->apply( ls_sel ).
        cl_abap_unit_assert=>fail( 'exception expected' ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        cl_abap_unit_assert=>assert_equals( act = lx_error->mv_code
                                            exp = `invalid_selection` ).
    ENDTRY.
  ENDMETHOD.

  METHOD empty_selection.
    DATA ls_sel TYPE zcl_abapgit_ortec_mcp_diff=>ty_selection.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.
    TRY.
        handcrafted( )->apply( ls_sel ).
        cl_abap_unit_assert=>fail( 'exception expected' ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        cl_abap_unit_assert=>assert_equals( act = lx_error->mv_code
                                            exp = `empty_selection` ).
        cl_abap_unit_assert=>assert_equals( act = lx_error->mv_status
                                            exp = 422 ).
    ENDTRY.
  ENDMETHOD.

  METHOD new_file.
    DATA lo_diff TYPE REF TO zcl_abapgit_ortec_mcp_diff.
    DATA lt_hunks TYPE zcl_abapgit_ortec_mcp_diff=>ty_hunks.
    DATA ls_sel TYPE zcl_abapgit_ortec_mcp_diff=>ty_selection.
    lo_diff = zcl_abapgit_ortec_mcp_diff=>create( iv_old = to_x( `` )
                                                  iv_new = to_x( |x\ny\n| ) ).
    lt_hunks = lo_diff->get_hunks( ).
    cl_abap_unit_assert=>assert_equals( act = lt_hunks[ 1 ]-header
                                        exp = `@@ -0,0 +1,2 @@ [hunk 1]` ).
    APPEND `+1` TO ls_sel-lines.
    cl_abap_unit_assert=>assert_equals( act = to_s( lo_diff->apply( ls_sel )-data )
                                        exp = |x\n| ).
  ENDMETHOD.

  METHOD deleted_file_complete.
    DATA lo_diff TYPE REF TO zcl_abapgit_ortec_mcp_diff.
    DATA ls_sel TYPE zcl_abapgit_ortec_mcp_diff=>ty_selection.
    DATA ls_result TYPE zcl_abapgit_ortec_mcp_diff=>ty_apply_result.
    lo_diff = zcl_abapgit_ortec_mcp_diff=>create( iv_old = to_x( |x\ny\n| )
                                                  iv_new = to_x( `` ) ).
    APPEND 1 TO ls_sel-hunks.
    ls_result = lo_diff->apply( ls_sel ).
    cl_abap_unit_assert=>assert_true( ls_result-complete ).
    cl_abap_unit_assert=>assert_initial( ls_result-data ).
    cl_abap_unit_assert=>assert_equals( act = ls_result-removed
                                        exp = 2 ).
  ENDMETHOD.

  METHOD inconsistent_rows_unpatchable.
    DATA lt_rows TYPE zif_abapgit_definitions=>ty_diffs_tt.
    DATA lo_diff TYPE REF TO zcl_abapgit_ortec_mcp_diff.
    DATA ls_sel TYPE zcl_abapgit_ortec_mcp_diff=>ty_selection.
    DATA ls_result TYPE zcl_abapgit_ortec_mcp_diff=>ty_apply_result.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.
    " rows that drop the trailing new lines (like the kernel diff fallback)
    APPEND row( iv_result = zif_abapgit_definitions=>c_diff-update
                iv_old_num = 1 iv_old = `a` iv_new_num = 1 iv_new = `A` ) TO lt_rows.
    lo_diff = zcl_abapgit_ortec_mcp_diff=>create_from_rows(
      it_rows = lt_rows
      iv_old  = to_x( |a\n| )
      iv_new  = to_x( |A\nB\n| ) ).
    cl_abap_unit_assert=>assert_false( lo_diff->is_patchable( ) ).
    " whole file still possible
    APPEND 1 TO ls_sel-hunks.
    ls_result = lo_diff->apply( ls_sel ).
    cl_abap_unit_assert=>assert_equals( act = ls_result-data
                                        exp = to_x( |A\nB\n| ) ).
    " partial refused
    CLEAR ls_sel.
    APPEND `+1` TO ls_sel-lines.
    TRY.
        lo_diff->apply( ls_sel ).
        cl_abap_unit_assert=>fail( 'exception expected' ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        cl_abap_unit_assert=>assert_equals( act = lx_error->mv_code
                                            exp = `not_patchable` ).
    ENDTRY.
  ENDMETHOD.

  METHOD no_trailing_newline_kept.
    DATA lo_diff TYPE REF TO zcl_abapgit_ortec_mcp_diff.
    DATA ls_sel TYPE zcl_abapgit_ortec_mcp_diff=>ty_selection.
    " neither side ends with a newline: the patched blob must not get one
    lo_diff = zcl_abapgit_ortec_mcp_diff=>create( iv_old = to_x( |a\nb\nc| )
                                                  iv_new = to_x( |A\nb\nC| ) ).
    APPEND `+1` TO ls_sel-lines.
    APPEND `-1` TO ls_sel-lines.
    cl_abap_unit_assert=>assert_equals( act = to_s( lo_diff->apply( ls_sel )-data )
                                        exp = |A\nb\nc| ).
  ENDMETHOD.

  METHOD binary_detection.
    DATA lv_binary TYPE xstring.
    DATA lv_empty TYPE xstring.
    lv_binary = '00FF00FF'.
    " like the diff page: the old (remote) blob decides, the new one only for a new file
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_mcp_diff=>is_binary( iv_old = lv_binary
                                                                            iv_new = to_x( `a` ) ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_mcp_diff=>is_binary( iv_old = lv_empty
                                                                            iv_new = lv_binary ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_mcp_diff=>is_binary( iv_old = to_x( `a` )
                                                                             iv_new = to_x( `b` ) ) ).
  ENDMETHOD.

  METHOD hidden_change_shown.
    DATA lt_rows TYPE zif_abapgit_definitions=>ty_diffs_tt.
    DATA lo_diff TYPE REF TO zcl_abapgit_ortec_mcp_diff.
    " an unchanged row with differing text must become a visible change
    APPEND row( iv_result = zif_abapgit_definitions=>c_diff-unchanged
                iv_old_num = 1 iv_old = `ab` iv_new_num = 1 iv_new = `AB` ) TO lt_rows.
    lo_diff = zcl_abapgit_ortec_mcp_diff=>create_from_rows(
      it_rows = lt_rows
      iv_old  = to_x( |ab\n| )
      iv_new  = to_x( |AB\n| ) ).
    cl_abap_unit_assert=>assert_true( lo_diff->has_changes( ) ).
    cl_abap_unit_assert=>assert_equals(
      act = lo_diff->render_unified( `/f` )
      exp = |--- a/f\n+++ b/f\n@@ -1,1 +1,1 @@ [hunk 1]\n-ab\n+AB\n| ).
  ENDMETHOD.

  METHOD newline_follows_last_line.
    DATA lo_diff TYPE REF TO zcl_abapgit_ortec_mcp_diff.
    DATA ls_sel TYPE zcl_abapgit_ortec_mcp_diff=>ty_selection.
    " only the first change is selected: the unselected loss of the final newline is not staged
    lo_diff = zcl_abapgit_ortec_mcp_diff=>create( iv_old = to_x( |a\nb\nc\n| )
                                                  iv_new = to_x( |A\nb\nc| ) ).
    APPEND `-1` TO ls_sel-lines.
    APPEND `+1` TO ls_sel-lines.
    cl_abap_unit_assert=>assert_equals( act = to_s( lo_diff->apply( ls_sel )-data )
                                        exp = |A\nb\nc\n| ).
  ENDMETHOD.

  METHOD newline_of_unselected_tail.
    DATA lo_diff TYPE REF TO zcl_abapgit_ortec_mcp_diff.
    DATA ls_sel TYPE zcl_abapgit_ortec_mcp_diff=>ty_selection.
    " old a b c, new a b (no final newline): removing c alone keeps the newline after b
    lo_diff = zcl_abapgit_ortec_mcp_diff=>create( iv_old = to_x( |a\nb\nc\n| )
                                                  iv_new = to_x( |a\nb| ) ).
    APPEND `-3` TO ls_sel-lines.
    cl_abap_unit_assert=>assert_equals( act = to_s( lo_diff->apply( ls_sel )-data )
                                        exp = |a\nb\n| ).
  ENDMETHOD.

  METHOD second_hunk_and_stats.
    DATA lo_diff TYPE REF TO zcl_abapgit_ortec_mcp_diff.
    DATA ls_sel TYPE zcl_abapgit_ortec_mcp_diff=>ty_selection.
    DATA lv_added TYPE i.
    DATA lv_removed TYPE i.
    lo_diff = zcl_abapgit_ortec_mcp_diff=>create( iv_old = to_x( lines_text( 20 ) )
                                                  iv_new = to_x( lines_text( iv_count     = 20
                                                                             iv_change_at  = 2
                                                                             iv_change_at2 = 15 ) ) ).
    lo_diff->get_stats( IMPORTING ev_added   = lv_added
                                  ev_removed = lv_removed ).
    cl_abap_unit_assert=>assert_equals( act = lv_added
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = lv_removed
                                        exp = 2 ).
    APPEND 2 TO ls_sel-hunks.
    cl_abap_unit_assert=>assert_equals( act = to_s( lo_diff->apply( ls_sel )-data )
                                        exp = lines_text( iv_count     = 20
                                                          iv_change_at = 15 ) ).
  ENDMETHOD.

ENDCLASS.
