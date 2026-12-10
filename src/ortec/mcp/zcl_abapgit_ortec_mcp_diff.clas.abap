"! Diff of two text blobs for the abapGit Agent API.
"! <p>
"! Old = repository (branch head), new = system. The rows come from the abapGit
"! diff engine (same as the Diff and Patch pages). This class adds what an agent
"! needs: git ordered lines (removed before added per change block), hunks with
"! stable ids, unified text, and applying a hunk/line selection (git add -p).
"! </p>
"! <p>
"! A partial selection is only applied when the rows reproduce both blobs exactly
"! (is_patchable). The kernel diff fallback of abapGit can drop trailing lines;
"! such a diff is still shown, but only the whole file can be staged.
"! </p>
CLASS zcl_abapgit_ortec_mcp_diff DEFINITION
  PUBLIC
  FINAL
  CREATE PRIVATE.

  PUBLIC SECTION.

    CONSTANTS:
      BEGIN OF c_kind,
        context TYPE c LENGTH 1 VALUE ' ',
        removed TYPE c LENGTH 1 VALUE '-',
        added   TYPE c LENGTH 1 VALUE '+',
      END OF c_kind.

    CONSTANTS c_default_context TYPE i VALUE 3.

    TYPES:
      BEGIN OF ty_line,
        kind    TYPE c LENGTH 1,
        old_num TYPE i,
        new_num TYPE i,
        text    TYPE string,
        hunk    TYPE i,
      END OF ty_line,
      ty_lines TYPE STANDARD TABLE OF ty_line WITH DEFAULT KEY.

    TYPES:
      BEGIN OF ty_hunk,
        id         TYPE i,
        old_start  TYPE i,
        old_count  TYPE i,
        new_start  TYPE i,
        new_count  TYPE i,
        added      TYPE i,
        removed    TYPE i,
        first_line TYPE i,
        last_line  TYPE i,
        header     TYPE string,
      END OF ty_hunk,
      ty_hunks TYPE STANDARD TABLE OF ty_hunk WITH DEFAULT KEY.

    TYPES ty_hunk_ids TYPE STANDARD TABLE OF i WITH DEFAULT KEY.

    " Selection of changes: hunk ids and/or line selectors "+N", "-N", "+N-M", "-N-M"
    " (+ = added line with new line number N, - = removed line with old line number N;
    " a range keeps the sign of its first number: "+20-24" = added lines 20 to 24)
    TYPES:
      BEGIN OF ty_selection,
        hunks TYPE ty_hunk_ids,
        lines TYPE string_table,
      END OF ty_selection.

    TYPES:
      BEGIN OF ty_apply_result,
        data     TYPE xstring,
        complete TYPE abap_bool,
        added    TYPE i,
        removed  TYPE i,
      END OF ty_apply_result.

    "! Diff old -> new with the abapGit diff engine
    CLASS-METHODS create
      IMPORTING
        !iv_old        TYPE xstring
        !iv_new        TYPE xstring
        !iv_context    TYPE i DEFAULT c_default_context
      RETURNING
        VALUE(ro_diff) TYPE REF TO zcl_abapgit_ortec_mcp_diff
      RAISING
        zcx_abapgit_exception.

    "! Diff from precomputed abapGit diff rows (unit tests, other engines)
    CLASS-METHODS create_from_rows
      IMPORTING
        !it_rows       TYPE zif_abapgit_definitions=>ty_diffs_tt
        !iv_old        TYPE xstring
        !iv_new        TYPE xstring
        !iv_context    TYPE i DEFAULT c_default_context
      RETURNING
        VALUE(ro_diff) TYPE REF TO zcl_abapgit_ortec_mcp_diff
      RAISING
        zcx_abapgit_exception.

    "! Same heuristic as the abapGit diff page: the remote (old) blob decides,
    "! the local (new) one only when the remote is empty
    CLASS-METHODS is_binary
      IMPORTING
        !iv_old          TYPE xstring
        !iv_new          TYPE xstring
      RETURNING
        VALUE(rv_binary) TYPE abap_bool.

    METHODS get_lines
      RETURNING
        VALUE(rt_lines) TYPE ty_lines.

    METHODS get_hunks
      RETURNING
        VALUE(rt_hunks) TYPE ty_hunks.

    METHODS has_changes
      RETURNING
        VALUE(rv_yes) TYPE abap_bool.

    "! True if partial selections can be applied safely
    METHODS is_patchable
      RETURNING
        VALUE(rv_yes) TYPE abap_bool.

    "! Number of added and removed lines
    METHODS get_stats
      EXPORTING
        !ev_added   TYPE i
        !ev_removed TYPE i.

    "! Unified diff text of all hunks, file name like /src/zcl_x.clas.abap
    METHODS render_unified
      IMPORTING
        !iv_file       TYPE string
      RETURNING
        VALUE(rv_text) TYPE string.

    "! Old blob with the selected changes applied
    METHODS apply
      IMPORTING
        !is_selection    TYPE ty_selection
      RETURNING
        VALUE(rs_result) TYPE ty_apply_result
      RAISING
        zcx_abapgit_ortec_mcp.

  PROTECTED SECTION.
  PRIVATE SECTION.

    TYPES ty_index_set TYPE SORTED TABLE OF i WITH UNIQUE KEY table_line.

    TYPES:
      BEGIN OF ty_num_index,
        num   TYPE i,
        index TYPE i,
      END OF ty_num_index,
      ty_num_index_tt TYPE HASHED TABLE OF ty_num_index WITH UNIQUE KEY num.

    DATA mt_lines TYPE ty_lines.
    DATA mt_hunks TYPE ty_hunks.
    DATA mv_new TYPE xstring.
    DATA mv_new_ends_lf TYPE abap_bool.
    DATA mv_old_ends_lf TYPE abap_bool.
    DATA mv_old_count TYPE i.
    DATA mv_new_count TYPE i.
    DATA mv_patchable TYPE abap_bool.
    DATA mv_changed_count TYPE i.

    CLASS-METHODS to_text
      IMPORTING
        !iv_data       TYPE xstring
      RETURNING
        VALUE(rv_text) TYPE string
      RAISING
        zcx_abapgit_exception.

    CLASS-METHODS split
      IMPORTING
        !iv_text        TYPE string
      RETURNING
        VALUE(rt_lines) TYPE string_table.

    CLASS-METHODS ends_with_lf
      IMPORTING
        !iv_text      TYPE string
      RETURNING
        VALUE(rv_yes) TYPE abap_bool.

    CLASS-METHODS strip_form_feed
      IMPORTING
        !iv_text       TYPE string
      RETURNING
        VALUE(rv_text) TYPE string.

    CLASS-METHODS raise_invalid_selection
      IMPORTING
        !iv_text TYPE string
      RAISING
        zcx_abapgit_ortec_mcp.

    METHODS build_lines
      IMPORTING
        !it_rows TYPE zif_abapgit_definitions=>ty_diffs_tt.

    METHODS build_hunks
      IMPORTING
        !iv_context TYPE i.

    METHODS close_hunk
      IMPORTING
        !iv_first_change TYPE i
        !iv_last_change  TYPE i
        !iv_context      TYPE i.

    METHODS check_patchable
      IMPORTING
        !it_old TYPE string_table
        !it_new TYPE string_table.

    METHODS ends_with_newline
      IMPORTING
        !is_last      TYPE ty_line
      RETURNING
        VALUE(rv_yes) TYPE abap_bool.

    METHODS resolve_selection
      IMPORTING
        !is_selection     TYPE ty_selection
      RETURNING
        VALUE(rt_indexes) TYPE ty_index_set
      RAISING
        zcx_abapgit_ortec_mcp.

    METHODS resolve_line_selector
      IMPORTING
        !iv_selector TYPE string
        !it_removed  TYPE ty_num_index_tt
        !it_added    TYPE ty_num_index_tt
      CHANGING
        !ct_indexes  TYPE ty_index_set
      RAISING
        zcx_abapgit_ortec_mcp.
ENDCLASS.



CLASS zcl_abapgit_ortec_mcp_diff IMPLEMENTATION.


  METHOD apply.

    DATA lt_selected TYPE ty_index_set.
    DATA lt_text TYPE string_table.
    DATA lv_text TYPE string.
    DATA lv_index TYPE i.
    DATA lv_selected TYPE abap_bool.
    DATA lv_emit TYPE abap_bool.
    DATA lx_error TYPE REF TO zcx_abapgit_exception.

    FIELD-SYMBOLS <ls_line> LIKE LINE OF mt_lines.
    FIELD-SYMBOLS <ls_last> LIKE LINE OF mt_lines.

    lt_selected = resolve_selection( is_selection ).

    IF lt_selected IS INITIAL.
      zcx_abapgit_ortec_mcp=>raise(
        iv_status = 422
        iv_code   = `empty_selection`
        iv_text   = `The selection contains no changed line` ).
    ENDIF.

    LOOP AT mt_lines ASSIGNING <ls_line>.
      lv_index = sy-tabix.
      READ TABLE lt_selected TRANSPORTING NO FIELDS WITH TABLE KEY table_line = lv_index.
      IF sy-subrc = 0.
        CASE <ls_line>-kind.
          WHEN c_kind-added.
            rs_result-added = rs_result-added + 1.
          WHEN c_kind-removed.
            rs_result-removed = rs_result-removed + 1.
        ENDCASE.
      ENDIF.
    ENDLOOP.

    IF lines( lt_selected ) = mv_changed_count.
      " Whole diff selected: stage the system blob byte-exact
      rs_result-data     = mv_new.
      rs_result-complete = abap_true.
      RETURN.
    ENDIF.

    IF mv_patchable = abap_false.
      zcx_abapgit_ortec_mcp=>raise(
        iv_status = 422
        iv_code   = `not_patchable`
        iv_text   = `The diff of this file cannot be applied partially, stage the whole file` ).
    ENDIF.

    LOOP AT mt_lines ASSIGNING <ls_line>.
      lv_index = sy-tabix.
      READ TABLE lt_selected TRANSPORTING NO FIELDS WITH TABLE KEY table_line = lv_index.
      lv_selected = boolc( sy-subrc = 0 ).
      CASE <ls_line>-kind.
        WHEN c_kind-removed.
          lv_emit = boolc( lv_selected = abap_false ).
        WHEN c_kind-added.
          lv_emit = lv_selected.
        WHEN OTHERS.
          lv_emit = abap_true.
      ENDCASE.
      IF lv_emit = abap_true.
        APPEND <ls_line>-text TO lt_text.
        ASSIGN <ls_line> TO <ls_last>.
      ENDIF.
    ENDLOOP.

    IF <ls_last> IS ASSIGNED.
      lv_text = concat_lines_of( table = lt_text
                                 sep   = cl_abap_char_utilities=>newline ).
      IF ends_with_newline( <ls_last> ) = abap_true.
        lv_text = lv_text && cl_abap_char_utilities=>newline.
      ENDIF.
    ENDIF.

    TRY.
        rs_result-data = zcl_abapgit_convert=>string_to_xstring_utf8( lv_text ).
      CATCH zcx_abapgit_exception INTO lx_error.
        zcx_abapgit_ortec_mcp=>raise(
          iv_status   = 500
          iv_code     = `internal_error`
          iv_text     = lx_error->get_text( )
          ix_previous = lx_error ).
    ENDTRY.

  ENDMETHOD.


  METHOD build_hunks.

    DATA lv_index TYPE i.
    DATA lv_first_change TYPE i.
    DATA lv_last_change TYPE i.

    FIELD-SYMBOLS <ls_line> LIKE LINE OF mt_lines.

    LOOP AT mt_lines ASSIGNING <ls_line> WHERE kind <> c_kind-context.
      " close_hunk loops over mt_lines too and overwrites sy-tabix
      lv_index = sy-tabix.
      IF lv_first_change = 0.
        lv_first_change = lv_index.
      ELSEIF lv_index - lv_last_change - 1 > 2 * iv_context.
        close_hunk( iv_first_change = lv_first_change
                    iv_last_change  = lv_last_change
                    iv_context      = iv_context ).
        lv_first_change = lv_index.
      ENDIF.
      lv_last_change = lv_index.
    ENDLOOP.

    IF lv_first_change > 0.
      close_hunk( iv_first_change = lv_first_change
                  iv_last_change  = lv_last_change
                  iv_context      = iv_context ).
    ENDIF.

  ENDMETHOD.


  METHOD build_lines.

    " Consecutive changed rows form one block. Like git, a block lists all removed
    " lines first and then all added lines; update rows contribute to both.
    DATA lt_removed TYPE ty_lines.
    DATA lt_added TYPE ty_lines.
    DATA ls_line TYPE ty_line.
    DATA lv_result TYPE zif_abapgit_definitions=>ty_diff-result.

    FIELD-SYMBOLS <ls_row> LIKE LINE OF it_rows.

    LOOP AT it_rows ASSIGNING <ls_row>.
      CLEAR ls_line.

      " The engine's fallback can report differing lines as unchanged: show them
      lv_result = <ls_row>-result.
      IF lv_result = zif_abapgit_definitions=>c_diff-unchanged
          AND strip_form_feed( <ls_row>-old ) <> strip_form_feed( <ls_row>-new ).
        lv_result = zif_abapgit_definitions=>c_diff-update.
      ENDIF.

      IF lv_result = zif_abapgit_definitions=>c_diff-unchanged.
        APPEND LINES OF lt_removed TO mt_lines.
        APPEND LINES OF lt_added TO mt_lines.
        CLEAR: lt_removed, lt_added.
        ls_line-kind    = c_kind-context.
        ls_line-old_num = <ls_row>-old_num.
        ls_line-new_num = <ls_row>-new_num.
        ls_line-text    = strip_form_feed( <ls_row>-old ).
        APPEND ls_line TO mt_lines.
        CONTINUE.
      ENDIF.

      IF lv_result = zif_abapgit_definitions=>c_diff-delete
          OR lv_result = zif_abapgit_definitions=>c_diff-update.
        ls_line-kind    = c_kind-removed.
        ls_line-old_num = <ls_row>-old_num.
        ls_line-text    = strip_form_feed( <ls_row>-old ).
        APPEND ls_line TO lt_removed.
        CLEAR ls_line.
      ENDIF.

      IF lv_result = zif_abapgit_definitions=>c_diff-insert
          OR lv_result = zif_abapgit_definitions=>c_diff-update.
        ls_line-kind    = c_kind-added.
        ls_line-new_num = <ls_row>-new_num.
        ls_line-text    = strip_form_feed( <ls_row>-new ).
        APPEND ls_line TO lt_added.
      ENDIF.
    ENDLOOP.

    APPEND LINES OF lt_removed TO mt_lines.
    APPEND LINES OF lt_added TO mt_lines.

    LOOP AT mt_lines TRANSPORTING NO FIELDS WHERE kind <> c_kind-context.
      mv_changed_count = mv_changed_count + 1.
    ENDLOOP.

  ENDMETHOD.


  METHOD check_patchable.

    " The rows must be a complete, ordered edit script of old -> new:
    " old side (context + removed) = old blob, new side (context + added) = new blob
    DATA lv_old TYPE i.
    DATA lv_new TYPE i.
    DATA lv_text TYPE string.

    FIELD-SYMBOLS <ls_line> LIKE LINE OF mt_lines.

    mv_patchable = abap_false.

    LOOP AT mt_lines ASSIGNING <ls_line>.
      IF <ls_line>-kind = c_kind-context OR <ls_line>-kind = c_kind-removed.
        lv_old = lv_old + 1.
        READ TABLE it_old INTO lv_text INDEX lv_old.
        IF sy-subrc <> 0 OR <ls_line>-old_num <> lv_old OR lv_text <> <ls_line>-text.
          RETURN.
        ENDIF.
      ENDIF.
      IF <ls_line>-kind = c_kind-context OR <ls_line>-kind = c_kind-added.
        lv_new = lv_new + 1.
        READ TABLE it_new INTO lv_text INDEX lv_new.
        IF sy-subrc <> 0 OR <ls_line>-new_num <> lv_new OR lv_text <> <ls_line>-text.
          RETURN.
        ENDIF.
      ENDIF.
    ENDLOOP.

    IF lv_old = lines( it_old ) AND lv_new = lines( it_new ).
      mv_patchable = abap_true.
    ENDIF.

  ENDMETHOD.


  METHOD close_hunk.

    DATA ls_hunk TYPE ty_hunk.
    DATA lv_index TYPE i.
    DATA lv_old_found TYPE abap_bool.
    DATA lv_new_found TYPE abap_bool.

    FIELD-SYMBOLS <ls_line> LIKE LINE OF mt_lines.

    ls_hunk-id         = lines( mt_hunks ) + 1.
    ls_hunk-first_line = nmax( val1 = 1
                               val2 = iv_first_change - iv_context ).
    ls_hunk-last_line  = nmin( val1 = lines( mt_lines )
                               val2 = iv_last_change + iv_context ).

    " Start numbers: first line of the side in the hunk, or (empty side) the line before
    lv_index = ls_hunk-first_line - 1.
    WHILE lv_index > 0 AND ( ls_hunk-old_start = 0 OR ls_hunk-new_start = 0 ).
      READ TABLE mt_lines ASSIGNING <ls_line> INDEX lv_index.
      IF ls_hunk-old_start = 0 AND <ls_line>-old_num > 0.
        ls_hunk-old_start = <ls_line>-old_num.
      ENDIF.
      IF ls_hunk-new_start = 0 AND <ls_line>-new_num > 0.
        ls_hunk-new_start = <ls_line>-new_num.
      ENDIF.
      lv_index = lv_index - 1.
    ENDWHILE.

    LOOP AT mt_lines ASSIGNING <ls_line> FROM ls_hunk-first_line TO ls_hunk-last_line.
      <ls_line>-hunk = ls_hunk-id.
      CASE <ls_line>-kind.
        WHEN c_kind-context.
          ls_hunk-old_count = ls_hunk-old_count + 1.
          ls_hunk-new_count = ls_hunk-new_count + 1.
        WHEN c_kind-removed.
          ls_hunk-old_count = ls_hunk-old_count + 1.
          ls_hunk-removed   = ls_hunk-removed + 1.
        WHEN c_kind-added.
          ls_hunk-new_count = ls_hunk-new_count + 1.
          ls_hunk-added     = ls_hunk-added + 1.
      ENDCASE.
      IF lv_old_found = abap_false AND <ls_line>-old_num > 0.
        ls_hunk-old_start = <ls_line>-old_num.
        lv_old_found = abap_true.
      ENDIF.
      IF lv_new_found = abap_false AND <ls_line>-new_num > 0.
        ls_hunk-new_start = <ls_line>-new_num.
        lv_new_found = abap_true.
      ENDIF.
    ENDLOOP.

    ls_hunk-header = |@@ -{ ls_hunk-old_start },{ ls_hunk-old_count } | &&
                     |+{ ls_hunk-new_start },{ ls_hunk-new_count } @@ [hunk { ls_hunk-id }]|.

    APPEND ls_hunk TO mt_hunks.

  ENDMETHOD.


  METHOD create.

    DATA li_diff TYPE REF TO zif_abapgit_diff.

    li_diff = zcl_abapgit_diff_factory=>get( )->create(
      iv_new = iv_new
      iv_old = iv_old ).

    ro_diff = create_from_rows(
      it_rows    = li_diff->get( )
      iv_old     = iv_old
      iv_new     = iv_new
      iv_context = iv_context ).

  ENDMETHOD.


  METHOD create_from_rows.

    DATA lv_old TYPE string.
    DATA lv_new TYPE string.
    DATA lt_old TYPE string_table.
    DATA lt_new TYPE string_table.
    DATA lv_context TYPE i.

    CREATE OBJECT ro_diff.

    lv_old = to_text( iv_old ).
    lv_new = to_text( iv_new ).

    lt_old = split( lv_old ).
    lt_new = split( lv_new ).

    ro_diff->mv_new = iv_new.
    ro_diff->mv_new_ends_lf = ends_with_lf( lv_new ).
    ro_diff->mv_old_ends_lf = ends_with_lf( lv_old ).
    ro_diff->mv_old_count = lines( lt_old ).
    ro_diff->mv_new_count = lines( lt_new ).

    lv_context = nmax( val1 = 0
                       val2 = iv_context ).

    ro_diff->build_lines( it_rows ).
    ro_diff->build_hunks( lv_context ).
    ro_diff->check_patchable( it_old = lt_old
                              it_new = lt_new ).

  ENDMETHOD.


  METHOD ends_with_lf.
    DATA lv_len TYPE i.
    lv_len = strlen( iv_text ).
    IF lv_len > 0 AND substring( val = iv_text
                                 off = lv_len - 1 ) = cl_abap_char_utilities=>newline.
      rv_yes = abap_true.
    ENDIF.
  ENDMETHOD.


  METHOD ends_with_newline.
    " Like git: the last line of a side keeps that side's final newline state,
    " any other line is followed by a newline in its blob
    rv_yes = abap_true.
    CASE is_last-kind.
      WHEN c_kind-added.
        IF is_last-new_num = mv_new_count.
          rv_yes = mv_new_ends_lf.
        ENDIF.
      WHEN c_kind-removed.
        IF is_last-old_num = mv_old_count.
          rv_yes = mv_old_ends_lf.
        ENDIF.
      WHEN OTHERS.
        " Last line of both sides: a newline change is not selectable, keep the old state.
        " Last new line only: the old lines after it were removed, so the new state applies.
        IF is_last-old_num = mv_old_count.
          rv_yes = mv_old_ends_lf.
        ELSEIF is_last-new_num = mv_new_count.
          rv_yes = mv_new_ends_lf.
        ENDIF.
    ENDCASE.
  ENDMETHOD.


  METHOD get_hunks.
    rt_hunks = mt_hunks.
  ENDMETHOD.


  METHOD get_lines.
    rt_lines = mt_lines.
  ENDMETHOD.


  METHOD get_stats.

    FIELD-SYMBOLS <ls_hunk> LIKE LINE OF mt_hunks.

    CLEAR: ev_added, ev_removed.
    LOOP AT mt_hunks ASSIGNING <ls_hunk>.
      ev_added   = ev_added + <ls_hunk>-added.
      ev_removed = ev_removed + <ls_hunk>-removed.
    ENDLOOP.

  ENDMETHOD.


  METHOD has_changes.
    rv_yes = boolc( mt_hunks IS NOT INITIAL ).
  ENDMETHOD.


  METHOD is_binary.
    IF iv_old IS NOT INITIAL.
      rv_binary = zcl_abapgit_utils=>is_binary( iv_old ).
    ELSEIF iv_new IS NOT INITIAL.
      rv_binary = zcl_abapgit_utils=>is_binary( iv_new ).
    ENDIF.
  ENDMETHOD.


  METHOD is_patchable.
    rv_yes = mv_patchable.
  ENDMETHOD.


  METHOD raise_invalid_selection.
    zcx_abapgit_ortec_mcp=>raise(
      iv_status = 400
      iv_code   = `invalid_selection`
      iv_text   = iv_text ).
  ENDMETHOD.


  METHOD render_unified.

    DATA lt_text TYPE string_table.
    DATA lv_prefix TYPE string.

    FIELD-SYMBOLS <ls_hunk> LIKE LINE OF mt_hunks.
    FIELD-SYMBOLS <ls_line> LIKE LINE OF mt_lines.

    IF mt_hunks IS INITIAL.
      RETURN.
    ENDIF.

    APPEND |--- a{ iv_file }| TO lt_text.
    APPEND |+++ b{ iv_file }| TO lt_text.

    LOOP AT mt_hunks ASSIGNING <ls_hunk>.
      APPEND <ls_hunk>-header TO lt_text.
      LOOP AT mt_lines ASSIGNING <ls_line> FROM <ls_hunk>-first_line TO <ls_hunk>-last_line.
        " c fields lose trailing blanks in templates: the context marker needs a string
        IF <ls_line>-kind = c_kind-context.
          lv_prefix = ` `.
        ELSE.
          lv_prefix = <ls_line>-kind.
        ENDIF.
        APPEND |{ lv_prefix }{ <ls_line>-text }| TO lt_text.
      ENDLOOP.
    ENDLOOP.

    rv_text = concat_lines_of( table = lt_text
                               sep   = cl_abap_char_utilities=>newline ) && cl_abap_char_utilities=>newline.

  ENDMETHOD.


  METHOD resolve_line_selector.

    DATA lv_sign TYPE c LENGTH 1.
    DATA lv_from_text TYPE string.
    DATA lv_to_text TYPE string.
    DATA lv_from TYPE i.
    DATA lv_to TYPE i.
    DATA lv_num TYPE i.
    DATA ls_entry TYPE ty_num_index.

    FIND PCRE '^([+-])(\d{1,9})(?:-(\d{1,9}))?$' IN iv_selector
      SUBMATCHES lv_sign lv_from_text lv_to_text.
    IF sy-subrc <> 0.
      raise_invalid_selection( |Invalid line selector "{ iv_selector }", use +N, -N, +N-M or -N-M| ).
    ENDIF.

    lv_from = lv_from_text.
    lv_to = lv_from.
    IF lv_to_text IS NOT INITIAL.
      lv_to = lv_to_text.
    ENDIF.
    IF lv_to < lv_from.
      raise_invalid_selection( |Invalid line range "{ iv_selector }"| ).
    ENDIF.

    lv_num = lv_from.
    WHILE lv_num <= lv_to.
      IF lv_sign = '+'.
        READ TABLE it_added INTO ls_entry WITH TABLE KEY num = lv_num.
      ELSE.
        READ TABLE it_removed INTO ls_entry WITH TABLE KEY num = lv_num.
      ENDIF.
      IF sy-subrc <> 0.
        IF lv_sign = '+'.
          raise_invalid_selection( |Line +{ lv_num } is not an added line of this diff| ).
        ELSE.
          raise_invalid_selection( |Line -{ lv_num } is not a removed line of this diff| ).
        ENDIF.
      ENDIF.
      INSERT ls_entry-index INTO TABLE ct_indexes.
      lv_num = lv_num + 1.
    ENDWHILE.

  ENDMETHOD.


  METHOD resolve_selection.

    DATA lv_hunk TYPE i.
    DATA lv_selector TYPE string.
    DATA lt_removed TYPE ty_num_index_tt.
    DATA lt_added TYPE ty_num_index_tt.
    DATA ls_entry TYPE ty_num_index.

    FIELD-SYMBOLS <ls_hunk> LIKE LINE OF mt_hunks.
    FIELD-SYMBOLS <ls_line> LIKE LINE OF mt_lines.

    LOOP AT is_selection-hunks INTO lv_hunk.
      READ TABLE mt_hunks ASSIGNING <ls_hunk> WITH KEY id = lv_hunk.
      IF sy-subrc <> 0.
        raise_invalid_selection( |Unknown hunk { lv_hunk }, the file has { lines( mt_hunks ) } hunks| ).
      ENDIF.
      LOOP AT mt_lines TRANSPORTING NO FIELDS FROM <ls_hunk>-first_line TO <ls_hunk>-last_line
          WHERE kind <> c_kind-context.
        INSERT sy-tabix INTO TABLE rt_indexes.
      ENDLOOP.
    ENDLOOP.

    IF is_selection-lines IS INITIAL.
      RETURN.
    ENDIF.

    LOOP AT mt_lines ASSIGNING <ls_line> WHERE kind <> c_kind-context.
      ls_entry-index = sy-tabix.
      IF <ls_line>-kind = c_kind-added.
        ls_entry-num = <ls_line>-new_num.
        INSERT ls_entry INTO TABLE lt_added.
      ELSE.
        ls_entry-num = <ls_line>-old_num.
        INSERT ls_entry INTO TABLE lt_removed.
      ENDIF.
    ENDLOOP.

    LOOP AT is_selection-lines INTO lv_selector.
      CONDENSE lv_selector NO-GAPS.
      resolve_line_selector(
        EXPORTING
          iv_selector = lv_selector
          it_removed  = lt_removed
          it_added    = lt_added
        CHANGING
          ct_indexes  = rt_indexes ).
    ENDLOOP.

  ENDMETHOD.


  METHOD split.
    " Same statement as the abapGit diff engine, so line numbers match its rows
    SPLIT iv_text AT cl_abap_char_utilities=>newline INTO TABLE rt_lines.
  ENDMETHOD.


  METHOD strip_form_feed.
    " The abapGit diff marks a missing final newline with a form feed on the last line
    DATA lv_len TYPE i.
    rv_text = iv_text.
    lv_len = strlen( rv_text ).
    IF lv_len > 0 AND substring( val = rv_text
                                 off = lv_len - 1 ) = cl_abap_char_utilities=>form_feed.
      rv_text = substring( val = rv_text
                           len = lv_len - 1 ).
    ENDIF.
  ENDMETHOD.


  METHOD to_text.
    IF iv_data IS NOT INITIAL.
      rv_text = zcl_abapgit_convert=>xstring_to_string_utf8( iv_data ).
    ENDIF.
  ENDMETHOD.
ENDCLASS.

