CLASS ltcl_git_patch DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_git_patch DEFINITION LOCAL FRIENDS ltcl_git_patch.

"! Diff double: returns a fixed diff table and beacon list.
CLASS ltd_diff DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_diff PARTIALLY IMPLEMENTED.
    DATA mt_diff TYPE zif_abapgit_definitions=>ty_diffs_tt.
    DATA mt_beacons TYPE zif_abapgit_definitions=>ty_string_tt.
ENDCLASS.

CLASS ltd_diff IMPLEMENTATION.
  METHOD zif_abapgit_diff~get.
    rt_diff = mt_diff.
  ENDMETHOD.

  METHOD zif_abapgit_diff~get_beacons.
    rt_beacons = mt_beacons.
  ENDMETHOD.
ENDCLASS.

CLASS ltcl_git_patch DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.
  PRIVATE SECTION.
    METHODS build_files
      RETURNING
        VALUE(rt_files) TYPE zif_abapgit_gui_diff=>ty_file_diffs.
    METHODS add_diff
      IMPORTING
        iv_short  TYPE abap_bool
        iv_result TYPE c
        iv_beacon TYPE i DEFAULT 0
      CHANGING
        ct_diff   TYPE zif_abapgit_definitions=>ty_diffs_tt.

    METHODS normalize_fname FOR TESTING.
    METHODS escape_json FOR TESTING.
    METHODS nav_data_unbound_diff FOR TESTING.
    METHODS nav_data_hunks FOR TESTING.
    METHODS nav_data_empty_beacon FOR TESTING.
    METHODS nav_data_edge_cases FOR TESTING.
    METHODS nav_json FOR TESTING.
    METHODS nav_json_empty FOR TESTING.
    METHODS file_detail_json FOR TESTING.
    METHODS nav_data_script FOR TESTING.
    METHODS scripts_and_styles FOR TESTING.
ENDCLASS.

CLASS ltcl_git_patch IMPLEMENTATION.

  METHOD add_diff.
    DATA ls_diff TYPE zif_abapgit_definitions=>ty_diff.
    ls_diff-short  = iv_short.
    ls_diff-result = iv_result.
    ls_diff-beacon = iv_beacon.
    APPEND ls_diff TO ct_diff.
  ENDMETHOD.


  METHOD build_files.
    " File 0: no diff object. File 1: two hunks, rows 1..10:
    "  1 hidden | 2 ins | 3 del | 4 upd | 5 same | 6 same | 7 ins | 8 hidden | 9 same | 10 del (beacon 1)
    DATA lo_diff TYPE REF TO ltd_diff.
    DATA ls_file TYPE zif_abapgit_gui_diff=>ty_file_diff.

    ls_file-path     = '/src/'.
    ls_file-filename = 'zunbound.prog.abap'.
    ls_file-obj_type = 'PROG'.
    ls_file-obj_name = 'ZUNBOUND'.
    ls_file-lstate   = 'D'.
    ls_file-rstate   = 'A'.
    APPEND ls_file TO rt_files.

    CREATE OBJECT lo_diff.
    add_diff( EXPORTING iv_short = abap_false iv_result = '' CHANGING ct_diff = lo_diff->mt_diff ).
    add_diff( EXPORTING iv_short = abap_true iv_result = zif_abapgit_definitions=>c_diff-insert CHANGING ct_diff = lo_diff->mt_diff ).
    add_diff( EXPORTING iv_short = abap_true iv_result = zif_abapgit_definitions=>c_diff-delete CHANGING ct_diff = lo_diff->mt_diff ).
    add_diff( EXPORTING iv_short = abap_true iv_result = zif_abapgit_definitions=>c_diff-update CHANGING ct_diff = lo_diff->mt_diff ).
    add_diff( EXPORTING iv_short = abap_true iv_result = '' CHANGING ct_diff = lo_diff->mt_diff ).
    add_diff( EXPORTING iv_short = abap_true iv_result = '' CHANGING ct_diff = lo_diff->mt_diff ).
    add_diff( EXPORTING iv_short = abap_true iv_result = zif_abapgit_definitions=>c_diff-insert CHANGING ct_diff = lo_diff->mt_diff ).
    add_diff( EXPORTING iv_short = abap_false iv_result = '' CHANGING ct_diff = lo_diff->mt_diff ).
    add_diff( EXPORTING iv_short = abap_true iv_result = '' CHANGING ct_diff = lo_diff->mt_diff ).
    add_diff( EXPORTING iv_short = abap_true iv_result = zif_abapgit_definitions=>c_diff-delete iv_beacon = 1
              CHANGING ct_diff = lo_diff->mt_diff ).
    APPEND 'METHOD foo.' TO lo_diff->mt_beacons.

    CLEAR ls_file.
    ls_file-path     = '/src/sub/'.
    ls_file-filename = 'zcl_x.clas.abap'.
    ls_file-obj_type = 'CLAS'.
    ls_file-obj_name = 'ZCL_X'.
    ls_file-lstate   = 'M'.
    ls_file-rstate   = 'M'.
    ls_file-o_diff   = lo_diff.
    APPEND ls_file TO rt_files.
  ENDMETHOD.


  METHOD normalize_fname.
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_git_patch=>normalize_fname(
              iv_path     = '/src/sub/'
              iv_filename = 'zcl_x.clas.abap' )
      exp = '_src_sub__zcl_x_clas_abap' ).
  ENDMETHOD.


  METHOD nav_data_edge_cases.
    " Empty input, a bound diff without rows, and a hunk without changed rows
    DATA lo_empty TYPE REF TO ltd_diff.
    DATA lo_same TYPE REF TO ltd_diff.
    DATA ls_file TYPE zif_abapgit_gui_diff=>ty_file_diff.
    DATA lt_files TYPE zif_abapgit_gui_diff=>ty_file_diffs.
    DATA lt_data TYPE zcl_abapgit_ortec_git_patch=>ty_file_info_tt.
    DATA ls_info TYPE zcl_abapgit_ortec_git_patch=>ty_file_info.

    lt_data = zcl_abapgit_ortec_git_patch=>build_nav_data( lt_files ).
    cl_abap_unit_assert=>assert_initial( lt_data ).
    cl_abap_unit_assert=>assert_char_np(
      act = zcl_abapgit_ortec_git_patch=>render_nav_data_script( lt_files )->render( )
      exp = '*ortec-patch-details*' ).

    CREATE OBJECT lo_empty.
    ls_file-path     = '/'.
    ls_file-filename = 'empty.txt'.
    ls_file-o_diff   = lo_empty.
    APPEND ls_file TO lt_files.

    CREATE OBJECT lo_same.
    add_diff( EXPORTING iv_short = abap_true iv_result = '' CHANGING ct_diff = lo_same->mt_diff ).
    ls_file-filename = 'same.txt'.
    ls_file-o_diff   = lo_same.
    APPEND ls_file TO lt_files.

    lt_data = zcl_abapgit_ortec_git_patch=>build_nav_data( lt_files ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_data ) exp = 2 ).
    READ TABLE lt_data INTO ls_info INDEX 1.
    cl_abap_unit_assert=>assert_initial( ls_info-hunks ).
    READ TABLE lt_data INTO ls_info INDEX 2.
    cl_abap_unit_assert=>assert_equals( act = lines( ls_info-hunks ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_git_patch=>render_file_detail_json( ls_info )
      exp = '{"hunks":[{"sec":1,"text":"---","ins":0,"del":0,"subs":[]}]}' ).
  ENDMETHOD.


  METHOD escape_json.
    DATA lv_in TYPE string.
    lv_in = `a\b"c` && cl_abap_char_utilities=>cr_lf && `d` && cl_abap_char_utilities=>newline && `e</f`.
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_git_patch=>escape_json( lv_in )
      exp = `a\\b\"c\nd\ne<\/f` ).
  ENDMETHOD.


  METHOD nav_data_unbound_diff.
    DATA lt_data TYPE zcl_abapgit_ortec_git_patch=>ty_file_info_tt.
    DATA ls_info TYPE zcl_abapgit_ortec_git_patch=>ty_file_info.

    lt_data = zcl_abapgit_ortec_git_patch=>build_nav_data( build_files( ) ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_data ) exp = 2 ).
    READ TABLE lt_data INTO ls_info INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_info-file_index exp = 0 ).
    cl_abap_unit_assert=>assert_equals( act = ls_info-nfname exp = '_src__zunbound_prog_abap' ).
    cl_abap_unit_assert=>assert_equals( act = ls_info-obj_name exp = 'ZUNBOUND' ).
    cl_abap_unit_assert=>assert_equals( act = ls_info-lstate exp = 'D' ).
    cl_abap_unit_assert=>assert_initial( ls_info-hunks ).
    cl_abap_unit_assert=>assert_equals( act = ls_info-total_insert exp = 0 ).
  ENDMETHOD.


  METHOD nav_data_hunks.
    DATA lt_data TYPE zcl_abapgit_ortec_git_patch=>ty_file_info_tt.
    DATA ls_info TYPE zcl_abapgit_ortec_git_patch=>ty_file_info.
    DATA ls_hunk TYPE zcl_abapgit_ortec_git_patch=>ty_hunk_info.
    DATA ls_sub TYPE zcl_abapgit_ortec_git_patch=>ty_subblock_info.

    lt_data = zcl_abapgit_ortec_git_patch=>build_nav_data( build_files( ) ).
    READ TABLE lt_data INTO ls_info INDEX 2.

    cl_abap_unit_assert=>assert_equals( act = ls_info-file_index exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = ls_info-total_insert exp = 3 ).
    cl_abap_unit_assert=>assert_equals( act = ls_info-total_delete exp = 3 ).
    cl_abap_unit_assert=>assert_equals( act = lines( ls_info-hunks ) exp = 2 ).

    " Hunk 1: beacon taken from the row 8 lines below the hunk start
    READ TABLE ls_info-hunks INTO ls_hunk INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_hunk-section_num exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = ls_hunk-beacon_text exp = 'METHOD foo.' ).
    cl_abap_unit_assert=>assert_equals( act = ls_hunk-inserted exp = 3 ).
    cl_abap_unit_assert=>assert_equals( act = ls_hunk-deleted exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = lines( ls_hunk-subblocks ) exp = 2 ).
    READ TABLE ls_hunk-subblocks INTO ls_sub INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_sub-first_line exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = ls_sub-last_line exp = 4 ).
    cl_abap_unit_assert=>assert_equals( act = ls_sub-inserted exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = ls_sub-deleted exp = 2 ).
    READ TABLE ls_hunk-subblocks INTO ls_sub INDEX 2.
    cl_abap_unit_assert=>assert_equals( act = ls_sub-first_line exp = 7 ).
    cl_abap_unit_assert=>assert_equals( act = ls_sub-last_line exp = 7 ).
    cl_abap_unit_assert=>assert_equals( act = ls_sub-inserted exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = ls_sub-deleted exp = 0 ).

    " Hunk 2: no row 8 below and no beacon -> placeholder; block open at end of file
    READ TABLE ls_info-hunks INTO ls_hunk INDEX 2.
    cl_abap_unit_assert=>assert_equals( act = ls_hunk-section_num exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = ls_hunk-beacon_text exp = '---' ).
    cl_abap_unit_assert=>assert_equals( act = ls_hunk-inserted exp = 0 ).
    cl_abap_unit_assert=>assert_equals( act = ls_hunk-deleted exp = 1 ).
    READ TABLE ls_hunk-subblocks INTO ls_sub INDEX 1.
    cl_abap_unit_assert=>assert_subrc( ).
    cl_abap_unit_assert=>assert_equals( act = ls_sub-first_line exp = 10 ).
    cl_abap_unit_assert=>assert_equals( act = ls_sub-deleted exp = 1 ).
  ENDMETHOD.


  METHOD nav_data_empty_beacon.
    " A beacon index that points outside the beacon list falls back to the placeholder
    DATA lo_diff TYPE REF TO ltd_diff.
    DATA ls_file TYPE zif_abapgit_gui_diff=>ty_file_diff.
    DATA lt_files TYPE zif_abapgit_gui_diff=>ty_file_diffs.
    DATA lt_data TYPE zcl_abapgit_ortec_git_patch=>ty_file_info_tt.
    DATA ls_info TYPE zcl_abapgit_ortec_git_patch=>ty_file_info.
    DATA ls_hunk TYPE zcl_abapgit_ortec_git_patch=>ty_hunk_info.

    CREATE OBJECT lo_diff.
    add_diff( EXPORTING iv_short = abap_true iv_result = zif_abapgit_definitions=>c_diff-update iv_beacon = 5
              CHANGING ct_diff = lo_diff->mt_diff ).
    ls_file-path     = '/'.
    ls_file-filename = 'a.txt'.
    ls_file-o_diff   = lo_diff.
    APPEND ls_file TO lt_files.

    lt_data = zcl_abapgit_ortec_git_patch=>build_nav_data( lt_files ).
    READ TABLE lt_data INTO ls_info INDEX 1.
    READ TABLE ls_info-hunks INTO ls_hunk INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_hunk-beacon_text exp = '---' ).
    cl_abap_unit_assert=>assert_equals( act = ls_info-total_insert exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = ls_info-total_delete exp = 1 ).
  ENDMETHOD.


  METHOD nav_json.
    DATA lv_json TYPE string.

    lv_json = zcl_abapgit_ortec_git_patch=>render_nav_json(
      zcl_abapgit_ortec_git_patch=>build_nav_data( build_files( ) ) ).

    cl_abap_unit_assert=>assert_char_cp( act = lv_json exp = '[{"idx":0,*},{"idx":1,*}]' ).
    cl_abap_unit_assert=>assert_char_cp(
      act = lv_json
      exp = '*"filename":"zunbound.prog.abap","path":"/src/","nfname":"_src__zunbound_prog_abap"*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_json exp = '*"lstate":"D","rstate":"A","ins":0,"del":0,"hasHunks":0}*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_json exp = '*"lstate":"M","rstate":"M","ins":3,"del":3,"hasHunks":1}*' ).
  ENDMETHOD.


  METHOD nav_json_empty.
    DATA lt_data TYPE zcl_abapgit_ortec_git_patch=>ty_file_info_tt.
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_git_patch=>render_nav_json( lt_data )
      exp = '[]' ).
  ENDMETHOD.


  METHOD file_detail_json.
    DATA lt_data TYPE zcl_abapgit_ortec_git_patch=>ty_file_info_tt.
    DATA ls_info TYPE zcl_abapgit_ortec_git_patch=>ty_file_info.

    lt_data = zcl_abapgit_ortec_git_patch=>build_nav_data( build_files( ) ).
    READ TABLE lt_data INTO ls_info INDEX 2.

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_git_patch=>render_file_detail_json( ls_info )
      exp = '{"hunks":[{"sec":1,"text":"METHOD foo.","ins":3,"del":2,"subs":[{"f":2,"l":4,"i":2,"d":2},'
         && '{"f":7,"l":7,"i":1,"d":0}]},{"sec":2,"text":"---","ins":0,"del":1,"subs":[{"f":10,"l":10,"i":0,"d":1}]}]}' ).

    CLEAR ls_info-hunks.
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_git_patch=>render_file_detail_json( ls_info )
      exp = '{"hunks":[]}' ).
  ENDMETHOD.


  METHOD nav_data_script.
    DATA lv_html TYPE string.

    lv_html = zcl_abapgit_ortec_git_patch=>render_nav_data_script( build_files( ) )->render( ).

    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*<script>window.ortecPatchNav=[{"idx":0,*' ).
    " Only files with hunks get a detail block
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*id="ortec-patch-details-1">{"hunks":[*' ).
    cl_abap_unit_assert=>assert_char_np( act = lv_html exp = '*ortec-patch-details-0*' ).
  ENDMETHOD.


  METHOD scripts_and_styles.
    DATA lv_html TYPE string.

    lv_html = zcl_abapgit_ortec_git_patch=>render_styles( )->render( ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '<style>*.ortec-sidebar*</style>*' ).

    lv_html = zcl_abapgit_ortec_git_patch=>render_scripts( )->render( ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*window.ortecPatchNav*' ).
  ENDMETHOD.

ENDCLASS.
