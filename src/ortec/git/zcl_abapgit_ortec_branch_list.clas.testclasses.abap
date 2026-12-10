CLASS ltcl_branch_list DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_branch_list DEFINITION LOCAL FRIENDS ltcl_branch_list.

"! Branch list double returned by the git transport double.
CLASS ltd_branch_list DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_git_branch_list PARTIALLY IMPLEMENTED.
    DATA mt_branches TYPE zif_abapgit_git_definitions=>ty_git_branch_list_tt.
    DATA mv_head_symref TYPE string.
ENDCLASS.

CLASS ltd_branch_list IMPLEMENTATION.
  METHOD zif_abapgit_git_branch_list~get_branches_only.
    rt_branches = mt_branches.
  ENDMETHOD.

  METHOD zif_abapgit_git_branch_list~get_head_symref.
    rv_head_symref = mv_head_symref.
  ENDMETHOD.
ENDCLASS.

"! Git transport double: no HTTP, returns the configured branch list.
CLASS ltd_git_transport DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_git_transport.
    DATA mo_list TYPE REF TO ltd_branch_list.
ENDCLASS.

CLASS ltd_git_transport IMPLEMENTATION.
  METHOD zif_abapgit_git_transport~branches.
    ri_branch_list = mo_list.
  ENDMETHOD.
ENDCLASS.

"! Protocol v2 double: returns prepared tip commit objects.
CLASS ltd_v2 DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_gitv2_porcelain PARTIALLY IMPLEMENTED.
    DATA mt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA mt_requested TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA mv_raise TYPE abap_bool.
    DATA mv_raise_last_days TYPE abap_bool.
ENDCLASS.

CLASS ltd_v2 IMPLEMENTATION.
  METHOD zif_abapgit_gitv2_porcelain~list_no_blobs_multi.
    mt_requested = it_sha1.
    IF mv_raise = abap_true.
      zcx_abapgit_exception=>raise( 'v2 fetch failed' ).
    ENDIF.
    rt_objects = mt_objects.
  ENDMETHOD.

  METHOD zif_abapgit_gitv2_porcelain~commits_last_days.
    IF mv_raise_last_days = abap_true.
      zcx_abapgit_exception=>raise( 'v2 commit fetch failed' ).
    ENDIF.
    rt_objects = mt_objects.
  ENDMETHOD.
ENDCLASS.

"! GUI services double collecting deferred scripts in real HTML parts.
CLASS ltd_gui_services DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_gui_services PARTIALLY IMPLEMENTED.
    DATA mo_parts TYPE REF TO zcl_abapgit_html_parts.
    METHODS constructor.
ENDCLASS.

CLASS ltd_gui_services IMPLEMENTATION.
  METHOD constructor.
    CREATE OBJECT mo_parts.
  ENDMETHOD.

  METHOD zif_abapgit_gui_services~get_html_parts.
    ro_parts = mo_parts.
  ENDMETHOD.

  METHOD zif_abapgit_gui_services~register_event_handler.
    RETURN.
  ENDMETHOD.

  METHOD zif_abapgit_gui_services~get_hotkeys_ctl.
    RETURN.
  ENDMETHOD.
ENDCLASS.

"! Online repository double for switch mode.
CLASS ltd_repo DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_repo_online PARTIALLY IMPLEMENTED.
    DATA mv_selected_branch TYPE string.
    DATA mv_switch_origin_called TYPE abap_bool.
ENDCLASS.

CLASS ltd_repo IMPLEMENTATION.
  METHOD zif_abapgit_repo_online~get_url.
    rv_url = 'https://example.com/ortec/branch_list.git'.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~get_selected_branch.
    rv_name = 'refs/heads/main'.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~select_commit.
    RETURN.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~switch_origin.
    mv_switch_origin_called = abap_true.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~select_branch.
    mv_selected_branch = iv_branch_name.
  ENDMETHOD.
ENDCLASS.

"! Repository service double returning the online repository double.
CLASS ltd_repo_srv DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_repo_srv PARTIALLY IMPLEMENTED.
    DATA mo_repo TYPE REF TO ltd_repo.
ENDCLASS.

CLASS ltd_repo_srv IMPLEMENTATION.
  METHOD zif_abapgit_repo_srv~get.
    ri_repo = mo_repo.
  ENDMETHOD.
ENDCLASS.

"! Popups double: the create-branch popup is always cancelled.
CLASS ltd_popups DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_popups PARTIALLY IMPLEMENTED.
ENDCLASS.

CLASS ltd_popups IMPLEMENTATION.
  METHOD zif_abapgit_popups~create_branch_popup.
    ev_cancel = abap_true.
  ENDMETHOD.
ENDCLASS.

CLASS ltcl_branch_list DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.
  PRIVATE SECTION.
    CONSTANTS c_url TYPE string VALUE 'https://example.com/ortec/branch_list.git'.
    CONSTANTS c_sha_main TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'.
    CONSTANTS c_sha_feat TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb'.
    CONSTANTS c_sha_fix TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE 'cccccccccccccccccccccccccccccccccccccccc'.

    DATA mo_list TYPE REF TO ltd_branch_list.
    DATA mo_transport TYPE REF TO ltd_git_transport.
    DATA mo_v2 TYPE REF TO ltd_v2.
    DATA mo_gui_services TYPE REF TO ltd_gui_services.

    METHODS setup RAISING zcx_abapgit_exception.
    METHODS teardown.
    METHODS add_branch
      IMPORTING
        iv_name    TYPE string
        iv_display TYPE string
        iv_sha1    TYPE zif_abapgit_git_definitions=>ty_sha1 OPTIONAL
        iv_is_head TYPE abap_bool DEFAULT abap_false.
    METHODS setup_default_branches.
    METHODS group_keys
      IMPORTING
        io_cut         TYPE REF TO zcl_abapgit_ortec_branch_list
      RETURNING
        VALUE(rv_keys) TYPE string.
    METHODS fire
      IMPORTING
        io_cut          TYPE REF TO zcl_abapgit_ortec_branch_list
        iv_action       TYPE string
        iv_getdata      TYPE string OPTIONAL
      RETURNING
        VALUE(rs_state) TYPE zif_abapgit_gui_event_handler=>ty_handling_result
      RAISING
        zcx_abapgit_exception.

    METHODS groups_and_filters FOR TESTING RAISING zcx_abapgit_exception.
    METHODS head_group_without_symref FOR TESTING RAISING zcx_abapgit_exception.
    METHODS hide_branch_and_head FOR TESTING RAISING zcx_abapgit_exception.
    METHODS no_branches_raises FOR TESTING.
    METHODS no_branches_with_new_option FOR TESTING RAISING zcx_abapgit_exception.
    METHODS classify_prefixes FOR TESTING RAISING zcx_abapgit_exception.
    METHODS commit_dates_skip_missing FOR TESTING RAISING zcx_abapgit_exception.
    METHODS commit_dates_fetch_failure FOR TESTING RAISING zcx_abapgit_exception.
    METHODS commit_dates_fastpath_retry FOR TESTING RAISING zcx_abapgit_exception.
    METHODS render_page FOR TESTING RAISING zcx_abapgit_exception.
    METHODS render_items FOR TESTING RAISING zcx_abapgit_exception.
    METHODS events_picker_mode FOR TESTING RAISING zcx_abapgit_exception.
    METHODS switch_mode_selects_branch FOR TESTING RAISING zcx_abapgit_exception.
    METHODS switch_mode_new_branch FOR TESTING RAISING zcx_abapgit_exception.
ENDCLASS.

CLASS ltcl_branch_list IMPLEMENTATION.

  METHOD setup.
    DATA ls_commit TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA ls_object TYPE zif_abapgit_definitions=>ty_object.

    CREATE OBJECT mo_list.
    CREATE OBJECT mo_transport.
    mo_transport->mo_list = mo_list.
    CREATE OBJECT mo_v2.

    " Tip commits: main and feature have one; the bugfix tip has none
    ls_commit-tree      = '1111111111111111111111111111111111111111'.
    ls_commit-author    = 'Tester <tester@example.com> 1700000000 +0000'.
    ls_commit-committer = ls_commit-author.
    ls_commit-body      = 'msg'.
    ls_object-type = zif_abapgit_git_definitions=>c_type-commit.
    ls_object-data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    ls_object-sha1 = c_sha_main.
    APPEND ls_object TO mo_v2->mt_objects.
    ls_commit-author    = 'Tester <tester@example.com> 1600000000 +0000'.
    ls_commit-committer = ls_commit-author.
    ls_object-data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    ls_object-sha1 = c_sha_feat.
    APPEND ls_object TO mo_v2->mt_objects.
    " Non-commit objects are ignored
    CLEAR ls_object.
    ls_object-type = zif_abapgit_git_definitions=>c_type-tree.
    ls_object-sha1 = c_sha_fix.
    APPEND ls_object TO mo_v2->mt_objects.

    zcl_abapgit_git_injector=>set_git_transport( mo_transport ).
    zcl_abapgit_git_injector=>set_v2_porcelain( mo_v2 ).
    CREATE OBJECT mo_gui_services.
    zcl_abapgit_ui_injector=>set_gui_services( mo_gui_services ).
  ENDMETHOD.


  METHOD teardown.
    DATA li_gui_services TYPE REF TO zif_abapgit_gui_services.
    DATA li_popups TYPE REF TO zif_abapgit_popups.

    zcl_abapgit_git_injector=>set_git_transport( ).
    zcl_abapgit_git_injector=>set_v2_porcelain( ).
    zcl_abapgit_ui_injector=>set_gui_services( li_gui_services ).
    zcl_abapgit_ui_injector=>set_popups( li_popups ).
    zcl_abapgit_repo_srv=>inject_instance( ).
  ENDMETHOD.


  METHOD add_branch.
    DATA ls_branch TYPE zif_abapgit_git_definitions=>ty_git_branch.
    ls_branch-name         = iv_name.
    ls_branch-display_name = iv_display.
    ls_branch-sha1         = iv_sha1.
    ls_branch-is_head      = iv_is_head.
    APPEND ls_branch TO mo_list->mt_branches.
  ENDMETHOD.


  METHOD setup_default_branches.
    mo_list->mv_head_symref = 'refs/heads/main'.
    add_branch( iv_name = 'refs/heads/main' iv_display = 'main' iv_sha1 = c_sha_main ).
    add_branch( iv_name = 'refs/heads/feature/x' iv_display = 'feature/x' iv_sha1 = c_sha_feat ).
    add_branch( iv_name = 'refs/heads/misc' iv_display = 'misc' ).
    add_branch( iv_name = 'refs/heads/bugfix/y' iv_display = 'bugfix/y' iv_sha1 = c_sha_fix ).
    " Removed: nameless entry and a HEAD entry that is not the symbolic HEAD target
    add_branch( iv_name = '' iv_display = 'nameless' ).
    add_branch( iv_name = 'HEAD' iv_display = 'HEAD' iv_sha1 = c_sha_main iv_is_head = abap_true ).
  ENDMETHOD.


  METHOD group_keys.
    FIELD-SYMBOLS <ls_group> LIKE LINE OF io_cut->mt_groups.
    LOOP AT io_cut->mt_groups ASSIGNING <ls_group>.
      IF rv_keys IS NOT INITIAL.
        rv_keys = rv_keys && ','.
      ENDIF.
      rv_keys = rv_keys && <ls_group>-key && |({ lines( <ls_group>-items ) })|.
    ENDLOOP.
  ENDMETHOD.


  METHOD fire.
    rs_state = io_cut->zif_abapgit_gui_event_handler~on_event(
      zcl_abapgit_gui_event=>new(
        iv_action  = iv_action
        iv_getdata = iv_getdata ) ).
  ENDMETHOD.


  METHOD groups_and_filters.
    DATA lo_cut TYPE REF TO zcl_abapgit_ortec_branch_list.
    DATA ls_branch TYPE zif_abapgit_git_definitions=>ty_git_branch.
    DATA ls_group LIKE LINE OF lo_cut->mt_groups.
    DATA ls_item LIKE LINE OF ls_group-items.

    setup_default_branches( ).

    lo_cut = zcl_abapgit_ortec_branch_list=>create(
      iv_url            = c_url
      iv_default_branch = 'refs/heads/main' ).

    " Sorted by display name; nameless and stale HEAD entries removed
    cl_abap_unit_assert=>assert_equals( act = lines( lo_cut->mt_branches ) exp = 4 ).
    READ TABLE lo_cut->mt_branches INTO ls_branch INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_branch-display_name exp = 'bugfix/y' ).

    cl_abap_unit_assert=>assert_equals(
      act = group_keys( lo_cut )
      exp = 'current(1),feature(1),bugfix(1),other(1)' ).

    " Unique non-initial tip SHA1s are requested in one call
    cl_abap_unit_assert=>assert_equals( act = lines( mo_v2->mt_requested ) exp = 3 ).

    READ TABLE lo_cut->mt_groups INTO ls_group INDEX 1.
    READ TABLE ls_group-items INTO ls_item INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_item-last_changed_text exp = '2023-11-14' ).
    cl_abap_unit_assert=>assert_equals( act = ls_item-last_changed_sort exp = '1700000000' ).
    cl_abap_unit_assert=>assert_equals( act = ls_item-sort_name exp = 'main' ).

    READ TABLE lo_cut->mt_groups INTO ls_group INDEX 3.
    READ TABLE ls_group-items INTO ls_item INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_item-branch-display_name exp = 'bugfix/y' ).
    cl_abap_unit_assert=>assert_initial( ls_item-last_changed_text ).

    cl_abap_unit_assert=>assert_equals( act = lo_cut->is_fulfilled( ) exp = abap_false ).
    cl_abap_unit_assert=>assert_equals( act = lo_cut->was_cancelled( ) exp = abap_false ).
  ENDMETHOD.


  METHOD head_group_without_symref.
    DATA lo_cut TYPE REF TO zcl_abapgit_ortec_branch_list.

    add_branch( iv_name = 'HEAD' iv_display = 'HEAD' iv_sha1 = c_sha_main iv_is_head = abap_true ).
    add_branch( iv_name = 'refs/heads/master' iv_display = 'master' iv_sha1 = c_sha_main ).
    add_branch( iv_name = 'refs/heads/development/5.1.x' iv_display = 'development/5.1.x' ).
    add_branch( iv_name = 'refs/heads/hotfix/h' iv_display = 'hotfix/h' ).
    add_branch( iv_name = 'refs/heads/release/1' iv_display = 'release/1' ).
    add_branch( iv_name = 'refs/heads/releases/2' iv_display = 'releases/2' ).
    add_branch( iv_name = 'refs/heads/task/3' iv_display = 'task/3' ).
    add_branch( iv_name = 'refs/heads/support/4' iv_display = 'support/4' ).

    lo_cut = zcl_abapgit_ortec_branch_list=>create( c_url ).

    cl_abap_unit_assert=>assert_equals(
      act = group_keys( lo_cut )
      exp = 'head(1),main(1),development(1),hotfix(1),release(1),releases(1),task(1),support(1)' ).
  ENDMETHOD.


  METHOD hide_branch_and_head.
    DATA lo_cut TYPE REF TO zcl_abapgit_ortec_branch_list.
    DATA ls_branch TYPE zif_abapgit_git_definitions=>ty_git_branch.

    setup_default_branches( ).

    lo_cut = zcl_abapgit_ortec_branch_list=>create(
      iv_url         = c_url
      iv_hide_branch = 'refs/heads/feature/x'
      iv_hide_head   = abap_true ).

    cl_abap_unit_assert=>assert_equals( act = lines( lo_cut->mt_branches ) exp = 3 ).
    READ TABLE lo_cut->mt_branches WITH KEY name_key COMPONENTS name = 'refs/heads/feature/x' TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc( exp = 4 ).
    READ TABLE lo_cut->mt_branches INTO ls_branch WITH KEY name_key COMPONENTS name = 'HEAD'.
    cl_abap_unit_assert=>assert_subrc( exp = 4 ).
    " Without a default branch, main is a stable branch
    cl_abap_unit_assert=>assert_equals(
      act = group_keys( lo_cut )
      exp = 'main(1),bugfix(1),other(1)' ).
  ENDMETHOD.


  METHOD no_branches_raises.
    TRY.
        zcl_abapgit_ortec_branch_list=>create( c_url ).
        cl_abap_unit_assert=>fail( 'Empty branch list must raise' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.


  METHOD no_branches_with_new_option.
    DATA lo_cut TYPE REF TO zcl_abapgit_ortec_branch_list.
    DATA lv_html TYPE string.

    lo_cut = zcl_abapgit_ortec_branch_list=>create(
      iv_url             = c_url
      iv_show_new_option = abap_true ).

    cl_abap_unit_assert=>assert_initial( lo_cut->mt_groups ).
    cl_abap_unit_assert=>assert_initial( mo_v2->mt_requested ).

    lv_html = lo_cut->zif_abapgit_gui_renderable~render( )->render( ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*+ Create New Branch*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*Select Branch*' ).
    cl_abap_unit_assert=>assert_char_np( act = lv_html exp = '*ortec-bp-group*' ).
  ENDMETHOD.


  METHOD classify_prefixes.
    DATA lo_cut TYPE REF TO zcl_abapgit_ortec_branch_list.

    add_branch( iv_name = 'refs/heads/main' iv_display = 'main' ).
    lo_cut = zcl_abapgit_ortec_branch_list=>create(
      iv_url            = c_url
      iv_default_branch = 'refs/heads/develop' ).

    " Current branch, matched by full name or by display name
    cl_abap_unit_assert=>assert_equals( act = lo_cut->classify_branch(
      iv_branch_name = 'REFS/HEADS/DEVELOP' iv_display_name = 'x' ) exp = 'current' ).
    cl_abap_unit_assert=>assert_equals( act = lo_cut->classify_branch(
      iv_display_name = 'Develop' ) exp = 'current' ).
    " HEAD only when flagged
    cl_abap_unit_assert=>assert_equals( act = lo_cut->classify_branch(
      iv_display_name = 'HEAD' iv_is_head = abap_true ) exp = 'head' ).
    cl_abap_unit_assert=>assert_equals( act = lo_cut->classify_branch(
      iv_display_name = 'HEAD' ) exp = 'other' ).
    cl_abap_unit_assert=>assert_equals( act = lo_cut->classify_branch(
      iv_display_name = 'trunk' ) exp = 'main' ).
    cl_abap_unit_assert=>assert_equals( act = lo_cut->classify_branch(
      iv_display_name = 'development' ) exp = 'main' ).
    cl_abap_unit_assert=>assert_equals( act = lo_cut->classify_branch(
      iv_display_name = 'release' ) exp = 'main' ).
    cl_abap_unit_assert=>assert_equals( act = lo_cut->classify_branch(
      iv_display_name = 'feat/a' ) exp = 'feature' ).
    cl_abap_unit_assert=>assert_equals( act = lo_cut->classify_branch(
      iv_display_name = 'bug/a' ) exp = 'bugfix' ).
    cl_abap_unit_assert=>assert_equals( act = lo_cut->classify_branch(
      iv_display_name = 'fix/a' ) exp = 'bugfix' ).
    cl_abap_unit_assert=>assert_equals( act = lo_cut->classify_branch(
      iv_display_name = 'hf/a' ) exp = 'hotfix' ).
    cl_abap_unit_assert=>assert_equals( act = lo_cut->classify_branch(
      iv_display_name = 'rel/a' ) exp = 'release' ).
    cl_abap_unit_assert=>assert_equals( act = lo_cut->classify_branch(
      iv_display_name = 'Feature/Upper' ) exp = 'feature' ).
  ENDMETHOD.


  METHOD commit_dates_skip_missing.
    DATA lo_cut TYPE REF TO zcl_abapgit_ortec_branch_list.
    DATA lt_items TYPE zcl_abapgit_ortec_branch_list=>ty_group_items_tt.
    DATA ls_item LIKE LINE OF lt_items.
    DATA ls_commit TYPE zif_abapgit_git_definitions=>ty_commit.

    add_branch( iv_name = 'refs/heads/main' iv_display = 'main' iv_sha1 = c_sha_main ).
    lo_cut = zcl_abapgit_ortec_branch_list=>create( c_url ).

    " Preloaded tip commits are reused; a commit without time is skipped
    CLEAR lo_cut->mt_tip_commits.
    ls_commit-sha1 = c_sha_feat.
    APPEND ls_commit TO lo_cut->mt_tip_commits.
    CLEAR mo_v2->mt_requested.

    ls_item-branch-sha1 = c_sha_feat.
    APPEND ls_item TO lt_items.
    ls_item-branch-sha1 = c_sha_fix.
    APPEND ls_item TO lt_items.

    lo_cut->fill_last_commit_dates( CHANGING ct_items = lt_items ).

    cl_abap_unit_assert=>assert_initial( mo_v2->mt_requested ).
    LOOP AT lt_items INTO ls_item.
      cl_abap_unit_assert=>assert_initial( ls_item-last_changed_text ).
    ENDLOOP.
  ENDMETHOD.


  METHOD commit_dates_fetch_failure.
    " A failing v2 fetch leaves the dates empty. The tip has no branch name,
    " so the network-only v1 fallback is not attempted (no HTTP in tests).
    DATA lo_cut TYPE REF TO zcl_abapgit_ortec_branch_list.
    DATA lt_items TYPE zcl_abapgit_ortec_branch_list=>ty_group_items_tt.
    DATA ls_item LIKE LINE OF lt_items.
    DATA ls_branch TYPE zif_abapgit_git_definitions=>ty_git_branch.

    add_branch( iv_name = 'refs/heads/main' iv_display = 'main' ).
    lo_cut = zcl_abapgit_ortec_branch_list=>create( c_url ).

    CLEAR: lo_cut->mt_tip_commits, lo_cut->mt_branches.
    ls_branch-sha1 = c_sha_main.
    APPEND ls_branch TO lo_cut->mt_branches.
    mo_v2->mv_raise = abap_true.

    ls_item-branch-sha1 = c_sha_main.
    APPEND ls_item TO lt_items.
    lo_cut->fill_last_commit_dates( CHANGING ct_items = lt_items ).

    cl_abap_unit_assert=>assert_equals( act = lines( mo_v2->mt_requested ) exp = 1 ).
    cl_abap_unit_assert=>assert_initial( lo_cut->mt_tip_commits ).
    READ TABLE lt_items INTO ls_item INDEX 1.
    cl_abap_unit_assert=>assert_initial( ls_item-last_changed_text ).

    " Branches without tip SHA1: nothing is fetched at all
    CLEAR: lo_cut->mt_branches, mo_v2->mt_requested.
    ls_branch-name = 'refs/heads/main'.
    CLEAR ls_branch-sha1.
    APPEND ls_branch TO lo_cut->mt_branches.
    mo_v2->mv_raise = abap_false.
    lo_cut->fill_last_commit_dates( CHANGING ct_items = lt_items ).

    cl_abap_unit_assert=>assert_initial( mo_v2->mt_requested ).
    cl_abap_unit_assert=>assert_initial( lo_cut->mt_tip_commits ).
    READ TABLE lt_items INTO ls_item INDEX 1.
    cl_abap_unit_assert=>assert_initial( ls_item-last_changed_text ).
  ENDMETHOD.


  METHOD commit_dates_fastpath_retry.
    " Fastpath repositories retry with the commit-only v2 fetch when the
    " multi-SHA1 fetch fails; a second failure leaves the dates empty.
    DATA lo_cut TYPE REF TO zcl_abapgit_ortec_branch_list.
    DATA lt_items TYPE zcl_abapgit_ortec_branch_list=>ty_group_items_tt.
    DATA ls_item LIKE LINE OF lt_items.
    DATA ls_branch TYPE zif_abapgit_git_definitions=>ty_git_branch.

    add_branch( iv_name = 'refs/heads/main' iv_display = 'main' ).
    lo_cut = zcl_abapgit_ortec_branch_list=>create( c_url ).

    CLEAR: lo_cut->mt_tip_commits, lo_cut->mt_branches.
    lo_cut->mv_force_fastpath = abap_true.
    ls_branch-name = 'refs/heads/main'.
    ls_branch-sha1 = c_sha_main.
    APPEND ls_branch TO lo_cut->mt_branches.
    mo_v2->mv_raise = abap_true.

    ls_item-branch-sha1 = c_sha_main.
    APPEND ls_item TO lt_items.
    lo_cut->fill_last_commit_dates( CHANGING ct_items = lt_items ).

    READ TABLE lt_items INTO ls_item INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_item-last_changed_text exp = '2023-11-14' ).

    " Both v2 fetches fail; nameless tip avoids the HTTP-only v1 fallback
    CLEAR: lo_cut->mt_tip_commits, lo_cut->mt_branches, lt_items.
    CLEAR ls_branch-name.
    APPEND ls_branch TO lo_cut->mt_branches.
    mo_v2->mv_raise_last_days = abap_true.
    CLEAR ls_item.
    ls_item-branch-sha1 = c_sha_main.
    APPEND ls_item TO lt_items.
    lo_cut->fill_last_commit_dates( CHANGING ct_items = lt_items ).

    cl_abap_unit_assert=>assert_initial( lo_cut->mt_tip_commits ).
    READ TABLE lt_items INTO ls_item INDEX 1.
    cl_abap_unit_assert=>assert_initial( ls_item-last_changed_text ).
  ENDMETHOD.


  METHOD render_page.
    DATA lo_cut TYPE REF TO zcl_abapgit_ortec_branch_list.
    DATA lv_html TYPE string.

    setup_default_branches( ).
    lo_cut = zcl_abapgit_ortec_branch_list=>create(
      iv_url            = c_url
      iv_default_branch = 'refs/heads/main' ).

    lv_html = lo_cut->zif_abapgit_gui_renderable~render( )->render( ).

    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*class="ortec-branch-picker"*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*Select Branch*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*id="ortec-bp-input"*' ).
    " Current group is expanded, other groups collapsed
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*data-group="current" open*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*data-group="feature"*' ).
    cl_abap_unit_assert=>assert_char_np( act = lv_html exp = '*data-group="feature" open*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*>current</span>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*>aaaaaaa</span>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*>2023-11-14</span>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*ortec-bp-back*' ).
    cl_abap_unit_assert=>assert_char_np( act = lv_html exp = '*Create New Branch*' ).

    cl_abap_unit_assert=>assert_char_cp(
      act = lo_cut->render_filter_script( )->render( )
      exp = '*ortec-bp-input*' ).
  ENDMETHOD.


  METHOD render_items.
    DATA lo_cut TYPE REF TO zcl_abapgit_ortec_branch_list.
    DATA ls_group LIKE LINE OF lo_cut->mt_groups.
    DATA ls_item TYPE zcl_abapgit_ortec_branch_list=>ty_group_item.
    DATA lv_html TYPE string.

    add_branch( iv_name = 'refs/heads/main' iv_display = 'main' ).
    lo_cut = zcl_abapgit_ortec_branch_list=>create( c_url ).

    " Empty group renders nothing
    ls_group-key = 'feature'.
    cl_abap_unit_assert=>assert_initial( lo_cut->render_group( ls_group )->render( ) ).

    " HEAD badge, short SHA only for full hashes, HTML-escaped attributes
    ls_item-branch-name         = 'HEAD'.
    ls_item-branch-display_name = 'a"b'.
    ls_item-branch-is_head      = abap_true.
    ls_item-branch-sha1         = 'abc'.
    ls_item-global_idx          = 7.
    lv_html = lo_cut->render_branch_item( ls_item )->render( ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*>HEAD</span>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*data-idx="7"*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*data-display="a&quot;b"*' ).
    cl_abap_unit_assert=>assert_char_np( act = lv_html exp = '*>abc</span>*' ).
    cl_abap_unit_assert=>assert_char_np( act = lv_html exp = '*>current</span>*' ).

    ls_group-key = 'head'.
    APPEND ls_item TO ls_group-items.
    cl_abap_unit_assert=>assert_char_cp(
      act = lo_cut->render_group( ls_group )->render( )
      exp = '*data-group="head" open*' ).
  ENDMETHOD.


  METHOD events_picker_mode.
    DATA lo_cut TYPE REF TO zcl_abapgit_ortec_branch_list.
    DATA ls_result TYPE zif_abapgit_git_definitions=>ty_git_branch.

    setup_default_branches( ).
    lo_cut = zcl_abapgit_ortec_branch_list=>create( c_url ).

    cl_abap_unit_assert=>assert_equals(
      act = fire( io_cut = lo_cut iv_action = 'unknown' )-state
      exp = zcl_abapgit_gui=>c_event_state-not_handled ).

    cl_abap_unit_assert=>assert_equals(
      act = fire( io_cut = lo_cut iv_action = 'ortec-branch-choose' iv_getdata = 'IDX=99' )-state
      exp = zcl_abapgit_gui=>c_event_state-re_render ).
    cl_abap_unit_assert=>assert_equals( act = lo_cut->is_fulfilled( ) exp = abap_false ).

    cl_abap_unit_assert=>assert_equals(
      act = fire( io_cut = lo_cut iv_action = 'ortec-branch-choose' iv_getdata = 'IDX=2' )-state
      exp = zcl_abapgit_gui=>c_event_state-go_back ).
    lo_cut->get_result( IMPORTING es_branch = ls_result ).
    cl_abap_unit_assert=>assert_equals( act = ls_result-name exp = 'refs/heads/feature/x' ).
    cl_abap_unit_assert=>assert_equals( act = lo_cut->is_fulfilled( ) exp = abap_true ).
    cl_abap_unit_assert=>assert_equals( act = lo_cut->was_cancelled( ) exp = abap_false ).

    cl_abap_unit_assert=>assert_equals(
      act = fire( io_cut = lo_cut iv_action = 'ortec-branch-create' )-state
      exp = zcl_abapgit_gui=>c_event_state-go_back ).
    lo_cut->get_result( IMPORTING es_branch = ls_result ).
    cl_abap_unit_assert=>assert_equals( act = ls_result-name exp = zif_abapgit_popups=>c_new_branch_label ).

    cl_abap_unit_assert=>assert_equals(
      act = fire( io_cut = lo_cut iv_action = zif_abapgit_definitions=>c_action-go_back )-state
      exp = zcl_abapgit_gui=>c_event_state-go_back ).
    cl_abap_unit_assert=>assert_equals( act = lo_cut->was_cancelled( ) exp = abap_true ).

    cl_abap_unit_assert=>assert_equals(
      act = lo_cut->zif_abapgit_gui_page_title~get_page_title( )
      exp = 'Select Branch' ).
  ENDMETHOD.


  METHOD switch_mode_selects_branch.
    DATA lo_cut TYPE REF TO zcl_abapgit_ortec_branch_list.
    DATA lo_srv TYPE REF TO ltd_repo_srv.

    CREATE OBJECT lo_srv.
    CREATE OBJECT lo_srv->mo_repo.
    zcl_abapgit_repo_srv=>inject_instance( lo_srv ).

    setup_default_branches( ).
    lo_cut = zcl_abapgit_ortec_branch_list=>create_for_switch( '000000000001' ).

    cl_abap_unit_assert=>assert_equals( act = lo_cut->mv_url exp = c_url ).
    cl_abap_unit_assert=>assert_equals( act = lo_cut->mv_default_branch exp = 'refs/heads/main' ).
    cl_abap_unit_assert=>assert_equals( act = lo_cut->mv_show_new_option exp = abap_true ).
    cl_abap_unit_assert=>assert_equals(
      act = lo_cut->zif_abapgit_gui_page_title~get_page_title( )
      exp = 'Switch Branch' ).

    " Index 2 after sorting by display name = feature/x
    cl_abap_unit_assert=>assert_equals(
      act = fire( io_cut = lo_cut iv_action = 'ortec-branch-choose' iv_getdata = 'IDX=2' )-state
      exp = zcl_abapgit_gui=>c_event_state-go_back ).
    cl_abap_unit_assert=>assert_equals( act = lo_srv->mo_repo->mv_selected_branch exp = 'refs/heads/feature/x' ).
    cl_abap_unit_assert=>assert_equals( act = lo_srv->mo_repo->mv_switch_origin_called exp = abap_true ).
  ENDMETHOD.


  METHOD switch_mode_new_branch.
    DATA lo_cut TYPE REF TO zcl_abapgit_ortec_branch_list.
    DATA lo_srv TYPE REF TO ltd_repo_srv.
    DATA lo_popups TYPE REF TO ltd_popups.

    CREATE OBJECT lo_srv.
    CREATE OBJECT lo_srv->mo_repo.
    zcl_abapgit_repo_srv=>inject_instance( lo_srv ).
    CREATE OBJECT lo_popups.
    zcl_abapgit_ui_injector=>set_popups( lo_popups ).

    setup_default_branches( ).
    lo_cut = zcl_abapgit_ortec_branch_list=>create_for_switch( '000000000001' ).

    " Create flow is delegated to the standard service; cancelled popup -> cancel exception
    TRY.
        fire( io_cut = lo_cut iv_action = 'ortec-branch-create' ).
        cl_abap_unit_assert=>fail( 'Cancelled create-branch popup must raise' ).
      CATCH zcx_abapgit_cancel ##NO_HANDLER.
    ENDTRY.
    cl_abap_unit_assert=>assert_initial( lo_srv->mo_repo->mv_selected_branch ).
  ENDMETHOD.

ENDCLASS.
