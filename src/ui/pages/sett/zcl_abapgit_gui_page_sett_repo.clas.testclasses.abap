CLASS ltd_repo_online DEFINITION FINAL FOR TESTING.

  PUBLIC SECTION.
    INTERFACES zif_abapgit_repo_online.

    METHODS constructor.

ENDCLASS.


CLASS ltcl_back_not_dirty DEFINITION FINAL FOR TESTING
  DURATION SHORT
  RISK LEVEL HARMLESS.

  PRIVATE SECTION.
    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.

    METHODS setup.
    METHODS unchanged_form_is_not_dirty FOR TESTING RAISING cx_static_check.

ENDCLASS.

CLASS zcl_abapgit_gui_page_sett_repo DEFINITION LOCAL FRIENDS ltcl_back_not_dirty.

CLASS ltd_repo_online IMPLEMENTATION.

  METHOD constructor.
    zif_abapgit_repo~ms_data-url = 'https://repo.com/demo.git'.
  ENDMETHOD.

  METHOD zif_abapgit_repo~bind_listener.
  ENDMETHOD.

  METHOD zif_abapgit_repo~checksums.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~check_for_valid_branch.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~create_branch.
  ENDMETHOD.

  METHOD zif_abapgit_repo~create_new_log.
  ENDMETHOD.

  METHOD zif_abapgit_repo~delete_checks.
  ENDMETHOD.

  METHOD zif_abapgit_repo~deserialize.
  ENDMETHOD.

  METHOD zif_abapgit_repo~deserialize_checks.
  ENDMETHOD.

  METHOD zif_abapgit_repo~find_remote_dot_abapgit.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~get_current_remote.
  ENDMETHOD.

  METHOD zif_abapgit_repo~get_data_config.
  ENDMETHOD.

  METHOD zif_abapgit_repo~get_dot_abapgit.
    ro_dot_abapgit = zcl_abapgit_dot_abapgit=>build_default( ).
  ENDMETHOD.

  METHOD zif_abapgit_repo~get_dot_apack.
  ENDMETHOD.

  METHOD zif_abapgit_repo~get_files_local.
  ENDMETHOD.

  METHOD zif_abapgit_repo~get_files_local_filtered.
  ENDMETHOD.

  METHOD zif_abapgit_repo~get_files_remote.
  ENDMETHOD.

  METHOD zif_abapgit_repo~get_key.
  ENDMETHOD.

  METHOD zif_abapgit_repo~get_local_settings.
  ENDMETHOD.

  METHOD zif_abapgit_repo~get_log.
  ENDMETHOD.

  METHOD zif_abapgit_repo~get_name.
  ENDMETHOD.

  METHOD zif_abapgit_repo~get_package.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~get_selected_branch.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~get_selected_commit.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~get_switched_origin.
  ENDMETHOD.

  METHOD zif_abapgit_repo~get_tadir_objects.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~get_url.
  ENDMETHOD.

  METHOD zif_abapgit_repo~has_remote_source.
  ENDMETHOD.

  METHOD zif_abapgit_repo~is_offline.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~push.
  ENDMETHOD.

  METHOD zif_abapgit_repo~refresh.
  ENDMETHOD.

  METHOD zif_abapgit_repo~refresh_local_object.
  ENDMETHOD.

  METHOD zif_abapgit_repo~refresh_local_objects.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~select_branch.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~select_commit.
  ENDMETHOD.

  METHOD zif_abapgit_repo~set_dot_abapgit.
  ENDMETHOD.

  METHOD zif_abapgit_repo~set_files_remote.
  ENDMETHOD.

  METHOD zif_abapgit_repo~set_local_settings.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~set_url.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~switch_origin.
  ENDMETHOD.

  METHOD zif_abapgit_repo~switch_repo_type.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~get_remote_settings.
  ENDMETHOD.

ENDCLASS.


CLASS ltcl_back_not_dirty IMPLEMENTATION.

  METHOD class_setup.
    " The ORTEC repository switches are read from ZABAPGIT: never touch the live table
    gi_environment = cl_osql_test_environment=>create( VALUE #( ( 'ZABAPGIT' ) ) ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    gi_environment->clear_doubles( ).
  ENDMETHOD.

  METHOD unchanged_form_is_not_dirty.

    DATA li_repo  TYPE REF TO ltd_repo_online.
    DATA lo_cut   TYPE REF TO zcl_abapgit_gui_page_sett_repo.
    DATA lo_raw   TYPE REF TO zcl_abapgit_string_map.
    DATA lt_fields TYPE zif_abapgit_html_form=>ty_fields.
    DATA lv_value TYPE string.
    FIELD-SYMBOLS <ls_field> LIKE LINE OF lt_fields.
    FIELD-SYMBOLS <ls_entry> TYPE zcl_abapgit_string_map=>ty_entry.

    CREATE OBJECT li_repo.
    CREATE OBJECT lo_cut EXPORTING ii_repo = li_repo.

    " What the browser sends for an untouched form: unchecked checkboxes are
    " omitted, checked ones are sent as 'on', textareas use CRLF
    lo_raw = zcl_abapgit_string_map=>create( ).
    lt_fields = lo_cut->mo_form->get_fields( ).
    LOOP AT lt_fields ASSIGNING <ls_field>
        WHERE type <> zif_abapgit_html_form=>c_field_type-field_group
          AND type <> zif_abapgit_html_form=>c_field_type-hidden
          AND type <> zif_abapgit_html_form=>c_field_type-table.
      lv_value = lo_cut->mo_form_data->get( <ls_field>-name ).
      IF <ls_field>-type = zif_abapgit_html_form=>c_field_type-checkbox.
        IF lv_value = abap_true.
          lo_raw->set( iv_key = <ls_field>-name
                       iv_val = 'on' ).
        ENDIF.
      ELSE.
        REPLACE ALL OCCURRENCES OF cl_abap_char_utilities=>newline IN lv_value
          WITH cl_abap_char_utilities=>cr_lf.
        lo_raw->set( iv_key = <ls_field>-name
                     iv_val = lv_value ).
      ENDIF.
    ENDLOOP.
    LOOP AT lo_cut->mo_form_data->mt_entries ASSIGNING <ls_entry> WHERE k CS 'requirements'.
      lo_raw->set( iv_key = <ls_entry>-k
                   iv_val = <ls_entry>-v ).
    ENDLOOP.

    " Same as ON_EVENT of the page does for Back
    lo_cut->mo_form_data->merge( zcl_abapgit_html_form_utils=>create( lo_cut->mo_form )->normalize( lo_raw ) ).

    cl_abap_unit_assert=>assert_false(
      act = zcl_abapgit_html_form_utils=>create( lo_cut->mo_form )->is_dirty(
        io_form_data    = lo_cut->mo_form_data
        io_compare_with = lo_cut->read_settings( ) )
      msg = 'An untouched repository settings form must not ask to save on Back' ).

  ENDMETHOD.

ENDCLASS.
