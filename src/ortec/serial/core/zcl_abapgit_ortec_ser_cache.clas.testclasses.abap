CLASS ltcl_ser_cache DEFINITION FINAL FOR TESTING
  DURATION SHORT
  RISK LEVEL HARMLESS.

  PRIVATE SECTION.
    DATA mv_fdt0_active TYPE abap_bool.
    DATA mv_ssfo_active TYPE abap_bool.

    METHODS setup.
    METHODS teardown.
    METHODS i18n
      RETURNING VALUE(rs_params) TYPE zif_abapgit_definitions=>ty_i18n_params.
    METHODS other_type_uses_standard FOR TESTING RAISING zcx_abapgit_exception.
    "! SSFO is routed to the SSFO cache; with the cache switched off the
    "! output equals the standard serializer's output.
    METHODS ssfo_routed_to_ssfo_cache FOR TESTING RAISING zcx_abapgit_exception.
    "! FDT0 is routed to the FDT0 cache; a non-existing application makes
    "! the standard serializer behind it fail the same way.
    METHODS fdt0_routed_to_fdt0_cache FOR TESTING.
ENDCLASS.


CLASS ltcl_ser_cache IMPLEMENTATION.

  METHOD setup.
    mv_fdt0_active = zcl_abapgit_ortec_git_switch=>is_fdt0_cache_active( ).
    mv_ssfo_active = zcl_abapgit_ortec_git_switch=>is_ssfo_cache_active( ).
    zcl_abapgit_ortec_git_switch=>set_fdt0_cache_active( abap_false ).
    zcl_abapgit_ortec_git_switch=>set_ssfo_cache_active( abap_false ).
  ENDMETHOD.

  METHOD teardown.
    zcl_abapgit_ortec_git_switch=>set_fdt0_cache_active( mv_fdt0_active ).
    zcl_abapgit_ortec_git_switch=>set_ssfo_cache_active( mv_ssfo_active ).
  ENDMETHOD.

  METHOD i18n.
    rs_params-main_language      = 'E'.
    rs_params-main_language_only = abap_true.
  ENDMETHOD.

  METHOD other_type_uses_standard.
    DATA ls_item TYPE zif_abapgit_definitions=>ty_item.

    ls_item-obj_type = 'DTEL'.
    ls_item-obj_name = 'XUBNAME'.

    DATA(ls_result) = zcl_abapgit_ortec_ser_cache=>serialize(
      is_item        = ls_item
      is_i18n_params = i18n( ) ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_result-item-obj_name
      exp = ls_item-obj_name ).
    cl_abap_unit_assert=>assert_not_initial( ls_result-files ).
  ENDMETHOD.

  METHOD ssfo_routed_to_ssfo_cache.
    DATA ls_item TYPE zif_abapgit_definitions=>ty_item.

    ls_item-obj_type = 'SSFO'.
    ls_item-obj_name = 'SF_EXAMPLE_01'.

    DATA(ls_result) = zcl_abapgit_ortec_ser_cache=>serialize(
      is_item        = ls_item
      is_i18n_params = i18n( ) ).
    DATA(ls_expected) = zcl_abapgit_objects=>serialize(
      is_item        = ls_item
      io_i18n_params = zcl_abapgit_i18n_params=>new( is_params = i18n( ) ) ).

    cl_abap_unit_assert=>assert_not_initial( ls_result-files ).
    cl_abap_unit_assert=>assert_equals(
      act = ls_result
      exp = ls_expected ).
  ENDMETHOD.

  METHOD fdt0_routed_to_fdt0_cache.
    DATA ls_item TYPE zif_abapgit_definitions=>ty_item.
    DATA lv_ortec_failed TYPE abap_bool.
    DATA lv_std_failed TYPE abap_bool.

    ls_item-obj_type = 'FDT0'.
    ls_item-obj_name = 'ZAOG_TEST_NO_SUCH_APPLICATION'.

    TRY.
        zcl_abapgit_ortec_ser_cache=>serialize(
          is_item        = ls_item
          is_i18n_params = i18n( ) ).
      CATCH zcx_abapgit_exception.
        lv_ortec_failed = abap_true.
    ENDTRY.
    TRY.
        zcl_abapgit_objects=>serialize(
          is_item        = ls_item
          io_i18n_params = zcl_abapgit_i18n_params=>new( is_params = i18n( ) ) ).
      CATCH zcx_abapgit_exception.
        lv_std_failed = abap_true.
    ENDTRY.

    cl_abap_unit_assert=>assert_equals(
      act = lv_ortec_failed
      exp = lv_std_failed ).
  ENDMETHOD.

ENDCLASS.
