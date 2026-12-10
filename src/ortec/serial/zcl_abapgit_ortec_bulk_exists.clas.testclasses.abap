CLASS ltcl_bulk_exists DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_bulk_exists DEFINITION LOCAL FRIENDS ltcl_bulk_exists.

CLASS ltcl_bulk_exists DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.

  " IT8 finding (2026-08-04): CL_OSQL_TEST_ENVIRONMENT test-doubling DD01L/
  " DD04L/SEOCLASSDF short-dumps with RAISE_EXCEPTION/NOT_FOUND inside
  " CL_ABAP_STRUCTDESCR=>GET_DDIC_FIELD_LIST, reproducibly, on every run -
  " these are DDIC CATALOG tables (domains/data elements/class defs) the
  " ABAP runtime itself relies on to resolve types for the WHOLE session,
  " including to load the test class itself; they must never be doubled.
  " Fixtures below use REAL, stable objects (SAP Basis MANDT domain/data
  " element; existing abapGit CLAS/INTF) for exists/absent checks instead
  " of fabricated DDIC catalog rows. Only VSEOEXTEND/SPROXHDR (plain
  " application content tables, not DDIC-catalog/RTTI-critical) are
  " doubled, to pin the SADL/proxy EXCLUSION join against a real,
  " definitely-existing class/interface without needing to fake its
  " existence. SMIMLOIO (MIME repository content, no SAP-defined stable
  " row) is doubled as well.

  PRIVATE SECTION.
    CONSTANTS c_sadl_refclsname TYPE vseoextend-refclsname VALUE 'CL_SADL_GTK_EXPOSURE_MPC'.
    CONSTANTS c_proxy_intf TYPE tadir-obj_name VALUE 'II_CMG_CRMCASE_MANAGEMENT_IN'.
    CONSTANTS c_test_loio TYPE tadir-obj_name VALUE 'ZAOGTESTBEXSMIM00000000000000001'.

    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.

    METHODS setup.
    METHODS teardown.

    METHODS build_tadir
      IMPORTING iv_object      TYPE tadir-object
                iv_obj_name    TYPE tadir-obj_name
      RETURNING VALUE(rs_tadir) TYPE zif_abapgit_definitions=>ty_tadir.

    "! One existing, real object per bulk-checked type that is not covered by T-1
    "! (plus an unsupported type for the standard OTHERS path).
    METHODS existing_other_types
      RETURNING VALUE(rt_tadir) TYPE zif_abapgit_definitions=>ty_tadir_tt.

    "! One never-existing name per bulk-checked type.
    METHODS absent_all_types
      RETURNING VALUE(rt_tadir) TYPE zif_abapgit_definitions=>ty_tadir_tt.

    METHODS insert_test_loio.

    " T-1: existing CLAS/INTF/DTEL/DOMA objects are classified as existing.
    " Real, stable objects only - MANDT (SAP Basis domain/data element)
    " and existing abapGit CLAS/INTF - never fabricated DDIC catalog rows.
    METHODS t1_exists_doma FOR TESTING RAISING cx_static_check.
    METHODS t1_exists_dtel FOR TESTING RAISING cx_static_check.
    METHODS t1_exists_clas FOR TESTING RAISING cx_static_check.
    METHODS t1_exists_intf FOR TESTING RAISING cx_static_check.
    METHODS t1_order_preserved FOR TESTING RAISING cx_static_check.

    " T-2: a deleted/never-existed name is excluded for every prototype type.
    METHODS t2_absent_doma FOR TESTING RAISING cx_static_check.
    METHODS t2_absent_dtel FOR TESTING RAISING cx_static_check.
    METHODS t2_absent_clas FOR TESTING RAISING cx_static_check.
    METHODS t2_absent_intf FOR TESTING RAISING cx_static_check.

    " T-3: CHDO/SADL/proxy-generated exclusion (CLAS/INTF branches). The
    " base object is REAL (so the "exists" side of the check is genuine,
    " not fabricated); only the join table that TRIGGERS the exclusion
    " (VSEOEXTEND/SPROXHDR) is doubled - both are plain application
    " content tables, not DDIC catalog tables. A control test proves the
    " same real object is normally included when that join row is absent.
    METHODS t3_clas_sadl_generated_excl FOR TESTING RAISING cx_static_check.
    METHODS t3_clas_sadl_control_incl FOR TESTING RAISING cx_static_check.
    " Proxy exclusion as in upstream 1.134 INTF~EXISTS: SPROXHDR is only read for
    " interfaces flagged as proxy (SEOCLASSDF-CLSPROXY). II_CMG_CRMCASE_MANAGEMENT_IN
    " is a standard SAP proxy interface (ES4 and ES6).
    METHODS t3_intf_proxy_generated_excl FOR TESTING RAISING cx_static_check.
    METHODS t3_intf_proxy_control_incl FOR TESTING RAISING cx_static_check.
    METHODS t3_intf_no_proxy_flag_incl FOR TESTING RAISING cx_static_check.

    " T-4: remaining bulk types (DSYS/FUGR/MSAG/PROG/SHLP/SMIM/TOBJ/TRAN/TTYP/TABL)
    " plus the standard OTHERS path, with real stable SAP objects.
    "! Existing objects of every remaining type are kept, in input order.
    METHODS t4_exists_other_types FOR TESTING RAISING cx_static_check.
    "! Never-existing names of every bulk type are dropped.
    METHODS t4_absent_all_types FOR TESTING RAISING cx_static_check.
    "! CHDO-generated FUGR/PROG/TABL (change document object ADRESSE) and a
    "! WebDynpro component interface exist but are excluded, like the standard checks.
    METHODS t4_generated_excluded FOR TESTING RAISING cx_static_check.

    " T-5: bulk provider failure falls back to the standard per-object check.
    "! With every bulk SELECT failing, existing objects are still kept via the
    "! standard check and absent ones dropped - same result as the bulk path.
    METHODS t5_db_error_falls_back FOR TESTING RAISING cx_static_check.
    "! A failing provider returns no keys and reports failure.
    METHODS t5_db_error_reports_failure FOR TESTING RAISING cx_static_check.

    " T-6: private helpers.
    METHODS t6_dsys_object_namespace FOR TESTING RAISING cx_static_check.
    METHODS t6_dsys_object_plain FOR TESTING RAISING cx_static_check.
    METHODS t6_tobj_key_split FOR TESTING RAISING cx_static_check.
    "! An empty TOBJ name cannot be split: the TOBJ provider reports failure.
    METHODS t6_tobj_key_empty_fails FOR TESTING RAISING cx_static_check.
    METHODS t6_chdo_prog_pattern FOR TESTING RAISING cx_static_check.

ENDCLASS.


CLASS ltcl_bulk_exists IMPLEMENTATION.

  METHOD class_setup.
    DATA lt_tables TYPE if_osql_test_environment=>ty_t_sobjnames.
    APPEND 'VSEOEXTEND' TO lt_tables.
    APPEND 'SPROXHDR' TO lt_tables.
    APPEND 'SMIMLOIO' TO lt_tables.
    gi_environment = cl_osql_test_environment=>create( lt_tables ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    gi_environment->clear_doubles( ).
    zcl_abapgit_ortec_bulk_exists=>gv_simulate_db_error = abap_false.
  ENDMETHOD.

  METHOD teardown.
    zcl_abapgit_ortec_bulk_exists=>gv_simulate_db_error = abap_false.
  ENDMETHOD.

  METHOD build_tadir.
    rs_tadir-object   = iv_object.
    rs_tadir-obj_name = iv_obj_name.
  ENDMETHOD.

  METHOD existing_other_types.
    rt_tadir = VALUE #(
      ( build_tadir( iv_object = 'DSYS' iv_obj_name = 'SIMG_CFMENUORKKOKKN' ) )
      ( build_tadir( iv_object = 'FUGR' iv_obj_name = 'SUNI' ) )
      ( build_tadir( iv_object = 'MSAG' iv_obj_name = '00' ) )
      ( build_tadir( iv_object = 'PROG' iv_obj_name = 'RSPARAM' ) )
      ( build_tadir( iv_object = 'SHLP' iv_obj_name = 'H_T000' ) )
      ( build_tadir( iv_object = 'SMIM' iv_obj_name = c_test_loio ) )
      ( build_tadir( iv_object = 'TOBJ' iv_obj_name = 'T000S' ) )
      ( build_tadir( iv_object = 'TRAN' iv_obj_name = 'SE38' ) )
      ( build_tadir( iv_object = 'TTYP' iv_obj_name = 'STRING_TABLE' ) )
      ( build_tadir( iv_object = 'TABL' iv_obj_name = 'T000' ) ) ).
  ENDMETHOD.

  METHOD absent_all_types.
    rt_tadir = VALUE #(
      ( build_tadir( iv_object = 'DOMA' iv_obj_name = 'ZZZZ_BEX_NOT_A_REAL_DOM' ) )
      ( build_tadir( iv_object = 'DSYS' iv_obj_name = 'ZZZZ_BEX_NOT_A_REAL_DSYS' ) )
      ( build_tadir( iv_object = 'FUGR' iv_obj_name = 'ZZZZ_BEX_NOFUGR' ) )
      ( build_tadir( iv_object = 'MSAG' iv_obj_name = 'ZZZZ_BEX_NOMSAG' ) )
      ( build_tadir( iv_object = 'PROG' iv_obj_name = 'ZZZZ_BEX_NOT_A_REAL_PROG' ) )
      ( build_tadir( iv_object = 'SHLP' iv_obj_name = 'ZZZZ_BEX_NOSHLP' ) )
      ( build_tadir( iv_object = 'SMIM' iv_obj_name = 'ZAOGTESTBEXSMIM99999999999999999' ) )
      ( build_tadir( iv_object = 'TOBJ' iv_obj_name = 'ZZZZ_BEX_NOTOBJS' ) )
      ( build_tadir( iv_object = 'TRAN' iv_obj_name = 'ZZZZ_BEX_NOTR' ) )
      ( build_tadir( iv_object = 'TTYP' iv_obj_name = 'ZZZZ_BEX_NOT_A_REAL_TTYP' ) )
      ( build_tadir( iv_object = 'TABL' iv_obj_name = 'ZZZZ_BEX_NOTABL' ) )
      ( build_tadir( iv_object = 'DTEL' iv_obj_name = 'ZZZZ_BEX_NOT_A_REAL_DTL' ) )
      ( build_tadir( iv_object = 'INTF' iv_obj_name = 'ZIF_BEX_NOT_A_REAL_INTFX' ) )
      ( build_tadir( iv_object = 'CLAS' iv_obj_name = 'ZCL_BEX_NOT_A_REAL_CLASX' ) ) ).
  ENDMETHOD.

  METHOD insert_test_loio.
    DATA lt_smimloio TYPE STANDARD TABLE OF smimloio WITH DEFAULT KEY.
    APPEND VALUE #( loio_id = c_test_loio ) TO lt_smimloio.
    gi_environment->insert_test_data( lt_smimloio ).
  ENDMETHOD.

  METHOD t1_exists_doma.
    " MANDT: universal SAP Basis domain, guaranteed present in any system.
    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( build_tadir( iv_object = 'DOMA' iv_obj_name = 'MANDT' ) ) ).

    DATA(lt_result) = zcl_abapgit_ortec_bulk_exists=>filter_existing( lt_tadir ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_result ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lt_result[ 1 ]-obj_name exp = 'MANDT' ).
  ENDMETHOD.

  METHOD t1_exists_dtel.
    " MANDT: universal SAP Basis data element, guaranteed present in any system.
    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( build_tadir( iv_object = 'DTEL' iv_obj_name = 'MANDT' ) ) ).

    DATA(lt_result) = zcl_abapgit_ortec_bulk_exists=>filter_existing( lt_tadir ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_result ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lt_result[ 1 ]-obj_name exp = 'MANDT' ).
  ENDMETHOD.

  METHOD t1_exists_clas.
    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( build_tadir( iv_object = 'CLAS' iv_obj_name = 'ZCL_ABAPGIT_ORTEC_BULK_EXISTS' ) ) ).

    DATA(lt_result) = zcl_abapgit_ortec_bulk_exists=>filter_existing( lt_tadir ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_result ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lt_result[ 1 ]-obj_name exp = 'ZCL_ABAPGIT_ORTEC_BULK_EXISTS' ).
  ENDMETHOD.

  METHOD t1_exists_intf.
    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( build_tadir( iv_object = 'INTF' iv_obj_name = 'ZIF_ABAPGIT_DEFINITIONS' ) ) ).

    DATA(lt_result) = zcl_abapgit_ortec_bulk_exists=>filter_existing( lt_tadir ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_result ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lt_result[ 1 ]-obj_name exp = 'ZIF_ABAPGIT_DEFINITIONS' ).
  ENDMETHOD.

  METHOD t1_order_preserved.
    " One representative package-like mix of all four prototype types in
    " one call, all real objects - the original TADIR input order must be
    " preserved in the filtered result (T-1).
    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( build_tadir( iv_object = 'CLAS' iv_obj_name = 'ZCL_ABAPGIT_ORTEC_BULK_EXISTS' ) )
      ( build_tadir( iv_object = 'DOMA' iv_obj_name = 'MANDT' ) )
      ( build_tadir( iv_object = 'INTF' iv_obj_name = 'ZIF_ABAPGIT_DEFINITIONS' ) )
      ( build_tadir( iv_object = 'DTEL' iv_obj_name = 'MANDT' ) ) ).

    DATA(lt_result) = zcl_abapgit_ortec_bulk_exists=>filter_existing( lt_tadir ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_result ) exp = 4 ).
    cl_abap_unit_assert=>assert_equals( act = lt_result[ 1 ]-obj_name exp = 'ZCL_ABAPGIT_ORTEC_BULK_EXISTS' ).
    cl_abap_unit_assert=>assert_equals( act = lt_result[ 2 ]-obj_name exp = 'MANDT' ).
    cl_abap_unit_assert=>assert_equals( act = lt_result[ 2 ]-object exp = 'DOMA' ).
    cl_abap_unit_assert=>assert_equals( act = lt_result[ 3 ]-obj_name exp = 'ZIF_ABAPGIT_DEFINITIONS' ).
    cl_abap_unit_assert=>assert_equals( act = lt_result[ 4 ]-obj_name exp = 'MANDT' ).
    cl_abap_unit_assert=>assert_equals( act = lt_result[ 4 ]-object exp = 'DTEL' ).
  ENDMETHOD.

  METHOD t2_absent_doma.
    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( build_tadir( iv_object = 'DOMA' iv_obj_name = 'ZZZZ_BEX_NOT_A_REAL_DOM' ) ) ).

    DATA(lt_result) = zcl_abapgit_ortec_bulk_exists=>filter_existing( lt_tadir ).

    cl_abap_unit_assert=>assert_initial( lt_result ).
  ENDMETHOD.

  METHOD t2_absent_dtel.
    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( build_tadir( iv_object = 'DTEL' iv_obj_name = 'ZZZZ_BEX_NOT_A_REAL_DTL' ) ) ).

    DATA(lt_result) = zcl_abapgit_ortec_bulk_exists=>filter_existing( lt_tadir ).

    cl_abap_unit_assert=>assert_initial( lt_result ).
  ENDMETHOD.

  METHOD t2_absent_clas.
    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( build_tadir( iv_object = 'CLAS' iv_obj_name = 'ZCL_BEX_NOT_A_REAL_CLASX' ) ) ).

    DATA(lt_result) = zcl_abapgit_ortec_bulk_exists=>filter_existing( lt_tadir ).

    cl_abap_unit_assert=>assert_initial( lt_result ).
  ENDMETHOD.

  METHOD t2_absent_intf.
    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( build_tadir( iv_object = 'INTF' iv_obj_name = 'ZIF_BEX_NOT_A_REAL_INTFX' ) ) ).

    DATA(lt_result) = zcl_abapgit_ortec_bulk_exists=>filter_existing( lt_tadir ).

    cl_abap_unit_assert=>assert_initial( lt_result ).
  ENDMETHOD.

  METHOD t3_clas_sadl_generated_excl.
    " ZCL_ABAPGIT_ORTEC_WAPA genuinely exists (real, undoubled SEOCLASSDF);
    " only the VSEOEXTEND join row is fabricated to trigger the SADL
    " exclusion - must be excluded despite "existing" (mirrors standard
    " CLAS~EXISTS).
    DATA lt_vseoextend TYPE STANDARD TABLE OF vseoextend WITH DEFAULT KEY.
    APPEND VALUE #( clsname = 'ZCL_ABAPGIT_ORTEC_WAPA' refclsname = c_sadl_refclsname ) TO lt_vseoextend.
    gi_environment->insert_test_data( lt_vseoextend ).

    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( build_tadir( iv_object = 'CLAS' iv_obj_name = 'ZCL_ABAPGIT_ORTEC_WAPA' ) ) ).

    DATA(lt_result) = zcl_abapgit_ortec_bulk_exists=>filter_existing( lt_tadir ).

    cl_abap_unit_assert=>assert_initial( lt_result ).
  ENDMETHOD.

  METHOD t3_clas_sadl_control_incl.
    " Same real class, no VSEOEXTEND join row (setup cleared all doubles) -
    " proves the exclusion in t3_clas_sadl_generated_excl is genuinely
    " conditional on the join, not a false negative in the base lookup.
    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( build_tadir( iv_object = 'CLAS' iv_obj_name = 'ZCL_ABAPGIT_ORTEC_WAPA' ) ) ).

    DATA(lt_result) = zcl_abapgit_ortec_bulk_exists=>filter_existing( lt_tadir ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_result ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lt_result[ 1 ]-obj_name exp = 'ZCL_ABAPGIT_ORTEC_WAPA' ).
  ENDMETHOD.

  METHOD t3_intf_proxy_generated_excl.
    " Real proxy interface (undoubled SEOCLASSDF, CLSPROXY = X); only the
    " SPROXHDR join row is fabricated to trigger the proxy exclusion -
    " must be excluded despite "existing" (mirrors standard INTF~EXISTS).
    DATA lt_sproxhdr TYPE STANDARD TABLE OF sproxhdr WITH DEFAULT KEY.
    APPEND VALUE #( object = 'INTF' obj_name = c_proxy_intf ) TO lt_sproxhdr.
    gi_environment->insert_test_data( lt_sproxhdr ).

    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( build_tadir( iv_object = 'INTF' iv_obj_name = c_proxy_intf ) ) ).

    DATA(lt_result) = zcl_abapgit_ortec_bulk_exists=>filter_existing( lt_tadir ).

    cl_abap_unit_assert=>assert_initial( lt_result ).
  ENDMETHOD.

  METHOD t3_intf_proxy_control_incl.
    " Same real proxy interface, no SPROXHDR join row (setup cleared all
    " doubles) - proves the exclusion above is genuinely conditional.
    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( build_tadir( iv_object = 'INTF' iv_obj_name = c_proxy_intf ) ) ).

    DATA(lt_result) = zcl_abapgit_ortec_bulk_exists=>filter_existing( lt_tadir ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_result ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lt_result[ 1 ]-obj_name exp = c_proxy_intf ).
  ENDMETHOD.

  METHOD t3_intf_no_proxy_flag_incl.
    " ZIF_ABAPGIT_TADIR is no proxy (CLSPROXY initial): a SPROXHDR row alone
    " does not exclude it, as in upstream INTF~EXISTS.
    DATA lt_sproxhdr TYPE STANDARD TABLE OF sproxhdr WITH DEFAULT KEY.
    APPEND VALUE #( object = 'INTF' obj_name = 'ZIF_ABAPGIT_TADIR' ) TO lt_sproxhdr.
    gi_environment->insert_test_data( lt_sproxhdr ).

    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( build_tadir( iv_object = 'INTF' iv_obj_name = 'ZIF_ABAPGIT_TADIR' ) ) ).

    DATA(lt_result) = zcl_abapgit_ortec_bulk_exists=>filter_existing( lt_tadir ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_result ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lt_result[ 1 ]-obj_name exp = 'ZIF_ABAPGIT_TADIR' ).
  ENDMETHOD.

  METHOD t4_exists_other_types.
    insert_test_loio( ).
    DATA(lt_tadir) = existing_other_types( ).
    " Unsupported object type: the standard path assumes it exists.
    APPEND build_tadir( iv_object = 'ZZZZ' iv_obj_name = 'ZZZZ_BEX_UNSUPPORTED' ) TO lt_tadir.

    DATA(lt_result) = zcl_abapgit_ortec_bulk_exists=>filter_existing( lt_tadir ).

    cl_abap_unit_assert=>assert_equals( act = lt_result exp = lt_tadir ).
  ENDMETHOD.

  METHOD t4_absent_all_types.
    insert_test_loio( ).

    DATA(lt_result) = zcl_abapgit_ortec_bulk_exists=>filter_existing( absent_all_types( ) ).

    cl_abap_unit_assert=>assert_initial( lt_result ).
  ENDMETHOD.

  METHOD t4_generated_excluded.
    " SZAA / FSZAACDT / VADR10 are generated for change document object ADRESSE
    " (SAP Basis, TCDRP/TCDRS); IWCI_SALV_WD_TEST_SIMPLE1 is a WebDynpro
    " component interface (SAP Basis SALV). All exist, none may be serialized.
    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( build_tadir( iv_object = 'FUGR' iv_obj_name = 'SZAA' ) )
      ( build_tadir( iv_object = 'PROG' iv_obj_name = 'FSZAACDT' ) )
      ( build_tadir( iv_object = 'TABL' iv_obj_name = 'VADR10' ) )
      ( build_tadir( iv_object = 'INTF' iv_obj_name = 'IWCI_SALV_WD_TEST_SIMPLE1' ) ) ).

    DATA(lt_result) = zcl_abapgit_ortec_bulk_exists=>filter_existing( lt_tadir ).

    cl_abap_unit_assert=>assert_initial( lt_result ).
  ENDMETHOD.

  METHOD t5_db_error_falls_back.
    DATA lt_expected TYPE zif_abapgit_definitions=>ty_tadir_tt.

    insert_test_loio( ).
    lt_expected = existing_other_types( ).
    APPEND build_tadir( iv_object = 'DOMA' iv_obj_name = 'MANDT' ) TO lt_expected.
    APPEND build_tadir( iv_object = 'DTEL' iv_obj_name = 'MANDT' ) TO lt_expected.
    APPEND build_tadir( iv_object = 'INTF' iv_obj_name = 'ZIF_ABAPGIT_DEFINITIONS' ) TO lt_expected.
    APPEND build_tadir( iv_object = 'CLAS' iv_obj_name = 'ZCL_ABAPGIT_ORTEC_WAPA' ) TO lt_expected.

    DATA(lt_tadir) = lt_expected.
    APPEND LINES OF absent_all_types( ) TO lt_tadir.

    zcl_abapgit_ortec_bulk_exists=>gv_simulate_db_error = abap_true.
    DATA(lt_result) = zcl_abapgit_ortec_bulk_exists=>filter_existing( lt_tadir ).
    zcl_abapgit_ortec_bulk_exists=>gv_simulate_db_error = abap_false.

    cl_abap_unit_assert=>assert_equals( act = lt_result exp = lt_expected ).

    " Parity: the bulk path returns the same rows.
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_bulk_exists=>filter_existing( lt_tadir )
      exp = lt_expected ).
  ENDMETHOD.

  METHOD t5_db_error_reports_failure.
    DATA lt_existing TYPE zcl_abapgit_ortec_bulk_exists=>ty_doma_keys.
    DATA lv_success TYPE abap_bool.

    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( build_tadir( iv_object = 'DOMA' iv_obj_name = 'MANDT' ) ) ).

    zcl_abapgit_ortec_bulk_exists=>gv_simulate_db_error = abap_true.
    zcl_abapgit_ortec_bulk_exists=>build_doma_buffer(
      EXPORTING it_tadir    = lt_tadir
      IMPORTING et_existing = lt_existing
                ev_success  = lv_success ).

    cl_abap_unit_assert=>assert_equals( act = lv_success exp = abap_false ).
    cl_abap_unit_assert=>assert_initial( lt_existing ).
  ENDMETHOD.

  METHOD t6_dsys_object_namespace.
    " Namespaced DSYS names keep the 4-char prefix in front of the namespace.
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_bulk_exists=>get_dsys_object( '/UI2/ABCDEFG' )
      exp = 'ABCD/UI2/EFG' ).
  ENDMETHOD.

  METHOD t6_dsys_object_plain.
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_bulk_exists=>get_dsys_object( 'SIMG_CFMENUORKKOKKN' )
      exp = 'SIMG_CFMENUORKKOKKN' ).
  ENDMETHOD.

  METHOD t6_tobj_key_split.
    DATA ls_key TYPE zcl_abapgit_ortec_bulk_exists=>ty_tobj_key.
    DATA lv_success TYPE abap_bool.

    zcl_abapgit_ortec_bulk_exists=>get_tobj_key(
      EXPORTING iv_obj_name = 'V_T001S'
      IMPORTING es_key      = ls_key
                ev_success  = lv_success ).

    cl_abap_unit_assert=>assert_equals( act = lv_success exp = abap_true ).
    cl_abap_unit_assert=>assert_equals( act = ls_key-objectname exp = 'V_T001' ).
    cl_abap_unit_assert=>assert_equals( act = ls_key-objecttype exp = 'S' ).
  ENDMETHOD.

  METHOD t6_tobj_key_empty_fails.
    DATA ls_key TYPE zcl_abapgit_ortec_bulk_exists=>ty_tobj_key.
    DATA lt_existing TYPE zcl_abapgit_ortec_bulk_exists=>ty_tobj_keys.
    DATA lv_success TYPE abap_bool.

    zcl_abapgit_ortec_bulk_exists=>get_tobj_key(
      EXPORTING iv_obj_name = ''
      IMPORTING es_key      = ls_key
                ev_success  = lv_success ).

    cl_abap_unit_assert=>assert_equals( act = lv_success exp = abap_false ).
    cl_abap_unit_assert=>assert_initial( ls_key ).

    zcl_abapgit_ortec_bulk_exists=>build_tobj_buffer(
      EXPORTING it_tadir    = VALUE #( ( build_tadir( iv_object = 'TOBJ' iv_obj_name = '' ) ) )
      IMPORTING et_existing = lt_existing
                ev_success  = lv_success ).

    cl_abap_unit_assert=>assert_equals( act = lv_success exp = abap_false ).
    cl_abap_unit_assert=>assert_initial( lt_existing ).
  ENDMETHOD.

  METHOD t6_chdo_prog_pattern.
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_bulk_exists=>is_generated_chdo_prog( 'FSZAACDT' ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_bulk_exists=>is_generated_chdo_prog( '/ABC/FXYZCDV' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_bulk_exists=>is_generated_chdo_prog( 'RSPARAM' ) ).
  ENDMETHOD.

ENDCLASS.
