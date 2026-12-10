# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: NOAA Fisheries
"""Tests for the spec/implementation Registry and builtin loader."""

from __future__ import annotations

import importlib.metadata

import pytest

from aa_recipe_manager.exceptions import (
    AmbiguousImplementationError,
    DependencyVersionError,
    ImplementationNotFoundError,
    SpecNotFoundError,
)
from aa_recipe_manager.model.types import Spec
from aa_recipe_manager.registry.loader import load_builtin_registry
from aa_recipe_manager.registry.registry import Registry
from conftest import make_dependency, make_implementation, make_spec

# ---------------------------------------------------------------------------
# Registry — spec operations
# ---------------------------------------------------------------------------

class TestRegistrySpecs:
    def test_register_and_get_spec(self):
        reg = Registry()
        spec = make_spec(op="compute_sv")
        reg.register_spec(spec)
        assert reg.get_spec("compute_sv") is spec

    def test_has_spec_false_before_registration(self):
        reg = Registry()
        assert reg.has_spec("nonexistent") is False

    def test_get_spec_raises_if_not_found(self):
        reg = Registry()
        with pytest.raises(SpecNotFoundError):
            reg.get_spec("ghost_op")

    def test_list_ops_sorted(self):
        reg = Registry()
        reg.register_spec(make_spec(op="z_op"))
        reg.register_spec(make_spec(op="a_op"))
        assert reg.list_ops() == ["a_op", "z_op"]

    def test_registering_twice_replaces_spec(self):
        reg = Registry()
        spec1 = make_spec(op="compute_sv", description="v1")
        spec2 = make_spec(op="compute_sv", description="v2")
        reg.register_spec(spec1)
        reg.register_spec(spec2)
        assert reg.get_spec("compute_sv").description == "v2"


# ---------------------------------------------------------------------------
# Registry — implementation operations
# ---------------------------------------------------------------------------

class TestRegistryImplementations:
    def test_get_single_implementation(self):
        reg = Registry()
        reg.register_spec(make_spec(op="compute_sv"))
        impl = make_implementation(op="compute_sv", key="default")
        reg.register_implementation(impl)
        result = reg.get_implementation("compute_sv")
        assert result is impl

    def test_get_implementation_by_key(self):
        reg = Registry()
        reg.register_spec(make_spec(op="compute_sv"))
        impl_a = make_implementation(op="compute_sv", key="alpha")
        impl_b = make_implementation(op="compute_sv", key="beta", default=True)
        reg.register_implementation(impl_a)
        reg.register_implementation(impl_b)
        assert reg.get_implementation("compute_sv", "alpha") is impl_a

    def test_get_default_when_multiple(self):
        reg = Registry()
        reg.register_spec(make_spec(op="compute_sv"))
        impl_a = make_implementation(op="compute_sv", key="alpha")
        impl_b = make_implementation(op="compute_sv", key="beta", default=True)
        reg.register_implementation(impl_a)
        reg.register_implementation(impl_b)
        assert reg.get_implementation("compute_sv") is impl_b

    def test_ambiguous_raises_without_key(self):
        reg = Registry()
        reg.register_spec(make_spec(op="compute_sv"))
        reg.register_implementation(make_implementation(op="compute_sv", key="a"))
        reg.register_implementation(make_implementation(op="compute_sv", key="b"))
        with pytest.raises(AmbiguousImplementationError):
            reg.get_implementation("compute_sv")

    def test_no_impl_raises(self):
        reg = Registry()
        reg.register_spec(make_spec(op="compute_sv"))
        with pytest.raises(ImplementationNotFoundError):
            reg.get_implementation("compute_sv")

    def test_list_implementations_sorted(self):
        reg = Registry()
        reg.register_spec(make_spec(op="compute_sv"))
        reg.register_implementation(make_implementation(op="compute_sv", key="z_impl"))
        reg.register_implementation(make_implementation(op="compute_sv", key="a_impl"))
        assert reg.list_implementations("compute_sv") == ["a_impl", "z_impl"]

    def test_missing_dependency_raises_version_error(self, monkeypatch):
        reg = Registry()
        reg.register_spec(make_spec(op="compute_sv"))
        reg.register_implementation(make_implementation(op="compute_sv", key="default"))

        def _missing_version(_name):
            raise importlib.metadata.PackageNotFoundError

        monkeypatch.setattr(importlib.metadata, "version", _missing_version)

        with pytest.raises(DependencyVersionError, match="is not installed"):
            reg.get_implementation("compute_sv")

    def test_out_of_range_dependency_raises_version_error(self, monkeypatch):
        reg = Registry()
        reg.register_spec(make_spec(op="compute_sv"))
        reg.register_implementation(
            make_implementation(
                op="compute_sv",
                key="default",
                dependency=make_dependency(version=">=9.0,<10.0"),
            )
        )

        monkeypatch.setattr(importlib.metadata, "version", lambda _name: "8.5.0")

        with pytest.raises(DependencyVersionError, match="outside the declared range"):
            reg.get_implementation("compute_sv")

    def test_untested_version_warns_when_in_declared_range(self, monkeypatch):
        reg = Registry()
        reg.register_spec(make_spec(op="compute_sv"))
        reg.register_implementation(
            make_implementation(
                op="compute_sv",
                key="default",
                tested_versions=["9.0.1"],
                dependency=make_dependency(version=">=9.0,<10.0"),
            )
        )

        monkeypatch.setattr(importlib.metadata, "version", lambda _name: "9.0.2")

        with pytest.warns(UserWarning, match="not in the tested versions"):
            result = reg.get_implementation("compute_sv")

        assert result.key == "default"


# ---------------------------------------------------------------------------
# Builtin loader
# ---------------------------------------------------------------------------

EXPECTED_BUILTIN_OPS = {
    "query_ncei_data",
    "download_ncei_data",
    "initial_setup",
    "generate_standardized_cal_mapping",
    "read_raw_file_config",
    "record_raw_file_configs",
    "standardize_calibration_files",
    "build_calibration_mapping",
    "save_calibration_archive",
    "read_raw_files",
    "combine_raw_files",
    "extract_standardized_cal_params",
    "compute_sv",
    "compute_transducer_depth",
    "ep_add_depth",
    "ep_add_location",
    "ep_add_splitbeam_angle",
    "ep_detect_seafloor",
    "detect_seafloor",
    "read_seafloor_line",
    "phase_detect_seafloor",
    "create_seafloor_mask",
    "create_surface_mask",
    "create_frequency_mask",
    "combine_masks",
    "create_sv_mask",
    "apply_sv_mask",
    "remove_background_noise",
    "mask_sparse_bins",
    "rechunk_dataset",
    "convert_float_precision",
    "crop_range",
    "select_ping_time_range",
    "smooth_sv",
    "compute_mvbs",
    "add_line_overlay",
    "plot_sv_echogram",
    "reshape_for_ml",
    "add_auxiliary_features",
    "normalize_ml_data",
    "plot_ml_echogram",
    "run_hdbscan",
    "embed_clustering_results",
    "assign_clusters_to_all_points",
    "cluster_statistics",
    "plot_clustering_report",
    "log_seafloor_detection_stats",
    "compute_per_cell_statistics",
    "filter_normalized_by_cluster",
    "filter_normalized_by_feature",
    "merge_clustering_passes",
    "merge_datasets",
    "build_range_grid",
    # Echogram viewer pyramids: one build, and the pair that make it
    # segment-parallel.
    "build_echogram_pyramid",
    "plan_pyramid_segments",
    "merge_echogram_pyramids",
}

# Ops from specs/experimental/. Registered like any other op so recipes can use
# them, but excluded from the all-builtin-specs extra because they may pin an
# unreleased dependency.
EXPECTED_EXPERIMENTAL_OPS = {
    "hdbscan_detect_seafloor",
    "ep_resample_to_geometry",
}


class TestBuiltinLoader:
    def test_all_builtin_specs_loaded(self):
        reg = load_builtin_registry()
        loaded = set(reg.list_ops())
        assert loaded == EXPECTED_BUILTIN_OPS | EXPECTED_EXPERIMENTAL_OPS

    def test_experimental_specs_are_registered_and_identifiable(self):
        from aa_recipe_manager.registry.loader import experimental_ops

        # Experimental ops resolve like any other, so a recipe can use them,
        # but they stay separable so packaging can leave their pins out.
        assert experimental_ops() == EXPECTED_EXPERIMENTAL_OPS
        assert not (EXPECTED_EXPERIMENTAL_OPS & EXPECTED_BUILTIN_OPS)

        reg = load_builtin_registry()
        for op in EXPECTED_EXPERIMENTAL_OPS:
            assert reg.get_spec(op).op == op

    def test_specs_are_valid_spec_objects(self):
        reg = load_builtin_registry()
        for op in reg.list_ops():
            spec = reg.get_spec(op)
            assert isinstance(spec, Spec)
            assert spec.op == op

    def test_sink_flag_on_plot_ops(self):
        reg = load_builtin_registry()
        assert reg.get_spec("plot_sv_echogram").sink is True
        assert reg.get_spec("plot_ml_echogram").sink is True
        assert reg.get_spec("plot_clustering_report").sink is True

    def test_non_sink_op(self):
        reg = load_builtin_registry()
        assert reg.get_spec("compute_sv").sink is False

    def test_optional_input_on_compute_sv(self):
        reg = load_builtin_registry()
        spec = reg.get_spec("compute_sv")
        cal_port = spec.inputs.get("cal_params")
        assert cal_port is not None
        assert cal_port.required is False

    def test_embed_clustering_results_spec_matches_multi_result_contract(self):
        reg = load_builtin_registry()
        spec = reg.get_spec("embed_clustering_results")

        # clustering_results is an xarray Dataset (checkpoints as Zarr), not a
        # bare dict; a collected list is accepted via many=True.
        assert spec.inputs["clustering_results"].type == "Dataset"
        assert spec.inputs["clustering_results"].many is True
        assert "ds_Sv" not in spec.inputs
        assert spec.outputs["gridded_results"].type == "DataArray"
        assert spec.outputs["gridded_results"].many is True

    def test_read_seafloor_line_takes_the_file_time_window(self):
        reg = load_builtin_registry()
        spec = reg.get_spec("read_seafloor_line")

        # evl_path may name a folder of Echoview exports, narrowed by the same
        # window that selects the raw files. Both bounds stay optional so a
        # single .evl path keeps working on its own.
        for name in ("file_time_start", "file_time_end"):
            assert spec.params[name].type == "str"
            assert spec.params[name].required is False
            assert spec.params[name].default is None
        assert spec.params["evl_path"].fingerprint_mode == "checksum"

    def test_plot_clustering_report_is_sink_spec(self):
        reg = load_builtin_registry()
        spec = reg.get_spec("plot_clustering_report")

        assert spec.sink is True
        assert spec.inputs["clustering_results"].many is True
        assert spec.outputs == {}

    def test_calibration_builtin_implementations_resolve(self, monkeypatch):
        original_version = importlib.metadata.version

        def _version(name: str):
            if name == "aa-si-calibration":
                return "0.1.0"
            return original_version(name)

        monkeypatch.setattr(importlib.metadata, "version", _version)

        reg = load_builtin_registry()

        mapping_impl = reg.get_implementation("generate_standardized_cal_mapping")
        assert mapping_impl.callable_path == (
            "aa_si_calibration.calibration.generate_standardized_cal_mapping"
        )
        assert mapping_impl.output_map == {
            "mapping_dict": "['mapping_dict']",
            "calibration_dict": "['calibration_dict']",
        }

        # The staged equivalents of the fused op above. Same underlying
        # implementation, split so each stage caches on its own.
        staged = {
            "read_raw_file_config": (
                "aa_si_calibration.calibration.read_raw_file_config",
                {"file_config": "__return__"},
            ),
            "record_raw_file_configs": (
                "aa_si_calibration.calibration.record_raw_file_configs",
                {
                    "raw_file_configs": "['raw_file_configs']",
                    "frequencies": "['frequencies']",
                    "raw_configs_path": "['raw_configs_path']",
                },
            ),
            "standardize_calibration_files": (
                "aa_si_calibration.calibration.standardize_calibration_files",
                {
                    "single_channel_dir": "['single_channel_dir']",
                    "channel_count": "['channel_count']",
                    "skipped": "['skipped']",
                    "single_channel_data": "['single_channel_data']",
                },
            ),
            "build_calibration_mapping": (
                "aa_si_calibration.calibration.build_calibration_mapping",
                {
                    "mapping_dict": "['mapping_dict']",
                    "calibration_dict": "['calibration_dict']",
                    "missing_params": "['missing_params']",
                    # Paths are not JSON-safe, so the name list is mapped.
                    "unused_files": "['unused_file_names']",
                    "conflicts": "['conflicts']",
                    "provenance": "['provenance']",
                    "provenance_path": "['provenance_path']",
                    "single_channel_data": "['single_channel_data']",
                },
            ),
        }
        for op, (callable_path, output_map) in staged.items():
            impl = reg.get_implementation(op)
            assert impl.callable_path == callable_path
            assert impl.output_map == output_map

        # The warnings port is declared but left out of output_map, which is
        # part of the step hash; an unmapped port reads the return value's key
        # of the same name.
        for op in ("standardize_calibration_files", "build_calibration_mapping"):
            warnings_port = reg.get_spec(op).outputs["warnings"]
            assert warnings_port.required is False
            assert "warnings" not in reg.get_implementation(op).output_map

        extract_impl = reg.get_implementation("extract_standardized_cal_params")
        assert extract_impl.callable_path == (
            "aa_si_calibration.calibration.extract_standardized_calibration_parameters"
        )
        assert extract_impl.output_map == {
            "cal_params": "['cal_params']",
            "env_params": "['env_params']",
            "other_params": "['other_params']",
        }

    def test_utils_builtin_implementations_resolve(self):
        reg = load_builtin_registry()

        detect_impl = reg.get_implementation("detect_seafloor")
        assert detect_impl.callable_path == "aa_si_utils.utils.detect_seafloor"
        assert detect_impl.output_map == {"seafloor_depth": "__return__"}

        combine_impl = reg.get_implementation("combine_masks")
        assert combine_impl.callable_path == "aa_si_utils.utils.combine_masks"
        assert combine_impl.output_map == {"mask": "__return__"}

        download_impl = reg.get_implementation("download_ncei_data")
        assert download_impl.callable_path == "aa_si_utils.data_retrieval.download_ncei_data"
        assert download_impl.output_map == {
            "downloaded_paths": "['downloaded_paths']",
            "download_dir": "['download_dir']",
        }

        # add_line_overlay reads both line formats through one callable whose
        # argument names match the port names, so it needs no param_map at all.
        overlay_impl = reg.get_implementation("add_line_overlay")
        assert overlay_impl.callable_path == "aa_si_utils.utils.add_line_overlay"
        assert not overlay_impl.param_map
        assert overlay_impl.output_map == {"ds": "__return__"}

    def test_hdbscan_detect_seafloor_implementation_resolves(self, monkeypatch):
        original_version = importlib.metadata.version

        def _version(name: str):
            if name == "seabed-detection":
                return "0.1.0"
            return original_version(name)

        monkeypatch.setattr(importlib.metadata, "version", _version)

        reg = load_builtin_registry()

        impl = reg.get_implementation("hdbscan_detect_seafloor")
        assert impl.callable_path == "seabed_detection.detect_seafloor_hdbscan"
        assert impl.output_map == {"seafloor_depth": "__return__"}
        assert impl.dependency.name == "seabed-detection"

    def test_phase_detect_seafloor_implementation_resolves(self):
        reg = load_builtin_registry()

        impl = reg.get_implementation("phase_detect_seafloor")
        assert impl.callable_path == "aa_si_utils.seabed.detect_seafloor_phase"
        assert impl.output_map == {"seafloor_depth": "__return__"}
        assert impl.dependency.name == "aa-si-utils"
        spec = reg.get_spec("phase_detect_seafloor")
        assert spec.inputs["echodata"].required is False
        assert spec.inputs["z_prior"].type == "DataArray"
        assert spec.params["detect_aliases"].default is False

    def test_seafloor_detection_ops_share_one_output_contract(self):
        reg = load_builtin_registry()

        # The five detection techniques are swapped by editing op/params alone,
        # which only holds while they all emit the same output port.
        for op in (
            "detect_seafloor",
            "ep_detect_seafloor",
            "read_seafloor_line",
            "hdbscan_detect_seafloor",
            "phase_detect_seafloor",
        ):
            spec = reg.get_spec(op)
            assert set(spec.outputs) == {"seafloor_depth"}
            assert spec.outputs["seafloor_depth"].type == "DataArray"
            assert spec.inputs["ds_Sv"].type == "Dataset"

    def test_echopype_and_visualization_builtin_implementations_resolve(self):
        reg = load_builtin_registry()

        compute_sv_impl = reg.get_implementation("compute_sv")
        assert compute_sv_impl.callable_path == "echopype.calibrate.compute_Sv"
        assert compute_sv_impl.output_map == {"ds_Sv": "__return__"}

        add_depth_impl = reg.get_implementation("ep_add_depth")
        assert add_depth_impl.callable_path == "echopype.consolidate.add_depth"
        assert add_depth_impl.param_map == {"ds_Sv": "ds"}
        assert add_depth_impl.output_map == {"ds_Sv": "__return__"}

        add_splitbeam_impl = reg.get_implementation("ep_add_splitbeam_angle")
        assert add_splitbeam_impl.callable_path == "aa_si_utils.utils.add_splitbeam_angle"
        assert add_splitbeam_impl.param_map == {"ds_Sv": "source_Sv"}
        assert add_splitbeam_impl.output_map == {"ds_Sv": "__return__"}

        ep_detect_impl = reg.get_implementation("ep_detect_seafloor")
        assert ep_detect_impl.callable_path == "echopype.mask.api.detect_seafloor"
        assert ep_detect_impl.param_map == {"ds_Sv": "ds", "method_params": "params"}
        assert ep_detect_impl.output_map == {"seafloor_depth": "__return__"}

        compute_mvbs_impl = reg.get_implementation("compute_mvbs")
        assert compute_mvbs_impl.callable_path == "aa_si_utils.utils.compute_mvbs"
        assert compute_mvbs_impl.output_map == {"ds_MVBS": "__return__"}

        plot_sv_impl = reg.get_implementation("plot_sv_echogram")
        assert plot_sv_impl.callable_path == "aa_si_visualization.echogram.plot_sv_echogram"
        assert plot_sv_impl.param_map == {
            "ds_Sv_source": "ds_Sv_original",
            "panel_width_to_height": "y_to_x_aspect_ratio_override",
        }

        plot_ml_impl = reg.get_implementation("plot_ml_echogram")
        assert plot_ml_impl.callable_path == (
            "aa_si_visualization.echogram.plot_flattened_data_echogram"
        )
        assert plot_ml_impl.param_map == {
            "ds_normalized": "ds_ml",
            "dataset_name": "ml_dataset_name",
            "normalization_name": "ml_specific_data_name",
            "ds_Sv": "ds_Sv_original",
        }

    def test_ml_builtin_implementations_resolve(self):
        reg = load_builtin_registry()

        reshape_impl = reg.get_implementation("reshape_for_ml")
        assert reshape_impl.callable_path == "aa_si_ml.ml.reshape_data_for_ml"
        assert reshape_impl.param_map == {"ds_MVBS": "ds_Sv"}

        aux_impl = reg.get_implementation("add_auxiliary_features")
        assert aux_impl.callable_path == "aa_si_ml.ml.add_auxiliary_features"
        assert aux_impl.param_map == {"ds_ml": "ds_ml_ready"}

        normalize_impl = reg.get_implementation("normalize_ml_data")
        assert normalize_impl.callable_path == "aa_si_ml.ml.normalize_ml_data_step"
        assert normalize_impl.param_map == {"ds_ml": "ds_ml_ready"}
        assert normalize_impl.output_map == {
            "ds_normalized": "['ds_normalized']",
            "normalizer": "['normalizer']",
        }

        stats_impl = reg.get_implementation("cluster_statistics")
        assert stats_impl.callable_path == "aa_si_ml.ml.cluster_statistics_table"
        assert stats_impl.output_map == {"table": "__return__"}

        run_impl = reg.get_implementation("run_hdbscan")
        assert run_impl.callable_path == "aa_si_ml.ml.run_hdbscan"
        assert run_impl.output_map == {
            "clustering_results": "['clustering_results']",
            "clustering_model": "['clustering_model']",
            "background_label": "['background_label']",
            # map_over scaffolding: sorted non-noise cluster labels for fan-out.
            "cluster_labels": "['cluster_labels']",
        }

        embed_impl = reg.get_implementation("embed_clustering_results")
        assert embed_impl.callable_path == "aa_si_ml.ml.embed_clustering_results"
        assert embed_impl.output_map == {
            "ds_normalized": "['ds_normalized']",
            "gridded_results": "['gridded_results']",
        }


def test_builtin_registry_reuses_parses_but_not_objects():
    from aa_recipe_manager.registry.loader import load_builtin_registry

    first, second = load_builtin_registry(), load_builtin_registry()
    assert first.list_ops() == second.list_ops()
    assert first.get_spec("compute_sv") == second.get_spec("compute_sv")
    assert first.get_spec("compute_sv") is not second.get_spec("compute_sv")


def test_builtin_exclusive_params_name_each_other():
    params = load_builtin_registry().get_spec("run_hdbscan").params
    assert params["min_cluster_size"].constraints == {
        "exclusive_with": ["min_cluster_size_fraction"]
    }
    assert params["min_cluster_size_fraction"].constraints == {
        "exclusive_with": ["min_cluster_size"]
    }


@pytest.mark.parametrize(
    "names, reason",
    [
        ("[min_size_typo]", "names 'min_size_typo', which is not another param"),
        ("[min_size]", "names 'min_size', which is not another param"),
        ("min_fraction", "must be a list of param names"),
    ],
)
def test_spec_load_rejects_a_bad_exclusive_with(tmp_path, names, reason):
    from aa_recipe_manager.registry.loader import load_registry_file

    path = tmp_path / "bad.yaml"
    path.write_text(
        "op: bad\n"
        "description: Bad exclusivity.\n"
        "params:\n"
        "  min_size:\n"
        "    type: int\n"
        "    required: false\n"
        "    constraints:\n"
        f"      exclusive_with: {names}\n"
        "  min_fraction:\n"
        "    type: float\n"
        "    required: false\n"
    )
    with pytest.raises(ValueError, match="Invalid spec") as raised:
        load_registry_file(path, Registry())
    assert f"op 'bad' param 'min_size': constraints.exclusive_with {reason}" in str(
        raised.value
    )
