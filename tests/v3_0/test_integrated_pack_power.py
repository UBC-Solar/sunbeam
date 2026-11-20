import math
from data_tools.localization import CanonicalName
from state.frame import FrameView
from stage.v3_0.integrated_pack_power import IntegratedPackPower
from datetime import timedelta
import pytest


class TestIntegratedPackPowerStage:

    def test_initial_state(self, integrated_pack_power_stage):
        assert integrated_pack_power_stage.memory.total_energy == 0.0
        assert integrated_pack_power_stage.memory.last_timestamp is None

    def test_first_call_uses_estimated_dt(self, integrated_pack_power_stage, make_frame_view):
        frame = make_frame_view({CanonicalName.PackPower: 3600.0})
        result = integrated_pack_power_stage.run(frame)
        assert result.read(CanonicalName.IntegratedPackPower) == pytest.approx(0.2)

    def test_second_call_uses_actual_dt(self, integrated_pack_power_stage, sample_timestamp):
        t0 = sample_timestamp
        t1 = t0 + timedelta(seconds=1.0)

        frame0 = FrameView(t0, {CanonicalName.PackPower: 3600.0})
        integrated_pack_power_stage.run(frame0)

        frame1 = FrameView(t1, {CanonicalName.PackPower: 3600.0})
        result = integrated_pack_power_stage.run(frame1)
        assert result.read(CanonicalName.IntegratedPackPower) == pytest.approx(1.2)

    def test_accumulation_over_multiple_calls(self, integrated_pack_power_stage, sample_timestamp):
        base = sample_timestamp

        frame0 = FrameView(base, {CanonicalName.PackPower: 1000.0})
        integrated_pack_power_stage.run(frame0)

        frame1 = FrameView(base + timedelta(seconds=1.0), {CanonicalName.PackPower: 1000.0})
        integrated_pack_power_stage.run(frame1)

        frame2 = FrameView(base + timedelta(seconds=2.0), {CanonicalName.PackPower: 1000.0})
        result = integrated_pack_power_stage.run(frame2)

        expected = 1000 * 0.2 / 3600 + 2 * (1000 * 1.0 / 3600)
        assert result.read(CanonicalName.IntegratedPackPower) == pytest.approx(expected)

    def test_zero_power_no_change(self, integrated_pack_power_stage, sample_timestamp):
        base = sample_timestamp

        frame0 = FrameView(base, {CanonicalName.PackPower: 0.0})
        result0 = integrated_pack_power_stage.run(frame0)
        assert result0.read(CanonicalName.IntegratedPackPower) == pytest.approx(0.0)

        frame1 = FrameView(base + timedelta(seconds=1.0), {CanonicalName.PackPower: 0.0})
        result1 = integrated_pack_power_stage.run(frame1)
        assert result1.read(CanonicalName.IntegratedPackPower) == pytest.approx(0.0)

    def test_negative_power_reduces_total(self, integrated_pack_power_stage, sample_timestamp):
        base = sample_timestamp

        frame0 = FrameView(base, {CanonicalName.PackPower: 3600.0})
        integrated_pack_power_stage.run(frame0)

        frame1 = FrameView(base + timedelta(seconds=1.0), {CanonicalName.PackPower: -1800.0})
        result = integrated_pack_power_stage.run(frame1)
        assert result.read(CanonicalName.IntegratedPackPower) == pytest.approx(-0.3)

    def test_different_dt_values(self, integrated_pack_power_stage, sample_timestamp):
        base = sample_timestamp

        frame0 = FrameView(base, {CanonicalName.PackPower: 3600.0})
        integrated_pack_power_stage.run(frame0)

        frame1 = FrameView(base + timedelta(seconds=2.0), {CanonicalName.PackPower: 3600.0})
        result = integrated_pack_power_stage.run(frame1)
        assert result.read(CanonicalName.IntegratedPackPower) == pytest.approx(2.2)

    def test_large_time_gap_isnt_bridged(self, integrated_pack_power_stage, sample_timestamp):
        """ An hour without power has nothing to integrate: the next value counts for one period, not an hour. """
        base = sample_timestamp

        frame0 = FrameView(base, {CanonicalName.PackPower: 1.0})
        integrated_pack_power_stage.run(frame0)

        frame1 = FrameView(base + timedelta(hours=1.0), {CanonicalName.PackPower: 1.0})
        result = integrated_pack_power_stage.run(frame1)
        assert result.read(CanonicalName.IntegratedPackPower) == pytest.approx(2 * 0.2 / 3600)

    def test_nan_power_keeps_the_total_and_a_short_gap_is_bridged(self, integrated_pack_power_stage, sample_timestamp):
        stage = integrated_pack_power_stage
        stage.run(FrameView(sample_timestamp, {CanonicalName.PackPower: 3600.0}))  # 0.2 Wh

        during = stage.run(FrameView(sample_timestamp + timedelta(seconds=0.2), {CanonicalName.PackPower: math.nan}))
        assert during.read(CanonicalName.IntegratedPackPower) == pytest.approx(0.2)

        # The next power covers the 0.4 s since the last one
        after = stage.run(FrameView(sample_timestamp + timedelta(seconds=0.4), {CanonicalName.PackPower: 3600.0}))
        assert after.read(CanonicalName.IntegratedPackPower) == pytest.approx(0.6)

    def test_nan_before_any_power_gives_zero(self, integrated_pack_power_stage, make_frame_view):
        result = integrated_pack_power_stage.run(make_frame_view({CanonicalName.PackPower: math.nan}))
        assert result.read(CanonicalName.IntegratedPackPower) == 0.0
        assert integrated_pack_power_stage.memory.last_timestamp is None

    def test_very_small_dt(self, integrated_pack_power_stage, sample_timestamp):
        base = sample_timestamp

        frame0 = FrameView(base, {CanonicalName.PackPower: 3600.0})
        integrated_pack_power_stage.run(frame0)

        frame1 = FrameView(base + timedelta(microseconds=1), {CanonicalName.PackPower: 3600.0})
        result = integrated_pack_power_stage.run(frame1)
        expected = 0.2 + 1e-6
        assert result.read(CanonicalName.IntegratedPackPower) == pytest.approx(expected)

    def test_state_resets_with_new_instance(self, make_frame_view):
        stage1 = IntegratedPackPower()
        frame = make_frame_view({CanonicalName.PackPower: 3600.0})
        stage1.run(frame)

        stage2 = IntegratedPackPower()
        result = stage2.run(frame)
        assert result.read(CanonicalName.IntegratedPackPower) == pytest.approx(0.2)
        assert stage2.memory.total_energy == pytest.approx(0.2)

    def test_missing_input_raises_key_error(self, integrated_pack_power_stage, make_frame_view):
        frame = make_frame_view({})
        with pytest.raises(KeyError):
            integrated_pack_power_stage.run(frame)


    def test_output_frame_only_contains_output(self, integrated_pack_power_stage, make_frame_view):
        frame = make_frame_view({CanonicalName.PackPower: 3600.0})
        result = integrated_pack_power_stage.run(frame)
        signals = [s for s, value in result if not math.isnan(value)]
        assert signals == [CanonicalName.IntegratedPackPower]
