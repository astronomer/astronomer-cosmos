from unittest.mock import ANY, AsyncMock, MagicMock, patch

import pytest
from packaging.version import Version

from cosmos.constants import _DBT_STARTUP_EVENTS_XCOM_KEY, AIRFLOW_VERSION
from cosmos.operators._watcher.aggregation import TestResultSummary
from cosmos.operators._watcher.state import DbtTestStatus
from cosmos.operators._watcher.triggerer import WatcherEventReason, WatcherTrigger

_STARTUP_EVENTS = [{"name": "MainReportVersion", "msg": "Running with dbt=1.0.0", "ts": ""}]

_real_import = __import__


@pytest.mark.usefixtures("producer_xcoms_readable_while_awaiting_retry")
class TestWatcherTrigger:

    def setup_method(self):
        self.trigger = WatcherTrigger(
            model_unique_id="model.test",
            producer_task_id="task_1",
            dag_id="dag_1",
            run_id="run_123",
            map_index=None,
            poke_interval=0.001,  # fast polling
        )

    def test_serialize(self):
        classpath, args = self.trigger.serialize()
        assert classpath.endswith("WatcherTrigger")
        assert args["model_unique_id"] == "model.test"
        assert args["poke_interval"] == 0.001
        assert args["dbt_omits_node"] is False
        assert "use_event" not in args

    @pytest.mark.skipif(AIRFLOW_VERSION < Version("3.0.0"), reason="Require Airflow >= 3.0.0")
    @pytest.mark.asyncio
    async def test_get_xcom_val_af3(self):
        expected_value = {"foo": "bar"}

        with patch("cosmos.operators._watcher.triggerer.sync_to_async") as mock_sync_to_async:
            mock_get_one = AsyncMock(return_value=expected_value)
            mock_sync_to_async.return_value = mock_get_one

            result = await self.trigger.get_xcom_val_af3("test_key")

            mock_sync_to_async.assert_called_once()
            mock_get_one.assert_awaited_once_with(
                run_id="run_123",
                key="test_key",
                task_id="task_1",
                dag_id="dag_1",
                map_index=None,
            )
            assert result == expected_value

    @pytest.mark.skipif(AIRFLOW_VERSION >= Version("3.0.0"), reason="Require Airflow < 3.0.0")
    @pytest.mark.asyncio
    async def test_get_xcom_val_af2(self):
        expected_xcom = {"bar": "baz"}

        mock_ti = MagicMock()
        mock_ti.xcom_pull.return_value = expected_xcom

        mock_session = MagicMock()
        mock_query = mock_session.__enter__.return_value.query.return_value.filter_by.return_value
        mock_query.one_or_none.side_effect = [mock_ti, None]

        with patch("airflow.utils.session.create_session", return_value=mock_session):

            def wrap_sync(func):
                async def runner(*args, **kwargs):
                    return func(*args, **kwargs)

                return runner

            with patch("cosmos.operators._watcher.triggerer.sync_to_async", side_effect=wrap_sync):
                result = await self.trigger.get_xcom_val_af2("test_key")

                mock_ti.xcom_pull.assert_called_once_with(task_ids="task_1", key="test_key")
                assert result == expected_xcom

                # Missing TaskInstance should result in None without error
                none_result = await self.trigger.get_xcom_val_af2("test_key")
                assert none_result is None

    @pytest.mark.asyncio
    async def test_get_node_status_with_dict_xcom(self):
        """When XCom value is a dict, extract status and outlet_uris."""
        xcom_dict = {
            "status": "success",
            "outlet_uris": ["postgres://host:5432/db/schema/table"],
            "asset_extra": {"dbt_unique_id": "model.pkg.my_model"},
        }
        with patch.object(self.trigger, "get_xcom_val", AsyncMock(return_value=xcom_dict)):
            status = await self.trigger._get_node_status()
        assert status == "success"
        assert self.trigger._outlet_uris == ["postgres://host:5432/db/schema/table"]
        assert self.trigger._asset_extra == {"dbt_unique_id": "model.pkg.my_model"}

    @pytest.mark.asyncio
    async def test_get_node_status_with_none_xcom(self):
        """When XCom value is None (not yet pushed), return None."""
        with patch.object(self.trigger, "get_xcom_val", AsyncMock(return_value=None)):
            status = await self.trigger._get_node_status()
        assert status is None

    @pytest.mark.parametrize(
        "xcom_val, expected_status, expected_compiled_sql",
        [
            ({"status": "failed", "outlet_uris": []}, "failed", None),
            ({"status": "success", "outlet_uris": []}, "success", "SELECT * FROM table"),
            (None, None, None),
        ],
    )
    @pytest.mark.asyncio
    async def test_parse_dbt_node_status_and_compiled_sql(self, xcom_val, expected_status, expected_compiled_sql):
        async def mock_get_xcom_val(key):
            if key.endswith("_compiled_sql"):
                return expected_compiled_sql
            if key.endswith("_status"):
                return xcom_val
            return None

        with patch.object(self.trigger, "get_xcom_val", AsyncMock(side_effect=mock_get_xcom_val)):
            status, compiled_sql = await self.trigger._parse_dbt_node_status_and_compiled_sql()
            assert status == expected_status
            assert compiled_sql == expected_compiled_sql

    @pytest.mark.asyncio
    async def test_parse_dbt_node_status_for_test_sensor(self):
        """When is_test_sensor=True, _parse_dbt_node_status_and_compiled_sql reads the aggregated tests_status key."""
        self.trigger.is_test_sensor = True
        self.trigger.model_unique_id = "model.jaffle_shop.stg_orders"

        mock_get_xcom_val = AsyncMock(return_value="pass")
        with patch.object(self.trigger, "get_xcom_val", mock_get_xcom_val):
            status, compiled_sql = await self.trigger._parse_dbt_node_status_and_compiled_sql()

        assert status == "pass"
        assert compiled_sql is None
        mock_get_xcom_val.assert_called_once_with("model__jaffle_shop__stg_orders_tests_status")

    @pytest.mark.asyncio
    async def test_parse_dbt_node_status_for_test_sensor_reads_summary_dict(self):
        self.trigger.is_test_sensor = True
        summary = {
            "status": "fail",
            "passed_count": 1,
            "failed_count": 1,
            "skipped_count": 0,
            "total_count": 2,
            "failed_tests": ["test.pkg.b"],
        }

        with patch.object(self.trigger, "get_xcom_val", AsyncMock(return_value=summary)):
            status, compiled_sql = await self.trigger._parse_dbt_node_status_and_compiled_sql()

        assert status == "fail"
        assert compiled_sql is None
        assert self.trigger._test_result_summary == TestResultSummary.from_dict(summary)

    @pytest.mark.asyncio
    async def test_parse_dbt_node_status_for_test_sensor_without_status_yet(self):
        self.trigger.is_test_sensor = True

        with patch.object(self.trigger, "get_xcom_val", AsyncMock(return_value=None)):
            assert await self.trigger._parse_dbt_node_status_and_compiled_sql() == (None, None)

        assert self.trigger._test_result_summary is None

    @patch("cosmos.operators._watcher.triggerer.WatcherTrigger._log_startup_events")
    @pytest.mark.asyncio
    async def test_run_failed_tests_include_summary_in_event(self, mock_startup_events):
        self.trigger.is_test_sensor = True
        summary = {
            "status": "fail",
            "passed_count": 1,
            "failed_count": 1,
            "skipped_count": 0,
            "total_count": 2,
            "failed_tests": ["test.pkg.b"],
        }

        with (
            patch.object(self.trigger, "get_xcom_val", AsyncMock(return_value=summary)),
            patch.object(self.trigger, "_get_producer_task_status", AsyncMock(return_value="failed")),
        ):
            events = [event async for event in self.trigger.run()]

        assert len(events) == 1
        assert events[0].payload["status"] == "failed"
        assert events[0].payload["reason"] == WatcherEventReason.NODE_FAILED
        assert events[0].payload["test_result_summary"] == summary

    @pytest.mark.parametrize(
        "airflow_version, expected_val",
        [
            (Version("2.11.0"), "af2"),  # Airflow < 3 uses get_xcom_val_af2
            (Version("3.0.0"), "af3"),  # Airflow >= 3 uses get_xcom_val_af3
        ],
    )
    @pytest.mark.asyncio
    async def test_get_xcom_val_branches(self, airflow_version, expected_val):
        with patch("cosmos.operators._watcher.triggerer.AIRFLOW_VERSION", airflow_version):
            if expected_val == "af2":
                with patch.object(self.trigger, "get_xcom_val_af2", AsyncMock(return_value="af2")):
                    val = await self.trigger.get_xcom_val("key")
                    assert val == "af2"
            else:
                with patch.object(self.trigger, "get_xcom_val_af3", AsyncMock(return_value="af3")):
                    val = await self.trigger.get_xcom_val("key")
                    assert val == "af3"

    @pytest.mark.parametrize(
        "xcom_status_val, producer_state, expected",
        [
            ({"status": "success", "outlet_uris": []}, "running", {"status": "success"}),
            ({"status": "skipped", "outlet_uris": []}, "running", {"status": "skipped"}),
            # Node failed and producer terminated -> NODE_FAILED (node status takes precedence over
            # the producer state). A failed node while the producer is still running is NOT here: it
            # keeps polling (see test_run_keeps_polling_while_node_failed_but_producer_running).
            (
                {"status": "failed", "outlet_uris": []},
                "failed",
                {"status": "failed", "reason": WatcherEventReason.NODE_FAILED, "producer_state": "failed"},
            ),
            (None, "failed", {"status": "failed", "reason": WatcherEventReason.PRODUCER_FAILED}),
            (None, "success", {"status": "failed", "reason": WatcherEventReason.NODE_NOT_RUN}),
        ],
    )
    @patch("cosmos.operators._watcher.triggerer.WatcherTrigger._log_startup_events")
    @pytest.mark.asyncio
    async def test_run_various_outcomes(self, mock_startup_events, xcom_status_val, producer_state, expected):
        async def fake_get_xcom_val(key):
            if key == _DBT_STARTUP_EVENTS_XCOM_KEY:
                return _STARTUP_EVENTS
            if key.endswith("_compiled_sql"):
                return None
            if key.endswith("_status"):
                return xcom_status_val
            return None

        with (
            patch.object(self.trigger, "get_xcom_val", side_effect=fake_get_xcom_val),
            patch.object(self.trigger, "_get_producer_task_status", AsyncMock(return_value=producer_state)),
        ):
            events = [event async for event in self.trigger.run()]
            assert events[0].payload == expected

    @patch("cosmos.operators._watcher.triggerer.WatcherTrigger._log_startup_events")
    @pytest.mark.asyncio
    async def test_run_success_with_outlet_uris(self, mock_startup_events):
        """When model succeeds and outlet URIs are present, TriggerEvent includes them."""
        outlet_uris = ["postgres://host:5432/db/schema/table"]
        xcom_dict = {
            "status": "success",
            "outlet_uris": outlet_uris,
            "asset_extra": {"dbt_unique_id": "model.pkg.my_model"},
        }

        async def fake_get_xcom_val(key):
            if key == _DBT_STARTUP_EVENTS_XCOM_KEY:
                return _STARTUP_EVENTS
            if key.endswith("_compiled_sql"):
                return None
            if key.endswith("_status"):
                return xcom_dict
            return None

        with (
            patch.object(self.trigger, "get_xcom_val", side_effect=fake_get_xcom_val),
            patch.object(self.trigger, "_get_producer_task_status", AsyncMock(return_value="running")),
        ):
            events = [event async for event in self.trigger.run()]
        assert len(events) == 1
        assert events[0].payload["status"] == "success"
        assert events[0].payload["outlet_uris"] == outlet_uris
        assert events[0].payload["asset_extra"] == {"dbt_unique_id": "model.pkg.my_model"}

    @pytest.mark.asyncio
    async def test_get_producer_task_status_airflow2(self):
        fetcher = MagicMock(return_value="failed")
        with patch("cosmos.operators._watcher.triggerer.AIRFLOW_VERSION", Version("2.9.0")):
            with patch(
                "cosmos.operators._watcher.triggerer.build_producer_state_fetcher", return_value=fetcher
            ) as mock_builder:
                state = await self.trigger._get_producer_task_status()

        mock_builder.assert_called_once_with(
            airflow_version=Version("2.9.0"),
            dag_id=self.trigger.dag_id,
            run_id=self.trigger.run_id,
            producer_task_id=self.trigger.producer_task_id,
            logger=ANY,
        )
        fetcher.assert_called_once_with()
        assert state == "failed"

    @pytest.mark.asyncio
    async def test_get_producer_task_status_airflow2_missing_ti(self):
        fetcher = MagicMock(return_value=None)

        with patch("cosmos.operators._watcher.triggerer.AIRFLOW_VERSION", Version("2.9.0")):
            with patch("cosmos.operators._watcher.triggerer.build_producer_state_fetcher", return_value=fetcher):
                state = await self.trigger._get_producer_task_status()

        fetcher.assert_called_once_with()
        assert state is None

    @pytest.mark.asyncio
    async def test_get_producer_task_status_airflow3(self):
        fetcher = MagicMock(return_value="success")

        with patch("cosmos.operators._watcher.triggerer.AIRFLOW_VERSION", Version("3.0.0")):
            with patch("cosmos.operators._watcher.triggerer.build_producer_state_fetcher", return_value=fetcher):
                state = await self.trigger._get_producer_task_status()

        fetcher.assert_called_once_with()
        assert state == "success"

    @pytest.mark.asyncio
    async def test_get_producer_task_status_airflow3_missing_state(self):
        fetcher = MagicMock(return_value=None)
        with patch("cosmos.operators._watcher.triggerer.AIRFLOW_VERSION", Version("3.0.0")):
            with patch("cosmos.operators._watcher.triggerer.build_producer_state_fetcher", return_value=fetcher):
                state = await self.trigger._get_producer_task_status()

        fetcher.assert_called_once_with()
        assert state is None

    @pytest.mark.skipif(
        AIRFLOW_VERSION < Version("3.0.0"), reason="RuntimeTaskInstance import exists on Airflow >= 3.0"
    )
    @pytest.mark.asyncio
    async def test_get_producer_task_status_airflow3_import_error(self):
        def _import_side_effect(name: str, *args, **kwargs):
            if name == "airflow.sdk.execution_time.task_runner":
                raise ModuleNotFoundError("missing runtime")
            return _real_import(name, *args, **kwargs)

        with patch("builtins.__import__", side_effect=_import_side_effect):
            state = await self.trigger._get_producer_task_status()

        assert state is None

    @pytest.mark.asyncio
    async def test_run_producer_success_model_not_run(self, caplog):
        """Test that when producer succeeds but model has no status, trigger yields success with node_not_run reason."""
        get_xcom_val_mock = AsyncMock(
            side_effect=lambda key: _STARTUP_EVENTS if key == _DBT_STARTUP_EVENTS_XCOM_KEY else None
        )
        get_producer_status_mock = AsyncMock(return_value="success")
        parse_dbt_node_status_and_compiled_sql_mock = AsyncMock(return_value=(None, None))

        caplog.set_level("INFO")

        with (
            patch.object(self.trigger, "get_xcom_val", get_xcom_val_mock),
            patch.object(self.trigger, "_get_producer_task_status", get_producer_status_mock),
            patch.object(
                self.trigger, "_parse_dbt_node_status_and_compiled_sql", parse_dbt_node_status_and_compiled_sql_mock
            ),
        ):
            events = []
            async for event in self.trigger.run():
                events.append(event)

        assert len(events) == 1
        assert events[0].payload == {"status": "failed", "reason": WatcherEventReason.NODE_NOT_RUN}
        assert "The producer task 'task_1' succeeded" in caplog.text
        assert "dbt was expected to run it" in caplog.text

    @pytest.mark.asyncio
    async def test_run_producer_success_omitted_node(self, caplog):
        """Ephemeral and empty-SQL nodes still succeed when dbt build reports no status (#2279)."""
        self.trigger.dbt_omits_node = True
        get_xcom_val_mock = AsyncMock(
            side_effect=lambda key: _STARTUP_EVENTS if key == _DBT_STARTUP_EVENTS_XCOM_KEY else None
        )
        get_producer_status_mock = AsyncMock(return_value="success")
        parse_dbt_node_status_and_compiled_sql_mock = AsyncMock(return_value=(None, None))

        caplog.set_level("INFO")

        with (
            patch.object(self.trigger, "get_xcom_val", get_xcom_val_mock),
            patch.object(self.trigger, "_get_producer_task_status", get_producer_status_mock),
            patch.object(
                self.trigger, "_parse_dbt_node_status_and_compiled_sql", parse_dbt_node_status_and_compiled_sql_mock
            ),
        ):
            events = [event async for event in self.trigger.run()]

        assert len(events) == 1
        assert events[0].payload == {"status": "success", "reason": WatcherEventReason.NODE_NOT_RUN}
        assert "ephemeral or its SQL is empty" in caplog.text

    @patch("cosmos.operators._watcher.triggerer.WatcherTrigger._log_startup_events")
    @pytest.mark.asyncio
    async def test_run_poke_interval_and_debug_log(self, mock_startup_events, caplog):
        get_xcom_val_mock = AsyncMock(return_value=None)
        get_producer_status_mock = AsyncMock(side_effect=["running", "running", "running"])
        parse_dbt_node_status_and_compiled_sql_mock = AsyncMock(
            side_effect=[(None, None), (None, None), ("success", "SELECT 1")]
        )

        caplog.set_level("DEBUG")

        with (
            patch.object(self.trigger, "get_xcom_val", get_xcom_val_mock),
            patch.object(self.trigger, "_get_producer_task_status", get_producer_status_mock),
            patch.object(
                self.trigger, "_parse_dbt_node_status_and_compiled_sql", parse_dbt_node_status_and_compiled_sql_mock
            ),
            patch("asyncio.sleep", new_callable=AsyncMock) as sleep_mock,
        ):
            events = []
            async for event in self.trigger.run():
                events.append(event)

            sleep_mock.assert_awaited()

        assert events[0].payload["status"] == "success"
        assert events[0].payload["compiled_sql"] == "SELECT 1"

    @patch("cosmos.operators._watcher.triggerer.WatcherTrigger._log_startup_events")
    @pytest.mark.asyncio
    async def test_run_does_not_log_dbt_event_per_poll(self, mock_startup_events, caplog):
        """Regression for #2456: the trigger must not log the per-node dbt event on each poll (the consumer
        logs it once at terminal). Before the fix this line was emitted once per polling iteration, so with
        three polls below it appeared three times, duplicating the consumer log."""
        from cosmos.operators._watcher.state import get_dbt_event_xcom_key

        caplog.set_level("INFO")
        dbt_event = {"status": "running", "msg": "1 of 1 START model.test", "start_time": None, "finish_time": None}

        async def get_xcom_val_side_effect(key):
            if key == get_dbt_event_xcom_key(self.trigger.model_unique_id):
                return dbt_event
            return None

        with (
            patch.object(self.trigger, "get_xcom_val", AsyncMock(side_effect=get_xcom_val_side_effect)),
            patch.object(
                self.trigger, "_get_producer_task_status", AsyncMock(side_effect=["running", "running", "running"])
            ),
            patch.object(
                self.trigger,
                "_parse_dbt_node_status_and_compiled_sql",
                AsyncMock(side_effect=[(None, None), (None, None), ("success", "SELECT 1")]),
            ),
            patch("asyncio.sleep", new_callable=AsyncMock),
        ):
            events = [event async for event in self.trigger.run()]

        assert events[0].payload["status"] == "success"
        # Across the three polls the per-node dbt event line must not be logged by the trigger.
        assert "[RUNNING] Start:" not in caplog.text

    @pytest.mark.asyncio
    @patch("cosmos.operators._watcher.triggerer.WatcherTrigger._log_startup_events")
    async def test_run_failed_model_includes_compiled_sql_in_event(self, mock_startup_events):
        """When model fails and compiled_sql is available, event payload includes it."""

        async def get_xcom_val_side_effect(key):
            if key == _DBT_STARTUP_EVENTS_XCOM_KEY:
                return _STARTUP_EVENTS
            return None

        parse_mock = AsyncMock(return_value=("failed", "SELECT * FROM broken_model"))
        with (
            patch.object(self.trigger, "get_xcom_val", AsyncMock(side_effect=get_xcom_val_side_effect)),
            # Producer terminated so the failure surfaces (a failed node with the producer still
            # running would keep polling instead).
            patch.object(self.trigger, "_get_producer_task_status", AsyncMock(return_value="failed")),
            patch.object(self.trigger, "_parse_dbt_node_status_and_compiled_sql", parse_mock),
        ):
            events = [event async for event in self.trigger.run()]
        assert len(events) == 1
        assert events[0].payload["status"] == "failed"
        assert events[0].payload["reason"] == WatcherEventReason.NODE_FAILED
        assert events[0].payload["compiled_sql"] == "SELECT * FROM broken_model"

    @patch("cosmos.operators._watcher.triggerer.WatcherTrigger._log_startup_events")
    @pytest.mark.asyncio
    async def test_run_keeps_polling_while_node_failed_but_producer_running(self, mock_startup_events):
        """#2947: a failed node must not surface NODE_FAILED while the producer is still running.
        The trigger keeps polling until the producer terminates, then yields NODE_FAILED so the
        consumer's retry path can fall back."""
        get_producer_status_mock = AsyncMock(side_effect=["running", "running", "failed"])
        parse_mock = AsyncMock(side_effect=[("failed", None), ("failed", None), ("failed", None)])
        with (
            patch.object(self.trigger, "get_xcom_val", AsyncMock(return_value=None)),
            patch.object(self.trigger, "_get_producer_task_status", get_producer_status_mock),
            patch.object(self.trigger, "_parse_dbt_node_status_and_compiled_sql", parse_mock),
            patch("asyncio.sleep", new_callable=AsyncMock) as sleep_mock,
        ):
            events = [event async for event in self.trigger.run()]

        # Polled through the two "producer still running" iterations, surfaced the failure only once
        # the producer had terminated.
        assert sleep_mock.await_count == 2
        assert len(events) == 1
        assert events[0].payload == {
            "status": "failed",
            "reason": WatcherEventReason.NODE_FAILED,
            "producer_state": "failed",
        }

    @pytest.mark.asyncio
    @patch("cosmos.operators._watcher.triggerer.WatcherTrigger._log_startup_events")
    @pytest.mark.parametrize("producer_state", ["success", "up_for_retry"])
    async def test_run_failed_node_event_marks_upstream_failure_skip(self, mock_startup_events, producer_state):
        """#3023: the deferred consumer reads the upstream-failure-skip mark from the event, not from XCom."""
        xcoms = {"model__test_status": {"status": "failed", "outlet_uris": [], "upstream_failure_skip": True}}
        with (
            patch.object(self.trigger, "get_xcom_val", AsyncMock(side_effect=xcoms.get)),
            patch.object(self.trigger, "_get_producer_task_status", AsyncMock(return_value=producer_state)),
        ):
            events = [event async for event in self.trigger.run()]

        assert len(events) == 1
        assert events[0].payload == {
            "status": "failed",
            "reason": WatcherEventReason.NODE_FAILED,
            "producer_state": producer_state,
            "upstream_failure_skip": True,
        }

    @patch("cosmos.operators._watcher.triggerer.logger")
    @patch("cosmos.operators._watcher.triggerer.asyncio.sleep", new_callable=AsyncMock)
    @patch("cosmos.operators._watcher.triggerer.is_dbt_node_status_terminal", return_value=True)
    @pytest.mark.asyncio
    async def test_log_startup_events_returns_when_node_terminal(self, mock_terminal, mock_sleep, mock_logger):
        self.trigger.get_xcom_val = AsyncMock(return_value=None)
        self.trigger._get_producer_task_status = AsyncMock(return_value="running")
        self.trigger._get_node_status = AsyncMock(return_value="error")

        self.trigger.poke_interval = 0

        await self.trigger._log_startup_events()

        self.trigger._get_node_status.assert_awaited()
        mock_terminal.assert_called_with("error")

        mock_sleep.assert_not_called()
        mock_logger.info.assert_not_called()

    @patch("cosmos.operators._watcher.triggerer.asyncio.sleep", new_callable=AsyncMock)
    @pytest.mark.parametrize("producer_state", ["upstream_failed", "removed"])
    @pytest.mark.asyncio
    async def test_log_startup_events_returns_when_producer_terminal(self, mock_sleep, producer_state):
        self.trigger.get_xcom_val = AsyncMock(return_value=None)
        self.trigger._get_producer_task_status = AsyncMock(return_value=producer_state)

        await self.trigger._log_startup_events()

        mock_sleep.assert_not_called()

    @patch("cosmos.operators._watcher.triggerer.asyncio.sleep", new_callable=AsyncMock)
    @patch("cosmos.operators._watcher.triggerer.is_dbt_node_status_terminal", side_effect=[False, True])
    @pytest.mark.asyncio
    async def test_log_startup_events_waits_and_sleeps(self, mock_terminal, mock_sleep):
        """
        First iteration: no events and node is not terminal, so the loop sleeps.
        Second iteration: node becomes terminal, causing the method to exit.
        """
        self.trigger.get_xcom_val = AsyncMock(side_effect=[None, None])
        self.trigger._get_producer_task_status = AsyncMock(side_effect=["running", "running"])
        self.trigger._get_node_status = AsyncMock(side_effect=["running", "error"])

        self.trigger.poke_interval = 1

        await self.trigger._log_startup_events()

        # ensure sleep happened once
        mock_sleep.assert_awaited_once_with(1)

        # ensure node status checked twice
        assert self.trigger._get_node_status.await_count == 2

        # ensure terminal check was called
        mock_terminal.assert_any_call("running")
        mock_terminal.assert_any_call("error")


class TestBuildSuccessEvent:
    def setup_method(self):
        self.trigger = WatcherTrigger(
            model_unique_id="model.test",
            producer_task_id="task_1",
            dag_id="dag_1",
            run_id="run_123",
            map_index=None,
        )

    def test_basic_success(self):
        event = self.trigger._build_success_event(compiled_sql=None)
        assert event == {"status": "success"}

    def test_with_compiled_sql(self):
        event = self.trigger._build_success_event(compiled_sql="SELECT 1")
        assert event["compiled_sql"] == "SELECT 1"

    def test_with_outlet_uris(self):
        self.trigger._outlet_uris = ["uri://dataset1"]
        event = self.trigger._build_success_event(compiled_sql=None)
        assert event["outlet_uris"] == ["uri://dataset1"]

    def test_with_test_result_summary(self):
        self.trigger._test_result_summary = TestResultSummary(
            status=DbtTestStatus.PASS, passed_count=2, failed_count=0, total_count=2, failed_tests=()
        )
        event = self.trigger._build_success_event(compiled_sql=None)
        assert event["test_result_summary"] == {
            "status": "pass",
            "passed_count": 2,
            "failed_count": 0,
            "skipped_count": 0,
            "total_count": 2,
            "failed_tests": [],
        }

    def test_with_compiled_sql_and_outlet_uris(self):
        self.trigger._outlet_uris = ["uri://dataset1"]
        event = self.trigger._build_success_event(compiled_sql="SELECT 1")
        assert event == {"status": "success", "compiled_sql": "SELECT 1", "outlet_uris": ["uri://dataset1"]}


@pytest.mark.usefixtures("producer_xcoms_readable_while_awaiting_retry")
class TestWatcherTriggerProducerSkipped:

    def setup_method(self):
        self.trigger = WatcherTrigger(
            model_unique_id="model.test",
            producer_task_id="task_1",
            dag_id="dag_1",
            run_id="run_123",
            map_index=None,
            poke_interval=0.001,
        )

    @patch("cosmos.operators._watcher.triggerer.WatcherTrigger._log_startup_events")
    @pytest.mark.parametrize("producer_state", ["skipped", "upstream_failed", "removed"])
    @pytest.mark.asyncio
    async def test_run_producer_not_run_yields_producer_skipped_event(
        self, mock_startup_events, producer_state, caplog
    ):
        """When the producer never ran dbt (skipped, upstream_failed, removed), the trigger yields PRODUCER_SKIPPED."""
        get_xcom_val_mock = AsyncMock(return_value=None)
        get_producer_status_mock = AsyncMock(return_value=producer_state)
        parse_mock = AsyncMock(return_value=(None, None))

        caplog.set_level("INFO")

        with (
            patch.object(self.trigger, "get_xcom_val", get_xcom_val_mock),
            patch.object(self.trigger, "_get_producer_task_status", get_producer_status_mock),
            patch.object(self.trigger, "_parse_dbt_node_status_and_compiled_sql", parse_mock),
        ):
            events = []
            async for event in self.trigger.run():
                events.append(event)

        assert len(events) == 1
        assert events[0].payload == {
            "status": "failed",
            "reason": WatcherEventReason.PRODUCER_SKIPPED,
            "producer_state": producer_state,
        }
        assert "ended in state" in caplog.text

    @patch("cosmos.operators._watcher.triggerer.WatcherTrigger._get_producer_task_status", new_callable=AsyncMock)
    @pytest.mark.asyncio
    @pytest.mark.parametrize("producer_state", ["skipped", "up_for_retry"])
    async def test_log_startup_events_returns_on_inactive_producer(self, mock_producer_status, producer_state):
        """Test that _log_startup_events returns early when producer is skipped."""
        mock_producer_status.return_value = producer_state
        self.trigger.get_xcom_val = AsyncMock(return_value=None)

        await self.trigger._log_startup_events()

        mock_producer_status.assert_called_once()


@pytest.mark.usefixtures("producer_xcoms_readable_while_awaiting_retry")
class TestWatcherTriggerProducerUpForRetry:
    """Trigger behaviour while the producer waits on a retry that always self-skips (#3001)."""

    def setup_method(self):
        self.trigger = WatcherTrigger(
            model_unique_id="model.test",
            producer_task_id="task_1",
            dag_id="dag_1",
            run_id="run_123",
            map_index=None,
            poke_interval=0.001,
        )

    @patch("cosmos.operators._watcher.triggerer.WatcherTrigger._log_startup_events")
    @pytest.mark.asyncio
    async def test_up_for_retry_without_node_status_waits_for_the_producer_retry(self, mock_startup_events):
        """The producer's retry_delay stays a pause before a node without a status is built."""
        get_producer_status_mock = AsyncMock(side_effect=["up_for_retry", "skipped"])
        with (
            patch.object(self.trigger, "_get_producer_task_status", get_producer_status_mock),
            patch.object(self.trigger, "_parse_dbt_node_status_and_compiled_sql", AsyncMock(return_value=(None, None))),
        ):
            events = []
            async for event in self.trigger.run():
                events.append(event)

        assert len(events) == 1
        assert events[0].payload == {
            "status": "failed",
            "reason": WatcherEventReason.PRODUCER_SKIPPED,
            "producer_state": "skipped",
        }
        assert get_producer_status_mock.await_count == 2

    @patch("cosmos.operators._watcher.triggerer.WatcherTrigger._log_startup_events")
    @pytest.mark.asyncio
    async def test_up_for_retry_with_failed_status_yields_node_failed_event(self, mock_startup_events):
        """Report the node failure so the consumer raises before falling back on retry."""
        with (
            patch.object(self.trigger, "_get_producer_task_status", AsyncMock(return_value="up_for_retry")),
            patch.object(
                self.trigger, "_parse_dbt_node_status_and_compiled_sql", AsyncMock(return_value=("error", None))
            ),
        ):
            events = []
            async for event in self.trigger.run():
                events.append(event)

        assert len(events) == 1
        assert events[0].payload == {
            "status": "failed",
            "reason": WatcherEventReason.NODE_FAILED,
            "producer_state": "up_for_retry",
        }

    @patch("cosmos.operators._watcher.triggerer.WatcherTrigger._log_startup_events")
    @pytest.mark.asyncio
    async def test_node_success_takes_priority_over_producer_up_for_retry(self, mock_startup_events):
        """A node that succeeded before the producer failed resolves successfully even
        while the producer sits up_for_retry."""
        with (
            patch.object(self.trigger, "_get_producer_task_status", AsyncMock(return_value="up_for_retry")),
            patch.object(
                self.trigger, "_parse_dbt_node_status_and_compiled_sql", AsyncMock(return_value=("success", "SELECT 1"))
            ),
        ):
            events = []
            async for event in self.trigger.run():
                events.append(event)

        assert len(events) == 1
        assert events[0].payload["status"] == "success"
