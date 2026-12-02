"""CPU regression for canonical options and legacy backend compatibility."""

import argparse
import importlib.util
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from vllm_router.router_args import RouterArgs

pytestmark = [pytest.mark.ready, pytest.mark.cpu]


@pytest.mark.parametrize("prefixed", [False, True])
@pytest.mark.parametrize("backend", ["vllm", "lmdeploy"])
def test_shared_pd_matches_legacy_configuration(prefixed, backend):
    prefix = "router-" if prefixed else ""
    parser = argparse.ArgumentParser()
    RouterArgs.add_cli_args(parser, use_router_prefix=prefixed)

    def parse(arguments):
        namespace = parser.parse_args(arguments)
        return RouterArgs.from_cli_args(
            namespace, use_router_prefix=prefixed
        ).resolve_backend_options()

    common = parse([f"--{prefix}backend", backend, f"--{prefix}pd-disaggregation"])
    legacy = parse([f"--{prefix}{backend}-pd-disaggregation"])
    for field in (
        "backend",
        "vllm_pd_disaggregation",
        "lmdeploy_pd_disaggregation",
        "lmdeploy_backend",
        "lmdeploy_migration_protocol",
        "lmdeploy_rdma_link_type",
        "lmdeploy_with_gdr",
    ):
        assert getattr(common, field) == getattr(legacy, field)


@pytest.mark.parametrize("prefixed", [False, True])
def test_transport_aliases(prefixed):
    prefix = "router-" if prefixed else ""
    parser = argparse.ArgumentParser()
    RouterArgs.add_cli_args(parser, use_router_prefix=prefixed)
    resolved = []
    for legacy in (False, True):
        alias = "lmdeploy-" if legacy else ""
        namespace = parser.parse_args(
            [
                f"--{prefix}backend",
                "lmdeploy",
                f"--{prefix}pd-disaggregation",
                f"--{prefix}{alias}migration-protocol",
                "nvlink",
                f"--{prefix}{alias}rdma-link-type",
                "ib",
                f"--{prefix}{alias}disable-gdr",
                f"--{prefix}{alias}dummy-prefill",
            ]
        )
        args = RouterArgs.from_cli_args(
            namespace, use_router_prefix=prefixed
        ).resolve_backend_options()
        resolved.append(
            (
                args.lmdeploy_migration_protocol,
                args.lmdeploy_rdma_link_type,
                args.lmdeploy_with_gdr,
                args.lmdeploy_dummy_prefill,
            )
        )
    assert resolved == [("nvlink", "ib", False, True)] * 2


@pytest.mark.parametrize(
    "options",
    [
        {"backend": "vllm", "lmdeploy_pd_disaggregation": True},
        {"backend": "lmdeploy", "vllm_pd_disaggregation": True},
        {"lmdeploy_pd_disaggregation": True, "vllm_pd_disaggregation": True},
        {"backend": "vllm", "migration_protocol": "rdma"},
        {"backend": "vllm", "rdma_link_type": "roce"},
        {"backend": "vllm", "with_gdr": False},
        {"backend": "vllm", "dummy_prefill": True},
        {"backend": "lmdeploy", "discovery_address": "127.0.0.1:30001"},
        {
            "backend": "lmdeploy",
            "pd_disaggregation": True,
            "policy": "sticky_least_loaded",
        },
        {
            "backend": "lmdeploy",
            "pd_disaggregation": True,
            "policy": "round_robin",
            "prefill_policy": "sticky_least_loaded",
        },
    ],
)
def test_invalid_backend_combinations(options):
    with pytest.raises(ValueError):
        RouterArgs(**options).resolve_backend_options()


def test_python_native_handoff_preserves_args_and_backend_defaults(monkeypatch):
    native = Mock()
    policy = SimpleNamespace(
        **{
            name: name
            for name in (
                "Random",
                "RoundRobin",
                "CacheAware",
                "KvAware",
                "PowerOfTwo",
                "ConsistentHash",
                "StickyLeastLoaded",
                "StickyLeastLoadedRequests",
            )
        }
    )
    monkeypatch.setitem(
        sys.modules, "vllm_router_rs", SimpleNamespace(Router=native, PolicyType=policy)
    )
    path = Path(__file__).resolve().parents[3] / "py_src/vllm_router/router.py"
    spec = importlib.util.spec_from_file_location("_backend_router_handoff", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    for backend, expected in [
        ("vllm", "StickyLeastLoaded"),
        ("lmdeploy", "StickyLeastLoadedRequests"),
    ]:
        args = RouterArgs(
            backend=backend,
            policy="sticky_least_loaded",
            worker_urls=["http://worker:8000"],
        )
        module.Router.from_args(args)
        module.Router.from_args(
            args
        )  # Repeated construction must not mutate policy into a native enum.
        assert args.policy == "sticky_least_loaded"
        assert native.call_args.kwargs["policy"] == expected
        assert native.call_args.kwargs["lmdeploy_backend"] == (backend == "lmdeploy")
        assert "backend" not in native.call_args.kwargs
    module.Router(
        worker_urls=[],
        backend="lmdeploy",
        pd_disaggregation=True,
        migration_protocol="nvlink",
    )
    assert native.call_args.kwargs["lmdeploy_pd_disaggregation"] is True
    assert native.call_args.kwargs["lmdeploy_migration_protocol"] == "nvlink"


def test_explicit_session_metric_applies_to_pd_stages(monkeypatch):
    native = Mock()
    policy = SimpleNamespace(
        **{
            name: name
            for name in (
                "Random",
                "RoundRobin",
                "CacheAware",
                "KvAware",
                "PowerOfTwo",
                "ConsistentHash",
                "StickyLeastLoaded",
                "StickyLeastLoadedRequests",
            )
        }
    )
    monkeypatch.setitem(
        sys.modules, "vllm_router_rs", SimpleNamespace(Router=native, PolicyType=policy)
    )
    path = Path(__file__).resolve().parents[3] / "py_src/vllm_router/router.py"
    spec = importlib.util.spec_from_file_location("_backend_stage_handoff", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    args = RouterArgs(
        backend="lmdeploy",
        pd_disaggregation=True,
        policy="round_robin",
        prefill_policy="sticky_least_loaded",
        decode_policy="sticky_least_loaded",
        sticky_load_metric="sessions",
    )
    module.Router.from_args(args)
    assert native.call_args.kwargs["prefill_policy"] == policy.StickyLeastLoaded
    assert native.call_args.kwargs["decode_policy"] == policy.StickyLeastLoaded
