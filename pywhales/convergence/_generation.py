"""Fence a service's desired generation and capture it as an immutable target."""

import hashlib

from pydantic import JsonValue

from pywhales._json import dumps_compat, loads_compat
from pywhales.client_config import ClientConfig
from pywhales.convergence._types import Failure, ServiceTarget
from pywhales.convergence._wire import ServiceWire


def canonical(value: dict[str, JsonValue], *, template: bool = False) -> str:
    """Serialize a complete JSON object, normalizing only the default runtime."""
    normalized = dict(value)
    if template and normalized.get("Runtime") == "container":
        del normalized["Runtime"]
    return dumps_compat(
        normalized,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


_JOB_MODES = frozenset({"ReplicatedJob", "GlobalJob"})


def fingerprint(service: ServiceWire) -> str:
    """Fingerprint the desired generation, never the manager's revision or status.

    A job covers its mode and normalized task template. Any other service covers its
    complete spec, unknown fields included, so a change outside the task template is
    a new generation too. Omitting the default container runtime is the only
    normalization.
    """
    spec = service.spec
    rest = spec.model_extra if _JOB_MODES.isdisjoint(spec.mode) else None
    generation = canonical(
        {
            **(rest or {}),
            "Mode": spec.mode,
            "TaskTemplate": loads_compat(canonical(spec.template, template=True)),
        }
    )
    return hashlib.sha256(generation.encode()).hexdigest()


def same_generation(target: ServiceTarget, service: ServiceWire) -> bool:
    """Compare the generation fence appropriate to the captured mode.

    The revision takes no part: the manager also advances it to report rollout
    status. Only another fingerprint or, for a job, another iteration is a new
    generation, so a rewrite to identical values can't be told apart.
    """
    if fingerprint(service) != target.fingerprint:
        return False
    if target.mode in {"replicated_job", "global_job"}:
        return (
            service.job_status is not None
            and service.job_status.iteration.index == target.job_iteration
        )
    return True


def target_from_wire(
    config: ClientConfig,
    service: ServiceWire,
    approved_node_ids: tuple[str, ...] | None = None,
) -> ServiceTarget | Failure:
    """Capture a supported generation, or reject an unsupported mode."""
    mode = service.spec.mode
    total_completions = 0
    job_iteration = None
    restart_condition = None
    if set(mode) == {"Replicated"} and isinstance(mode["Replicated"], dict):
        replicated = mode["Replicated"]
        replicas = replicated.get("Replicas")
        if (
            set(replicated) != {"Replicas"}
            or type(replicas) is not int
            or replicas < 0
            or approved_node_ids is not None
        ):
            return Failure(reason="unsupported", service_id=service.id)
        captured_mode = "replicated"
    elif (
        set(mode) == {"Global"}
        and isinstance(mode["Global"], dict)
        and approved_node_ids is not None
    ):
        replicas = 0
        captured_mode = "global"
    elif set(mode) == {"ReplicatedJob"} and isinstance(mode["ReplicatedJob"], dict):
        job = mode["ReplicatedJob"]
        maximum = job.get("MaxConcurrent", 1)
        total = job.get("TotalCompletions", maximum)
        if (
            set(job) - {"MaxConcurrent", "TotalCompletions"}
            or type(maximum) is not int
            or maximum < 1
            or type(total) is not int
            or total < 1
            or approved_node_ids is not None
        ):
            return Failure(reason="unsupported", service_id=service.id)
        replicas = 0
        total_completions = total
        captured_mode = "replicated_job"
    elif (
        set(mode) == {"GlobalJob"}
        and mode["GlobalJob"] == {}
        and approved_node_ids is not None
    ):
        replicas = 0
        captured_mode = "global_job"
    else:
        return Failure(reason="unsupported", service_id=service.id)
    template = service.spec.template
    if captured_mode in {"replicated_job", "global_job"}:
        if service.job_status is None:
            return Failure(reason="malformed", service_id=service.id)
        job_iteration = service.job_status.iteration.index
        restart = template.get("RestartPolicy")
        condition = restart.get("Condition") if isinstance(restart, dict) else None
        if isinstance(condition, str):
            restart_condition = condition
    container = template.get("ContainerSpec")
    image = container.get("Image") if isinstance(container, dict) else None
    if not isinstance(image, str) or image == "":
        return Failure(reason="malformed", service_id=service.id)
    if template.get("Runtime", "container") != "container":
        return Failure(reason="unsupported", service_id=service.id)
    template_json = canonical(template, template=True)
    return ServiceTarget(
        client_config=config,
        service_id=service.id,
        version=service.version.index,
        fingerprint=fingerprint(service),
        template=template_json,
        replicas=replicas,
        mode=captured_mode,
        approved_node_ids=approved_node_ids,
        job_iteration=job_iteration,
        total_completions=total_completions,
        restart_condition=restart_condition,
    )
