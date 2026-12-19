"""Preserve complete wire templates while validating required observation fields."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue, field_validator

from pywhales.exceptions import DockerException, NoSuchContainer
from pywhales.utils import type_adapter


class Version(BaseModel):
    model_config = ConfigDict(strict=True)
    index: int = Field(alias="Index", ge=0)


class JobIteration(BaseModel):
    model_config = ConfigDict(strict=True)
    index: int = Field(default=0, alias="Index", ge=0)


class JobStatus(BaseModel):
    model_config = ConfigDict(strict=True)
    iteration: JobIteration = Field(alias="JobIteration")


class Spec(BaseModel):
    """The desired service spec: Mode and TaskTemplate by name, all else kept raw."""

    model_config = ConfigDict(strict=True, extra="allow")
    mode: dict[str, JsonValue] = Field(alias="Mode")
    template: dict[str, JsonValue] = Field(alias="TaskTemplate")


class UpdateStatus(BaseModel):
    model_config = ConfigDict(strict=True)
    state: str = Field(alias="State")


class ServiceWire(BaseModel):
    model_config = ConfigDict(strict=True)
    id: str = Field(alias="ID", min_length=1)
    version: Version = Field(alias="Version")
    spec: Spec = Field(alias="Spec")
    update: UpdateStatus | None = Field(default=None, alias="UpdateStatus")
    job_status: JobStatus | None = Field(default=None, alias="JobStatus")


class TaskStatus(BaseModel):
    model_config = ConfigDict(strict=True)
    state: str = Field(alias="State", min_length=1)


class TaskWire(BaseModel):
    model_config = ConfigDict(strict=True)
    id: str = Field(alias="ID", min_length=1)
    service_id: str = Field(alias="ServiceID", min_length=1)
    slot: int | None = Field(default=None, alias="Slot")
    node_id: str = Field(default="", alias="NodeID")
    desired: str = Field(alias="DesiredState", min_length=1)
    status: TaskStatus = Field(alias="Status")
    spec: dict[str, JsonValue] | None = Field(default=None, alias="Spec")
    job_iteration: JobIteration | None = Field(default=None, alias="JobIteration")


class NodeSpec(BaseModel):
    model_config = ConfigDict(strict=True)
    role: Literal["worker", "manager"] = Field(alias="Role")
    availability: Literal["active", "pause", "drain"] = Field(alias="Availability")


class NodeStatus(BaseModel):
    model_config = ConfigDict(strict=True)
    state: Literal["unknown", "down", "ready", "disconnected"] = Field(alias="State")


class NodeManagerStatus(BaseModel):
    model_config = ConfigDict(strict=True)
    reachability: Literal["unknown", "unreachable", "reachable"] = Field(
        alias="Reachability"
    )
    leader: JsonValue = Field(default=False, alias="Leader")


class NodeWire(BaseModel):
    """Only the fields needed to evaluate an immutable node identity."""

    model_config = ConfigDict(strict=True)
    id: str = Field(alias="ID", min_length=1)
    spec: NodeSpec = Field(alias="Spec")
    status: NodeStatus = Field(alias="Status")
    manager_status: NodeManagerStatus | None = Field(
        default=None, alias="ManagerStatus"
    )


class NodeMissing(Exception):
    """An exact missing-node response retaining its original CLI exception."""

    def __init__(self, cause: DockerException) -> None:
        self.cause = cause
        super().__init__("The selected node is missing.")


class TaskMissing(Exception):
    """An exact missing-task response from a single task probe."""


class ContainerMissing(Exception):
    """An exact missing-container response from a single Compose container probe.

    Attributes:
        identity: The probed container ID that the response names.
        cause: The original CLI exception, so a caller that settles on the missing
            container can raise it unchanged.
    """

    def __init__(self, identity: str, cause: NoSuchContainer) -> None:
        self.identity = identity
        self.cause = cause
        super().__init__("The listed container is missing.")


class ContainerHealth(BaseModel):
    model_config = ConfigDict(strict=True)
    status: str = Field(alias="Status", min_length=1)


class ContainerState(BaseModel):
    model_config = ConfigDict(strict=True)
    status: str = Field(alias="Status", min_length=1)
    restarting: bool = Field(alias="Restarting")
    paused: bool = Field(alias="Paused")
    exit_code: int = Field(alias="ExitCode")
    health: ContainerHealth | None = Field(default=None, alias="Health")


class ComposeLabels(BaseModel):
    """Only the Compose labels evaluation needs; every other label is dropped."""

    model_config = ConfigDict(strict=True)
    service: str = Field(alias="com.docker.compose.service", min_length=1)
    config_hash: str | None = Field(
        default=None, alias="com.docker.compose.config-hash"
    )
    oneoff: str | None = Field(default=None, alias="com.docker.compose.oneoff")


class StandaloneConfig(BaseModel):
    model_config = ConfigDict(strict=True)
    healthcheck: bool = Field(default=False, alias="Healthcheck")

    @field_validator("healthcheck", mode="before")
    @classmethod
    def configured_healthcheck(cls, value: object) -> bool:
        """Retain only check presence, never its command or environment values."""
        if value is None:
            return False
        check = type_adapter(dict[str, JsonValue]).validate_python(value, strict=True)
        test = type_adapter(list[str]).validate_python(
            check.get("Test", []), strict=True
        )
        return bool(test) and test[0] != "NONE"


class ContainerConfig(StandaloneConfig):
    labels: ComposeLabels = Field(alias="Labels")


class ContainerWireBase(BaseModel):
    model_config = ConfigDict(strict=True)
    id: str = Field(alias="Id", min_length=1)
    state: ContainerState = Field(alias="State")
    restart_count: JsonValue = Field(default=None, alias="RestartCount")


class StandaloneContainerWire(ContainerWireBase):
    """Only the identity and state required to evaluate a standalone container."""

    id: str = Field(alias="Id", pattern=r"^[0-9a-f]{64}$")
    name: str | None = Field(default=None, alias="Name")
    config: StandaloneConfig = Field(alias="Config")


class ContainerWire(ContainerWireBase):
    """Container identity, state, labels and raw restart count; env and command drop.

    ``restart_count`` is not validated here, so a disabled restart budget keeps
    ignoring whatever Docker reports; the evaluator checks it when enabled.
    """

    config: ContainerConfig = Field(alias="Config")
