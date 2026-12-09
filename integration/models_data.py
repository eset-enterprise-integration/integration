import typing as t
from datetime import datetime, timezone

from pydantic import BaseModel, ConfigDict, Field, model_validator


# Shared sub-models (NetworkCommunication is used by Cisco)
class NetworkCommunication(BaseModel):
    direction: str
    localIpAddress: str
    localPort: int
    protocolName: str
    remoteIpAddress: str
    remotePort: int


# Incidents
class AffectedAsset(BaseModel):
    deviceUuid: t.Optional[str] = None
    identityUuid: t.Optional[str] = None


class Incident(BaseModel):
    providerName: str = "ESET"
    TimeGenerated: str = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    uuid: str
    displayName: str
    description: str
    severity: str
    assigneeUuid: str
    triageDuration: t.Optional[str] = ""
    responseDuration: t.Optional[str] = ""
    status: str
    indicatorUuids: list[str]
    createTime: str
    updateTime: t.Optional[str] = ""
    mitreTechniqueIds: list[str]
    tags: list[str]
    resolveReason: str = ""
    authorUuid: t.Optional[str] = ""
    ownerUuid: t.Optional[str] = ""
    editorUuid: t.Optional[str] = ""
    affectedAssets: list[AffectedAsset] = []

    @model_validator(mode="before")
    @classmethod
    def default_updateTime_from_createTime(cls, data: dict[str, t.Any]) -> dict[str, t.Any]:
        if not data.get("updateTime"):
            data["updateTime"] = data.get("createTime")
        return data


class Incidents(BaseModel):
    incidents: list[Incident]
    nextPageToken: str = Field(exclude=True)


class Indicator(BaseModel):
    model_config = ConfigDict(extra="allow")

    # Top-level keys defined in ECS protos (ecs/<vendor>/v1*/*_log.proto), Indicator entity and this model.
    COMMON_KEYS: t.ClassVar[frozenset[str]] = frozenset(
        {
            "@timestamp",
            "ecs",
            "agent",
            "cloud",
            "container",
            "destination",
            "device",
            "dll",
            "email",
            "event",
            "file",
            "host",
            "http",
            "network",
            "observer",
            "organization",
            "process",
            "registry",
            "related",
            "rule",
            "source",
            "threat",
            "url",
            "user",
            "user_agent",
            "volume",
            "uuid",
            "ownerUuid",
            "providerName",
            "TimeGenerated",
        }
    )
    EXTENSIONS_KEY: t.ClassVar[str] = "extensions"

    providerName: str = "ESET"
    TimeGenerated: str = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    @classmethod
    def move_extensions(
        cls, item: dict[str, t.Any], common_keys_to_keep: t.Optional[t.AbstractSet[str]] = None
    ) -> dict[str, t.Any]:
        """Returns a copy of `item` keeping at top level only `common_keys_to_keep` (default: all COMMON_KEYS)
        and moving all keys outside COMMON_KEYS under `extensions`."""
        keep = cls.COMMON_KEYS if common_keys_to_keep is None else cls.COMMON_KEYS & common_keys_to_keep
        result = {k: v for k, v in item.items() if k in keep}
        if extensions := {k: v for k, v in item.items() if k not in cls.COMMON_KEYS}:
            result[cls.EXTENSIONS_KEY] = extensions
        return result


class Indicators(BaseModel):
    indicators: list[Indicator]
    nextPageToken: str = Field(exclude=True)
